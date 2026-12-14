package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func welcomeJSON(t *testing.T, build string, protocol, mesh int) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"v": protocol, "daemon": map[string]any{"pid": 1, "build": build, "startedAt": 1}, "caps": map[string]int{"agents": mesh}})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestDaemonCompatibilityReleaseAndProtocolBoundaries(t *testing.T) {
	for _, build := range []string{"19.5.1", "19.6.0", "19.5.1+1760000000000", "19.6.0+0", "19.5.2", "19.6.1", "19.7.0", "20.0.0", "100000000000000000000.0.0"} {
		t.Run(build, func(t *testing.T) {
			info, err := decodeWelcome(welcomeJSON(t, build, 1, 3))
			if err != nil || info.Build != build || !info.valid() {
				t.Fatalf("stable release refused: %+v, %v", info, err)
			}
			wantTested := strings.HasPrefix(build, "19.5.1+") || strings.HasPrefix(build, "19.6.0+") || build == "19.5.1" || build == "19.6.0"
			if info.Tested != wantTested {
				t.Fatalf("tested=%v, want %v", info.Tested, wantTested)
			}
		})
	}
	for _, build := range []string{"19.5.0", "18.99.99", "0.99.99", "19.4.999", "19.5.1-rc.1", "19.6.0-rc.1", "v19.6.0", "19.6.0junk", "", "19.6", "019.6.0", "19.06.0", "19.6.00", "19.6.0+", "19.6.0+stamp", "19.6.0+1.more", "19.6.0+1+2", "19.6.0\n", strings.Repeat("9", 129) + ".0.0"} {
		t.Run("refuse-"+build, func(t *testing.T) {
			_, err := decodeWelcome(welcomeJSON(t, build, 1, 3))
			if diagnosticCode(err) != "incompatible" {
				t.Fatalf("unsafe or below-floor release accepted: %v", err)
			}
		})
	}
	for _, protocols := range [][2]int{{2, 3}, {1, 2}, {1, 4}, {0, 3}, {1, 0}} {
		info, err := decodeWelcome(welcomeJSON(t, "19.6.0", protocols[0], protocols[1]))
		if diagnosticCode(err) != "incompatible" || info.Build != "19.6.0" || info.Protocol != protocols[0] || info.Mesh != protocols[1] {
			t.Fatalf("unsafe protocols or lost diagnostic details: %+v %v", info, err)
		}
	}
}

func TestMalformedWelcomeAndSafeRefusalClassification(t *testing.T) {
	for _, raw := range []string{
		`null`, `[]`, `{`, `{} {}`, `{"v":1,"v":1}`, `{"V":1}`, `{"v":1,"daemon":null,"caps":{}}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0"},"caps":{"agents":3}}`,
		`{"v":1,"daemon":{"pid":0,"build":"19.6.0","startedAt":1},"caps":{"agents":3}}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":-1},"caps":{"agents":3}}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":null},"caps":{"agents":3}}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":1,"Build":"19.6.0"},"caps":{"agents":3}}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":1},"caps":[]}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":1},"caps":{"agents":3.1}}`,
		`{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":1},"caps":{"agents":2147483648}}`,
		`{"error":null}`, `{"error":1}`, `{"error":"Daemon authentication failed","v":1}`,
	} {
		_, err := decodeWelcome([]byte(raw))
		if diagnosticCode(err) != "incompatible" {
			t.Fatalf("malformed welcome not classified: %s: %v", raw, err)
		}
	}
	for _, tc := range []struct{ text, code string }{
		{"Daemon protocol 2 does not match client protocol 1", "incompatible"},
		{"Daemon authentication failed", "auth"},
		{"Daemon is shutting down", "unavailable"},
		{"private arbitrary diagnostic", "transport"},
		{"Daemon protocol 2 does not match client protocol 1\nprivate", "transport"},
	} {
		raw, _ := json.Marshal(map[string]string{"error": tc.text})
		_, err := decodeWelcome(raw)
		if diagnosticCode(err) != tc.code || strings.Contains(err.Error(), "private") {
			t.Fatalf("unsafe or wrong refusal: code=%s error=%v", diagnosticCode(err), err)
		}
	}
	info, err := decodeWelcome(welcomeJSON(t, "unsafe\nlabel", 2, 4))
	if err == nil || info.Build != "" || info.Tested || info.Protocol != 2 || info.Mesh != 4 {
		t.Fatalf("unsafe version in diagnostics or lost protocols: %+v %v", info, err)
	}
}

// Owns only a throwaway Unix socket and token; it expects exactly one hello.
// A probe must close without opening a room, attaching, or taking a lease.
func fakeHelloDaemon(t *testing.T, reply []byte) (string, <-chan error) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "omp-core-XXXXXXXX-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err = os.WriteFile(filepath.Join(dir, "token"), []byte("isolated-test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", socketPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(2 * time.Second))
		r := bufio.NewReader(conn)
		line, err := readLine(r)
		var hello struct {
			V      int    `json:"v"`
			Token  string `json:"token"`
			Client struct {
				Exe []string `json:"exe"`
			} `json:"client"`
		}
		if err != nil || json.Unmarshal(line, &hello) != nil || hello.V != 1 || hello.Token != "isolated-test-token" || len(hello.Client.Exe) != 0 {
			done <- errors.New("invalid isolated hello")
			return
		}
		if len(reply) == 0 {
			done <- nil
			return
		}
		if _, err = conn.Write(append(reply, '\n')); err != nil {
			done <- err
			return
		}
		_, err = readLine(r)
		if err != io.EOF {
			done <- fmt.Errorf("probe sent an operation or failed to close: %v", err)
			return
		}
		done <- nil
	}()
	return dir, done
}

func TestDaemonProbeNoAttachAndSafeDetails(t *testing.T) {
	for _, tc := range []struct {
		build    string
		protocol int
		code     string
	}{{"19.6.0", 1, "ok"}, {"20.0.0+123", 1, "ok"}, {"19.6.0", 2, "incompatible"}} {
		dir, done := fakeHelloDaemon(t, welcomeJSON(t, tc.build, tc.protocol, 3))
		info, err := probeDaemon(dir)
		if diagnosticCode(err) != tc.code || info.Build != tc.build || info.Protocol != tc.protocol {
			t.Fatalf("probe lost version or protocol: %+v %v", info, err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 2 {
			t.Fatalf("probe wrote to runtime directory: %v %v", entries, err)
		}
	}
}
func TestDaemonProbeFailureReasons(t *testing.T) {
	dir := t.TempDir()
	if _, err := probeDaemon(dir); diagnosticCode(err) != "unavailable" {
		t.Fatalf("absent token: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := probeDaemon(dir); diagnosticCode(err) != "auth" {
		t.Fatalf("empty token: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("isolated-test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := probeDaemon(dir); diagnosticCode(err) != "unavailable" {
		t.Fatalf("absent socket: %v", err)
	}
	for _, tc := range []struct{ raw, code string }{{"", "transport"}, {`{"error":"Daemon authentication failed"}`, "auth"}, {`{"error":"Daemon protocol 9 does not match client protocol 1"}`, "incompatible"}, {"\xff", "incompatible"}} {
		dir, done := fakeHelloDaemon(t, []byte(tc.raw))
		if _, err := probeDaemon(dir); diagnosticCode(err) != tc.code {
			t.Fatalf("probe failure: %v, want %s", err, tc.code)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestPrivateHandshakeIndependentAndStrict(t *testing.T) {
	for _, build := range []string{"19.5.1", "19.6.0+123", "20.0.0"} {
		info := daemonInfo{Build: build, Protocol: 1, Mesh: 3, Tested: testedDaemonBuild(build)}
		f := frame{T: "hello", Version: wireVersion, Build: bridgeVersion, Name: "here", Peer: "there", Daemon: &info}
		raw, _ := json.Marshal(f)
		if _, err := decodeFrame(raw); err != nil {
			t.Fatal("compatible mixed daemon rejected:", err)
		}
		for _, mutate := range []func(*frame){
			func(f *frame) { f.Version = 2 }, func(f *frame) { f.Build = "junk" }, func(f *frame) { f.Daemon = nil },
			func(f *frame) { f.Daemon.Mesh = 4 }, func(f *frame) { f.Daemon.Protocol = 2 },
			func(f *frame) { f.Daemon.Build = "private\nlabel" },
		} {
			original := info
			bad := f
			mutate(&bad)
			raw, _ := json.Marshal(bad)
			_, err := decodeFrame(raw)
			info = original
			if diagnosticCode(err) != "incompatible" {
				t.Fatalf("unsafe handshake accepted: %s %v", raw, err)
			}
		}
		info.Tested = !testedDaemonBuild(info.Build)
		f.Build = "0.2.1"
		raw, _ = json.Marshal(f)
		got, err := decodeFrame(raw)
		if err != nil || got.Daemon.Tested != testedDaemonBuild(info.Build) {
			t.Fatalf("same-wire patch or remote coverage flags refused: %+v %v", got, err)
		}
	}
	for _, raw := range []string{
		`{"t":"hello","version":3,"build":"0.2.0","name":"here","peer":"there","daemon":{"build":"19.6.0","protocol":1,"mesh":3}}`,
		`{"t":"refuse","version":3,"name":"here","peer":"there","code":"auth"}`,
		`{"t":"refuse","version":3,"name":"here","peer":"there","code":"incompatible","error":"private"}`,
	} {
		if _, err := decodeFrame([]byte(raw)); diagnosticCode(err) != "incompatible" {
			t.Fatalf("malformed handshake accepted: %s", raw)
		}
	}
}

func TestTypedRefusalAndWarningSafety(t *testing.T) {
	var out bytes.Buffer
	sendRefusal(&out, "there", "here")
	f, err := decodeFrame(bytes.TrimSpace(out.Bytes()))
	if err != nil || f.T != "refuse" || f.Code != "incompatible" {
		t.Fatalf("typed refusal invalid: %+v %v", f, err)
	}
	b := testBridge(t)
	b.events <- event{wire: &f}
	if _, err := b.negotiate("here", daemonInfo{}); diagnosticCode(err) != "incompatible" || !strings.Contains(err.Error(), "remote daemon") {
		t.Fatalf("remote incompatibility lost: %v", err)
	}
	out.Reset()
	warnUntested(&out, "local", daemonInfo{Build: "19.6.0", Tested: true})
	if out.Len() != 0 {
		t.Fatal("tested release warned")
	}
	warnUntested(&out, "here", daemonInfo{Build: "20.0.0"})
	warnUntested(&out, "there", daemonInfo{Build: "20.1.0"})
	if strings.Count(out.String(), "warning:") != 2 || !strings.Contains(out.String(), "here OMP 20.0.0") || !strings.Contains(out.String(), "there OMP 20.1.0") {
		t.Fatal("warning lacks side or safe version")
	}
}

func TestDiagnosticErrorClassificationAndNotifySSH(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{{nil, "ok"}, {context.Canceled, "stopped"}, {errors.New("ordinary failure"), "transport"}, {fmt.Errorf("wrapped: %w", incompatible("protocol changed")), "incompatible"}, {bridgeFailure("auth", "denied"), "auth"}} {
		if got := diagnosticCode(tc.err); got != tc.code {
			t.Fatalf("diagnostic code %s, want %s", got, tc.code)
		}
	}
	args, err := sshArguments("other", bridgeCommand, "here", "there", true)
	if err != nil || !strings.HasPrefix(args[len(args)-1], "exec /usr/bin/env OMP_BRIDGE_NOTIFY=1 ") || strings.Contains(args[len(args)-1], " -notify") {
		t.Fatalf("remote opt-in missing: %v %v", args, err)
	}
	for _, tc := range [][2]string{{"-option", bridgeCommand}, {"other", "relative/path"}, {"other", "/tmp/bad\npath"}} {
		if _, err := sshArguments(tc[0], tc[1], "here", "there", false); diagnosticCode(err) != "configuration" {
			t.Fatalf("unsafe SSH configuration: %v", err)
		}
	}
}
