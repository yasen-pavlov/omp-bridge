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

func TestRuntimeMeshEnvelopeAndSemanticBoundaries(t *testing.T) {
	peer := `{"pid":41,"project":"local-project","sessionFile":null,"status":"idle","agents":[{"id":"Child","status":"idle","sessionFile":null}]}`
	valid := []string{
		`{"t":"roster","peers":[]}`,
		`{"t":"roster","peers":[` + peer + `]}`,
		`{"t":"peer","peer":` + peer + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"sessionFile":null`, `"sessionFile":"local-transcript"`, 1) + `}`,
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","to":"Child","body":""}`,
		`{"t":"receipt","id":"native-id","receipt":{"to":"Main","outcome":"failed","error":"local failure"}}`,
	}
	for _, raw := range valid {
		if _, err := decodeNativeFrame([]byte(raw)); err != nil {
			t.Fatalf("stock mesh input rejected: %s: %v", raw, err)
		}
	}
	for _, raw := range []string{
		`null`, `{}`, `{"t":"new-protocol"}`, `{"t":"roster","peers":null}`, `{"t":"roster","peers":[] ,"Peers":[]}`,
		`{"t":"roster","peers":[` + peer + `,` + peer + `]}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"pid":41`, `"pid":"41"`, 1) + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"status":"idle"`, `"status":1`, 1) + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"agents":[`, `"lastActivity":"bad","agents":[`, 1) + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"project":"local-project"`, `"project":null`, 1) + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"sessionFile":null`, `"SessionFile":null`, 1) + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"sessionFile":null`, `"sessionFile":42`, 1) + `}`,
		`{"t":"peer","peer":` + strings.Replace(peer, `"agents":[`, `"title":null,"agents":[`, 1) + `}`,
		`{"t":"peer","peer":{"pid":41,"project":"p","sessionFile":null,"status":"idle","agents":null}}`,
		`{"t":"peer","peer":{"pid":41,"project":"p","sessionFile":null,"status":"idle","agents":[{"id":"Child","status":null}]}}`,
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","to":"Main"}`,
		`{"t":"deliver","id":"native-id","fromPid":"41","from":"Main","to":"Main","body":""}`,
		`{"t":"deliver","id":"native-id","fromPid":41,"from":1,"to":"Main","body":""}`,
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","to":null,"body":""}`,
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","to":"Main","body":null}`,
		`{"t":"deliver","id":"native-id","id":"other","fromPid":41,"from":"Main","to":"Main","body":""}`,
		`{"t":"receipt","id":"native-id","receipt":{"to":"Main","outcome":"new-outcome"}}`,
		`{"t":"receipt","id":"","receipt":{"to":"Main","outcome":"failed"}}`,
		`{"t":"receipt","id":"native-id","receipt":{"outcome":"failed"}}`,
	} {
		if _, err := decodeNativeFrame([]byte(raw)); diagnosticCode(err) != "incompatible" {
			t.Fatalf("unsafe mesh input accepted: %s: %v", raw, err)
		}
	}
}

func TestNativeMetadataAdditionsDoNotChangeRouting(t *testing.T) {
	welcome := `{"v":1,"daemon":{"pid":1,"build":"20.0.0","startedAt":1,"future":null},"caps":{"agents":3,"future":{"new":true}},"future":[1,2]}`
	info, err := decodeWelcome([]byte(welcome))
	if err != nil || info.Build != "20.0.0" || info.Tested {
		t.Fatalf("unrelated additive daemon fields refused: %+v %v", info, err)
	}
	peer := `{"t":"peer","peer":{"pid":41,"project":"local-project","sessionFile":null,"status":"idle","future":null,"agents":[{"id":"Child","status":"idle","sessionFile":"local-child","future":{"value":1}}]}}`
	f, err := decodeNativeFrame([]byte(peer))
	if err != nil || f.Peer.PID != 41 || len(f.Peer.Agents) != 1 || f.Peer.Agents[0].SessionFile == nil {
		t.Fatalf("additive peer metadata refused or misrouted: %+v %v", f, err)
	}
}

func TestRunBridgePropagatesLocalIncompatibilityOnly(t *testing.T) {
	for _, tc := range []struct {
		reply []byte
		code  string
	}{
		{welcomeJSON(t, "19.6.0", 2, 3), "incompatible"},
		{[]byte(`{"error":"Daemon authentication failed"}`), "auth"},
	} {
		dir, done := fakeHelloDaemon(t, tc.reply)
		var out bytes.Buffer
		err := runBridge(context.Background(), "here", "there", dir, strings.NewReader(""), &out, nil)
		if diagnosticCode(err) != tc.code {
			t.Fatalf("startup failure misclassified: %v", err)
		}
		if tc.code == "incompatible" {
			f, err := decodeFrame(bytes.TrimSpace(out.Bytes()))
			if err != nil || f.T != "refuse" || f.Name != "here" || f.Peer != "there" {
				t.Fatalf("remote did not receive bounded refusal: %+v %v", f, err)
			}
		} else if out.Len() != 0 {
			t.Fatal("ordinary auth failure advertised as incompatibility")
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestNegotiationAndActorFailurePaths(t *testing.T) {
	local := daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true}
	for _, e := range []event{
		{err: errors.New("link closed")},
		{wire: &frame{T: "hello", Name: "wrong", Peer: "here", Daemon: &local}},
		{wire: &frame{T: "ping", Name: "there", Peer: "here"}},
		{native: &nativeFrame{T: "roster"}},
	} {
		b := testBridge(t)
		b.events <- e
		if _, err := b.negotiate("here", local); err == nil {
			t.Fatal("negotiation accepted an error or non-peer hello")
		}
	}
	b := testBridge(t)
	b.events <- event{wire: &frame{T: "hello", Name: "there", Peer: "here", Daemon: &local}}
	if got, err := b.negotiate("here", local); err != nil || got != local {
		t.Fatalf("valid peer handshake failed: %+v %v", got, err)
	}
	h := heartbeat{received: time.Now(), sent: time.Now().Add(-heartbeatInterval)}
	if err := b.tick(&h, time.Now()); err != nil || wireFrame(t, b).T != "hello" || wireFrame(t, b).T != "ping" {
		t.Fatalf("actor heartbeat failed: %v", err)
	}
	if err := b.handleEvent(event{proxy: &proxy{key: "retired"}, err: incompatible("old tunnel")}, &h); err != nil {
		t.Fatal("stale tunnel event killed current link:", err)
	}
	if err := b.handleEvent(event{worker: &worker{}, err: errors.New("old worker")}, &h); err != nil {
		t.Fatal("retired worker event killed current link:", err)
	}
	p := nativePeer{PID: os.Getpid() + 100, SessionID: "local-root", Status: "idle", Agents: []agent{}}
	if err := b.handleEvent(event{native: &nativeFrame{T: "peer", Peer: p}}, &h); err != nil || len(b.locals) != 1 {
		t.Fatalf("actor did not publish roster change: %v", err)
	}
	if wireFrame(t, b).T != "state" {
		t.Fatal("roster change was not advertised")
	}
	if err := b.handleEvent(event{err: incompatible("runtime schema changed")}, &h); diagnosticCode(err) != "incompatible" {
		t.Fatal("actor lost runtime protocol failure")
	}
	if err := b.handleEvent(event{wire: &frame{T: "ping"}}, &h); err != nil {
		t.Fatal(err)
	}
}

// A complete two-connection native fake exercises production startup, roster
// handling and teardown, without OMP, workers, SSH, or a persistent service.
func fullFakeDaemon(t *testing.T) (string, <-chan error) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "omp-core-XXXXXXXX-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("isolated-test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", socketPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	done := make(chan error, 2)
	welcome := welcomeJSON(t, "19.6.0", 1, 3)
	go func() {
		for range 2 {
			conn, err := listener.Accept()
			if err != nil {
				done <- err
				return
			}
			go func() { done <- serveFakeConnection(conn, welcome) }()
		}
	}()
	return dir, done
}
func serveFakeConnection(conn net.Conn, welcome []byte) error {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	r := bufio.NewReader(conn)
	if _, err := readLine(r); err != nil {
		return err
	}
	if _, err := conn.Write(welcome); err != nil {
		return err
	}
	if _, err := io.WriteString(conn, "\n"); err != nil {
		return err
	}
	line, err := readLine(r)
	if err != nil {
		return err
	}
	var request struct {
		ID string `json:"id"`
		Op string `json:"op"`
	}
	if err := json.Unmarshal(line, &request); err != nil {
		return err
	}
	if err := json.NewEncoder(conn).Encode(map[string]any{"id": request.ID, "ok": true, "result": map[string]any{"unit": map[string]string{"id": "isolated-room"}}}); err != nil {
		return err
	}
	if request.Op == "attach" {
		peer := nativePeer{PID: os.Getpid() + 100, Project: "local-project", SessionID: "root", Status: "idle", Agents: []agent{}}
		if err := json.NewEncoder(conn).Encode(map[string]any{"t": "roster", "peers": []nativePeer{peer}}); err != nil {
			return err
		}
	}
	_, err = io.Copy(io.Discard, r)
	return err
}
func TestBridgeStartupRosterAndRuntimeProtocolBreak(t *testing.T) {
	dir, daemonDone := fullFakeDaemon(t)
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()
	remote.SetDeadline(time.Now().Add(3 * time.Second))
	peerDone := make(chan error, 1)
	go func() { peerDone <- exerciseRemote(remote) }()
	err := runBridge(context.Background(), "here", "there", dir, local, local, nil)
	if diagnosticCode(err) != "incompatible" {
		t.Fatalf("runtime schema break not classified: %v", err)
	}
	if err := <-peerDone; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-daemonDone; err != nil {
			t.Fatal(err)
		}
	}
}
func exerciseRemote(conn net.Conn) error {
	r := bufio.NewReader(conn)
	line, err := readLine(r)
	if err != nil {
		return err
	}
	f, err := decodeFrame(line)
	if err != nil || f.T != "hello" || f.Daemon.Build != "19.6.0" {
		return fmt.Errorf("invalid bridge hello: %v", err)
	}
	info := daemonInfo{Build: "20.0.0", Protocol: 1, Mesh: 3}
	if err := json.NewEncoder(conn).Encode(frame{T: "hello", Version: wireVersion, Build: bridgeVersion, Name: "there", Peer: "here", Daemon: &info}); err != nil {
		return err
	}
	line, err = readLine(r)
	if err != nil {
		return err
	}
	f, err = decodeFrame(line)
	if err != nil || f.T != "state" || strings.Contains(string(line), "local-project") || strings.Contains(string(line), "root") {
		return fmt.Errorf("unsafe or missing roster publication: %v", err)
	}
	_, err = io.WriteString(conn, "{\"t\":\"ping\",\"unknown\":true}\n")
	return err
}
