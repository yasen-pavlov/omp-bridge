package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func controlReply(t *testing.T, raw string, call func(*daemonConn) error) error {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	server.SetDeadline(time.Now().Add(2 * time.Second))
	done := make(chan error, 1)
	go func() {
		if _, err := readLine(bufio.NewReader(server)); err != nil {
			done <- err
			return
		}
		_, err := io.WriteString(server, raw+"\n")
		done <- err
	}()
	err := call(&daemonConn{Conn: client, r: bufio.NewReader(client)})
	if writeErr := <-done; writeErr != nil {
		t.Fatal(writeErr)
	}
	return err
}
func TestControlResponseAndRoomIdentityAreStrict(t *testing.T) {
	for _, tc := range []struct{ raw, code string }{
		{`{"id":"open","ok":true,"result":{"unit":{"id":"room"}}}`, "ok"},
		{`{"id":"open","ok":true,"result":{"unit":{"id":"room"},"created":false,"lease":"local-only"}}`, "ok"},
		{`{"id":"open","ok":false,"error":"private failure"}`, "transport"},
		{`{"id":"open","ok":false}`, "incompatible"},
		{`{"id":"open","ok":false,"error":"private failure","result":{}}`, "incompatible"},
		{`{"id":"open","ok":true,"error":"private failure","result":{}}`, "incompatible"},
		{`{"id":"open","ok":true}`, "incompatible"},
		{`{"id":"wrong","ok":true,"result":{}}`, "incompatible"},
		{`{"id":"open","id":"other","ok":true,"result":{}}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{"Unit":{"id":"room"}}}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{"unit":{"ID":"room"}}}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{"unit":{"id":42}}}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{"unit":{"id":""}}}`, "incompatible"},
		{`{"id":"open","ok":true,"result":[]}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{}}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{"unit":{"id":"room"}},"future":true}`, "ok"},
		{`{"id":"open","ok":true,"result":{"unit":{"id":"room"}},"ID":"other"}`, "incompatible"},
		{`{"id":"open","ok":true,"result":{"unit":{"id":"room"}},"Result":{}}`, "incompatible"},
		{"\xff", "incompatible"},
	} {
		err := controlReply(t, tc.raw, func(d *daemonConn) error { _, err := openRoom(d); return err })
		if diagnosticCode(err) != tc.code {
			t.Fatalf("control response classification %s, want %s: %v", diagnosticCode(err), tc.code, err)
		}
		if err != nil && strings.Contains(err.Error(), "private") {
			t.Fatal("raw daemon failure leaked")
		}
	}
}

func TestNativeReaderClassifiesSchemaAndFramingFailures(t *testing.T) {
	for _, raw := range []string{"{\"t\":\"unknown\"}\n", "\xff\n", strings.Repeat("x", maxNativeFrame) + "\n", ""} {
		b := testBridge(t)
		client, server := net.Pipe()
		d := &daemonConn{Conn: client, r: bufio.NewReader(client)}
		go b.readNative(d, nil)
		done := make(chan error, 1)
		go func() { _, err := io.WriteString(server, raw); server.Close(); done <- err }()
		select {
		case e := <-b.events:
			want := "incompatible"
			if raw == "" {
				want = "transport"
			}
			if diagnosticCode(e.err) != want {
				t.Fatalf("native read failure %v, want %s", e.err, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("native reader did not terminate")
		}
		client.Close()
		// Oversized input can leave the final byte unread when the limit closes
		// the reader, so that writer's closed-pipe result is expected.
		<-done
	}
}
func TestTransportReaderClassifiesSchemaAndDisconnect(t *testing.T) {
	for _, tc := range []struct{ raw, code string }{{"", "transport"}, {"partial", "transport"}, {"\xff\n", "configuration"}, {strings.Repeat("x", maxFrame) + "\n", "incompatible"}} {
		b := testBridge(t)
		b.wire.reader(strings.NewReader(tc.raw))
		e := <-b.events
		if diagnosticCode(e.err) != tc.code {
			t.Fatalf("wire read classified as %s, want %s", diagnosticCode(e.err), tc.code)
		}
		if tc.raw == "" && !strings.Contains(e.err.Error(), "bridge versions on both endpoints") {
			t.Fatal("startup EOF lacks the version/startup troubleshooting hint")
		}
	}
}

func TestExecuteRejectsConfigurationWithoutConnecting(t *testing.T) {
	t.Setenv("OMP_DAEMON_TCP", "")
	t.Setenv("OMP_DAEMON_DIR", t.TempDir())
	for _, args := range [][]string{
		{}, {"-unknown"}, {"-name", "same", "-peer", "same"},
		{"-name", "here", "-peer", "there", "extra"},
		{"-name", "here", "-peer", "there", "-remote", "/tmp/bridge"},
		{"-name", "here", "-peer", "there", "-ssh", "bad alias"},
		{"-name", "here", "-peer", "there", "-ssh", "other", "-remote", "relative/path"},
	} {
		if err := execute(args); diagnosticCode(err) != "configuration" {
			t.Fatalf("configuration was not rejected before transport: %v", err)
		}
	}
	if err := execute([]string{"-help"}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OMP_DAEMON_TCP", "127.0.0.1:1")
	if err := execute([]string{"-name", "here", "-peer", "there"}); diagnosticCode(err) != "configuration" {
		t.Fatalf("TCP transport not refused: %v", err)
	}
}
func TestHandshakeConfigurationDoesNotAlertAsIncompatible(t *testing.T) {
	info := daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true}
	hello := frame{T: "hello", Version: wireVersion, Build: bridgeVersion, Name: "there", Peer: "here", Daemon: &info}
	wrongHello := hello
	wrongHello.Name = "wrong"
	refusal := frame{T: "refuse", Version: wireVersion, Name: "there", Peer: "here", Code: "incompatible"}
	wrongRefusal := refusal
	wrongRefusal.Peer = "wrong"
	oldHello := hello
	oldHello.Version--
	for _, tc := range []struct {
		frame  frame
		banner bool
		code   string
	}{
		{banner: true, code: "configuration"},
		{frame: wrongHello, code: "configuration"},
		{frame: wrongRefusal, code: "configuration"},
		{frame: oldHello, code: "incompatible"},
		{frame: refusal, code: "incompatible"},
	} {
		raw, err := json.Marshal(tc.frame)
		if err != nil {
			t.Fatal(err)
		}
		if tc.banner {
			raw = []byte("private shell banner")
		}
		b := testBridge(t)
		b.wire.reader(bytes.NewReader(append(raw, '\n')))
		_, err = b.negotiate("here", info)
		if diagnosticCode(err) != tc.code {
			t.Fatalf("handshake failure classified as %s, want %s: %v", diagnosticCode(err), tc.code, err)
		}
		if strings.Contains(err.Error(), "private shell banner") {
			t.Fatal("shell output leaked into diagnostics")
		}
		alerts := 0
		m := newMonitor(t.TempDir(), "here", "there", true)
		m.notifier = func() { alerts++ }
		m.finish(err)
		want := 0
		if tc.code == "incompatible" {
			want = 1
		}
		if alerts != want {
			t.Fatalf("handshake alerts=%d, want %d", alerts, want)
		}
	}
	raw, err := json.Marshal(hello)
	if err != nil {
		t.Fatal(err)
	}
	b := testBridge(t)
	b.wire.reader(strings.NewReader(string(raw) + "\nnot JSON\n"))
	if _, err := b.negotiate("here", info); err != nil {
		t.Fatal("valid hello refused:", err)
	}
	if e := <-b.events; diagnosticCode(e.err) != "incompatible" {
		t.Fatalf("post-handshake schema break was hidden as configuration: %v", e.err)
	}
}

func TestActorTickFlushesCoalescedRosterBeforeHeartbeat(t *testing.T) {
	b := testBridge(t)
	m := newMonitor(t.TempDir(), "here", "there", false)
	b.monitor = m
	start := m.lastWrite
	now := start
	m.now = func() time.Time { return now }
	m.connected(daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true})
	h := heartbeat{received: start, sent: start}
	for count := 1; count <= 2; count++ {
		now = start.Add(time.Duration(count-1) * 1200 * time.Millisecond)
		p := nativePeer{PID: os.Getpid() + 100 + count, SessionID: "root", Status: "idle", Agents: []agent{}}
		if err := b.handleEvent(event{native: &nativeFrame{T: "peer", Peer: p}}, &h); err != nil {
			t.Fatal(err)
		}
		before, err := readDiagnosticSnapshot(m.dir)
		if err != nil || before.Counts.Local != count-1 {
			t.Fatalf("roster was not initially coalesced: %+v %v", before.Counts, err)
		}
		now = now.Add(1100 * time.Millisecond)
		if err := b.tick(&h, now); err != nil {
			t.Fatal(err)
		}
		after, err := readDiagnosticSnapshot(m.dir)
		if err != nil || after.Counts.Local != count || !after.UpdatedAt.Equal(now) {
			t.Fatalf("ordinary tick did not publish latest count: %+v %v", after, err)
		}
	}
	if !h.sent.Equal(start) {
		t.Fatal("count flush depended on a heartbeat")
	}
}

func TestNegotiationCancellationAndWriterFailure(t *testing.T) {
	b := testBridge(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.ctx = ctx
	if _, err := b.negotiate("here", daemonInfo{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("negotiation ignored cancellation: %v", err)
	}
	b = testBridge(t)
	b.wire.failed <- errors.New("writer failed")
	if _, err := b.negotiate("here", daemonInfo{}); err == nil {
		t.Fatal("negotiation ignored failed stream")
	}
	if err := b.tick(&heartbeat{received: time.Now().Add(-heartbeatExpiry), sent: time.Now()}, time.Now()); err == nil {
		t.Fatal("actor retained expired peer")
	}
	if err := frameReadFailure(io.EOF, "framing", "safe transport"); err.Error() != "safe transport" {
		t.Fatal("raw transport text escaped")
	}
	var out bytes.Buffer
	info := daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true}
	warnUntested(&out, "local", info)
	if out.Len() != 0 {
		t.Fatal("covered build warned")
	}
}
