package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func testBridge(t *testing.T) *bridge {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	b := &bridge{ctx: ctx, peer: "there", events: make(chan event, 32), locals: map[int]*localSession{}, byKey: map[string]*localSession{}, proxies: map[string]*proxy{}, proxyPIDs: map[int]bool{}, usedPIDs: map[int]bool{}, pendingIn: map[string]pending{}, pendingOut: map[string]pending{}, seen: map[string]bool{}, allWorkers: map[*worker]bool{}, retiredKeys: map[string]bool{}}
	b.wire = &transport{ctx: ctx, queue: make(chan []byte, 16), events: b.events, failed: make(chan error, 1)}
	return b
}
func wireFrame(t *testing.T, b *bridge) frame {
	t.Helper()
	select {
	case raw := <-b.wire.queue:
		f, err := decodeFrame(raw[:len(raw)-1])
		if err != nil {
			t.Fatal(err)
		}
		return f
	case <-time.After(time.Second):
		t.Fatal("no wire frame")
		return frame{}
	}
}
func nativePipe(t *testing.T) (*daemonConn, *bufio.Reader) {
	t.Helper()
	a, z := net.Pipe()
	t.Cleanup(func() { a.Close(); z.Close() })
	return &daemonConn{Conn: a, r: bufio.NewReader(a)}, bufio.NewReader(z)
}
func readNativeTest(t *testing.T, r *bufio.Reader) nativeFrame {
	t.Helper()
	raw, err := readLine(r)
	if err != nil {
		t.Fatal(err)
	}
	var f nativeFrame
	if err = json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}
func meta() metadata      { return metadata{Status: "idle", Agents: []agent{{ID: "Child", Status: "idle"}}} }
func key(c string) string { return strings.Repeat(c, 32) }

func TestAttachPreservesCoalescedFrames(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	done := make(chan error, 1)
	go func() {
		r := bufio.NewReader(server)
		if _, err := readLine(r); err != nil {
			done <- err
			return
		}
		_, err := io.WriteString(server, "{\"id\":\"attach\",\"ok\":true,\"result\":{}}\n{\"t\":\"roster\",\"peers\":[]}\n{\"t\":\"peer\",\"peer\":{\"pid\":44}}\n")
		done <- err
	}()
	d := &daemonConn{Conn: client, r: bufio.NewReader(client)}
	if err := d.request("attach", "attach", map[string]any{"unit": "room"}, nil); err != nil {
		t.Fatal(err)
	}
	if f := readNativeTest(t, d.r); f.T != "roster" {
		t.Fatalf("lost first mesh frame: %q", f.T)
	}
	if f := readNativeTest(t, d.r); f.T != "peer" || f.Peer.PID != 44 {
		t.Fatalf("lost next mesh frame: %+v", f)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
func TestFramingRejectsMalformedBounds(t *testing.T) {
	for _, s := range []string{strings.Repeat("x", maxFrame) + "\n", "partial", string([]byte{0xff, '\n'})} {
		if _, err := readLine(bufio.NewReader(strings.NewReader(s))); err == nil {
			t.Fatal("accepted oversized, partial or invalid UTF-8 frame")
		}
	}
	for _, s := range []string{
		`{"t":"hello","version":1,"build":"19.6.0","name":"a","peer":"b","token":"secret"}`,
		`{"t":"hello","t":"hello","version":1,"build":"19.6.0","name":"a","peer":"b"}`,
		`{"t":"hello","version":1,"build":"20.0.0","name":"a","peer":"b"}`,
		`{"t":"state","key":"` + key("a") + `","meta":{"status":"idle","agents":[],"sessionFile":"/secret"}}`,
		`{"t":"state","key":"` + key("a") + `","meta":{"status":"idle","agents":[{"id":"Child","status":"idle","sessionFile":"/secret"}]}}`,
		`{"t":"receipt","id":"` + key("a") + `","receipt":{"to":"Main","outcome":"ok"}}`,
		`{"t":"withdraw","key":"` + key("a") + `"} {}`,
		strings.Repeat("[", 100) + strings.Repeat("]", 100),
	} {
		if _, err := decodeFrame([]byte(s)); err == nil {
			t.Fatalf("accepted malformed frame %s", s)
		}
	}
}
func TestSessionRotationWithdrawsOldRoutes(t *testing.T) {
	b := testBridge(t)
	file := "/private/original.jsonl"
	p := nativePeer{PID: 123, Project: "/private/project", SessionFile: &file, SessionID: "session-one", Cwd: "/private/project", Status: "idle", Agents: []agent{}, Title: "work"}
	if err := b.publishPeer(p); err != nil {
		t.Fatal(err)
	}
	first := wireFrame(t, b)
	raw, _ := json.Marshal(first)
	if strings.Contains(string(raw), "/private/") || strings.Contains(string(raw), "session-one") {
		t.Fatal("published private path or root identity")
	}
	p.SessionID = "session-two"
	if err := b.publishPeer(p); err != nil {
		t.Fatal(err)
	}
	withdraw := wireFrame(t, b)
	next := wireFrame(t, b)
	if withdraw.T != "withdraw" || withdraw.Key != first.Key || next.Key == first.Key || b.byKey[first.Key] != nil {
		t.Fatal("session switch did not retire the old incarnation")
	}
	// An observed replacement that no longer has a real root is also retired.
	p.SessionID = ""
	p.SessionFile = nil
	if err := b.publishPeer(p); err != nil {
		t.Fatal(err)
	}
	if f := wireFrame(t, b); f.T != "withdraw" || b.locals[p.PID] != nil {
		t.Fatal("anonymous replacement retained old route")
	}
}
func TestProxyAndObserverNeverReflected(t *testing.T) {
	b := testBridge(t)
	b.proxyPIDs[99] = true
	p := nativePeer{PID: 99, Project: "omp-bridge://there", SessionID: "malicious", Status: "idle", Agents: []agent{}}
	if err := b.publishPeer(p); err != nil {
		t.Fatal(err)
	}
	p.PID = os.Getpid()
	if err := b.publishPeer(p); err != nil {
		t.Fatal(err)
	}
	p.PID = 111
	p.SessionID = ""
	if err := b.publishPeer(p); err != nil {
		t.Fatal(err)
	}
	if len(b.locals) != 0 || len(b.wire.queue) != 0 {
		t.Fatal("observer or proxy was reflected")
	}
}
func TestInboundPreservesSenderProgressAndReceipt(t *testing.T) {
	b := testBridge(t)
	tunnel, r := nativePipe(t)
	p := &proxy{key: key("a"), meta: meta(), tunnel: tunnel}
	b.proxies[p.key] = p
	s := &localSession{key: key("b"), meta: meta(), pid: 88}
	b.byKey[s.key] = s
	f := frame{T: "send", ID: key("c"), Source: p.key, Target: s.key, From: "Child", To: "Main", Body: "hello", Progress: true}
	done := make(chan error, 1)
	go func() { done <- b.incoming(f) }()
	raw, err := readLine(r)
	if err != nil {
		t.Fatal(err)
	}
	var send struct {
		T, ID, From, To, Body string
		ToPID                 int
		Progress              bool
	}
	if err = json.Unmarshal(raw, &send); err != nil {
		t.Fatal(err)
	}
	if send.T != "send" || send.ToPID != 88 || send.From != "Child" || send.To != "Main" || send.Body != "hello" || !send.Progress {
		t.Fatalf("bad native send: %+v", send)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if err = b.native(p, nativeFrame{T: "receipt", ID: send.ID, Receipt: receipt{To: "Main", Outcome: "woken"}}); err != nil {
		t.Fatal(err)
	}
	got := wireFrame(t, b)
	if got.T != "receipt" || got.ID != f.ID || got.Receipt.Outcome != "woken" || len(b.pendingIn) != 0 {
		t.Fatal("native receipt was not correlated")
	}
	if err = b.incoming(f); err == nil {
		t.Fatal("duplicate send was replayed")
	}
}
func TestStaleAndUnadvertisedRoutesAreRefused(t *testing.T) {
	b := testBridge(t)
	p := &proxy{key: key("a"), meta: meta()}
	b.proxies[p.key] = p
	s := &localSession{key: key("b"), meta: meta(), pid: 88}
	b.byKey[s.key] = s
	for i, change := range []func(*frame){func(f *frame) { f.Target = key("d") }, func(f *frame) { f.From = "Unknown" }, func(f *frame) { f.To = "Unknown" }} {
		f := frame{T: "send", ID: []string{key("1"), key("2"), key("3")}[i], Source: p.key, Target: s.key, From: "Main", To: "Main"}
		change(&f)
		if err := b.incoming(f); err != nil {
			t.Fatal(err)
		}
		got := wireFrame(t, b)
		if got.Receipt == nil || got.Receipt.Outcome != "failed" || len(b.pendingIn) != 0 {
			t.Fatal("stale or unadvertised route accepted")
		}
	}
}
func TestOutboundReceiptUsesOriginalNativeIDAndAddress(t *testing.T) {
	b := testBridge(t)
	tunnel, r := nativePipe(t)
	p := &proxy{key: key("a"), meta: meta(), tunnel: tunnel}
	b.proxies[p.key] = p
	s := &localSession{key: key("b"), meta: meta(), pid: 77}
	b.locals[77] = s
	if err := b.outbound(p, nativeFrame{T: "deliver", ID: "native-forward", FromPID: 77, From: "Child", To: "Child", Body: "reply", Progress: true}); err != nil {
		t.Fatal(err)
	}
	f := wireFrame(t, b)
	if f.Source != s.key || f.Target != p.key || f.From != "Child" || !f.Progress {
		t.Fatal("outbound sender or progress changed")
	}
	done := make(chan error, 1)
	go func() {
		done <- b.incoming(frame{T: "receipt", ID: f.ID, Receipt: &receipt{To: "untrusted-address", Outcome: "injected"}})
	}()
	got := readNativeTest(t, r)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got.ID != "native-forward" || got.Receipt.To != "Child" || got.Receipt.Outcome != "injected" || len(b.pendingOut) != 0 {
		t.Fatal("wrong native receipt translation")
	}
}
func TestPendingExpiryIsUnconfirmedNotReplayed(t *testing.T) {
	b := testBridge(t)
	b.pendingIn[key("a")] = pending{id: key("b"), deadline: time.Unix(1, 0)}
	if err := b.expire(time.Unix(2, 0)); err != nil {
		t.Fatal(err)
	}
	f := wireFrame(t, b)
	if f.ID != key("b") || f.Receipt.Outcome != "failed" || !strings.Contains(f.Receipt.Error, "unconfirmed") || len(b.pendingIn) != 0 {
		t.Fatal("timeout did not settle once as unconfirmed")
	}
	if err := b.expire(time.Unix(3, 0)); err != nil {
		t.Fatal(err)
	}
	if len(b.wire.queue) != 0 {
		t.Fatal("timeout replayed")
	}
}
func TestBackpressureCancellationFailsClosed(t *testing.T) {
	b := testBridge(t)
	ctx, cancel := context.WithCancel(b.ctx)
	b.wire.ctx = ctx
	for range cap(b.wire.queue) {
		b.wire.queue <- []byte("occupied")
	}
	cancel()
	if err := b.wire.send(frame{T: "withdraw", Key: key("a")}); err != context.Canceled {
		t.Fatal("cancelled backpressure wait did not fail closed:", err)
	}
}
func TestRealWorkersExitOnPipeEOF(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan event, 4)
	a, err := startWorker(ctx, events)
	if err != nil {
		t.Fatal(err)
	}
	defer a.stop()
	z, err := startWorker(ctx, events)
	if err != nil {
		t.Fatal(err)
	}
	defer z.stop()
	if a.cmd.Process.Pid == z.cmd.Process.Pid || a.cmd.Process.Pid == os.Getpid() {
		t.Fatal("workers lack dedicated PIDs")
	}
	if err = a.cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatal("worker was not alive")
	}
	a.input.Close()
	select {
	case <-a.exited:
	case <-time.After(2 * time.Second):
		t.Fatal("worker survived parent pipe EOF")
	}
}
func TestSocketRelocationAndSSHQuoting(t *testing.T) {
	for text, want := range map[string]uint64{"": 0xef46db3751d8e999, "abc": 0x44bc2cf5ad770999} {
		if got := xxhash64([]byte(text)); got != want {
			t.Fatalf("xxh64(%q)=%x want %x", text, got, want)
		}
	}
	dir := "/" + strings.Repeat("x", 200)
	if path := socketPath(dir); !strings.HasPrefix(path, "/tmp/omp-") || !strings.HasSuffix(path, ".sock") {
		t.Fatal("long socket not relocated")
	}
	args, err := sshArguments("desktop", "/tmp/a 'quoted' bridge", "mac", "desktop", false)
	if err != nil {
		t.Fatal(err)
	}
	command := args[len(args)-1]
	if !strings.Contains(command, "'\"'\"'") || !strings.Contains(command, "-name 'desktop' -peer 'mac'") {
		t.Fatalf("unsafe remote command %q", command)
	}
	all := strings.Join(args, " ")
	for _, option := range []string{"StrictHostKeyChecking=yes", "UpdateHostKeys=no", "ClearAllForwardings=yes", "ForwardAgent=no", "ControlPath=none"} {
		if !strings.Contains(all, option) {
			t.Fatalf("missing SSH boundary %s", option)
		}
	}
	if _, err = sshArguments("-oProxyCommand=bad", "omp-bridge", "a", "b", false); err == nil {
		t.Fatal("accepted SSH option injection")
	}
}
