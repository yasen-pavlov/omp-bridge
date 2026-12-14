package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestBurstRosterAndRetirementDrainBeyondQueueCapacity(t *testing.T) {
	b := testBridge(t)
	local, far := net.Pipe()
	defer local.Close()
	defer far.Close()
	far.SetReadDeadline(time.Now().Add(3 * time.Second))
	b.wire.out = local
	go b.wire.writer()
	done := make(chan error, 1)
	go func() {
		r := bufio.NewReader(far)
		for i := range 65 {
			raw, err := readLine(r)
			if err != nil {
				done <- err
				return
			}
			f, err := decodeFrame(raw)
			if err != nil {
				done <- err
				return
			}
			want := "state"
			if i >= 32 {
				want = "receipt"
			}
			if i == 64 {
				want = "withdraw"
			}
			if f.T != want {
				done <- fmt.Errorf("frame %d: %s, want %s", i, f.T, want)
				return
			}
		}
		done <- nil
	}()
	peers := make([]nativePeer, 32)
	firstPID := os.Getpid() + 100
	for i := range peers {
		peers[i] = nativePeer{PID: firstPID + i, SessionID: fmt.Sprint(i), Project: "/test", Status: "idle", Agents: []agent{}}
	}
	if err := b.native(nil, nativeFrame{T: "roster", Peers: peers}); err != nil {
		t.Fatal(err)
	}
	session := b.locals[firstPID]
	for i := range 32 {
		b.pendingIn[fmt.Sprintf("%032x", i)] = pending{id: fmt.Sprintf("%032x", i+32), source: session.key}
	}
	if err := b.removeLocal(firstPID); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(b.pendingIn) != 0 {
		t.Fatal("retirement retained pending deliveries")
	}
}

type failedWriter struct{}

func (failedWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
func TestWriterFailureBypassesFullEventQueue(t *testing.T) {
	b := testBridge(t)
	b.wire.out = failedWriter{}
	for range cap(b.events) {
		b.events <- event{}
	}
	go b.wire.writer()
	if err := b.wire.send(frame{T: "ping"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-b.wire.failed:
		if err == nil {
			t.Fatal("writer failed without an error")
		}
	case <-time.After(time.Second):
		t.Fatal("writer error starved behind reader events")
	}
}
func TestHeartbeatControlledSilenceAndTwoEndedTraffic(t *testing.T) {
	start := time.Unix(100, 0)
	silent := heartbeat{received: start, sent: start}
	for _, seconds := range []int{9, 10, 20, 30, 34} {
		ping, err := silent.tick(start.Add(time.Duration(seconds) * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if ping != (seconds == 10 || seconds == 20 || seconds == 30) {
			t.Fatalf("unexpected heartbeat at %d", seconds)
		}
	}
	if _, err := silent.tick(start.Add(35 * time.Second)); err == nil {
		t.Fatal("half-open link survived silence expiry")
	}
	ends := [2]heartbeat{{received: start, sent: start}, {received: start, sent: start}}
	for n := range 12 {
		now := start.Add(time.Duration(n+1) * heartbeatInterval)
		for side := range ends {
			ping, err := ends[side].tick(now)
			if err != nil || !ping {
				t.Fatalf("active endpoint %d expired: %v", side, err)
			}
			ends[1-side].received = now
		}
	}
	if _, err := ends[0].tick(start.Add(155 * time.Second)); err == nil {
		t.Fatal("endpoint did not expire after opposite endpoint stopped")
	}
	// Receiving any valid message, not just ping, refreshes the same timestamp.
	ends[1].received = start.Add(154 * time.Second)
	if _, err := ends[1].tick(start.Add(160 * time.Second)); err != nil {
		t.Fatal(err)
	}
}
func TestLocalMetadataNormalizedForeignMetadataRejected(t *testing.T) {
	private := "/private/transcript.jsonl"
	p := nativePeer{Title: strings.Repeat("ж", 257) + "\n\x1b", Status: "new-status", LastActivity: -5, Agents: []agent{{ID: "Main", Status: "idle"}, {ID: "bad/name", Status: "idle"}, {ID: "First", Status: "idle"}, {ID: "First", Status: "idle"}}}
	for i := range 300 {
		p.Agents = append(p.Agents, agent{ID: fmt.Sprintf("Child%03d", i), Status: "future-status", SessionFile: &private})
	}
	m := sanitize(p)
	if !m.valid() || len(m.Title) != 512 || !utf8.ValidString(m.Title) || m.Status != "unknown" || m.LastActivity != 0 || len(m.Agents) != 256 {
		t.Fatalf("metadata was not normalized: title bytes=%d, agents=%d", len(m.Title), len(m.Agents))
	}
	for _, a := range m.Agents {
		if a.ID == "Main" || a.ID == "bad/name" || a.SessionFile != nil {
			t.Fatal("invalid child or private path escaped normalization")
		}
	}
	b := testBridge(t)
	p.PID = 1234
	p.SessionID = "real-root"
	if err := b.publishPeer(p); err != nil {
		t.Fatal("harmless local metadata killed the link:", err)
	}
	if f := wireFrame(t, b); f.Meta == nil || !f.Meta.valid() {
		t.Fatal("published metadata is not valid")
	}
	m.Title = strings.Repeat("x", 513)
	raw, err := json.Marshal(frame{T: "state", Key: key("a"), Meta: &m})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = decodeFrame(raw); err == nil {
		t.Fatal("foreign metadata was silently sanitized")
	}
}
func TestStrictWireKeysRequiredBodyAndNestedCase(t *testing.T) {
	send := `{"t":"send","id":"` + key("a") + `","source":"` + key("b") + `","target":"` + key("c") + `","from":"Main","to":"Main"`
	for _, raw := range []string{
		send + `}`,
		send + `,"body":"one","Body":"two"}`,
		send + `,"body":"one","progress":null}`,
		`{"t":"ping","t id":1}`,
		`{"t":"state","key":"` + key("a") + `","meta":{"status":"idle","Status":"running","agents":[]}}`,
		`{"t":"state","key":"` + key("a") + `","meta":{"status":"idle","agents":[{"id":"Child","ID":"Other","status":"idle"}]}}`,
		`{"t":"state","key":"` + key("a") + `","meta":{"status":"idle","agents":[{"id":"Child","status":"idle","SessionFile":null}]}}`,
		`{"t":"receipt","id":"` + key("a") + `","receipt":{"to":"Main","outcome":"failed","Outcome":"woken"}}`,
	} {
		if _, err := decodeFrame([]byte(raw)); err == nil {
			t.Fatalf("accepted malformed envelope %s", raw)
		}
	}
	raw, err := json.Marshal(frame{T: "send", ID: key("a"), Source: key("b"), Target: key("c"), From: "Main", To: "Main", Body: ""})
	if err != nil {
		t.Fatal(err)
	}
	f, err := decodeFrame(raw)
	if err != nil || f.Body != "" {
		t.Fatalf("empty but present body rejected: %v", err)
	}
	if _, err = decodeFrame([]byte(`{"t":"ping"}`)); err != nil {
		t.Fatal(err)
	}
	oldHello := fmt.Sprintf(`{"t":"hello","version":%d,"build":"19.6.0","name":"a","peer":"b"}`, wireVersion-1)
	if _, err = decodeFrame([]byte(oldHello)); err == nil {
		t.Fatal("pre-heartbeat link version accepted")
	}
}
func TestOversizedNativeDeliveryAndExpansionRefusedOnlyOnce(t *testing.T) {
	for _, body := range []string{strings.Repeat("x", maxFrame+1), strings.Repeat("<", maxFrame/5)} {
		b := testBridge(t)
		tunnel, r := nativePipe(t)
		p := &proxy{key: key("a"), meta: meta(), tunnel: tunnel}
		b.proxies[p.key] = p
		b.locals[77] = &localSession{key: key("b"), meta: meta()}
		done := make(chan error, 1)
		go func() {
			done <- b.outbound(p, nativeFrame{T: "deliver", ID: "native-large", FromPID: 77, From: "Main", To: "Main", Body: body})
		}()
		got := readNativeTest(t, r)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got.ID != "native-large" || got.Receipt.Outcome != "failed" || !strings.Contains(got.Receipt.Error, "too large") || len(b.pendingOut) != 0 || len(b.wire.queue) != 0 {
			t.Fatal("oversized delivery did not fail cleanly")
		}
		if err := b.outbound(p, nativeFrame{T: "deliver", ID: "native-small", FromPID: 77, From: "Main", To: "Main", Body: "small"}); err != nil {
			t.Fatal(err)
		}
		if f := wireFrame(t, b); f.T != "send" || f.Body != "small" {
			t.Fatal("oversized delivery poisoned the link")
		}
	}
}
func TestNativeReaderAcceptsStockSizedDeliveryAndLargeReceipt(t *testing.T) {
	b := testBridge(t)
	local, far := net.Pipe()
	defer local.Close()
	defer far.Close()
	d := &daemonConn{Conn: local, r: bufio.NewReader(local)}
	p := &proxy{key: key("a"), meta: meta(), tunnel: d}
	b.proxies[p.key] = p
	b.locals[77] = &localSession{key: key("b"), meta: meta()}
	go b.readNative(d, p)
	result := make(chan nativeFrame, 1)
	failed := make(chan error, 1)
	go func() {
		if err := json.NewEncoder(far).Encode(map[string]any{"t": "deliver", "id": "large", "fromPid": 77, "from": "Main", "to": "Main", "body": strings.Repeat("x", maxFrame+1)}); err != nil {
			failed <- err
			return
		}
		raw, err := readLine(bufio.NewReader(far))
		if err != nil {
			failed <- err
			return
		}
		var receipt nativeFrame
		if err = json.Unmarshal(raw, &receipt); err != nil {
			failed <- err
			return
		}
		result <- receipt
	}()
	select {
	case e := <-b.events:
		if e.err != nil {
			t.Fatal(e.err)
		}
		if err := b.native(e.proxy, *e.native); err != nil {
			t.Fatal(err)
		}
	case err := <-failed:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("stock-sized delivery was not decoded")
	}
	select {
	case receipt := <-result:
		if receipt.Receipt.Outcome != "failed" {
			t.Fatal("oversize was not refused")
		}
	case err := <-failed:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("no native refusal")
	}
	b.pendingIn["native-receipt"] = pending{id: key("c"), proxy: p}
	if err := b.native(p, nativeFrame{T: "receipt", ID: "native-receipt", Receipt: receipt{To: strings.Repeat("x", 8192), Outcome: "failed", Error: strings.Repeat("/private/", 8192)}}); err != nil {
		t.Fatal("oversized native receipt killed link:", err)
	}
	got := wireFrame(t, b)
	if got.Receipt.Outcome != "failed" || strings.Contains(got.Receipt.Error, "/private/") || len(b.pendingIn) != 0 {
		t.Fatal("large native error was not safely translated")
	}
}
func TestInboundJSONExpansionUsesNativeLimitAndRefusesOverflow(t *testing.T) {
	b := testBridge(t)
	tunnel, r := nativePipe(t)
	p := &proxy{key: key("a"), meta: meta(), tunnel: tunnel}
	b.proxies[p.key] = p
	s := &localSession{key: key("b"), meta: meta(), pid: 88}
	b.byKey[s.key] = s
	body := strings.Repeat("<", maxFrame/2)
	raw := `{"t":"send","id":"` + key("c") + `","source":"` + p.key + `","target":"` + s.key + `","from":"Main","to":"Main","body":"` + body + `"}`
	f, err := decodeFrame([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- b.incoming(f) }()
	native, err := readLineLimit(r, maxNativeFrame)
	if err != nil {
		t.Fatal(err)
	}
	var got nativeFrame
	if err = json.Unmarshal(native, &got); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if len(native) <= maxFrame || got.Body != body {
		t.Fatal("valid wire body expansion was not delivered under native's limit")
	}
	// This direct internal call exercises the native guard before any write;
	// valid 1 MiB wire frames cannot normally expand all the way to 16 MiB.
	f.ID = key("d")
	f.Body = strings.Repeat("<", maxNativeFrame/6)
	if err = b.incoming(f); err != nil {
		t.Fatal(err)
	}
	rejected := wireFrame(t, b)
	if rejected.ID != f.ID || rejected.Receipt.Outcome != "failed" || len(b.pendingIn) != 1 {
		t.Fatal("native overflow poisoned the link or retained pending delivery")
	}
}
func TestProxyOmitsUnknownLastActivity(t *testing.T) {
	b := testBridge(t)
	tunnel, r := nativePipe(t)
	p := &proxy{meta: meta(), tunnel: tunnel}
	for _, activity := range []int64{0, 42} {
		p.meta.LastActivity = activity
		done := make(chan error, 1)
		go func() { done <- b.advertise(p) }()
		raw, err := readLine(r)
		if err != nil {
			t.Fatal(err)
		}
		var got struct{ State map[string]json.RawMessage }
		if err = json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		_, present := got.State["lastActivity"]
		if present != (activity != 0) {
			t.Fatal("unknown activity was emitted as an epoch timestamp")
		}
	}
}
func TestSSHShutdownAllowsCleanEOF(t *testing.T) {
	// /bin/cat stands in for SSH: a clean stdin EOF yields exit 0, SIGKILL does not.
	cmd := exec.Command("/bin/cat")
	cmd.Env = []string{"LC_ALL=C"}
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		input.Close()
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		input.Close()
		output.Close()
		t.Fatal(err)
	}
	stopSSH(cmd, input, output)
	if cmd.ProcessState == nil || !cmd.ProcessState.Success() {
		t.Fatal("graceful SSH shutdown killed an EOF-responsive child")
	}
}

// Keep the cancellation path covered independently of real timer duration.
func TestBackpressureWaitWakesOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tr := &transport{ctx: ctx, queue: make(chan []byte, 1), failed: make(chan error, 1)}
	tr.queue <- []byte("occupied")
	done := make(chan error, 1)
	go func() { done <- tr.send(frame{T: "ping"}) }()
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("queue wait ignored cancellation")
	}
}
