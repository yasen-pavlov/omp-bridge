package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestDecodedNativeMetadataStillNormalizesHarmlessValues(t *testing.T) {
	b := testBridge(t)
	file := "local-transcript"
	peer := nativePeer{PID: os.Getpid() + 100, Project: "private-project", SessionID: "private-root", SessionFile: &file,
		Status: "future-status", LastActivity: -5, Title: strings.Repeat("ж", 257) + "\n",
		Agents: []agent{{ID: "Child", Status: "future-child", SessionFile: &file}, {ID: "bad/name", Status: "idle"}}}
	raw, err := json.Marshal(map[string]any{"t": "peer", "peer": peer})
	if err != nil {
		t.Fatal(err)
	}
	f, err := decodeNativeFrame(raw)
	if err != nil {
		t.Fatal("sanitizable metadata refused by decoder:", err)
	}
	if err := b.native(nil, f); err != nil {
		t.Fatal(err)
	}
	published := wireFrame(t, b)
	m := published.Meta
	if m == nil || !m.valid() || m.Status != "unknown" || m.LastActivity != 0 || len(m.Title) != 512 || len(m.Agents) != 1 || m.Agents[0].Status != "unknown" {
		t.Fatalf("metadata was not normalized after decoding: %+v", m)
	}
	wire, _ := json.Marshal(published)
	if bytes.Contains(wire, []byte("private-")) || bytes.Contains(wire, []byte(file)) {
		t.Fatal("native identity leaked into wire metadata")
	}
	for _, pid := range []int{0, -1} {
		peer.PID = pid
		raw, _ := json.Marshal(map[string]any{"t": "peer", "peer": peer})
		f, err := decodeNativeFrame(raw)
		if err != nil {
			t.Fatal("ignorable native PID became a protocol break:", err)
		}
		if err := b.native(nil, f); err != nil {
			t.Fatal(err)
		}
	}
	if len(b.locals) != 1 || len(b.wire.queue) != 0 {
		t.Fatal("non-session PID became routable")
	}
}

func TestDecodedNativeUnknownAgentsReceiveFailureNotLinkTeardown(t *testing.T) {
	for _, route := range []struct {
		from, to string
		pid      int
	}{
		{strings.Repeat("x", 129), "Main", 41},
		{"Main", strings.Repeat("x", 129), 41},
		{"bad/name", "Main", 41},
		{"Main", "Main", 0},
	} {
		b := testBridge(t)
		tunnel, reader := nativePipe(t)
		p := &proxy{key: key("a"), meta: meta(), tunnel: tunnel}
		b.proxies[p.key] = p
		b.locals[41] = &localSession{key: key("b"), meta: meta()}
		raw, _ := json.Marshal(map[string]any{"t": "deliver", "id": "native-id", "fromPid": route.pid, "from": route.from, "to": route.to, "body": "message"})
		f, err := decodeNativeFrame(raw)
		if err != nil {
			t.Fatal("unadvertised address killed decoding:", err)
		}
		done := make(chan error, 1)
		go func() { done <- b.native(p, f) }()
		reply := readNativeTest(t, reader)
		if err := <-done; err != nil {
			t.Fatal("address refusal tore down link:", err)
		}
		if reply.ID != "native-id" || reply.Receipt.Outcome != "failed" || reply.Receipt.To != route.to || len(b.pendingOut) != 0 || len(b.wire.queue) != 0 {
			t.Fatal("unadvertised native address was forwarded or not refused")
		}
		f.FromPID, f.From, f.To = 41, "Child", "Main"
		if err := b.native(p, f); err != nil {
			t.Fatal(err)
		}
		if sent := wireFrame(t, b); sent.T != "send" || sent.From != "Child" || sent.Body != "message" {
			t.Fatal("link did not remain usable after the failed delivery")
		}
	}
}

func TestNativeAdditiveEnvelopeAndReceiptFieldsDoNotDecodeAliases(t *testing.T) {
	for _, raw := range []string{
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","to":"Main","body":"text","fromLabel":null,"Peer":"unrelated"}`,
		`{"t":"receipt","id":"native-id","receipt":{"to":"Main","outcome":"injected","latencyMs":5},"Body":{"unrelated":true}}`,
		`{"t":"roster","peers":[],"body":[],"future":true}`,
	} {
		f, err := decodeNativeFrame([]byte(raw))
		if err != nil {
			t.Fatal("additive native field refused:", err)
		}
		if f.Peer.PID != 0 || (f.T != "deliver" && f.Body != "") {
			t.Fatal("unrelated additive field populated a native routing member")
		}
	}
	for _, raw := range []string{
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","From":"Other","to":"Main","body":"text"}`,
		`{"t":"deliver","id":"native-id","fromPid":41,"from":"Main","to":"Main","body":"text","Progress":true}`,
		`{"t":"receipt","id":"native-id","receipt":{"to":"Main","outcome":"injected","Outcome":"failed"}}`,
	} {
		if _, err := decodeNativeFrame([]byte(raw)); diagnosticCode(err) != "incompatible" {
			t.Fatal("case-aliased native routing field accepted")
		}
	}
}

func TestNativeRosterCapacityIsNotProtocolIncompatibility(t *testing.T) {
	peers := make([]nativePeer, maxPeers*3+1)
	for i := range peers {
		peers[i] = nativePeer{PID: i + 1, Project: "local-project", Status: "idle", Agents: []agent{}}
	}
	raw, err := json.Marshal(map[string]any{"t": "roster", "peers": peers})
	if err != nil {
		t.Fatal(err)
	}
	f, err := decodeNativeFrame(raw)
	if err != nil {
		t.Fatal("valid roster capacity classified as a schema break:", err)
	}
	b := testBridge(t)
	if err := b.native(nil, f); diagnosticCode(err) != "transport" {
		t.Fatalf("roster capacity reported as %s", diagnosticCode(err))
	}
	if len(b.locals) != 0 || len(b.wire.queue) != 0 {
		t.Fatal("over-capacity roster was partially published")
	}
}

func TestSSHNotifyPreferencePreservesOldPartnerHandshakeAndQuoting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge 'quoted' ; $(printf injected)")
	// This finite fake accepts only the old CLI and emits its real v2 shape.
	// It neither launches OMP nor contacts SSH or any existing daemon.
	script := `#!/bin/sh
[ "$#" -eq 4 ] || exit 20
[ "$1" = "-name" ] && [ "$2" = "there" ] && [ "$3" = "-peer" ] && [ "$4" = "here" ] || exit 21
[ "${OMP_BRIDGE_NOTIFY-}" = "$EXPECTED_NOTIFY" ] || exit 22
printf '%s\n' '{"t":"hello","version":2,"build":"19.6.0","name":"there","peer":"here"}'
`
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	for _, notify := range []bool{false, true} {
		args, err := sshArguments("other", path, "here", "there", notify)
		if err != nil {
			t.Fatal(err)
		}
		want := ""
		if notify {
			want = "1"
		}
		cmd := exec.Command("/bin/sh", "-c", args[len(args)-1])
		cmd.Env = []string{"PATH=/usr/bin:/bin", "EXPECTED_NOTIFY=" + want}
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("old partner CLI or literal path broken: %v: %s", err, output)
		}
		b := testBridge(t)
		b.wire.reader(bytes.NewReader(output))
		_, err = b.negotiate("here", daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true})
		if diagnosticCode(err) != "incompatible" {
			t.Fatalf("old partner became ordinary offline with notify=%v: %v", notify, err)
		}
	}
}
