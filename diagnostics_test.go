package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func diagnosticFixture(t *testing.T) (*monitor, *time.Time) {
	t.Helper()
	dir := t.TempDir()
	lock, err := lockDaemon(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Close() })
	m := newMonitor(dir, "laptop", "desktop", false)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m.now = func() time.Time { return now }
	m.local(daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true})
	m.connected(daemonInfo{Build: "20.0.0+123", Protocol: 1, Mesh: 3})
	return m, &now
}

func TestDiagnosticsConnectedAndCrash(t *testing.T) {
	m, now := diagnosticFixture(t)
	*now = now.Add(time.Second)
	m.update(2, 3)
	r := collectDiagnostics(m.dir, false, *now, nil)
	if !diagnosticHealthy(r) || !r.Fresh || r.Counts != (diagnosticCounts{2, 3}) {
		t.Fatalf("connected report: %+v", r)
	}
	if r.LocalDaemon.Build != "19.6.0" || !r.LocalDaemon.Tested || r.RemoteDaemon.Tested {
		t.Fatalf("daemon details: %+v / %+v", r.LocalDaemon, r.RemoteDaemon)
	}
	// A PID from a crash cannot leave a connected status even under a held lock.
	m.snapshot.PID = 0
	m.save(true)
	r = collectDiagnostics(m.dir, false, *now, nil)
	if r.Live || r.State != "disconnected" || r.Failure != "stopped" {
		t.Fatalf("dead PID report: %+v", r)
	}
}

func TestDiagnosticsUnlockedStaleAndFuture(t *testing.T) {
	m, now := diagnosticFixture(t)
	for _, offset := range []time.Duration{diagnosticFreshness + time.Second, -time.Second} {
		r := collectDiagnostics(m.dir, false, now.Add(offset), nil)
		if r.Live || r.Fresh || !r.Running || r.State != "stale" || r.Failure != "ok" {
			t.Fatalf("freshness %+v", r)
		}
	}
	if !diagnosticLockHeld(m.dir) {
		t.Fatal("fixture lock not detected")
	}
	if err := os.Remove(filepath.Join(m.dir, "omp-bridge.lock")); err != nil {
		t.Fatal(err)
	}
	r := collectDiagnostics(m.dir, false, *now, nil)
	if r.Live || r.State != "disconnected" {
		t.Fatalf("missing lock: %+v", r)
	}
	lock, err := os.OpenFile(filepath.Join(m.dir, "omp-bridge.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if diagnosticLockHeld(m.dir) {
		t.Fatal("unlocked file reported a live bridge")
	}
}

func TestDiagnosticsRunningAndStaleAdvice(t *testing.T) {
	t.Setenv("OMP_DAEMON_TCP", "")
	m, now := diagnosticFixture(t)
	m.snapshot.State = "connecting"
	m.save(true)
	for _, offset := range []time.Duration{0, diagnosticFreshness + time.Second} {
		r := collectDiagnostics(m.dir, false, now.Add(offset), nil)
		expectedState := "connecting"
		if offset != 0 {
			expectedState = "stale"
		}
		if diagnosticHealthy(r) || !r.Running || r.State != expectedState || r.Failure != "ok" {
			t.Fatalf("incorrect running state: %+v", r)
		}
		var output bytes.Buffer
		if err := writeDiagnosticReport(&output, r, false); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(output.String(), "bridge is running") || strings.Contains(output.String(), "rerun") {
			t.Fatalf("unsafe running advice: %s", output.String())
		}
	}
	probe := func(string) (daemonInfo, error) {
		return daemonInfo{}, bridgeFailure("unavailable", "private failure")
	}
	r := collectDiagnostics(m.dir, true, *now, probe)
	var output bytes.Buffer
	if err := writeDiagnosticReport(&output, r, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "bridge is running") || strings.Contains(output.String(), "rerun") {
		t.Fatalf("doctor advises starting a duplicate bridge: %s", output.String())
	}
}

func TestDiagnosticsUnavailableSnapshotFormatting(t *testing.T) {
	r := collectDiagnostics(t.TempDir(), false, time.Now(), nil)
	var human bytes.Buffer
	if err := writeDiagnosticReport(&human, r, false); err != nil {
		t.Fatal(err)
	}
	for _, unwanted := range []string{"0001", "<->", "daemon 0, mesh 0", "local 0, remote 0"} {
		if strings.Contains(human.String(), unwanted) {
			t.Fatalf("unknown data rendered as fact: %s", human.String())
		}
	}
	for _, expected := range []string{"Hosts: unavailable", "Local daemon: unavailable", "Remote daemon: unavailable", "Updated: unavailable", "Sessions: unavailable"} {
		if !strings.Contains(human.String(), expected) {
			t.Fatalf("missing unavailable information: %s", human.String())
		}
	}
	var encoded bytes.Buffer
	if err := writeDiagnosticReport(&encoded, r, true); err != nil {
		t.Fatal(err)
	}
	var data map[string]any
	if err := json.Unmarshal(encoded.Bytes(), &data); err != nil {
		t.Fatal(err)
	}
	if data["updated_at"] != nil || data["state"] != "disconnected" || data["running"] != false {
		t.Fatalf("incorrect absent snapshot JSON: %s", encoded.String())
	}
}

func TestDoctorRemoteIncompatibilityAndConfigurationAdvice(t *testing.T) {
	t.Setenv("OMP_DAEMON_TCP", "")
	m, now := diagnosticFixture(t)
	probe := func(string) (daemonInfo, error) { return m.snapshot.LocalDaemon, nil }
	m.finish(incompatible("private remote failure"))
	r := collectDiagnostics(m.dir, true, *now, probe)
	var output bytes.Buffer
	if err := writeDiagnosticReport(&output, r, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "doctor on the other host") || strings.Contains(output.String(), "This local OMP") {
		t.Fatalf("remote incompatibility blamed local daemon: %s", output.String())
	}
	m.finish(bridgeFailure("configuration", "private shell banner"))
	r = collectDiagnostics(m.dir, true, *now, probe)
	output.Reset()
	if err := writeDiagnosticReport(&output, r, false); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"-name/-peer", "forced command", "stdout"} {
		if !strings.Contains(output.String(), expected) {
			t.Fatalf("missing configuration advice: %s", output.String())
		}
	}
	if strings.Contains(output.String(), "private") {
		t.Fatal("raw configuration error leaked")
	}
}

func TestDiagnosticsRateLimitAndFailureHistory(t *testing.T) {
	m, now := diagnosticFixture(t)
	for i := 1; i < 10; i++ {
		m.update(i, 1)
	}
	stored, err := readDiagnosticSnapshot(m.dir)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Counts != (diagnosticCounts{}) {
		t.Fatal("roster burst was not coalesced")
	}
	*now = now.Add(time.Second)
	m.update(9, 1)
	stored, err = readDiagnosticSnapshot(m.dir)
	if err != nil || stored.Counts != (diagnosticCounts{9, 1}) {
		t.Fatalf("roster flush: %+v %v", stored, err)
	}
	*now = now.Add(5 * time.Second)
	m.update(9, 1)
	stored, _ = readDiagnosticSnapshot(m.dir)
	if stored.UpdatedAt.Equal(*now) {
		t.Fatal("steady heartbeat wrote before ten seconds")
	}
	*now = now.Add(5 * time.Second)
	m.update(9, 1)
	stored, _ = readDiagnosticSnapshot(m.dir)
	if !stored.UpdatedAt.Equal(*now) {
		t.Fatal("steady heartbeat was not persisted")
	}
	m.finish(incompatible("secret arbitrary upstream error"))
	r := collectDiagnostics(m.dir, false, *now, nil)
	if r.State != "disconnected" || r.Failure != "incompatible" || r.RecentFailure == nil || r.RecentFailure.Code != "incompatible" {
		t.Fatalf("failure report: %+v", r)
	}
	restarted := newMonitor(m.dir, "laptop", "desktop", false)
	if restarted.snapshot.RecentFailure == nil || restarted.snapshot.RecentFailure.Code != "incompatible" {
		t.Fatal("restart lost recent failure")
	}
	for _, name := range []string{diagnosticSnapshot, diagnosticEvents} {
		data, err := os.ReadFile(filepath.Join(m.dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte("secret")) {
			t.Fatal("raw failure persisted")
		}
	}
}

func TestDoctorProbesWhenLinkDown(t *testing.T) {
	t.Setenv("OMP_DAEMON_TCP", "")
	dir := t.TempDir()
	called := 0
	probe := func(got string) (daemonInfo, error) {
		called++
		if got != dir {
			t.Fatal("incorrect daemon directory")
		}
		return daemonInfo{Build: "20.0.0", Protocol: 2, Mesh: 3}, incompatible("secret daemon response")
	}
	r := collectDiagnostics(dir, true, time.Now(), probe)
	if called != 1 || r.Failure != "incompatible" || r.LocalDaemon.Protocol != 2 || len(r.Checks) != 2 || r.Checks[1].OK {
		t.Fatalf("doctor report: %+v; probes=%d", r, called)
	}
	if diagnosticHealthy(r) {
		t.Fatal("disconnected doctor succeeded")
	}
	var output bytes.Buffer
	if err := writeDiagnosticReport(&output, r, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "use a compatible OMP build or a newer bridge release") || strings.Contains(output.String(), "upgrade both bridge endpoints") || strings.Contains(output.String(), "secret") {
		t.Fatal(output.String())
	}
}

func TestDoctorFailureReasons(t *testing.T) {
	t.Setenv("OMP_DAEMON_TCP", "")
	m, now := diagnosticFixture(t)
	for _, tc := range []struct {
		code   string
		advice string
	}{
		{"auth", "do not copy tokens"},
		{"configuration", "TCP daemons are unsupported"},
		{"unavailable", "Start a terminal OMP session"},
		{"transport", "bridge is running"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			probe := func(string) (daemonInfo, error) {
				return daemonInfo{}, bridgeFailure(tc.code, "private daemon detail")
			}
			r := collectDiagnostics(m.dir, true, *now, probe)
			if diagnosticHealthy(r) || r.Failure != tc.code || r.Checks[1].OK {
				t.Fatalf("incorrect failure category: %+v", r)
			}
			var output bytes.Buffer
			if err := writeDiagnosticReport(&output, r, false); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), tc.advice) || strings.Contains(output.String(), "private daemon detail") {
				t.Fatalf("unsafe or unactionable doctor report: %s", output.String())
			}
		})
	}
}

func TestDoctorConnectedChecksAndTCP(t *testing.T) {
	t.Setenv("OMP_DAEMON_TCP", "")
	m, now := diagnosticFixture(t)
	probe := func(string) (daemonInfo, error) { return m.snapshot.LocalDaemon, nil }
	r := collectDiagnostics(m.dir, true, *now, probe)
	if !diagnosticHealthy(r) || len(r.Checks) != 2 || !r.Checks[1].OK {
		t.Fatalf("healthy doctor: %+v", r)
	}
	t.Setenv("OMP_DAEMON_TCP", "1")
	r = collectDiagnostics(m.dir, true, *now, func(string) (daemonInfo, error) { t.Fatal("TCP configuration probed"); return daemonInfo{}, nil })
	if diagnosticHealthy(r) || r.Failure != "configuration" {
		t.Fatalf("TCP report: %+v", r)
	}
}

func TestDiagnosticsPrivateAndBoundedStorage(t *testing.T) {
	m, _ := diagnosticFixture(t)
	for _, name := range []string{diagnosticSnapshot, diagnosticEvents} {
		st, err := os.Stat(filepath.Join(m.dir, name))
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatalf("private file %s: %v", name, err)
		}
	}
	for range 1000 {
		m.event("disconnected", "transport")
	}
	for _, name := range []string{diagnosticEvents, diagnosticEvents + ".1"} {
		st, err := os.Stat(filepath.Join(m.dir, name))
		if err != nil || st.Size() > diagnosticLimit {
			t.Fatalf("bounded log %s: %v", name, err)
		}
		data, err := os.ReadFile(filepath.Join(m.dir, name))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
			var event map[string]any
			if json.Unmarshal(line, &event) != nil || event["code"] != "transport" {
				t.Fatal("rotated log contains partial event")
			}
		}
	}
	bad := filepath.Join(m.dir, diagnosticSnapshot)
	if err := os.Chmod(bad, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readDiagnosticSnapshot(m.dir); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("public file accepted: %v", err)
	}
	if err := os.Remove(bad); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(m.dir, diagnosticEvents), bad); err != nil {
		t.Fatal(err)
	}
	if _, err := readDiagnosticSnapshot(m.dir); err == nil {
		t.Fatal("snapshot symlink accepted")
	}
	if err := os.Remove(bad); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, bytes.Repeat([]byte("x"), diagnosticLimit+1), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readDiagnosticSnapshot(m.dir); err == nil {
		t.Fatal("oversized snapshot accepted")
	}
}

func TestDiagnosticsStorageFailureAndNilMonitor(t *testing.T) {
	m := newMonitor(filepath.Join(t.TempDir(), "missing"), "laptop", "desktop", true)
	m.notifier = func() { t.Fatal("notified without deduplication storage") }
	m.local(daemonInfo{})
	m.connected(daemonInfo{})
	m.update(1, 1)
	m.finish(incompatible("private error"))
	var absent *monitor
	absent.local(daemonInfo{})
	absent.connected(daemonInfo{})
	absent.update(1, 1)
	absent.finish(context.Canceled)
}

func TestDiagnosticsSanitizesEditedSnapshot(t *testing.T) {
	m, now := diagnosticFixture(t)
	m.snapshot.Hosts.Local = "private/path\nsecret"
	m.snapshot.LocalDaemon = daemonInfo{Build: "secret", Protocol: -1, Mesh: 999999, Tested: true}
	m.snapshot.RemoteDaemon.Build = strings.Repeat("1", 129)
	m.snapshot.BridgeVersion = "secret"
	m.snapshot.BridgeProtocol = -1
	m.snapshot.Counts = diagnosticCounts{-1, maxPeers + 1}
	m.snapshot.Failure = "secret"
	m.snapshot.State = "secret"
	m.snapshot.RecentFailure = &diagnosticFailure{Code: "secret", At: *now}
	m.save(true)
	r := collectDiagnostics(m.dir, false, *now, nil)
	var output bytes.Buffer
	if err := writeDiagnosticReport(&output, r, true); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "secret") || r.LocalDaemon.Tested || r.LocalDaemon.Protocol != 0 || r.Counts != (diagnosticCounts{}) {
		t.Fatalf("unsafe output: %s", output.String())
	}
}

func TestDiagnosticsCLIJSONAndUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"other"}, {"status", "--bad"}, {"doctor", "--json", "extra"}} {
		if diagnosticsCLI(args) == nil {
			t.Fatalf("accepted invalid arguments: %v", args)
		}
	}
	dir := t.TempDir()
	t.Setenv("OMP_DAEMON_DIR", dir)
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	os.Stdout = writer
	err = diagnosticsCLI([]string{"status", "--json"})
	os.Stdout = stdout
	writer.Close()
	if err == nil {
		t.Fatal("disconnected command succeeded")
	}
	var r diagnosticReport
	if err := json.NewDecoder(reader).Decode(&r); err != nil {
		t.Fatal(err)
	}
	if r.Live || r.State != "disconnected" {
		t.Fatalf("unexpected CLI report: %+v", r)
	}
	after, err := os.ReadDir(dir)
	if err != nil || len(before) != len(after) {
		t.Fatal("status wrote to daemon directory")
	}
}

func TestDiagnosticReportsWriteErrors(t *testing.T) {
	m, now := diagnosticFixture(t)
	r := collectDiagnostics(m.dir, false, *now, nil)
	for _, asJSON := range []bool{false, true} {
		if err := writeDiagnosticReport(failingDiagnosticWriter{}, r, asJSON); err == nil {
			t.Fatal("ignored output failure")
		}
	}
	if diagnosticPIDLive(0) || diagnosticPIDLive(-1) {
		t.Fatal("invalid PID live")
	}
	f, err := privateDiagnosticFile(t.TempDir(), syscall.O_RDONLY)
	if err == nil {
		f.Close()
		t.Fatal("accepted directory")
	}
	if err := atomicDiagnosticWrite(filepath.Join(t.TempDir(), "missing"), diagnosticSnapshot, nil); err == nil {
		t.Fatal("missing directory accepted")
	}
}

type failingDiagnosticWriter struct{}

func (failingDiagnosticWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
