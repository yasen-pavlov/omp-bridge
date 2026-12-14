package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

type diagnosticCheck struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
	Code string `json:"code"`
}

type diagnosticReport struct {
	diagnosticSnapshotData
	Live    bool              `json:"live"`
	Running bool              `json:"running"`
	Fresh   bool              `json:"fresh"`
	Checks  []diagnosticCheck `json:"checks"`
}

func diagnosticsCLI(args []string) error {
	if len(args) == 0 || (args[0] != "status" && args[0] != "doctor") {
		return errors.New("use status [--json] or doctor [--json]")
	}
	jsonOutput := len(args) == 2 && args[1] == "--json"
	if len(args) > 1 && !jsonOutput {
		return errors.New("use status [--json] or doctor [--json]")
	}
	dir, err := daemonDirectory()
	var report diagnosticReport
	if err != nil {
		report = diagnosticReport{diagnosticSnapshotData: diagnosticSnapshotData{
			Schema: 1, BridgeVersion: bridgeVersion, BridgeProtocol: wireVersion,
			State: "disconnected", Failure: "configuration",
		}, Checks: []diagnosticCheck{}}
	} else {
		report = collectDiagnostics(dir, args[0] == "doctor", time.Now(), probeDaemon)
	}
	if err := writeDiagnosticReport(os.Stdout, report, jsonOutput); err != nil {
		return errors.New("cannot write diagnostic report")
	}
	if !diagnosticHealthy(report) {
		reason := report.Failure
		if reason == "ok" {
			reason = report.State
		}
		return errors.New("bridge diagnostics: " + reason)
	}
	return nil
}

func collectDiagnostics(dir string, doctor bool, now time.Time, probe func(string) (daemonInfo, error)) diagnosticReport {
	snapshot, err := readDiagnosticSnapshot(dir)
	if err != nil {
		snapshot = diagnosticSnapshotData{
			Schema: 1, BridgeVersion: bridgeVersion, BridgeProtocol: wireVersion,
			State: "disconnected", Failure: "stopped",
		}
	}
	report := diagnosticReport{diagnosticSnapshotData: snapshot, Checks: []diagnosticCheck{}}
	if snapshot.UpdatedAt != nil {
		age := now.Sub(*snapshot.UpdatedAt)
		report.Fresh = err == nil && age >= 0 && age <= diagnosticFreshness
	}
	report.Running = diagnosticLockHeld(dir) && diagnosticPIDLive(snapshot.PID)
	report.Live = report.Fresh && report.Running
	report.resolveState()
	if doctor {
		report.checkDaemon(dir, probe)
	}
	return report
}

func (r *diagnosticReport) resolveState() {
	if !r.Running {
		r.State = "disconnected"
		if r.Failure == "ok" {
			r.Failure = "stopped"
		}
		return
	}
	if !r.Fresh && r.State != "disconnected" {
		r.State = "stale"
	}
}

func (r *diagnosticReport) checkDaemon(dir string, probe func(string) (daemonInfo, error)) {
	r.Checks = append(r.Checks, diagnosticCheck{"bridge", r.Live && r.State == "connected", r.Failure})
	var info daemonInfo
	var err error
	if os.Getenv("OMP_DAEMON_TCP") != "" {
		err = errors.New("unsupported configuration")
		r.Checks = append(r.Checks, diagnosticCheck{"daemon", false, "configuration"})
	} else {
		info, err = probe(dir)
		code := safeDiagnosticCode(diagnosticCode(err))
		r.Checks = append(r.Checks, diagnosticCheck{"daemon", err == nil, code})
	}
	r.LocalDaemon = safeDaemonInfo(info)
	if err != nil {
		r.Failure = r.Checks[len(r.Checks)-1].Code
	}
}

func diagnosticLockHeld(dir string) bool {
	f, err := privateDiagnosticFile(filepath.Join(dir, "omp-bridge.lock"), syscall.O_RDONLY|syscall.O_NONBLOCK)
	if err != nil {
		return false
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
	if err == nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		return false
	}
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

func diagnosticPIDLive(pid int) bool {
	return pid > 1 && syscall.Kill(pid, 0) == nil
}

func diagnosticHealthy(r diagnosticReport) bool {
	if !r.Live || r.State != "connected" {
		return false
	}
	for _, check := range r.Checks {
		if !check.OK {
			return false
		}
	}
	return true
}

func writeDiagnosticReport(w io.Writer, r diagnosticReport, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(w).Encode(r)
	}
	_, err := fmt.Fprintf(w, "Bridge %s (protocol %d): %s\nHosts: %s\nLocal daemon: %s\nRemote daemon: %s\nSessions: %s\nUpdated: %s (fresh %t, live %t, running %t)\nReason: %s\n",
		r.BridgeVersion, r.BridgeProtocol, r.State, diagnosticHostSummary(r.Hosts),
		diagnosticDaemonSummary(r.LocalDaemon), diagnosticDaemonSummary(r.RemoteDaemon),
		diagnosticCountSummary(r), diagnosticTime(r.UpdatedAt), r.Fresh, r.Live, r.Running, r.Failure)
	if err != nil {
		return err
	}
	if r.RecentFailure != nil {
		if _, err = fmt.Fprintf(w, "Recent failure: %s at %s\n", r.RecentFailure.Code, diagnosticTime(&r.RecentFailure.At)); err != nil {
			return err
		}
	}
	for _, check := range r.Checks {
		if _, err = fmt.Fprintf(w, "Check %s: %s\n", check.Name, check.Code); err != nil {
			return err
		}
	}
	if !diagnosticHealthy(r) {
		_, err = fmt.Fprintln(w, diagnosticAdvice(r))
	}
	return err
}

func diagnosticHostSummary(hosts diagnosticHosts) string {
	if hosts.Local == "" && hosts.Remote == "" {
		return "unavailable"
	}
	return diagnosticLabel(hosts.Local) + " <-> " + diagnosticLabel(hosts.Remote)
}

func diagnosticLabel(label string) string {
	if label == "" {
		return "unknown"
	}
	return label
}

func diagnosticDaemonSummary(info daemonInfo) string {
	if info == (daemonInfo{}) {
		return "unavailable"
	}
	return fmt.Sprintf("%s (daemon %d, mesh %d, tested %t)", diagnosticLabel(info.Build), info.Protocol, info.Mesh, info.Tested)
}

func diagnosticCountSummary(r diagnosticReport) string {
	if r.UpdatedAt == nil {
		return "unavailable"
	}
	return fmt.Sprintf("local %d, remote %d", r.Counts.Local, r.Counts.Remote)
}

func diagnosticTime(at *time.Time) string {
	if at == nil || at.IsZero() {
		return "unavailable"
	}
	return at.UTC().Format(time.RFC3339)
}

func diagnosticDaemonCheck(checks []diagnosticCheck) diagnosticCheck {
	for _, check := range checks {
		if check.Name == "daemon" {
			return check
		}
	}
	return diagnosticCheck{}
}

const runningBridgeAdvice = "The bridge is running; wait for it to connect or refresh after wake, or stop it before starting another bridge."

func diagnosticAdvice(r diagnosticReport) string {
	if r.Failure == "ok" && r.Running && (r.State == "connecting" || r.State == "stale") {
		return runningBridgeAdvice
	}
	switch r.Failure {
	case "incompatible":
		check := diagnosticDaemonCheck(r.Checks)
		if check.Code == "incompatible" {
			return "This local OMP build/protocol is not supported by bridge " + bridgeVersion + "; use a compatible OMP build or a newer bridge release. See the compatibility matrix."
		}
		if !check.OK {
			return "Run omp-bridge doctor on both hosts to identify the incompatible OMP or bridge protocol; see the compatibility matrix."
		}
		return "The partner bridge or remote OMP is incompatible; run omp-bridge doctor on the other host and install compatible bridge protocol versions on both hosts. Upgrade both endpoints together when changing bridge protocols; see the compatibility matrix."
	case "auth":
		return "Check access to the existing local OMP daemon and its local authentication token; do not copy tokens between hosts."
	case "configuration":
		return "Check that -name/-peer labels match both endpoints and any SSH forced command; remove shell banners or other stdout output before the bridge handshake. Use a local Unix daemon and check OMP_DAEMON_DIR; TCP daemons are unsupported."
	case "unavailable":
		if r.Running {
			return "Start a terminal OMP session on this host. " + runningBridgeAdvice
		}
		return "Start a terminal OMP session on this host, then rerun the bridge."
	default:
		if r.Running {
			return runningBridgeAdvice
		}
		return "Check that terminal OMP sessions and the SSH link are available on both hosts, then rerun the bridge."
	}
}
