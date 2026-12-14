package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"
)

const (
	diagnosticSnapshot  = "omp-bridge-status.json"
	diagnosticEvents    = "omp-bridge-events.jsonl"
	diagnosticLimit     = 32 * 1024
	diagnosticInterval  = 10 * time.Second
	diagnosticFreshness = 35 * time.Second
)

type diagnosticHosts struct {
	Local  string `json:"local"`
	Remote string `json:"remote"`
}

type diagnosticCounts struct {
	Local  int `json:"local"`
	Remote int `json:"remote"`
}

type diagnosticFailure struct {
	Code string    `json:"code"`
	At   time.Time `json:"at"`
}

type diagnosticSnapshotData struct {
	Schema         int                `json:"schema"`
	BridgeVersion  string             `json:"bridge_version"`
	BridgeProtocol int                `json:"bridge_protocol"`
	State          string             `json:"state"`
	PID            int                `json:"pid"`
	Hosts          diagnosticHosts    `json:"hosts"`
	LocalDaemon    daemonInfo         `json:"local_daemon"`
	RemoteDaemon   daemonInfo         `json:"remote_daemon"`
	Counts         diagnosticCounts   `json:"counts"`
	UpdatedAt      *time.Time         `json:"updated_at"`
	Failure        string             `json:"failure"`
	RecentFailure  *diagnosticFailure `json:"recent_failure,omitempty"`
}

type monitor struct {
	dir        string
	snapshot   diagnosticSnapshotData
	lastWrite  time.Time
	lastCounts diagnosticCounts
	notify     bool
	now        func() time.Time
	notifier   func()
}

func newMonitor(dir, name, peer string, notify bool) *monitor {
	m := &monitor{dir: dir, notify: notify, now: time.Now, notifier: desktopNotification}
	m.snapshot = diagnosticSnapshotData{
		Schema: 1, BridgeVersion: bridgeVersion, BridgeProtocol: wireVersion,
		State: "connecting", PID: os.Getpid(), Failure: "ok",
		Hosts: diagnosticHosts{safeHostLabel(name), safeHostLabel(peer)},
	}
	if previous, err := readDiagnosticSnapshot(dir); err == nil {
		m.snapshot.RecentFailure = previous.RecentFailure
	}
	m.save(true)
	m.event("starting", "ok")
	return m
}

func (m *monitor) local(info daemonInfo) {
	if m == nil {
		return
	}
	m.snapshot.LocalDaemon = safeDaemonInfo(info)
	m.save(true)
}

func (m *monitor) connected(remote daemonInfo) {
	if m == nil {
		return
	}
	m.snapshot.RemoteDaemon = safeDaemonInfo(remote)
	m.snapshot.State = "connected"
	m.snapshot.Failure = "ok"
	m.save(true)
	m.event("connected", "ok")
	m.resetNotification()
}

func (m *monitor) update(localCount, remoteCount int) {
	if m == nil {
		return
	}
	counts := diagnosticCounts{safeCount(localCount), safeCount(remoteCount)}
	changed := counts != m.lastCounts
	m.snapshot.Counts = counts
	// Coalesce bursts of roster changes; steady-state heartbeats write at 10s.
	m.save(changed && m.now().Sub(m.lastWrite) >= time.Second)
}

func (m *monitor) finish(err error) {
	if m == nil {
		return
	}
	code := safeDiagnosticCode(diagnosticCode(err))
	if code == "ok" {
		code = "stopped"
	}
	m.snapshot.State = "disconnected"
	m.snapshot.Failure = code
	if code != "ok" && code != "stopped" {
		m.snapshot.RecentFailure = &diagnosticFailure{Code: code, At: m.now().UTC()}
	}
	m.save(true)
	m.event("disconnected", code)
	if m.notify && code == "incompatible" {
		m.notifyOnce()
	}
}

func (m *monitor) save(force bool) {
	now := m.now().UTC()
	if !force && now.Sub(m.lastWrite) < diagnosticInterval {
		return
	}
	m.snapshot.UpdatedAt = &now
	// Failed writes are rate limited too: diagnostics must not harm a link.
	m.lastWrite = now
	m.lastCounts = m.snapshot.Counts
	data, err := json.Marshal(m.snapshot)
	if err == nil {
		_ = atomicDiagnosticWrite(m.dir, diagnosticSnapshot, data)
	}
}

func atomicDiagnosticWrite(dir, name string, data []byte) error {
	f, err := os.CreateTemp(dir, ".omp-bridge-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, name))
}

func privateDiagnosticFile(path string, flags int) (*os.File, error) {
	fd, err := syscall.Open(path, flags|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "bridge diagnostics")
	st, err := f.Stat()
	if err == nil {
		owner, ok := st.Sys().(*syscall.Stat_t)
		if !ok || owner.Uid != uint32(os.Geteuid()) || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			err = os.ErrPermission
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func readDiagnosticSnapshot(dir string) (diagnosticSnapshotData, error) {
	var snapshot diagnosticSnapshotData
	f, err := privateDiagnosticFile(filepath.Join(dir, diagnosticSnapshot), syscall.O_RDONLY|syscall.O_NONBLOCK)
	if err != nil {
		return snapshot, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, diagnosticLimit+1))
	if err != nil {
		return snapshot, err
	}
	if len(data) > diagnosticLimit {
		return snapshot, os.ErrInvalid
	}
	if err = json.Unmarshal(data, &snapshot); err != nil {
		return snapshot, err
	}
	if snapshot.Schema != 1 {
		return snapshot, os.ErrInvalid
	}
	snapshot.Hosts = diagnosticHosts{safeHostLabel(snapshot.Hosts.Local), safeHostLabel(snapshot.Hosts.Remote)}
	snapshot.LocalDaemon = safeDaemonInfo(snapshot.LocalDaemon)
	snapshot.RemoteDaemon = safeDaemonInfo(snapshot.RemoteDaemon)
	snapshot.Counts = diagnosticCounts{safeCount(snapshot.Counts.Local), safeCount(snapshot.Counts.Remote)}
	snapshot.Failure = safeDiagnosticCode(snapshot.Failure)
	if snapshot.RecentFailure != nil {
		snapshot.RecentFailure.Code = safeDiagnosticCode(snapshot.RecentFailure.Code)
	}
	if snapshot.State != "connected" && snapshot.State != "connecting" {
		snapshot.State = "disconnected"
	}
	// Never echo arbitrary text from a manually edited or old snapshot.
	if snapshot.BridgeVersion != bridgeVersion {
		snapshot.BridgeVersion = "unknown"
	}
	if snapshot.BridgeProtocol < 0 || snapshot.BridgeProtocol > 65535 {
		snapshot.BridgeProtocol = 0
	}
	return snapshot, nil
}

func (m *monitor) event(event, code string) {
	data, _ := json.Marshal(struct {
		At    time.Time `json:"at"`
		Event string    `json:"event"`
		Code  string    `json:"code"`
	}{m.now().UTC(), event, code})
	data = append(data, '\n')
	path := filepath.Join(m.dir, diagnosticEvents)
	f, err := privateDiagnosticFile(path, syscall.O_WRONLY|syscall.O_APPEND|syscall.O_CREAT|syscall.O_NONBLOCK)
	if err != nil {
		return
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return
	}
	if st.Size()+int64(len(data)) > diagnosticLimit {
		f.Close()
		if os.Rename(path, path+".1") != nil {
			return
		}
		f, err = privateDiagnosticFile(path, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL)
		if err != nil {
			return
		}
	}
	_, _ = f.Write(data)
	_ = f.Close()
}

var diagnosticBuild = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(\+[0-9]+)?$`)

func safeDaemonInfo(info daemonInfo) daemonInfo {
	if len(info.Build) > 128 || !diagnosticBuild.MatchString(info.Build) {
		info.Build = ""
		info.Tested = false
	}
	if info.Protocol < 0 || info.Protocol > 65535 {
		info.Protocol = 0
	}
	if info.Mesh < 0 || info.Mesh > 65535 {
		info.Mesh = 0
	}
	return info
}

func safeHostLabel(name string) string {
	if hostName.MatchString(name) {
		return name
	}
	return ""
}

func safeCount(n int) int {
	if n < 0 || n > maxPeers {
		return 0
	}
	return n
}

func safeDiagnosticCode(code string) string {
	switch code {
	case "ok", "incompatible", "unavailable", "auth", "transport", "configuration", "stopped":
		return code
	default:
		return "transport"
	}
}
