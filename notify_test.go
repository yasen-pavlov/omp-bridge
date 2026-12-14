package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNotifyOnlyOptInIncompatibility(t *testing.T) {
	m, _ := diagnosticFixture(t)
	calls := 0
	m.notifier = func() { calls++ }
	m.finish(incompatible("arbitrary private detail"))
	if calls != 0 {
		t.Fatal("notification without opt-in")
	}
	m.notify = true
	for _, err := range []error{nil, context.Canceled, errors.New("SSH failed"), bridgeFailure("unavailable", "daemon offline"), bridgeFailure("auth", "denied"), bridgeFailure("configuration", "label mismatch or shell banner")} {
		m.finish(err)
	}
	if calls != 0 {
		t.Fatal("ordinary failure triggered notification")
	}
	m.finish(incompatible("arbitrary private detail"))
	if calls != 1 {
		t.Fatalf("incompatibility notifications: %d", calls)
	}
	marker, err := os.ReadFile(filepath.Join(m.dir, notificationMarker))
	if err != nil || string(marker) != "incompatible\n" {
		t.Fatalf("unsafe marker: %q, %v", marker, err)
	}
}

func TestNotifyDeduplicatesAcrossRestartAndResets(t *testing.T) {
	m, _ := diagnosticFixture(t)
	calls := 0
	m.notify = true
	m.notifier = func() { calls++ }
	m.finish(incompatible("protocol break"))
	m.finish(incompatible("protocol break"))
	restarted := newMonitor(m.dir, "laptop", "desktop", true)
	restarted.notifier = m.notifier
	restarted.finish(incompatible("protocol break"))
	if calls != 1 {
		t.Fatalf("restart did not deduplicate: %d", calls)
	}
	restarted.connected(daemonInfo{Build: "19.6.0", Protocol: 1, Mesh: 3, Tested: true})
	restarted.finish(incompatible("new protocol break"))
	if calls != 2 {
		t.Fatalf("healthy link did not reset notification: %d", calls)
	}
}

func TestNotifyDoesNotFollowMarkerSymlink(t *testing.T) {
	m, _ := diagnosticFixture(t)
	target := filepath.Join(m.dir, "untouched")
	if err := os.WriteFile(target, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(m.dir, notificationMarker)
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	m.notify = true
	m.notifier = func() { t.Fatal("unsafe notification marker followed") }
	m.finish(incompatible("break"))
	m.resetNotification()
	data, err := os.ReadFile(target)
	if err != nil || string(data) != "private" {
		t.Fatal("marker symlink modified target")
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatal("unsafe marker removed")
	}
}

func TestNotificationCommandsAreStaticAndNative(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	linux := notificationCommand(ctx, "linux", 123, "")
	if linux.Path != "/usr/bin/notify-send" || strings.Join(linux.Env, " ") != "DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/123/bus" {
		t.Fatalf("Linux command: %s %v", linux.Path, linux.Env)
	}
	if !strings.Contains(strings.Join(linux.Args, " "), "Run omp-bridge doctor on both hosts.") {
		t.Fatal("notification is not actionable")
	}
	linux = notificationCommand(ctx, "linux", 123, "unix:path=/desktop/bus")
	if linux.Env[0] != "DBUS_SESSION_BUS_ADDRESS=unix:path=/desktop/bus" {
		t.Fatal("desktop bus not preserved")
	}
	mac := notificationCommand(ctx, "darwin", 123, "")
	if mac.Path != "/usr/bin/osascript" || len(mac.Env) != 0 || !strings.Contains(mac.Args[2], "display notification") {
		t.Fatalf("macOS command: %s %v", mac.Path, mac.Args)
	}
	if notificationCommand(ctx, "windows", 123, "") != nil {
		t.Fatal("unexpected unsupported notification backend")
	}
}
