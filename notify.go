package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

const notificationMarker = "omp-bridge-notified"

func (m *monitor) notifyOnce() {
	f, err := privateDiagnosticFile(filepath.Join(m.dir, notificationMarker), syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL)
	if err != nil {
		return
	}
	_, err = f.WriteString("incompatible\n")
	closeErr := f.Close()
	if err == nil && closeErr == nil && m.notifier != nil {
		m.notifier()
	}
}

func (m *monitor) resetNotification() {
	path := filepath.Join(m.dir, notificationMarker)
	f, err := privateDiagnosticFile(path, syscall.O_RDONLY|syscall.O_NONBLOCK)
	if err == nil {
		f.Close()
		_ = os.Remove(path)
	}
}

func desktopNotification() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := notificationCommand(ctx, runtime.GOOS, os.Geteuid(), os.Getenv("DBUS_SESSION_BUS_ADDRESS"))
	if cmd != nil {
		_ = cmd.Run()
	}
}

func notificationCommand(ctx context.Context, platform string, uid int, bus string) *exec.Cmd {
	switch platform {
	case "linux":
		cmd := exec.CommandContext(ctx, "/usr/bin/notify-send", "--app-name=omp-bridge", "OMP bridge incompatible", "The bridge stopped because a protocol is incompatible. Run omp-bridge doctor on both hosts.")
		if bus == "" {
			bus = fmt.Sprintf("unix:path=/run/user/%d/bus", uid)
		}
		cmd.Env = []string{"DBUS_SESSION_BUS_ADDRESS=" + bus}
		return cmd
	case "darwin":
		cmd := exec.CommandContext(ctx, "/usr/bin/osascript", "-e", `display notification "The bridge stopped because a protocol is incompatible. Run omp-bridge doctor on both hosts." with title "OMP bridge incompatible"`)
		cmd.Env = []string{}
		return cmd
	default:
		return nil
	}
}
