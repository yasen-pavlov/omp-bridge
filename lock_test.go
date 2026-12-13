package main

import (
	"syscall"
	"testing"
)

func TestDaemonLockRejectsDuplicateAndReleases(t *testing.T) {
	dir := t.TempDir()
	first, err := lockDaemon(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if second, err := lockDaemon(dir); err == nil {
		second.Close()
		t.Fatal("duplicate endpoint acquired the same daemon")
	}
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, first.Fd(), syscall.F_GETFD, 0)
	if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
		t.Fatal("daemon lock can leak into an SSH or worker child")
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := lockDaemon(dir)
	if err != nil {
		t.Fatal("closed endpoint did not release its daemon lock:", err)
	}
	next.Close()
}
