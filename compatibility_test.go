package main

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDaemonCompatibilityReleaseAndProtocolBoundaries(t *testing.T) {
	cases := []struct {
		name, build    string
		protocol, mesh int
		accepted       bool
	}{
		{"older-supported", "19.5.1", 1, 3, true},
		{"current-supported", "19.6.0", 1, 3, true},
		{"older-supported-stamp", "19.5.1+1760000000000", 1, 3, true},
		{"current-supported-stamp", "19.6.0+1760000000000", 1, 3, true},
		{"previous-patch", "19.5.0", 1, 3, false},
		{"unverified-intermediate-patch", "19.5.2", 1, 3, false},
		{"next-patch", "19.6.1", 1, 3, false},
		{"next-minor", "19.7.0", 1, 3, false},
		{"next-major", "20.0.0", 1, 3, false},
		{"older-prerelease", "19.5.1-rc.1", 1, 3, false},
		{"current-prerelease", "19.6.0-rc.1", 1, 3, false},
		{"prefixed-release", "v19.6.0", 1, 3, false},
		{"suffixed-release", "19.6.0junk", 1, 3, false},
		{"missing-release", "", 1, 3, false},
		{"older-wrong-daemon-protocol", "19.5.1", 2, 3, false},
		{"current-wrong-daemon-protocol", "19.6.0", 2, 3, false},
		{"older-wrong-mesh", "19.5.1", 1, 2, false},
		{"current-wrong-mesh", "19.6.0", 1, 4, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Each case owns a fake Unix daemon. No real OMP runtime is contacted.
			dir, err := os.MkdirTemp("/tmp", "omp-bridge-core-test-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			if err = os.WriteFile(filepath.Join(dir, "token"), []byte("isolated-test-token"), 0600); err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("unix", socketPath(dir))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					done <- err
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(2 * time.Second))
				if _, err = readLine(bufio.NewReader(conn)); err != nil {
					done <- err
					return
				}
				done <- json.NewEncoder(conn).Encode(map[string]any{"v": tc.protocol, "daemon": map[string]any{"pid": 1, "build": tc.build}, "caps": map[string]int{"agents": tc.mesh}})
			}()
			conn, err := connectDaemon(dir, os.Getpid())
			if conn != nil {
				conn.Close()
			}
			if (err == nil) != tc.accepted {
				t.Fatalf("daemon build %q, protocol %d, mesh %d: accepted=%v, want %v", tc.build, tc.protocol, tc.mesh, err == nil, tc.accepted)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPrivateHandshakeIdentityRemainsSeparateFromDaemonReleases(t *testing.T) {
	for _, tc := range []struct {
		build    string
		accepted bool
	}{
		{"19.6.0", true},
		{"19.5.1", false},
		{"19.6.0+1760000000000", false},
	} {
		raw, err := json.Marshal(frame{T: "hello", Version: 2, Build: tc.build, Name: "here", Peer: "there"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = decodeFrame(raw)
		if (err == nil) != tc.accepted {
			t.Fatalf("private v2 build identity %q: accepted=%v, want %v", tc.build, err == nil, tc.accepted)
		}
	}
}
