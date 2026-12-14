package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A narrow native-daemon fake; never starts OMP, reads a real token, or
// contacts an existing listener. Its entire lifetime lives under /tmp.
func TestProxyPublicationAndWithdrawalOwnRealPID(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "omp-bridge-core-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err = os.WriteFile(filepath.Join(dir, "token"), []byte("isolated-test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", socketPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	type publication struct {
		pid   int
		state nativePeer
		err   error
	}
	published := make(chan publication, 1)
	departed := make(chan struct{})
	go func() {
		defer close(departed)
		conn, err := listener.Accept()
		if err != nil {
			published <- publication{err: err}
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		r := bufio.NewReader(conn)
		raw, err := readLine(r)
		if err != nil {
			published <- publication{err: err}
			return
		}
		var hello struct {
			Token  string
			Client struct {
				PID int `json:"pid"`
			}
		}
		if err = json.Unmarshal(raw, &hello); err != nil {
			published <- publication{err: err}
			return
		}
		if hello.Token != "isolated-test-token" {
			published <- publication{err: fmt.Errorf("wrong isolated token")}
			return
		}
		if _, err = io.WriteString(conn, `{"v":1,"daemon":{"pid":1,"build":"19.6.0","startedAt":1},"caps":{"agents":3}}`+"\n"); err != nil {
			published <- publication{err: err}
			return
		}
		if _, err = readLine(r); err != nil {
			published <- publication{err: err}
			return
		}
		// Coalesce attach and roster exactly as the production daemon is allowed.
		if _, err = io.WriteString(conn, "{\"id\":\"attach\",\"ok\":true,\"result\":{}}\n{\"t\":\"roster\",\"peers\":[]}\n"); err != nil {
			published <- publication{err: err}
			return
		}
		raw, err = readLine(r)
		if err != nil {
			published <- publication{err: err}
			return
		}
		var state struct{ State nativePeer }
		if err = json.Unmarshal(raw, &state); err != nil {
			published <- publication{err: err}
			return
		}
		published <- publication{pid: hello.Client.PID, state: state.State}
		// A withdrawal must close its native tunnel, not merely change the title.
		io.Copy(io.Discard, r)
	}()
	b := testBridge(t)
	b.dir = dir
	b.room = "isolated-room"
	m := meta()
	m.Title = "remote work"
	if err = b.addProxy(frame{T: "state", Key: key("a"), Meta: &m}); err != nil {
		t.Fatal(err)
	}
	p := b.proxies[key("a")]
	t.Cleanup(func() { p.tunnel.Close(); p.worker.stop() })
	var got publication
	select {
	case got = <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("no proxy publication")
	}
	if got.err != nil {
		t.Fatal(got.err)
	}
	if got.pid != p.worker.cmd.Process.Pid || got.pid == os.Getpid() {
		t.Fatal("native member is not backed by its dedicated real child")
	}
	if got.state.Title != "[there] remote work" || got.state.Project != "omp-bridge://there" || got.state.SessionFile != nil || got.state.SessionID != "" {
		t.Fatalf("unsafe proxy metadata: %+v", got.state)
	}
	if len(got.state.Agents) != 1 || got.state.Agents[0].SessionFile != nil {
		t.Fatal("proxy child exposes a transcript path")
	}
	if err = b.removeProxy(p.key); err != nil {
		t.Fatal(err)
	}
	select {
	case <-departed:
	case <-time.After(time.Second):
		t.Fatal("withdrawal left native tunnel open")
	}
	select {
	case <-p.worker.exited:
	default:
		t.Fatal("withdrawal stranded child worker")
	}
	if len(b.proxies) != 0 || len(b.allWorkers) != 0 || !b.usedPIDs[got.pid] || b.proxyPIDs[got.pid] {
		t.Fatal("withdrawal lost tombstone or retained live proxy")
	}
	if err = b.addProxy(frame{T: "state", Key: p.key, Meta: &m}); err == nil {
		t.Fatal("retired incarnation was resurrected")
	}
}
