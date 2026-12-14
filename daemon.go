package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// socketPath mirrors tagged crates/natives/src/ipc/endpoint.rs, including its
// xxh64 relocation for long Unix paths (108 bytes Linux, 104 bytes macOS).
func socketPath(dir string) string {
	direct := filepath.Join(dir, "daemon.sock")
	limit := 104
	if runtime.GOOS == "linux" {
		limit = 108
	}
	if len(direct) < limit {
		return direct
	}
	return fmt.Sprintf("/tmp/omp-%d/%016x.sock", os.Geteuid(), xxhash64([]byte(dir+"\x00daemon")))
}
func xxhash64(b []byte) uint64 {
	const p1 uint64 = 11400714785074694791
	const p2 uint64 = 14029467366897019727
	const p3 uint64 = 1609587929392839161
	const p4 uint64 = 9650029242287828579
	const p5 uint64 = 2870177450012600261
	round := func(a, v uint64) uint64 { return bits.RotateLeft64(a+v*p2, 31) * p1 }
	n := len(b)
	var h uint64
	if n >= 32 {
		v1 := uint64(p1)
		v1 += p2
		v2 := uint64(p2)
		v3 := uint64(0)
		v4 := uint64(0)
		v4 -= p1
		for len(b) >= 32 {
			v1 = round(v1, binary.LittleEndian.Uint64(b))
			v2 = round(v2, binary.LittleEndian.Uint64(b[8:]))
			v3 = round(v3, binary.LittleEndian.Uint64(b[16:]))
			v4 = round(v4, binary.LittleEndian.Uint64(b[24:]))
			b = b[32:]
		}
		h = bits.RotateLeft64(v1, 1) + bits.RotateLeft64(v2, 7) + bits.RotateLeft64(v3, 12) + bits.RotateLeft64(v4, 18)
		for _, v := range []uint64{v1, v2, v3, v4} {
			h ^= round(0, v)
			h = h*p1 + p4
		}
	} else {
		h = p5
	}
	h += uint64(n)
	for len(b) >= 8 {
		h ^= round(0, binary.LittleEndian.Uint64(b))
		h = bits.RotateLeft64(h, 27)*p1 + p4
		b = b[8:]
	}
	if len(b) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b)) * p1
		h = bits.RotateLeft64(h, 23)*p2 + p3
		b = b[4:]
	}
	for _, v := range b {
		h ^= uint64(v) * p5
		h = bits.RotateLeft64(h, 11) * p1
	}
	h ^= h >> 33
	h *= p2
	h ^= h >> 29
	h *= p3
	h ^= h >> 32
	return h
}
func daemonDirectory() (string, error) {
	dir := os.Getenv("OMP_DAEMON_DIR")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		config := os.Getenv("PI_CONFIG_DIR")
		if config == "" {
			config = ".omp"
		}
		dir = filepath.Join(home, config, "run", "daemon")
		if xdg := os.Getenv("XDG_STATE_HOME"); xdg != "" {
			root := filepath.Join(xdg, "omp")
			if _, err := os.Stat(root); err == nil {
				dir = filepath.Join(root, "run", "daemon")
			}
		}
	}
	return filepath.Abs(dir)
}
func lockDaemon(dir string) (*os.File, error) {
	// Keep the lock inode in place: unlinking a held flock permits a second lock.
	fd, err := syscall.Open(filepath.Join(dir, "omp-bridge.lock"), syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, bridgeFailure("configuration", "cannot open bridge lock in existing daemon directory")
	}
	f := os.NewFile(uintptr(fd), "bridge lock")
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, bridgeFailure("configuration", "another bridge already owns this daemon")
	}
	return f, nil
}

type daemonConn struct {
	net.Conn
	r    *bufio.Reader
	info daemonInfo
}

func probeDaemon(dir string) (daemonInfo, error) {
	d, info, err := daemonHandshake(dir, os.Getpid())
	if d != nil {
		d.Close()
	}
	return info, err
}
func connectDaemon(dir string, pid int) (*daemonConn, error) {
	d, _, err := daemonHandshake(dir, pid)
	return d, err
}
func daemonHandshake(dir string, pid int) (*daemonConn, daemonInfo, error) {
	// Read only; the bridge never creates a token or starts/upgrades a daemon.
	token, err := os.ReadFile(filepath.Join(dir, "token"))
	if err != nil {
		code := "auth"
		if errors.Is(err, os.ErrNotExist) {
			code = "unavailable"
		}
		return nil, daemonInfo{}, bridgeFailure(code, "cannot read existing daemon token")
	}
	secret := strings.TrimSpace(string(token))
	if secret == "" || len(secret) > 4096 {
		return nil, daemonInfo{}, bridgeFailure("auth", "invalid daemon token")
	}
	conn, err := net.DialTimeout("unix", socketPath(dir), 3*time.Second)
	if err != nil {
		code := "transport"
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
			code = "unavailable"
		}
		return nil, daemonInfo{}, bridgeFailure(code, "existing local Unix daemon connection failed")
	}
	d := &daemonConn{Conn: conn, r: bufio.NewReader(conn)}
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	hello := map[string]any{"v": 1, "token": secret, "client": map[string]any{"pid": pid, "build": stockBuild, "exe": []string{}}}
	if err = d.writeJSON(hello); err != nil {
		conn.Close()
		return nil, daemonInfo{}, err
	}
	line, err := readLine(d.r)
	if err != nil {
		conn.Close()
		return nil, daemonInfo{}, frameReadFailure(err, "daemon welcome exceeds framing limit", "daemon hello failed")
	}
	info, err := decodeWelcome(line)
	if err != nil {
		conn.Close()
		return nil, info, err
	}
	d.info = info
	conn.SetDeadline(time.Time{})
	return d, info, nil
}
func (d *daemonConn) writeJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > maxNativeFrame {
		return errFrameTooLarge
	}
	d.SetWriteDeadline(time.Now().Add(5 * time.Second))
	for len(data) > 0 {
		n, err := d.Write(data)
		if err != nil {
			return errors.New("daemon write failed")
		}
		if n == 0 {
			return errors.New("short daemon write")
		}
		data = data[n:]
	}
	return nil
}
func (d *daemonConn) request(id, op string, extra map[string]any, out any) error {
	req := map[string]any{"id": id, "op": op}
	for k, v := range extra {
		req[k] = v
	}
	d.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer d.SetReadDeadline(time.Time{})
	if err := d.writeJSON(req); err != nil {
		return err
	}
	line, err := readLine(d.r)
	if err != nil {
		return frameReadFailure(err, "daemon control response exceeds framing limit", "daemon control response failed")
	}
	var response struct {
		ID     string          `json:"id"`
		OK     bool            `json:"ok"`
		Result json.RawMessage `json:"result"`
	}
	// Never report server error strings: control errors can contain private paths.
	fields, err := nativeObjectKeys(line, []string{"id", "ok"}, []string{"result", "error"})
	if uniqueJSON(line) != nil || err != nil || json.Unmarshal(line, &response) != nil || response.ID != id {
		return incompatible("invalid daemon control response")
	}
	if !response.OK {
		var text string
		if fields["result"] != nil || json.Unmarshal(fields["error"], &text) != nil {
			return incompatible("invalid daemon control refusal")
		}
		return errors.New("daemon rejected bridge operation")
	}
	if _, ok := fields["result"]; !ok || fields["error"] != nil {
		return incompatible("invalid daemon control result envelope")
	}
	if out != nil {
		if err := json.Unmarshal(response.Result, out); err != nil {
			return incompatible("invalid daemon operation result")
		}
	}
	return nil
}
func openRoom(control *daemonConn) (string, error) {
	var result map[string]json.RawMessage
	err := control.request("open", "open", map[string]any{"kind": "agents", "scope": map[string]string{"kind": "global"}, "key": "room", "label": "agent mesh"}, &result)
	if err != nil {
		return "", err
	}
	var unit map[string]json.RawMessage
	var id string
	if json.Unmarshal(result["unit"], &unit) != nil || json.Unmarshal(unit["id"], &id) != nil || id == "" || len(id) > 256 {
		return "", incompatible("missing or invalid mesh room unit")
	}
	return id, nil
}
func attachRoom(dir, unit string, pid int) (*daemonConn, error) {
	d, err := connectDaemon(dir, pid)
	if err != nil {
		return nil, err
	}
	if err = d.request("attach", "attach", map[string]any{"unit": unit}, nil); err != nil {
		d.Close()
		return nil, err
	}
	// d.r is intentionally retained: it may already hold the first roster frame.
	return d, nil
}
