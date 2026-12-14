package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

type event struct {
	proxy  *proxy
	worker *worker
	native *nativeFrame
	wire   *frame
	err    error
}
type transport struct {
	ctx    context.Context
	out    io.Writer
	queue  chan []byte
	events chan<- event
	failed chan error
}

func (t *transport) send(v frame) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > maxFrame {
		return errFrameTooLarge
	}
	select {
	case <-t.ctx.Done():
		return t.ctx.Err()
	case err := <-t.failed:
		return err
	case t.queue <- data:
		return nil
	default:
	}
	// The actor can emit a whole roster or settle 1024 receipts in one turn.
	// Wait for the independent writer instead of failing a healthy burst.
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-t.ctx.Done():
		return t.ctx.Err()
	case err := <-t.failed:
		return err
	case t.queue <- data:
		return nil
	case <-timer.C:
		return errors.New("link backpressure timed out; delivery unconfirmed")
	}
}
func (t *transport) writer() {
	for {
		select {
		case <-t.ctx.Done():
			return
		case data := <-t.queue:
			if d, ok := t.out.(interface{ SetWriteDeadline(time.Time) error }); ok {
				d.SetWriteDeadline(time.Now().Add(5 * time.Second))
			}
			for len(data) > 0 {
				n, err := t.out.Write(data)
				if err != nil || n == 0 {
					t.failed <- errors.New("link write failed; pending deliveries unconfirmed")
					return
				}
				data = data[n:]
			}
		}
	}
}
func (t *transport) emit(e event) {
	select {
	case t.events <- e:
	case <-t.ctx.Done():
	}
}
func (t *transport) reader(in io.Reader) {
	r := bufio.NewReader(in)
	handshake := true
	for {
		data, err := readLine(r)
		if err != nil {
			t.emit(event{err: wireReadFailure(err, handshake)})
			return
		}
		if handshake && !json.Valid(data) {
			t.emit(event{err: bridgeFailure("configuration", "remote command wrote non-bridge output; check shell startup and the remote executable")})
			return
		}
		f, err := decodeFrame(data)
		if err != nil {
			t.emit(event{err: err})
			return
		}
		handshake = false
		t.emit(event{wire: &f})
	}
}

func wireReadFailure(err error, handshake bool) error {
	if handshake && errors.Is(err, io.EOF) {
		return errors.New("link closed before private bridge handshake; check SSH/remote startup and bridge versions on both endpoints")
	}
	if handshake && errors.Is(err, errInvalidUTF8) {
		return bridgeFailure("configuration", "remote command wrote non-bridge output; check shell startup and the remote executable")
	}
	return frameReadFailure(err, "private bridge frame exceeds framing limit", "link closed; pending deliveries unconfirmed")
}

type worker struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	exited chan struct{}
	once   sync.Once
}

func startWorker(ctx context.Context, events chan<- event) (*worker, error) {
	cmd := exec.Command("/bin/cat")
	cmd.Env = []string{"LC_ALL=C"}
	cmd.Dir = "/"
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	// Workers have no output, daemon credentials, or remote input. On parent
	// death the pipe closes and they exit, even if the parent is SIGKILLed.
	if err = cmd.Start(); err != nil {
		input.Close()
		return nil, err
	}
	w := &worker{cmd: cmd, input: input, exited: make(chan struct{})}
	go func() {
		cmd.Wait()
		close(w.exited)
		select {
		case events <- event{worker: w, err: errors.New("proxy worker exited")}:
		case <-ctx.Done():
		}
	}()
	return w, nil
}
func (w *worker) stop() {
	w.once.Do(func() {
		w.input.Close()
		select {
		case <-w.exited:
		case <-time.After(2 * time.Second):
			w.cmd.Process.Kill()
			<-w.exited
		}
	})
}

type localSession struct {
	key      string
	identity string
	pid      int
	meta     metadata
}
type proxy struct {
	key    string
	meta   metadata
	worker *worker
	tunnel *daemonConn
}
type pending struct {
	id       string // native delivery id (outbound), or wire id (inbound)
	proxy    *proxy
	source   string
	target   string
	to       string
	deadline time.Time
}
type bridge struct {
	ctx               context.Context
	peer, dir, room   string
	control, observer *daemonConn
	events            chan event
	wire              *transport
	locals            map[int]*localSession
	byKey             map[string]*localSession
	proxies           map[string]*proxy
	proxyPIDs         map[int]bool // active workers are never exported
	usedPIDs          map[int]bool // tombstones forbid allocation reuse within this link
	pendingOut        map[string]pending
	pendingIn         map[string]pending
	seen              map[string]bool
	seenOrder         []string
	allWorkers        map[*worker]bool
	retiredKeys       map[string]bool
	monitor           *monitor
}

func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("OS random source unavailable")
	}
	return hex.EncodeToString(b[:])
}
func sanitize(p nativePeer) metadata {
	title := stringsWithoutControls(p.Title)
	if len(title) > 512 {
		title = title[:512]
		for !utf8.ValidString(title) {
			title = title[:len(title)-1]
		}
		title = strings.Clone(title)
	}
	m := metadata{Status: p.Status, Title: title, LastActivity: p.LastActivity, Agents: make([]agent, 0, min(len(p.Agents), 256))}
	if !validStatus(m.Status) {
		m.Status = "unknown"
	}
	if m.LastActivity < 0 {
		m.LastActivity = 0
	}
	seen := make(map[string]bool)
	for _, a := range p.Agents {
		if !agentName.MatchString(a.ID) || a.ID == "Main" || seen[a.ID] {
			continue
		}
		seen[a.ID] = true
		status := a.Status
		if !validStatus(status) {
			status = "unknown"
		}
		m.Agents = append(m.Agents, agent{ID: a.ID, Status: status})
		if len(m.Agents) == 256 {
			break
		}
	}
	return m
}
func stringsWithoutControls(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
}
func identity(p nativePeer) string {
	// Raw paths remain local and serve only as incarnation guards, never as
	// file locations to open. /new, /resume and /move retire the old address.
	file := ""
	if p.SessionFile != nil {
		file = *p.SessionFile
	}
	data, _ := json.Marshal([]any{p.PID, p.SessionID, file, p.Project, p.Cwd})
	return string(data)
}
func (b *bridge) readNative(d *daemonConn, p *proxy) {
	for {
		data, err := readLineLimit(d.r, maxNativeFrame)
		if err != nil {
			b.wire.emit(event{proxy: p, err: frameReadFailure(err, "local mesh frame exceeds framing limit", "local mesh disconnected; deliveries unconfirmed")})
			return
		}
		f, err := decodeNativeFrame(data)
		if err != nil {
			b.wire.emit(event{proxy: p, err: err})
			return
		}
		// Avoid queueing 16 MiB bodies already known not to fit the wire, or
		// private receipt diagnostics that will never be forwarded.
		if f.T == "deliver" && len(f.Body) > maxFrame {
			f.oversized = true
			f.Body = ""
		}
		if f.T == "receipt" {
			f.Receipt.To = ""
			f.Receipt.Error = ""
		}
		b.wire.emit(event{proxy: p, native: &f})
	}
}
func (b *bridge) publishPeer(p nativePeer) error {
	if p.PID <= 0 || p.PID == os.Getpid() || b.proxyPIDs[p.PID] {
		return nil
	}
	// Unadvertised observer connections and synthetic/foreign bridge rows have
	// no genuine local session identity and must not become routable.
	if p.SessionID == "" && (p.SessionFile == nil || *p.SessionFile == "") {
		return b.removeLocal(p.PID)
	}
	m := sanitize(p)
	old := b.locals[p.PID]
	if old != nil && old.identity != identity(p) {
		if err := b.removeLocal(p.PID); err != nil {
			return err
		}
		old = nil
	}
	if old == nil {
		if len(b.locals) >= maxPeers {
			return errors.New("local session limit exceeded")
		}
		old = &localSession{key: randomID(), identity: identity(p)}
		b.locals[p.PID] = old
		b.byKey[old.key] = old
	} else if reflect.DeepEqual(old.meta, m) {
		return nil
	}
	old.pid = p.PID
	old.meta = m
	return b.wire.send(frame{T: "state", Key: old.key, Meta: &m})
}
func (b *bridge) removeLocal(pid int) error {
	s := b.locals[pid]
	if s == nil {
		return nil
	}
	delete(b.locals, pid)
	delete(b.byKey, s.key)
	if err := b.settleRelated(s.key); err != nil {
		return err
	}
	return b.wire.send(frame{T: "withdraw", Key: s.key})
}
func (b *bridge) settleRelated(key string) error {
	for id, p := range b.pendingOut {
		if p.source == key || p.target == key {
			delete(b.pendingOut, id)
			if err := b.nativeFailure(p, "Session incarnation left; delivery unconfirmed."); err != nil {
				return err
			}
		}
	}
	for id, p := range b.pendingIn {
		if p.source == key || p.target == key {
			delete(b.pendingIn, id)
			if err := b.wireFailure(p.id, "Session incarnation left; delivery unconfirmed."); err != nil {
				return err
			}
		}
	}
	return nil
}
func (b *bridge) nativeFailure(p pending, message string) error {
	return p.proxy.tunnel.writeJSON(map[string]any{"t": "receipt", "id": p.id, "receipt": receipt{To: p.to, Outcome: "failed", Error: message}})
}
func (b *bridge) wireFailure(id, message string) error {
	r := receipt{Outcome: "failed", Error: message}
	return b.wire.send(frame{T: "receipt", ID: id, Receipt: &r})
}
func (b *bridge) addProxy(f frame) error {
	if p := b.proxies[f.Key]; p != nil {
		p.meta = *f.Meta
		return b.advertise(p)
	}
	if b.retiredKeys[f.Key] {
		return incompatible("remote session incarnation was already withdrawn")
	}
	if len(b.proxies) >= maxPeers {
		return errors.New("remote session limit exceeded")
	}
	w, err := startWorker(b.ctx, b.events)
	if err != nil {
		return errors.New("cannot launch proxy worker")
	}
	b.allWorkers[w] = true
	pid := w.cmd.Process.Pid
	if b.usedPIDs[pid] {
		return errors.New("OS reused a proxy PID; reconnect to renew addresses")
	}
	b.usedPIDs[pid] = true
	b.proxyPIDs[pid] = true
	tunnel, err := attachRoom(b.dir, b.room, pid)
	if err != nil {
		return err
	}
	p := &proxy{key: f.Key, meta: *f.Meta, worker: w, tunnel: tunnel}
	b.proxies[f.Key] = p
	if err = b.advertise(p); err != nil {
		return err
	}
	go b.readNative(tunnel, p)
	return nil
}
func (b *bridge) advertise(p *proxy) error {
	// A synthetic URI groups remote rows without interpreting a foreign path.
	// Empty/null session files intentionally make transcript reads unavailable.
	state := map[string]any{"project": "omp-bridge://" + b.peer, "sessionFile": nil, "status": p.meta.Status, "agents": p.meta.Agents, "title": "[" + b.peer + "] " + p.meta.Title}
	if p.meta.LastActivity > 0 {
		state["lastActivity"] = p.meta.LastActivity
	}
	return p.tunnel.writeJSON(map[string]any{"t": "state", "state": state})
}
func (b *bridge) removeProxy(key string) error {
	p := b.proxies[key]
	if p == nil {
		return incompatible("withdrawal for unknown remote session")
	}
	if err := b.settleRelated(key); err != nil {
		return err
	}
	delete(b.proxies, key)
	delete(b.proxyPIDs, p.worker.cmd.Process.Pid)
	b.retiredKeys[key] = true
	p.tunnel.Close()
	p.worker.stop()
	delete(b.allWorkers, p.worker)
	return nil
}
func (b *bridge) native(p *proxy, f nativeFrame) error {
	if p != nil {
		// Old queued tunnel events are discarded after withdrawal.
		if b.proxies[p.key] != p {
			return nil
		}
		switch f.T {
		case "roster", "peer":
			return nil
		case "deliver":
			return b.outbound(p, f)
		case "receipt":
			pending, ok := b.pendingIn[f.ID]
			if !ok {
				return nil
			}
			if pending.proxy != p {
				return incompatible("receipt arrived on wrong proxy tunnel")
			}
			if !f.Receipt.validOutcome() {
				return incompatible("invalid native delivery receipt")
			}
			delete(b.pendingIn, f.ID)
			// Native receipts can contain local paths; only stock outcome/error text
			// is needed remotely. Keep failure diagnostics generic, never leak paths.
			r := receipt{Outcome: f.Receipt.Outcome}
			if r.Outcome == "failed" {
				r.Error = "Recipient refused or could not deliver the message."
			}
			return b.wire.send(frame{T: "receipt", ID: pending.id, Receipt: &r})
		default:
			return incompatible("unknown proxy mesh frame")
		}
	}
	switch f.T {
	case "peer":
		return b.publishPeer(f.Peer)
	case "roster":
		if len(f.Peers) > maxPeers*3 {
			return errors.New("native roster exceeds bridge limit")
		}
		present := map[int]bool{}
		for _, p := range f.Peers {
			if present[p.PID] {
				return incompatible("duplicate native peer PID")
			}
			present[p.PID] = true
			if err := b.publishPeer(p); err != nil {
				return err
			}
		}
		for pid := range b.locals {
			if !present[pid] {
				if err := b.removeLocal(pid); err != nil {
					return err
				}
			}
		}
		return nil
	default:
		return incompatible("unexpected observer mesh frame")
	}
}
func (b *bridge) outbound(p *proxy, f nativeFrame) error {
	fail := func(message string) error { return b.nativeFailure(pending{id: f.ID, proxy: p, to: f.To}, message) }
	s := b.locals[f.FromPID]
	if s == nil || !s.meta.hasAgent(f.From) || !p.meta.hasAgent(f.To) {
		return fail("Sender or target is not a currently advertised session agent.")
	}
	if f.oversized || len(f.Body) > maxFrame {
		return fail("Message too large for bridge; not forwarded.")
	}
	if len(b.pendingOut) >= maxPending {
		return fail("Bridge delivery capacity reached; not forwarded.")
	}
	id := randomID()
	b.pendingOut[id] = pending{id: f.ID, proxy: p, source: s.key, target: p.key, to: f.To, deadline: time.Now().Add(25 * time.Second)}
	err := b.wire.send(frame{T: "send", ID: id, Source: s.key, Target: p.key, From: f.From, To: f.To, Body: f.Body, Progress: f.Progress})
	if errors.Is(err, errFrameTooLarge) {
		delete(b.pendingOut, id)
		return fail("Message too large for bridge; not forwarded.")
	}
	return err
}
func (b *bridge) incoming(f frame) error {
	switch f.T {
	case "ping":
		return nil
	case "state":
		return b.addProxy(f)
	case "withdraw":
		return b.removeProxy(f.Key)
	case "send":
		if b.seen[f.ID] {
			return incompatible("duplicate wire delivery ID")
		}
		b.seen[f.ID] = true
		b.seenOrder = append(b.seenOrder, f.ID)
		if len(b.seenOrder) > 4096 {
			delete(b.seen, b.seenOrder[0])
			b.seenOrder = b.seenOrder[1:]
		}
		p := b.proxies[f.Source]
		s := b.byKey[f.Target]
		if p == nil || s == nil || !p.meta.hasAgent(f.From) || !s.meta.hasAgent(f.To) {
			return b.wireFailure(f.ID, "Sender or target incarnation is no longer advertised.")
		}
		if len(b.pendingIn) >= maxPending {
			return b.wireFailure(f.ID, "Bridge delivery capacity reached; not forwarded.")
		}
		id := randomID()
		b.pendingIn[id] = pending{id: f.ID, proxy: p, source: p.key, target: s.key, to: f.To, deadline: time.Now().Add(25 * time.Second)}
		err := p.tunnel.writeJSON(map[string]any{"t": "send", "id": id, "toPid": s.pid, "from": f.From, "to": f.To, "body": f.Body, "progress": f.Progress})
		if errors.Is(err, errFrameTooLarge) {
			delete(b.pendingIn, id)
			return b.wireFailure(f.ID, "Message too large for recipient; not forwarded.")
		}
		return err
	case "receipt":
		p, ok := b.pendingOut[f.ID]
		if !ok {
			return nil
		}
		delete(b.pendingOut, f.ID)
		r := *f.Receipt
		r.To = p.to
		return p.proxy.tunnel.writeJSON(map[string]any{"t": "receipt", "id": p.id, "receipt": r})
	default:
		return incompatible("unexpected wire handshake or remote incompatibility refusal")
	}
}
func (b *bridge) expire(now time.Time) error {
	for id, p := range b.pendingOut {
		if !now.Before(p.deadline) {
			delete(b.pendingOut, id)
			if err := b.nativeFailure(p, "Delivery unconfirmed (bridge timed out)."); err != nil {
				return err
			}
		}
	}
	for id, p := range b.pendingIn {
		if !now.Before(p.deadline) {
			delete(b.pendingIn, id)
			if err := b.wireFailure(p.id, "Delivery unconfirmed (bridge timed out)."); err != nil {
				return err
			}
		}
	}
	return nil
}
func runBridge(ctx context.Context, name, peer, dir string, in io.Reader, out io.Writer, monitor *monitor) error {
	ctx, cancel := context.WithCancel(ctx)
	b := &bridge{ctx: ctx, peer: peer, dir: dir, monitor: monitor, events: make(chan event, 32), locals: map[int]*localSession{}, byKey: map[string]*localSession{}, proxies: map[string]*proxy{}, proxyPIDs: map[int]bool{}, usedPIDs: map[int]bool{}, pendingOut: map[string]pending{}, pendingIn: map[string]pending{}, seen: map[string]bool{}, allWorkers: map[*worker]bool{}, retiredKeys: map[string]bool{}}
	b.wire = &transport{ctx: ctx, out: out, queue: make(chan []byte, 16), events: b.events, failed: make(chan error, 1)}
	defer func() {
		cancel()
		b.close()
	}()
	// Listen before checking our daemon so the opposite host can report a
	// typed refusal even if its own daemon cannot complete the handshake.
	go b.wire.reader(in)
	info, err := b.connect()
	b.monitor.local(info)
	if err != nil {
		if diagnosticCode(err) == "incompatible" {
			sendRefusal(out, name, peer)
		}
		return err
	}
	warnUntested(os.Stderr, name, info)
	go b.wire.writer()
	remote, err := b.negotiate(name, info)
	if err != nil {
		return err
	}
	warnUntested(os.Stderr, peer, remote)
	b.monitor.connected(remote)
	b.monitor.update(len(b.locals), len(b.proxies))
	go b.readNative(b.observer, nil)
	go func() {
		_, err := readLine(b.control.r)
		if err == nil {
			err = incompatible("unexpected daemon control event")
		}
		if diagnosticCode(err) != "incompatible" {
			err = errors.New("daemon control connection closed")
		}
		b.wire.emit(event{err: err})
	}()
	return b.serve()
}

func (b *bridge) close() {
	// Closing native tunnels withdraws proxies. Workers exit by EOF; never
	// signal any advertised PID.
	for _, p := range b.proxies {
		p.tunnel.Close()
	}
	if b.observer != nil {
		b.observer.Close()
	}
	if b.control != nil {
		b.control.Close()
	}
	for w := range b.allWorkers {
		w.stop()
	}
}
func (b *bridge) connect() (daemonInfo, error) {
	var info daemonInfo
	var err error
	b.control, info, err = daemonHandshake(b.dir, os.Getpid())
	if err != nil {
		return info, err
	}
	b.room, err = openRoom(b.control)
	if err == nil {
		b.observer, err = attachRoom(b.dir, b.room, os.Getpid())
	}
	return info, err
}

// Only a fixed, bounded refusal crosses the stream; raw daemon errors never do.
// This runs before starting the queued writer, so there is no concurrent write.
func sendRefusal(out io.Writer, name, peer string) {
	if d, ok := out.(interface{ SetWriteDeadline(time.Time) error }); ok {
		d.SetWriteDeadline(time.Now().Add(5 * time.Second))
	}
	json.NewEncoder(out).Encode(frame{T: "refuse", Version: wireVersion, Name: name, Peer: peer, Code: "incompatible"})
}
func (b *bridge) negotiate(name string, local daemonInfo) (daemonInfo, error) {
	if err := b.wire.send(frame{T: "hello", Version: wireVersion, Build: bridgeVersion, Daemon: &local, Name: name, Peer: b.peer}); err != nil {
		return daemonInfo{}, err
	}
	// SSH ConnectTimeout does not include authentication or remote startup.
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case <-b.ctx.Done():
		return daemonInfo{}, b.ctx.Err()
	case <-timer.C:
		return daemonInfo{}, errors.New("link handshake timed out")
	case err := <-b.wire.failed:
		return daemonInfo{}, err
	case e := <-b.events:
		if e.err != nil {
			return daemonInfo{}, e.err
		}
		if e.wire == nil || (e.wire.T != "hello" && e.wire.T != "refuse") {
			return daemonInfo{}, incompatible("missing private bridge handshake")
		}
		if e.wire.Name != b.peer || e.wire.Peer != name {
			return daemonInfo{}, bridgeFailure("configuration", "peer label mismatch; check -name and -peer on both endpoints")
		}
		if e.wire.T == "refuse" {
			return daemonInfo{}, incompatible("remote daemon is incompatible; check doctor on the remote host")
		}
		return *e.wire.Daemon, nil
	}
}
func (b *bridge) serve() error {
	now := time.Now()
	heartbeat := heartbeat{received: now, sent: now}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return b.ctx.Err()
		case err := <-b.wire.failed:
			return err
		case now := <-ticker.C:
			if err := b.tick(&heartbeat, now); err != nil {
				return err
			}
		case e := <-b.events:
			if err := b.handleEvent(e, &heartbeat); err != nil {
				return err
			}
		}
	}
}
func (b *bridge) tick(heartbeat *heartbeat, now time.Time) error {
	ping, err := heartbeat.tick(now)
	if err != nil {
		return err
	}
	if ping {
		if err := b.wire.send(frame{T: "ping"}); err != nil {
			return err
		}
	}
	b.monitor.update(len(b.locals), len(b.proxies))
	return b.expire(now)
}
func (b *bridge) handleEvent(e event, heartbeat *heartbeat) error {
	if e.err != nil {
		if e.proxy != nil && b.proxies[e.proxy.key] != e.proxy {
			return nil
		}
		if e.worker != nil && !b.allWorkers[e.worker] {
			return nil
		}
		return e.err
	}
	local, remote := len(b.locals), len(b.proxies)
	var err error
	if e.wire != nil {
		heartbeat.received = time.Now()
		err = b.incoming(*e.wire)
	} else if e.native != nil {
		err = b.native(e.proxy, *e.native)
	}
	if local != len(b.locals) || remote != len(b.proxies) {
		b.monitor.update(len(b.locals), len(b.proxies))
	}
	return err
}
