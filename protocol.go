package main

// Native schemas match oh-my-pi v19.5.1 and v19.6.0: daemon 1, agents mesh 3.
// This private inter-host protocol deliberately has no RPC or filesystem fields.
import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"unicode/utf8"
)

// Private v2 bridge handshake identity, distinct from supported daemon releases.
const stockBuild = "19.6.0"
const wireVersion = 2
const maxFrame = 1024 * 1024
const maxNativeFrame = 16 * 1024 * 1024
const maxPeers = 128
const maxPending = 1024

var errFrameTooLarge = errors.New("encoded frame exceeds delivery limit")

var hostName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)
var agentName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
var opaqueID = regexp.MustCompile(`^[a-f0-9]{32}$`)

type agent struct {
	ID          string  `json:"id"`
	Status      string  `json:"status"`
	SessionFile *string `json:"sessionFile"`
}
type metadata struct {
	Status       string  `json:"status"`
	Title        string  `json:"title,omitempty"`
	LastActivity int64   `json:"lastActivity,omitempty"`
	Agents       []agent `json:"agents"`
}
type nativePeer struct {
	PID          int     `json:"pid"`
	Project      string  `json:"project"`
	SessionFile  *string `json:"sessionFile"`
	SessionID    string  `json:"sessionId,omitempty"`
	Cwd          string  `json:"cwd,omitempty"`
	Status       string  `json:"status"`
	LastActivity int64   `json:"lastActivity,omitempty"`
	Agents       []agent `json:"agents"`
	Title        string  `json:"title,omitempty"`
}
type receipt struct {
	To      string `json:"to"`
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
}
type nativeFrame struct {
	oversized bool         // local-only: omit an already-too-large body from the event queue
	T         string       `json:"t"`
	Peers     []nativePeer `json:"peers,omitempty"`
	Peer      nativePeer   `json:"peer,omitempty"`
	ID        string       `json:"id,omitempty"`
	FromPID   int          `json:"fromPid,omitempty"`
	From      string       `json:"from,omitempty"`
	To        string       `json:"to,omitempty"`
	Body      string       `json:"body,omitempty"`
	Progress  bool         `json:"progress,omitempty"`
	Receipt   receipt      `json:"receipt,omitempty"`
}
type frame struct {
	T        string    `json:"t"`
	Version  int       `json:"version,omitempty"`
	Build    string    `json:"build,omitempty"`
	Name     string    `json:"name,omitempty"`
	Peer     string    `json:"peer,omitempty"`
	Key      string    `json:"key,omitempty"`
	Meta     *metadata `json:"meta,omitempty"`
	ID       string    `json:"id,omitempty"`
	Source   string    `json:"source,omitempty"`
	Target   string    `json:"target,omitempty"`
	From     string    `json:"from,omitempty"`
	To       string    `json:"to,omitempty"`
	Body     string    `json:"body,omitempty"`
	Progress bool      `json:"progress,omitempty"`
	Receipt  *receipt  `json:"receipt,omitempty"`
}

// ReadSlice retains bytes coalesced after the attach response in this same
// reader. Never replace it with a new decoder when switching to mesh frames.
func readLine(r *bufio.Reader) ([]byte, error) {
	return readLineLimit(r, maxFrame)
}
func readLineLimit(r *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		part, err := r.ReadSlice('\n')
		if len(line)+len(part) > limit {
			return nil, errFrameTooLarge
		}
		if len(line) == 0 && err == nil {
			if !utf8.Valid(part) {
				return nil, errors.New("invalid UTF-8 frame")
			}
			return part[:len(part)-1], nil
		}
		line = append(line, part...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			if err == io.EOF && len(line) != 0 {
				return nil, errors.New("truncated frame")
			}
			return nil, err
		}
		if !utf8.Valid(line) {
			return nil, errors.New("invalid UTF-8 frame")
		}
		return line[:len(line)-1], nil
	}
}

// Reject duplicate keys as well as unknown fields: ambiguous routing envelopes
// must not have parser-dependent interpretations.
func uniqueJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	var value func(int) error
	value = func(depth int) error {
		if depth > 32 {
			return errors.New("JSON nesting exceeds limit")
		}
		t, err := d.Token()
		if err != nil {
			return err
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return err
				}
				s, ok := k.(string)
				if !ok || seen[s] {
					return errors.New("duplicate JSON key")
				}
				seen[s] = true
				if err := value(depth + 1); err != nil {
					return err
				}
			}
		case '[':
			for d.More() {
				if err := value(depth + 1); err != nil {
					return err
				}
			}
		default:
			return errors.New("invalid JSON delimiter")
		}
		_, err = d.Token()
		return err
	}
	if err := value(0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("multiple JSON values")
	}
	return nil
}
func validStatus(s string) bool {
	return s == "running" || s == "idle" || s == "parked" || s == "aborted" || s == "unknown"
}
func (m metadata) valid() bool {
	if !validStatus(m.Status) || len(m.Title) > 512 || m.LastActivity < 0 || m.Agents == nil || len(m.Agents) > 256 {
		return false
	}
	seen := map[string]bool{}
	for _, a := range m.Agents {
		if !agentName.MatchString(a.ID) || a.ID == "Main" || !validStatus(a.Status) || a.SessionFile != nil || seen[a.ID] {
			return false
		}
		seen[a.ID] = true
	}
	return true
}
func (m metadata) hasAgent(id string) bool {
	if id == "Main" {
		return true
	}
	for _, a := range m.Agents {
		if a.ID == id {
			return true
		}
	}
	return false
}
func (r receipt) validOutcome() bool {
	return r.Outcome == "injected" || r.Outcome == "woken" || r.Outcome == "revived" || r.Outcome == "failed"
}
func (r receipt) valid() bool {
	return len(r.To) <= 256 && len(r.Error) <= 4096 && r.validOutcome()
}

// Empty messages are valid, but the body key must always be present on sends.
func (f frame) MarshalJSON() ([]byte, error) {
	type plain frame
	if f.T == "send" {
		return json.Marshal(struct {
			plain
			Body string `json:"body"`
		}{plain(f), f.Body})
	}
	return json.Marshal(plain(f))
}

// Validate exact keys before Go's case-insensitive struct decoding. The sole
// nullable field is a child's sessionFile, which must never name a local file.
func objectKeys(raw []byte, required, optional []string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, errors.New("invalid wire object")
	}
	return fields, validateKeys(fields, required, optional)
}
func validateKeys(fields map[string]json.RawMessage, required, optional []string) error {
	for key, value := range fields {
		if !slices.Contains(required, key) && !slices.Contains(optional, key) {
			return errors.New("unknown wire field")
		}
		null := bytes.Equal(bytes.TrimSpace(value), []byte("null"))
		if (key == "sessionFile") != null {
			return errors.New("invalid null or session file")
		}
	}
	for _, key := range required {
		if _, ok := fields[key]; !ok {
			return errors.New("missing wire field")
		}
	}
	return nil
}
func decodeFrame(data []byte) (frame, error) {
	var f frame
	if len(data)+1 > maxFrame {
		return f, errFrameTooLarge
	}
	if err := uniqueJSON(data); err != nil {
		return f, errors.New("invalid wire JSON")
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(data, &envelope) != nil || json.Unmarshal(envelope["t"], &f.T) != nil {
		return f, errors.New("invalid wire object")
	}
	var required, optional []string
	switch f.T {
	case "hello":
		required = []string{"t", "version", "build", "name", "peer"}
	case "state":
		required = []string{"t", "key", "meta"}
	case "withdraw":
		required = []string{"t", "key"}
	case "send":
		required = []string{"t", "id", "source", "target", "from", "to", "body"}
		optional = []string{"progress"}
	case "receipt":
		required = []string{"t", "id", "receipt"}
	case "ping":
		required = []string{"t"}
	default:
		return f, errors.New("unknown wire frame")
	}
	if err := validateKeys(envelope, required, optional); err != nil {
		return f, err
	}
	fields := envelope
	if f.T == "state" {
		meta, err := objectKeys(fields["meta"], []string{"status", "agents"}, []string{"title", "lastActivity"})
		if err != nil {
			return f, err
		}
		var agents []json.RawMessage
		if json.Unmarshal(meta["agents"], &agents) != nil || len(agents) > 256 {
			return f, errors.New("invalid wire agents")
		}
		for _, raw := range agents {
			if _, err := objectKeys(raw, []string{"id", "status"}, []string{"sessionFile"}); err != nil {
				return f, err
			}
		}
	}
	if f.T == "receipt" {
		if _, err := objectKeys(fields["receipt"], []string{"to", "outcome"}, []string{"error"}); err != nil {
			return f, err
		}
	}
	if json.Unmarshal(data, &f) != nil {
		return f, errors.New("invalid wire schema")
	}
	valid := false
	switch f.T {
	case "hello":
		valid = f.Version == wireVersion && f.Build == stockBuild && hostName.MatchString(f.Name) && hostName.MatchString(f.Peer) && f.Name != f.Peer
	case "state":
		valid = opaqueID.MatchString(f.Key) && f.Meta != nil && f.Meta.valid()
	case "withdraw":
		valid = opaqueID.MatchString(f.Key)
	case "send":
		valid = opaqueID.MatchString(f.ID) && opaqueID.MatchString(f.Source) && opaqueID.MatchString(f.Target) && agentName.MatchString(f.From) && agentName.MatchString(f.To)
	case "receipt":
		valid = opaqueID.MatchString(f.ID) && f.Receipt != nil && f.Receipt.valid()
	case "ping":
		valid = true
	}
	if !valid {
		return f, errors.New("invalid wire frame")
	}
	return f, nil
}
