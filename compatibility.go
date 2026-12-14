package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

const bridgeVersion = "0.2.0"

// Only these releases have build-time smoke coverage. Other stable releases
// must still pass every runtime schema and protocol check.
type daemonInfo struct {
	Build    string `json:"build"`
	Protocol int    `json:"protocol"`
	Mesh     int    `json:"mesh"`
	Tested   bool   `json:"tested"`
}

type diagnosticError struct {
	code, message string
}

func (e *diagnosticError) Error() string { return e.message }
func bridgeFailure(code, message string) error {
	return &diagnosticError{code: code, message: message}
}
func incompatible(message string) error { return bridgeFailure("incompatible", message) }

func frameReadFailure(err error, framing, transport string) error {
	if errors.Is(err, errFrameTooLarge) {
		return incompatible(framing)
	}
	if diagnosticCode(err) == "incompatible" {
		return err
	}
	return errors.New(transport)
}

// Unknown errors are transport failures, never evidence of incompatibility.
func diagnosticCode(err error) string {
	if err == nil {
		return "ok"
	}
	var classified *diagnosticError
	if errors.As(err, &classified) {
		return classified.code
	}
	if errors.Is(err, context.Canceled) {
		return "stopped"
	}
	return "transport"
}

var stableBuild = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(\+[0-9]+)?$`)
var protocolRefusal = regexp.MustCompile(`^Daemon protocol ([1-9][0-9]{0,9}) does not match client protocol 1$`)

func validDaemonBuild(build string) bool {
	return len(build) <= 128 && stableBuild.MatchString(build)
}
func supportedDaemonBuild(build string) bool {
	if !validDaemonBuild(build) {
		return false
	}
	release, _, _ := strings.Cut(build, "+")
	parts := strings.Split(release, ".")
	floor := []string{"19", "5", "1"}
	for i, part := range parts {
		if len(part) != len(floor[i]) {
			return len(part) > len(floor[i])
		}
		if part != floor[i] {
			return part > floor[i]
		}
	}
	return true
}
func testedDaemonBuild(build string) bool {
	if !validDaemonBuild(build) {
		return false
	}
	release, _, _ := strings.Cut(build, "+")
	return release == "19.5.1" || release == "19.6.0"
}
func (info daemonInfo) valid() bool {
	return supportedDaemonBuild(info.Build) && info.Protocol == 1 && info.Mesh == 3
}
func warnUntested(out io.Writer, side string, info daemonInfo) {
	if !info.Tested {
		fmt.Fprintf(out, "omp-bridge: warning: %s OMP %s is untested; daemon 1 / agents mesh 3 accepted at runtime\n", side, info.Build)
	}
}

func protocolNumber(raw json.RawMessage) int {
	var value int
	if json.Unmarshal(raw, &value) != nil || value < 0 || value > 2147483647 {
		return 0
	}
	return value
}

// Safe partial details are retained on unsupported welcomes. No arbitrary
// daemon text, build labels, or other third-party strings enter diagnostics.
func welcomeInfo(fields map[string]json.RawMessage) daemonInfo {
	info := daemonInfo{Protocol: protocolNumber(fields["v"])}
	var daemon, caps map[string]json.RawMessage
	json.Unmarshal(fields["daemon"], &daemon)
	json.Unmarshal(fields["caps"], &caps)
	var build string
	if json.Unmarshal(daemon["build"], &build) == nil && validDaemonBuild(build) {
		info.Build = build
		info.Tested = testedDaemonBuild(build)
	}
	info.Mesh = protocolNumber(caps["agents"])
	return info
}
func decodeWelcome(data []byte) (daemonInfo, error) {
	if uniqueJSON(data) != nil {
		return daemonInfo{}, incompatible("malformed daemon welcome")
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || fields == nil {
		return daemonInfo{}, incompatible("malformed daemon welcome")
	}
	info := welcomeInfo(fields)
	if _, ok := fields["error"]; ok {
		return info, decodeHelloRefusal(fields)
	}
	if validateNativeKeys(fields, []string{"v", "daemon", "caps"}, nil) != nil {
		return info, incompatible("invalid daemon welcome envelope")
	}
	if err := validateDaemonDetails(fields); err != nil {
		return info, err
	}
	if !info.valid() {
		return info, incompatible("requires stable OMP >=19.5.1, daemon protocol 1 / agents mesh 3; upgrade both bridge endpoints if protocols changed")
	}
	return info, nil
}
func validateDaemonDetails(fields map[string]json.RawMessage) error {
	daemon, err := nativeObjectKeys(fields["daemon"], []string{"pid", "build", "startedAt"}, nil)
	if err != nil || protocolNumber(daemon["pid"]) == 0 {
		return incompatible("invalid daemon welcome identity")
	}
	var startedAt int64
	if json.Unmarshal(daemon["startedAt"], &startedAt) != nil || startedAt < 0 {
		return incompatible("invalid daemon welcome timestamp")
	}
	if _, err := nativeObjectKeys(fields["caps"], []string{"agents"}, nil); err != nil {
		return incompatible("invalid daemon capabilities")
	}
	return nil
}
func decodeHelloRefusal(fields map[string]json.RawMessage) error {
	var text string
	if validateKeys(fields, []string{"error"}, nil) != nil || json.Unmarshal(fields["error"], &text) != nil {
		return incompatible("invalid daemon refusal envelope")
	}
	if protocolRefusal.MatchString(text) {
		return incompatible("local daemon protocol does not match client protocol 1; update the bridge before reconnecting")
	}
	switch text {
	case "Malformed daemon hello", "Malformed daemon hello client":
		return incompatible("local daemon rejected the client hello schema; update the bridge")
	case "Daemon authentication failed":
		return bridgeFailure("auth", "local daemon authentication failed; check the daemon runtime directory")
	case "Daemon is shutting down":
		return bridgeFailure("unavailable", "local daemon is shutting down")
	default:
		return bridgeFailure("transport", "local daemon refused the handshake")
	}
}

func decodeNativeFrame(data []byte) (nativeFrame, error) {
	var f nativeFrame
	if uniqueJSON(data) != nil {
		return f, incompatible("malformed local mesh JSON")
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || json.Unmarshal(fields["t"], &f.T) != nil {
		return f, incompatible("invalid local mesh envelope")
	}
	if err := nativeFields(f.T, fields); err != nil {
		return f, err
	}
	if decodeNativeValues(fields, &f) != nil {
		return f, incompatible("invalid local mesh schema")
	}
	if err := nativeSemantics(f); err != nil {
		return f, err
	}
	return f, nil
}

// Decode only this frame's exact fields. Additive fields must neither populate
// unrelated nativeFrame members through case folding nor acquire their types.
func decodeNativeValues(fields map[string]json.RawMessage, f *nativeFrame) error {
	switch f.T {
	case "roster":
		return json.Unmarshal(fields["peers"], &f.Peers)
	case "peer":
		return json.Unmarshal(fields["peer"], &f.Peer)
	case "receipt":
		if err := json.Unmarshal(fields["id"], &f.ID); err != nil {
			return err
		}
		return json.Unmarshal(fields["receipt"], &f.Receipt)
	case "deliver":
		for _, field := range []struct {
			key    string
			target any
		}{
			{"id", &f.ID}, {"fromPid", &f.FromPID}, {"from", &f.From},
			{"to", &f.To}, {"body", &f.Body}, {"progress", &f.Progress},
		} {
			if raw, ok := fields[field.key]; ok {
				if err := json.Unmarshal(raw, field.target); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
func nativeFields(kind string, fields map[string]json.RawMessage) error {
	var required, optional []string
	switch kind {
	case "roster":
		required = []string{"t", "peers"}
	case "peer":
		required = []string{"t", "peer"}
	case "deliver":
		required = []string{"t", "id", "fromPid", "from", "to", "body"}
		optional = []string{"progress"}
	case "receipt":
		required = []string{"t", "id", "receipt"}
	default:
		return incompatible("unknown local mesh frame")
	}
	if validateNativeKeys(fields, required, optional) != nil {
		return incompatible("invalid local mesh fields")
	}
	if kind == "receipt" {
		if _, err := nativeObjectKeys(fields["receipt"], []string{"to", "outcome"}, []string{"error"}); err != nil {
			return incompatible("invalid local mesh receipt")
		}
	}
	if kind == "peer" {
		return nativePeerFields(fields["peer"])
	}
	if kind == "roster" {
		var peers []json.RawMessage
		if json.Unmarshal(fields["peers"], &peers) != nil || peers == nil {
			return incompatible("invalid local mesh roster")
		}
		for _, peer := range peers {
			if err := nativePeerFields(peer); err != nil {
				return err
			}
		}
	}
	return nil
}

// Native metadata may grow additively. Required fields stay exact and typed;
// case aliases of known fields are forbidden before Go's permissive decoding.
func nativeObjectKeys(raw []byte, required, optional []string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, incompatible("invalid native object")
	}
	return fields, validateNativeKeys(fields, required, optional)
}
func validateNativeKeys(fields map[string]json.RawMessage, required, optional []string) error {
	for _, key := range required {
		if _, ok := fields[key]; !ok {
			return incompatible("missing native field")
		}
	}
	for key, raw := range fields {
		if err := validateNativeKey(key, raw, required); err != nil {
			return err
		}
		if err := validateNativeKey(key, raw, optional); err != nil {
			return err
		}
	}
	return nil
}
func validateNativeKey(key string, raw json.RawMessage, known []string) error {
	for _, field := range known {
		if !strings.EqualFold(field, key) {
			continue
		}
		if key != field || (key != "sessionFile" && bytes.Equal(bytes.TrimSpace(raw), []byte("null"))) {
			return incompatible("ambiguous or null native field")
		}
	}
	return nil
}
func nativePeerFields(raw []byte) error {
	fields, err := nativeObjectKeys(raw, []string{"pid", "project", "sessionFile", "status", "agents"}, []string{"sessionId", "cwd", "lastActivity", "title"})
	if err != nil {
		return incompatible("invalid local mesh peer")
	}
	var agents []json.RawMessage
	if json.Unmarshal(fields["agents"], &agents) != nil || agents == nil {
		return incompatible("invalid local mesh agents")
	}
	for _, child := range agents {
		if _, err := nativeObjectKeys(child, []string{"id", "status"}, []string{"sessionFile"}); err != nil {
			return incompatible("invalid local mesh child fields")
		}
	}
	return nil
}
func nativeSemantics(f nativeFrame) error {
	switch f.T {
	case "roster":
		seen := make(map[int]bool, len(f.Peers))
		for _, peer := range f.Peers {
			if seen[peer.PID] {
				return incompatible("invalid local mesh roster identity")
			}
			seen[peer.PID] = true
		}
	case "deliver":
		if f.ID == "" || len(f.ID) > 256 {
			return incompatible("invalid local mesh delivery")
		}
	case "receipt":
		if f.ID == "" || len(f.ID) > 256 || !f.Receipt.validOutcome() {
			return incompatible("invalid local mesh receipt outcome")
		}
	}
	return nil
}
