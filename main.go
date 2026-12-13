// omp-bridge is an opt-in, transient adapter for stock OMP 19.5.1/19.6.0's
// local native mesh. It starts no OMP instance, daemon, listener or service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

const bridgeCommand = "omp-bridge"

const helpText = `Usage:
  omp-bridge -name HOST -peer OTHER
  omp-bridge -name HOST -peer OTHER -ssh DEST [-remote /absolute/omp-bridge]

Both ends require an existing stock OMP 19.5.1 or 19.6.0 local Unix daemon
(daemon protocol 1, agents mesh 3); these two releases may differ across hosts.
The private v2 bridge handshake identity remains 19.6.0 on both endpoints.
Build: go build -o /tmp/omp-bridge .
The first form uses stdin/stdout as one trusted full-duplex framed stream.
The second runs the symmetric partner using ssh -T (default remote command:
omp-bridge). Install/copy this binary yourself on each host. For example, from
Mac: omp-bridge -name mac -peer desktop -ssh desktop -remote /tmp/omp-bridge
Remote wrappers may set OMP_DAEMON_DIR before exec; ordinary shell/profile
initialization is not guaranteed. SSH uses existing authentication and known
host keys, refuses prompts/unknown hosts, disables forwards and host-key updates.
The local SSH client is always /usr/bin/ssh on Linux and macOS.
This program changes no SSH configuration and installs no permanent service.

Each real remote session becomes a local worker PID in agent://peers?all,
with title [HOST] <title>. Address agent://PID or agent://PID/Child using native
write; replies identify the originating session's opposite proxy PID. Native
IRC delivery, progress and receiving OMP wake budgets remain in control.
Both OMP sessions must enable task.crossInstance; subagent messaging also
requires task.peerMessaging. No settings are changed automatically.

Safety and deliberate limits:
  * Trust both endpoints and the transport. This is native two-way messaging,
    not a sandbox: recipient models may act on the messages they receive.
  * Local daemon token is read only; never transmitted. No RPC, transcripts,
    files, remote paths or model credentials are exposed over this link.
    Only title/status/activity and child IDs/status cross for discovery;
    messages are forwarded only when explicitly sent to an advertised PID.
  * Proxy sessionFile is null (including children); transcript/output reads
    and remote model controls are not supported. Use native write for chat.
    Remote projects are grouped under synthetic omp-bridge://HOST.
  * One link per daemon; OMP_DAEMON_DIR and stock XDG_STATE_HOME/PI_CONFIG_DIR
    locations are respected. OMP_DAEMON_TCP is deliberately unsupported.
  * Wrong peer, version mismatch, malformed input, daemon churn, link loss,
    capacity/backpressure or worker failure withdraws all proxies and exits.
    Rerun to reconnect; there is no replay, offline queue or reconnect loop.
  * 128 sessions/side, 256 advertised children/session, 1024 pending messages/
    direction. Local titles are trimmed to 512 UTF-8 bytes; invalid, duplicate
    and excess child records are omitted. Foreign metadata stays strict.
  * Wire frames are limited to 1 MiB; native input is bounded at 16 MiB.
    Within that input bound, messages too large after JSON escaping are
    refused, not replayed; other sessions remain connected. Input frames over
    their framing bound close the link, as does malformed input.
    Receipts time out after 25 seconds; unconfirmed is NOT proof of non-delivery.
    Receiver failure details are generalized to avoid leaking local paths.
    Never automatically retry a message.
  * Both ends heartbeat every 10 seconds and expire after 35 seconds of peer
    silence. Queue backpressure waits at most 10 seconds; socket writes use a
    5-second deadline. Scheduling and waits can delay expiry. Handshake allows
    30 seconds for SSH connection/authentication and remote startup.
  * Dedicated PID workers use the system /bin/cat with minimal environment,
    no model or daemon credentials; they exit when the parent pipe closes.
  * Observed /new, /resume, /move and PID changes rotate opaque incarnations.
    Messages already injected cannot be recalled. Stock OMP has PID-only
    addressing: races before an identity update is observed remain possible.
    This bridge never assigns a retired PID to another proxy within a link
    (allocation reuse exits). Stock PID reuse by unrelated local sessions,
    or after reconnect/bridge exit, can still make old URLs stale/unrelated:
    rediscover peers and do not cache addresses.
  * Stderr has diagnostics only, no message bodies. Stdout is wire-only.
    Ctrl-C/EOF tears down workers and native registrations. A private flock
    inode omp-bridge.lock remains in the existing daemon runtime directory.
`

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'" }

var sshDestination = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.@:-]{0,254}$`)

func sshArguments(dest, remote, name, peer string) ([]string, error) {
	if !sshDestination.MatchString(dest) {
		return nil, errors.New("invalid SSH destination (use a configured host alias)")
	}
	if remote != bridgeCommand && !filepath.IsAbs(remote) {
		return nil, errors.New("-remote must be an absolute executable path")
	}
	if strings.ContainsAny(remote, "\x00\r\n") {
		return nil, errors.New("invalid remote executable path")
	}
	// A single quoted remote command is necessary: SSH always uses the account
	// shell for commands, even when invoked with a Go argv slice.
	command := "exec " + shellQuote(remote) + " -name " + shellQuote(peer) + " -peer " + shellQuote(name)
	return []string{"-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no", "-o", "ClearAllForwardings=yes", "-o", "ForwardAgent=no", "-o", "ForwardX11=no", "-o", "PermitLocalCommand=no", "-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=2", "--", dest, command}, nil
}
func execute(args []string) error {
	fs := flag.NewFlagSet(bridgeCommand, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	name := fs.String("name", "", "this endpoint's hostname label")
	peer := fs.String("peer", "", "expected opposite endpoint's hostname label")
	dest := fs.String("ssh", "", "start the partner over noninteractive SSH")
	remote := fs.String("remote", bridgeCommand, "remote executable (absolute path)")
	fs.Usage = func() { fmt.Fprint(os.Stderr, helpText) }
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 || !hostName.MatchString(*name) || !hostName.MatchString(*peer) || *name == *peer {
		return errors.New("supply distinct -name and -peer host labels; see -help")
	}
	if *dest == "" && *remote != bridgeCommand {
		return errors.New("-remote requires -ssh")
	}
	if os.Getenv("OMP_DAEMON_TCP") != "" {
		return errors.New("OMP_DAEMON_TCP is unsupported; use the existing Unix daemon")
	}
	dir, err := daemonDirectory()
	if err != nil {
		return errors.New("cannot resolve daemon directory")
	}
	lock, err := lockDaemon(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	// A broken stdout must return EPIPE through the cleanup path, rather than
	// take Go's default SIGPIPE exit for fd 1 before native withdrawal.
	signal.Ignore(syscall.SIGPIPE)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer cancel()
	var in io.Reader = os.Stdin
	var out io.Writer = os.Stdout
	if *dest != "" {
		argv, err := sshArguments(*dest, *remote, *name, *peer)
		if err != nil {
			return err
		}
		cmd := exec.Command("/usr/bin/ssh", argv...)
		cmd.Stderr = os.Stderr
		input, err := cmd.StdinPipe()
		if err != nil {
			return err
		}
		output, err := cmd.StdoutPipe()
		if err != nil {
			input.Close()
			return err
		}
		if err = cmd.Start(); err != nil {
			input.Close()
			output.Close()
			if errors.Is(err, os.ErrNotExist) {
				return errors.New("SSH requires /usr/bin/ssh; install the OpenSSH client at that path")
			}
			return errors.New("cannot execute /usr/bin/ssh; check the OpenSSH client installation and permissions")
		}
		defer stopSSH(cmd, input, output)
		in = output
		out = input
	}
	return runBridge(ctx, *name, *peer, dir, in, out)
}

// Close the partner's stdin first so it can withdraw its proxies and exit.
// Do not use CommandContext here: its cancellation would bypass this grace.
func stopSSH(cmd *exec.Cmd, input, output io.Closer) {
	input.Close()
	defer output.Close()
	done := make(chan struct{})
	go func() { cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		cmd.Process.Kill()
		<-done
	}
}

func main() {
	if err := execute(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, bridgeCommand+":", err)
		os.Exit(1)
	}
}
