# omp-bridge

omp-bridge links the local agent meshes of two [oh-my-pi](https://github.com/can1357/oh-my-pi)
(OMP) installations on different machines, so terminal OMP sessions on one host can
discover and message sessions on the other with OMP's own `agent://` addressing.

It is a small, on-demand Go program: you run it in a terminal while you need the
link, and stop it when you are done. It installs no service, opens no listening
port, changes no OMP or SSH settings, and uses an SSH connection you already have.

Status: experimental v0.2.0. Expect breaking changes between releases.

## How it works

```mermaid
flowchart LR
    subgraph laptop
        LS["OMP sessions"] <--> LD["OMP daemon<br/>(local Unix socket)"]
        LD <--> LB["omp-bridge<br/>-name laptop -peer desktop"]
    end
    subgraph desktop
        RB["omp-bridge<br/>-name desktop -peer laptop"] <--> RD["OMP daemon<br/>(local Unix socket)"]
        RD <--> RS["OMP sessions"]
    end
    LB <-- "ssh -T: framed stdin/stdout stream" --> RB
```

- Each bridge connects to its own host's existing per-user OMP daemon. It reads the
  daemon token locally and never sends it over the link.
- For every session on the far side, the bridge registers a proxy in the local
  mesh. Proxies are small `/bin/cat` worker processes, so each remote session gets
  a local PID.
- Remote sessions show up in `agent://peers?all` with the title `[desktop] <title>`
  under the synthetic project `omp-bridge://desktop`. Address them with native
  `write` to `agent://PID` or `agent://PID/Child`. Replies arrive from the proxy PID
  that represents the sending session on your side.
- Only session titles, status, last activity and child agent IDs and status cross
  the link for discovery. Message bodies cross only when explicitly written to an
  advertised PID. Transcripts, files, remote paths, RPC and model credentials never
  cross.

## Compatibility

| Component | Supported |
| --- | --- |
| OMP | stable releases >=19.5.1, terminal sessions, subject to the native protocol checks below |
| OMP builds tested at release time | 19.5.1 and 19.6.0; either may run on either host |
| OMP native protocols | daemon protocol 1, agents mesh 3, local Unix daemon only |
| Bridge protocol | v3; upgrade **both endpoints** together (v0.1.0/v2 cannot connect) |
| Operating systems | Linux and macOS, amd64 and arm64 |

An untested stable OMP release may connect only when its daemon and mesh protocols
are compatible; each endpoint warns once per link, not once per proxy. This is
not a promise that future OMP releases work. Prereleases, malformed versions,
versions below 19.5.1, incompatible protocols and malformed handshakes are refused.
An optional decimal build stamp (`+123`) is accepted. Authentication and transport
failures remain distinct from incompatibility. Windows and `OMP_DAEMON_TCP` are
unsupported. No OMP settings are changed.

The daily and manually runnable [Compatibility workflow](https://github.com/yasen-pavlov/omp-bridge/actions/workflows/compatibility.yml)
tests newly published stable releases on Linux x64 and macOS arm64, including
same-version and bidirectional latest/previous/floor pairs. Its public
[compatibility matrix](https://github.com/yasen-pavlov/omp-bridge/issues?q=is%3Aissue+%22OMP+compatibility+matrix%22)
records results and links to failures. The latest release is always included;
older untested or failed targets use a bounded, fairly rotating backlog rather
than rerunning all history daily. Each run selects at most six targets; the
report shows the latest 20 while retaining all passing results. Recovered failure
issues are closed. After a fix, use **Actions → Compatibility → Run workflow**:
leave the optional `target` input empty to retest latest, or enter a historical
stable OMP version to retest it as well. A green result covers only the versions
and platforms actually tested.

GitHub may disable public-repository scheduled workflows after 60 days of
repository inactivity. Watch for its disabled-workflow email, or check
**Actions → Compatibility** for the disabled banner and latest scheduled run.
Use **Enable workflow** there to resume scheduling, then **Run workflow** to
request an immediate check. There is no artificial keepalive. See
[Development](#development) for isolated smoke tests.

## Install

Install omp-bridge on both hosts. Besides OMP it needs only the system `/bin/cat`,
and the system OpenSSH client at `/usr/bin/ssh` on the host that starts the link.

For the v3 upgrade, update both endpoints together: install the SSH remote side
first, then the initiating side. An older bridge may close before sending any
version information; EOF before the handshake is not proof of protocol mismatch.

### From a release

Releases provide `omp-bridge_<os>_<arch>.tar.gz` for `linux` and `darwin` on
`amd64` and `arm64`, plus `SHA256SUMS`. Each archive contains `omp-bridge`,
`LICENSE`, `NOTICE`, `README.md` and `GO-LICENSE`.

The steps run in a subshell that stops at the first failure, in a fresh private
directory, so a failed download or checksum never reaches the install step:

```sh
(
  set -eu
  version=v0.2.0
  os=linux      # or darwin
  arch=amd64    # or arm64
  file="omp-bridge_${os}_${arch}.tar.gz"
  base="https://github.com/yasen-pavlov/omp-bridge/releases/download/$version"
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  cd "$work"
  curl -fsSLO "$base/$file"
  curl -fsSLO "$base/SHA256SUMS"
  grep " $file\$" SHA256SUMS > "$file.sha256"
  if [ "$(uname)" = Darwin ]; then
    shasum -a 256 -c "$file.sha256"
  else
    sha256sum -c "$file.sha256"
  fi
  tar -xzf "$file"
  mkdir -p ~/.local/bin
  install -m 0755 omp-bridge ~/.local/bin/omp-bridge
)
```

Release tags are signed Git tags. The binaries themselves are not code-signed:
macOS builds have no Developer ID signature or notarization (arm64 builds carry
only the Go linker's ad-hoc signature).

### From source

Requires Go 1.23 or newer and only the standard library.

```sh
git clone https://github.com/yasen-pavlov/omp-bridge.git
cd omp-bridge
CGO_ENABLED=0 go build -trimpath -o omp-bridge .
```

The module path is not a fetchable import path, so `go install ...@latest` does not
work; build from a clone.

## Usage

Prerequisites on both hosts:

- A terminal OMP session is running, so the per-user OMP daemon is up. The bridge
  never starts a daemon; when the daemon goes away, the bridge exits.
- `task.crossInstance` is enabled (stock default). Messaging subagents also needs
  `task.peerMessaging` (stock default). If you turned them off:
  `omp config set task.crossInstance true`.
- From the starting host, `/usr/bin/ssh desktop true` works without any prompt,
  with the host key already in `known_hosts`. The bridge always runs
  `/usr/bin/ssh`, never an `ssh` found on `PATH`.

Start the link from the laptop, in a spare terminal:

```sh
omp-bridge -name laptop -peer desktop -ssh desktop -remote /home/you/.local/bin/omp-bridge
```

`-name` labels this host, `-peer` the host you expect on the other end; both ends
check each other's labels. `-ssh` takes a host alias or `user@host`, for example
`desktop.example.com`. `-remote` is the absolute path of omp-bridge on the far host,
spelled out because `~` would expand on the local host: replace `/home/you` with
the far account's home directory (`/Users/you` on macOS). Without `-remote` the
far side runs `omp-bridge` from the non-interactive SSH `PATH`, which often lacks
`~/.local/bin`. The far side is started as
`omp-bridge -name desktop -peer laptop`.

Then, in an OMP session on the laptop, read `agent://peers?all` to find the
`[desktop] ...` entries and `write` to their `agent://PID`. Delivery, progress
reporting and wake limits are OMP's own.

Without `-ssh`, omp-bridge speaks the link protocol on stdin/stdout. That is the
mode the SSH partner runs in; it can also be used over another trusted
full-duplex stream.

Run `omp-bridge -help` for the full reference, including all limits.

### Status and troubleshooting

On either host, using the same daemon-directory environment as the bridge:

```sh
omp-bridge status
omp-bridge doctor
omp-bridge status --json
omp-bridge doctor --json
```

`status` reads local monitoring files only. `doctor` also authenticates to the
existing **local** Unix daemon to check its version and protocols, even when the
link is down; it never starts a daemon, attaches to the mesh, contacts the other
host or sends chat. Neither command changes files or starts SSH. Both exit
nonzero for a disconnected or broken link. For ordinary offline/SSH failures,
check both terminal OMP sessions and SSH, then rerun the link once the old bridge
has stopped. A running bridge that is still connecting, or has stale monitoring
data after wake, should be allowed to refresh or stopped before starting another.
Status follows the bridge's heartbeat view after wake; recovery or timeout can
take about 35 seconds.

For a local daemon `incompatible` check, use a compatible OMP build or a newer
bridge release. If the local daemon check is fine, run `doctor` on the other host
and check its OMP and bridge protocols; changing bridge protocols requires
upgrading both endpoints together. For `configuration`, check both host labels,
any forced command and shell banners written to stdout, as well as local daemon
configuration. Unknown stable OMP releases are not themselves a failure or an alert.

Both formats report bridge version/protocol, configured host labels, daemon
builds and tested flags, daemon/mesh protocols, session counts, freshness and a
recent failure code. JSON uses schema `1`, with `state`, `live`, `fresh`,
`bridge_version`, `bridge_protocol`, `hosts`, `local_daemon`, `remote_daemon`,
`counts`, `updated_at`, `failure` and optional `recent_failure`; `doctor` adds
entries to `checks`. `updated_at` is null before any snapshot exists. `running`
reports a held lock and live bridge PID independently of freshness; `live`
also requires a fresh snapshot. A running bridge may have state `connecting`
or `stale` and failure `ok`, but still exits nonzero until connected and fresh.
Failure codes are `ok`, `stopped`, `unavailable`, `auth`,
`transport`, `configuration` and `incompatible`. JSON stdout contains only the
report, including on failure; errors go to stderr.

The daemon runtime directory holds owner-only `omp-bridge-status.json` (atomic
snapshot), `omp-bridge-events.jsonl` and one rotated `.jsonl.1` file, each event
file bounded to 32 KiB. Events contain only timestamps and fixed event/reason
codes. Snapshots contain configured labels, protocol/version information,
counts and the bridge process PID, never chat, session titles/IDs, usernames,
paths, tokens or raw error text. Roster updates are coalesced to at most one
write per second, steady-state updates to one per ten seconds; lifecycle
transitions write immediately. Diagnostics storage failure never breaks a link.
A connected snapshot alone is not proof of a link: status requires a held bridge
lock, a live bridge PID and a snapshot no older than 35 seconds.

Desktop compatibility alerts are opt-in:

```sh
omp-bridge -name laptop -peer desktop -ssh desktop -notify
```

Under SSH, `-notify` is forwarded as the fixed `OMP_BRIDGE_NOTIFY=1` environment
setting via `/usr/bin/env`; SSH forced commands must still opt in themselves.
Only actual protocol/schema incompatibility triggers an alert, potentially on
both hosts because the partner also receives a typed refusal; sleep, ordinary SSH
failure, wrong labels, shell banners and untested releases do not trigger alerts.
Alerts use the fixed system `notify-send` on
Linux (falling back to the user's `/run/user/UID/bus` for SSH) or `osascript` on
macOS, with static text and a two-second timeout. Delivery is best effort; a
desktop session and its notification permissions must be available. The private
`omp-bridge-notified` marker deduplicates alerts across supervisor restarts and
is cleared after a healthy connection. No service is installed.

### Lifecycle

- The link lives exactly as long as the foreground process. Stop it with Ctrl-C;
  both sides withdraw their proxies and exit.
- Any failure (wrong peer, unsupported version, malformed input, daemon restart,
  link loss, backpressure) withdraws all proxies and exits. Rerun the command to
  reconnect. There is no reconnect loop, offline queue or replay.
- One bridge per daemon. A lock file, `omp-bridge.lock`, stays in the daemon's
  runtime directory.
- The bridge respects `OMP_DAEMON_DIR`, `XDG_STATE_HOME` and `PI_CONFIG_DIR` like
  stock OMP. If the far host needs `OMP_DAEMON_DIR`, point `-remote` at a wrapper
  script that exports it and execs omp-bridge; shell profiles are not guaranteed
  to run for SSH commands.

## Trust model and risks

omp-bridge is native two-way messaging, not a sandbox. Linking two hosts means:

- Anyone who controls either host's account, or the SSH transport, can send
  messages that agents on the other host read and may act on. Only link hosts and
  accounts you trust equally.
- Session titles, status and activity times of every session on each host become
  visible to the other host's sessions.
- An SSH key that can log in on the far host normally grants a full shell, not
  just the bridge.

The bridge itself always runs `/usr/bin/ssh`. A `ProxyJump` or `ProxyCommand` in
your SSH configuration can still run other programs. The SSH client runs with
`BatchMode=yes`, `StrictHostKeyChecking=yes`, `UpdateHostKeys=no`, all forwarding
off, no connection sharing and no local commands. It uses your existing SSH
configuration and authentication and never modifies it.

To limit what the link's key can do, give it a dedicated key with a forced command
on the far host, in `~/.ssh/authorized_keys`:

```text
restrict,command="exec /home/you/.local/bin/omp-bridge -name desktop -peer laptop" ssh-ed25519 AAAA... omp-bridge
```

and a matching alias on the starting host, in `~/.ssh/config`:

```text
Host desktop-bridge
    HostName desktop.example.com
    IdentityFile ~/.ssh/omp_bridge_ed25519
    IdentitiesOnly yes
```

Then start with `omp-bridge -name laptop -peer desktop -ssh desktop-bridge`. The
forced command ignores the requested command, so its labels must match the ones
you start with. To enable alerts on that endpoint, add `-notify` to the forced
command itself; forwarding the option from the starting host cannot override a
forced command. This setup is not exercised by CI.

## Limitations

- Remote sessions are messaging targets only: proxy `sessionFile` is null, so
  transcript and output reads, RPC and remote model controls are not available.
- Receipts time out after 25 seconds. An unconfirmed message may still have been
  delivered; messages are never retried automatically.
- Stock OMP addresses sessions by PID. After `/new`, `/resume`, `/move`, a
  reconnect or PID reuse, old addresses can go stale or point elsewhere. Rediscover
  peers instead of caching addresses.
- Limits: 128 sessions per side, 256 advertised children per session, 1024 pending
  messages per direction, 1 MiB link frames. Larger messages are refused.
- Heartbeats run every 10 seconds; the link closes after 35 seconds of silence.

## Development

```sh
gofmt -l .
go vet ./...
go test -race ./...
```

`smoke/check.py` (Python 3.10+, standard library only) is a black-box test against
real stock OMP. It starts two isolated OMP instances with temporary home, config
and daemon directories and a scripted localhost model, links them with the bridge,
and checks discovery, delivery, replies, subagent addressing and cleanup. It does
not touch your OMP settings, sessions or credentials.

```sh
go build -o /tmp/omp-bridge .
python3 smoke/check.py /tmp/omp-bridge --omp /absolute/path/to/omp
python3 smoke/check.py /tmp/omp-bridge --omp /absolute/path/to/latest-omp --other-omp /absolute/path/to/previous-omp
```

`python3 smoke/check.py --help` also describes a two-host run over SSH.

### Releases

Maintainers release by pushing a signed annotated tag `vX.Y.Z`. The release
workflow verifies the tag, runs the tests, builds the four archives with
`CGO_ENABLED=0`, `-trimpath` and `-buildvcs=false`, and publishes them with
`SHA256SUMS` as a GitHub prerelease. To build the same archives locally without
publishing anything:

```sh
bash scripts/package.sh /absolute/path/to/empty-output-dir
```

## License

MIT; see [LICENSE](LICENSE). Third-party notices and provenance are in
[NOTICE](NOTICE).
