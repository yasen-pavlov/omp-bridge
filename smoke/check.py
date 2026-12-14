#!/usr/bin/env python3
"""Black-box stable OMP >=19.5.1 bridge gate; Python 3.10+ standard library only."""

import argparse
import collections
import contextlib
import http.server
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid

STABLE_VERSION = re.compile(
    r"omp/((0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*))(?:\+[0-9]+)?", re.ASCII)
MAX_LINE = 8 * 1024 * 1024
SSH_OPTIONS = ["-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
               "-oUpdateHostKeys=no", "-oForwardAgent=no", "-oPermitLocalCommand=no",
               "-oControlPath=none", "-oClearAllForwardings=yes", "-oConnectTimeout=10",
               "-oServerAliveInterval=5", "-oServerAliveCountMax=2"]


class Failure(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


def executable(value):
    # Resolve before HOME changes: Tern's omp launcher can be a home-relative symlink.
    found = shutil.which(value)
    require(found is not None, "Executable not found: " + value)
    return str(Path(found).resolve(strict=True))


def fixture_version(output):
    match = STABLE_VERSION.fullmatch(output)
    require(match is not None, "Fixture requires a stable stock OMP version")
    require(tuple(map(int, match[1].split("."))) >= (19, 5, 1),
            "Fixture requires stable stock OMP >=19.5.1")
    return output.removeprefix("omp/")


def send(stream, value):
    stream.write(json.dumps(value, separators=(",", ":")).encode() + b"\n")
    stream.flush()


def stop_process(process, grace=3):
    if process is None:
        return
    # Every directly managed process has its own session/process group. Never use
    # name-based killing or inspect another user's daemon/session registry.
    if process.poll() is None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=grace)
    for stream in (process.stdin, process.stdout, process.stderr):
        if stream is not None:
            stream.close()


class JsonProcess:
    """Drain RPC/fixture output continuously; waits are bounded and correlated."""

    def __init__(self, argv, *, env=None, cwd=None, timeout=30):
        self.timeout = timeout
        self.events = []
        self.condition = threading.Condition()
        self.error = None
        self.stderr = collections.deque(maxlen=20)
        self.process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, env=env, cwd=cwd,
                                        start_new_session=True)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        threading.Thread(target=self._drain_errors, daemon=True).start()

    def _drain_errors(self):
        try:
            while True:
                line = self.process.stderr.readline(MAX_LINE + 1)
                if not line:
                    return
                # Not automatically printed: OMP errors can include request context.
                self.stderr.append(line[:4096])
        except (OSError, ValueError):
            pass

    def _read(self):
        try:
            while True:
                line = self.process.stdout.readline(MAX_LINE + 1)
                if not line:
                    raise Failure("Child closed its JSON output")
                require(len(line) <= MAX_LINE, "Child JSON frame exceeds bound")
                event = json.loads(line)
                require(isinstance(event, dict), "Child emitted a non-object JSON frame")
                with self.condition:
                    require(len(self.events) < 20000, "Child event bound exceeded")
                    self.events.append(event)
                    self.condition.notify_all()
        except (OSError, ValueError, Failure) as error:
            with self.condition:
                self.error = error
                self.condition.notify_all()

    def mark(self):
        with self.condition:
            return len(self.events)

    def wait(self, predicate, *, start=0, timeout=None):
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        with self.condition:
            while True:
                for event in self.events[start:]:
                    if event.get("type") == "fixture_error":
                        raise Failure("Fixture: " + event.get("error", "unknown error"))
                    if predicate(event):
                        return event
                start = len(self.events)
                if self.error:
                    raise Failure(str(self.error))
                remaining = deadline - time.monotonic()
                require(remaining > 0, "Timed out waiting for child response/event")
                self.condition.wait(remaining)

    def command(self, kind, **fields):
        identity = uuid.uuid4().hex
        start = self.mark()
        send(self.process.stdin, dict(type=kind, id=identity, **fields))
        answer = self.wait(lambda e: e.get("id") == identity and e.get("type") == "response",
                           start=start)
        require(answer.get("success") is True,
                "Command failed: " + kind + ": " + str(answer.get("error", "unknown")))
        return answer.get("data")

    def close(self, grace=3):
        stop_process(self.process, grace=grace)
        self.reader.join(timeout=1)


def clean_environment(root, omp):
    home = root / "home"
    agent = home / ".omp" / "agent"
    paths = {"HOME": home, "TMPDIR": root / "tmp", "XDG_CONFIG_HOME": root / "config",
             "XDG_DATA_HOME": root / "data", "XDG_STATE_HOME": root / "state",
             "XDG_CACHE_HOME": root / "cache", "XDG_RUNTIME_DIR": root / "run",
             "OMP_DAEMON_DIR": root / "d", "PI_NATIVES_DIR": root / "native"}
    for path in [*paths.values(), agent]:
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
    # No inherited PI/OMP, credentials, proxy, extension, telemetry, SSH, Bun or
    # provider variables. Absolute omp is already resolved. XDG stays under root
    # on macOS too, where HOME alone is insufficient for all native caches.
    env = {"PATH": os.path.dirname(omp) + os.pathsep + os.defpath,
           "LANG": "C.UTF-8", "TERM": "dumb", "SHELL": "/bin/sh",
           "PI_CONFIG_DIR": ".omp", "PI_CODING_AGENT_DIR": str(agent),
           "OMP_PROFILE": "", "PI_PROFILE": "", "OTEL_SDK_DISABLED": "true",
           "OMP_DAEMON_IDLE_GRACE_MS": "600000", "NO_PROXY": "*"}
    env.update({key: str(path) for key, path in paths.items()})
    return env, agent


class ScriptedModel(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, nonce):
        self.nonce = nonce
        self.lock = threading.Lock()
        self.plans = {}
        self.replied = set()
        self.observed = []
        self.problem = None
        super().__init__(("127.0.0.1", 0), ModelHandler)

    def reply(self, body):
        require(body.get("model") == "scripted", "Unexpected model requested")
        # Auto-title/auxiliary calls have no tools and cannot consume a plan.
        if not body.get("tools"):
            return {"content": "Smoke fixture"}, "stop"
        messages = body.get("messages", [])
        users = [text_content(m.get("content", "")) for m in messages if m.get("role") == "user"]
        latest = users[-1] if users else ""
        with self.lock:
            action = None
            for marker, plan in self.plans.items():
                if marker in latest:
                    action = plan.popleft() if plan else {"text": "IDLE"}
                    break
            if action is None:
                # Derive reply address from the real stock IRC envelope, never a
                # synthesized mesh event or the harness's expected peer PID.
                for ping_prefix, pong_prefix in (
                        ("BRIDGE_PING_", "BRIDGE_PONG_"),
                        ("BRIDGE_CHILD_PING_", "BRIDGE_CHILD_PONG_")):
                    ping = ping_prefix + self.nonce
                    if ping not in latest or ping in self.replied:
                        continue
                    sender = re.search(r"Incoming IRC message from agent `(\d+(?:/[^`]+)?)`", latest)
                    require(sender is not None, "Wake lacks native IRC sender address")
                    self.replied.add(ping)
                    action = {"tool": "write", "args": {
                        "path": "agent://" + sender.group(1),
                        "content": pong_prefix + self.nonce}}
                    self.observed.append({"wake": True, "sender": sender.group(1), "ping": ping})
                    break
                if action is None:
                    action = {"text": "IDLE"}
            if "tool" not in action:
                return {"content": action.get("text", "IDLE")}, "stop"
            names = [tool.get("function", {}).get("name") for tool in body["tools"]]
            require(action["tool"] in names, "Native tool unavailable: " + action["tool"])
            self.observed.append({"tool": action["tool"], "args": action["args"]})
            return {"tool_calls": [{"index": 0, "id": "call_" + uuid.uuid4().hex,
                                    "type": "function", "function": {
                                        "name": action["tool"],
                                        "arguments": json.dumps(action["args"])}}]}, "tool_calls"


class ModelHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        payload = json.dumps({"object": "list", "data": [{"id": "scripted", "object": "model"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self):
        try:
            require(self.path == "/v1/chat/completions", "Unexpected model endpoint")
            size = int(self.headers.get("Content-Length", "0"))
            require(0 < size <= MAX_LINE, "Model request exceeds bound")
            delta, finish = self.server.reply(json.loads(self.rfile.read(size)))
            identity = "chatcmpl-" + uuid.uuid4().hex
            base = {"id": identity, "object": "chat.completion.chunk", "created": 1,
                    "model": "scripted"}
            chunks = [dict(base, choices=[{"index": 0, "delta": dict(role="assistant", **delta),
                                          "finish_reason": None}]),
                      dict(base, choices=[{"index": 0, "delta": {}, "finish_reason": finish}],
                           usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15})]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            for chunk in chunks:
                self.wfile.write(b"data: " + json.dumps(chunk).encode() + b"\n\n")
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        except (Failure, ValueError, OSError) as error:
            self.server.problem = str(error)
            with contextlib.suppress(OSError):
                self.send_error(400, "Scripted model rejected request")


def text_content(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(block.get("text", "") for block in content if isinstance(block, dict))
    return ""


class Fixture:
    def __init__(self, args):
        self.args = args
        self.root = Path(tempfile.mkdtemp(prefix="omp-bridge-smoke-", dir="/tmp"))
        self.rpc = None
        self.daemon = None
        self.bridge = None
        self.model = None
        self.guard = None
        self.guards = []
        self.guard_lock = threading.Lock()
        self.closing = False
        self.logs = []

    def start(self):
        staged_omp = Path(self.args.bridge).parent / "omp"
        omp = executable(self.args.omp or os.environ.get("OMP_BIN") or
                         (str(staged_omp) if staged_omp.exists() else "omp"))
        self.bridge_bin = executable(self.args.bridge)
        self.env, agent = clean_environment(self.root, omp)
        self.cwd = self.root / "project"
        self.cwd.mkdir(mode=0o700)
        result = subprocess.run([omp, "--version"], env=self.env, cwd=self.cwd,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)
        version_output = result.stdout.decode().strip()
        require(result.returncode == 0, "Stock OMP version command failed")
        self.version = fixture_version(version_output)
        self.model = ScriptedModel(self.args.nonce)
        threading.Thread(target=self.model.serve_forever, daemon=True).start()
        model_config = {"providers": {"smoke": {
            "baseUrl": "http://127.0.0.1:%s/v1" % self.model.server_port,
            "api": "openai-completions", "auth": "none", "models": [{
                "id": "scripted", "name": "Scripted smoke", "reasoning": False,
                "input": ["text"], "contextWindow": 128000, "maxTokens": 4096,
                "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0}}]}}}
        # JSON is a YAML subset. No third-party YAML module is needed.
        (agent / "models.yml").write_text(json.dumps(model_config))
        # A stock task-agent definition, scoped to this temporary profile. Pin
        # its model and tools so the named-child probe cannot select a provider
        # or perform work outside the scripted native messaging exchange.
        agents = agent / "agents"
        agents.mkdir(mode=0o700)
        (agents / "smoke.md").write_text(
            "---\nname: smoke\ndescription: Isolated bridge smoke child\n"
            "model: smoke/scripted\ntools: [read, write]\nblocking: true\n"
            "memory: false\n---\nReturn IDLE until a bridge smoke message arrives.\n")
        settings = {"modelRoles": {role: "smoke/scripted" for role in (
            "default", "smol", "slow", "tiny", "commit", "plan", "task")},
            "memory": {"backend": "off"}, "task": {
                "crossInstance": True, "peerMessaging": True, "maxRecursionDepth": 1,
                "batch": True},
            "retry": {"maxRetries": 0}, "telemetry": {"otlpExportEnabled": False},
            "update": {"auto": False}}
        (agent / "config.yml").write_text(json.dumps(settings))
        self.daemon = self.spawn([omp, "__omp_worker_daemon"], "daemon")
        self.daemon_ready()
        self.rpc = JsonProcess([omp, "--mode", "rpc", "--model", "smoke/scripted",
                                "--tools", "read,write,task", "--no-title", "--no-extensions",
                                "--no-skills", "--no-rules", "--no-context-files", "--no-lsp",
                                "--no-spotlight", "--offline", "--no-ui", "--auto-approve"],
                               env=self.env, cwd=self.cwd, timeout=self.args.timeout)
        state = self.rpc.command("get_state")
        require(state.get("model", {}).get("provider") == "smoke" and
                state.get("model", {}).get("id") == "scripted", "Wrong fixture model selected")
        self.rpc.command("set_event_filter", events=["agent_start", "agent_end",
                         "tool_execution_end", "message_end"])
        self.rpc.command("set_session_name", name="smoke-" + self.args.name)
        self.guard = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.guard.bind(str(self.root / "g"))
        self.guard.listen(4)
        self.guard.settimeout(0.2)
        threading.Thread(target=self.accept_guards, daemon=True).start()
        endpoint_state = {"env": self.env, "cwd": str(self.cwd), "bridge": self.bridge_bin}
        (self.root / "endpoint.json").write_text(json.dumps(endpoint_state))
        wrapper = self.root / "endpoint"
        wrapper.write_text("#!/bin/sh\nexec " + shlex.join([
            sys.executable, "-I", str(Path(__file__).resolve()), "--endpoint", str(self.root)]) + ' "$@"\n')
        wrapper.chmod(0o700)
        return {"version": self.version, "build": self.build, "pid": self.rpc.process.pid,
                "wrapper": str(wrapper), "root": str(self.root), "platform": sys.platform}

    def spawn(self, argv, label, *, env=None):
        log = open(self.root / (label + ".stderr"), "wb")
        self.logs.append(log)
        return subprocess.Popen(argv, env=self.env if env is None else env, cwd=self.cwd,
                                start_new_session=True, stdin=subprocess.PIPE,
                                stdout=subprocess.DEVNULL, stderr=log)

    def daemon_ready(self):
        deadline = time.monotonic() + self.args.timeout
        while time.monotonic() < deadline:
            require(self.daemon.poll() is None, "Isolated daemon exited before readiness")
            token_path = Path(self.env["OMP_DAEMON_DIR"]) / "token"
            sockets = [p for p in token_path.parent.iterdir() if stat.S_ISSOCK(p.stat().st_mode)]
            if token_path.exists():
                for endpoint in sockets:
                    try:
                        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                            conn.settimeout(1)
                            conn.connect(str(endpoint))
                            with conn.makefile("rwb", buffering=0) as stream:
                                send(stream, {"v": 1, "token": token_path.read_text().strip(),
                                              "client": {"pid": os.getpid(), "build": self.version, "exe": []}})
                                welcome = json.loads(stream.readline(MAX_LINE))
                                identity = welcome.get("daemon", {})
                                build = fixture_version("omp/" + identity.get("build", ""))
                                require(build.split("+", 1)[0] == self.version.split("+", 1)[0],
                                        "Isolated daemon build does not match fixture executable " + self.version)
                                self.build = build
                                require(identity.get("pid") == self.daemon.pid,
                                        "Daemon handshake reached an unowned process")
                                send(stream, {"id": "ready", "op": "ping"})
                                reply = json.loads(stream.readline(MAX_LINE))
                                if reply.get("ok") is True:
                                    return
                    except (OSError, ValueError):
                        continue
            threading.Event().wait(0.05)
        raise Failure("Isolated daemon handshake timed out")

    def accept_guards(self):
        while not self.closing:
            try:
                connection, _ = self.guard.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self.guard_lock:
                if self.closing:
                    connection.close()
                else:
                    self.guards.append(connection)

    def scripted(self, actions):
        marker = "SMOKE_STEP_" + uuid.uuid4().hex
        with self.model.lock:
            self.model.plans[marker] = collections.deque(actions)
        start = self.rpc.mark()
        self.rpc.command("prompt", message=marker)
        result = self.rpc.wait(lambda e: e.get("type") == "prompt_result", start=start)
        require(result.get("status") == "completed", "Scripted native tool turn did not complete")
        with self.rpc.condition:
            events = list(self.rpc.events[start:])
        with self.model.lock:
            remaining = self.model.plans.pop(marker)
        require(not remaining, "OMP did not execute every scripted model action")
        require(self.model.problem is None, self.model.problem or "Model error")
        return events

    def dispatch(self, command):
        kind = command["type"]
        if kind == "read_peers":
            events = self.scripted([{"tool": "read", "args": {"path": "agent://peers?all&json"}}])
            result = one_tool(events, "read")
            text = text_content(result.get("content", []))
            # Native read may prepend a display header. Decode the first real
            # array of peer objects, not a byte/string approximation of a roster.
            decoder = json.JSONDecoder()
            for match in re.finditer(r"\[", text):
                try:
                    peers, _ = decoder.raw_decode(text[match.start():])
                except ValueError:
                    continue
                if isinstance(peers, list) and all(isinstance(p, dict) and "pid" in p for p in peers):
                    return peers
            raise Failure("Native peer read did not return a JSON peer array")
        if kind in ("send_ping", "send_child_ping"):
            child = kind == "send_child_ping"
            events = self.scripted([{"tool": "write", "args": {
                "path": "agent://" + str(command["pid"]) + ("/Child" if child else ""),
                "content": ("BRIDGE_CHILD_PING_" if child else "BRIDGE_PING_") + self.args.nonce}}])
            return one_tool(events, "write")
        if kind == "spawn_child":
            events = self.scripted([{"tool": "task", "args": {
                "context": "Controlled isolated bridge smoke only.",
                "tasks": [{"name": "Child", "agent": "smoke", "task": "Return IDLE.",
                           "solutionSpace": "One fixed scripted response; no other work."}]}}])
            return one_tool(events, "task")
        if kind == "child_snapshot":
            transcript = self.rpc.command("get_subagent_messages", subagentId="Child")
            require(self.model.problem is None, self.model.problem or "Model error")
            # Stock RPC's messages projection excludes custom_message entries.
            # IRC delivery metadata lives in those entries, not message rows.
            return {
                "incoming": [entry.get("details", {}) for entry in transcript["entries"]
                             if entry.get("type") == "custom_message" and
                             entry.get("customType") == "irc:incoming"],
                "writes": [m for m in transcript["messages"]
                           if m.get("role") == "toolResult" and m.get("toolName") == "write"]}
        if kind == "snapshot":
            state = self.rpc.command("get_state")
            messages = self.rpc.command("get_messages")["messages"]
            incoming = [m.get("details", {}) for m in messages
                        if m.get("role") == "custom" and m.get("customType") == "irc:incoming"]
            with self.rpc.condition:
                writes = [e.get("result", {}) for e in self.rpc.events
                          if e.get("type") == "tool_execution_end" and e.get("toolName") == "write"]
                starts = sum(e.get("type") == "agent_start" for e in self.rpc.events)
            with self.model.lock:
                wakes = [o for o in self.model.observed if o.get("wake")]
            require(self.model.problem is None, self.model.problem or "Model error")
            return {"settled": state.get("isSettled"), "streaming": state.get("isStreaming"),
                    "incoming": incoming, "writes": writes, "starts": starts, "wakes": wakes}
        if kind == "diagnostics":
            require(command.get("command") in ("status", "doctor"), "Invalid diagnostic command")
            result = subprocess.run([self.bridge_bin, command["command"], "--json"],
                                    env=self.env, cwd=self.cwd, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, timeout=self.args.timeout)
            return {"returncode": result.returncode, "data": json.loads(result.stdout)}
        if kind == "start_bridge":
            require(self.bridge is None, "Bridge already started")
            bridge_env = dict(self.env)
            if os.environ.get("SSH_AUTH_SOCK"):
                bridge_env["SSH_AUTH_SOCK"] = os.environ["SSH_AUTH_SOCK"]
            self.bridge = self.spawn([self.bridge_bin, "-name", self.args.name, "-peer", command["peer"],
                                     "-ssh", command["ssh"], "-remote", command["remote"]], "bridge",
                                    env=bridge_env)
            return {}
        if kind == "stop_bridge":
            stop_process(self.bridge)
            self.bridge = None
            return {}
        raise Failure("Unknown fixture command")

    def close(self):
        self.closing = True
        errors = []
        stop_process(self.bridge)
        # Remote endpoint wrappers hold this socket until their bridge child is
        # reaped. SSH/control EOF therefore also cleans remote children locally.
        if self.guard:
            self.guard.close()
        with self.guard_lock:
            guards = list(self.guards)
        for connection in guards:
            try:
                # The wrapper may already have exited after normal link teardown.
                # EOF still proves it reaped its endpoint; shutdown can then
                # report ENOTCONN on either supported OS.
                with contextlib.suppress(OSError):
                    connection.shutdown(socket.SHUT_WR)
                connection.settimeout(7)
                require(connection.recv(1) == b"", "Endpoint cleanup handshake failed")
            except (OSError, Failure):
                errors.append("Remote endpoint cleanup handshake failed")
            finally:
                connection.close()
        if self.rpc:
            self.rpc.close()
        stop_process(self.daemon)
        if self.model:
            self.model.shutdown()
            self.model.server_close()
        for log in self.logs:
            log.close()
        shutil.rmtree(self.root)
        require(not errors, "; ".join(errors))


def one_tool(events, name):
    matching = [e for e in events if e.get("type") == "tool_execution_end" and e.get("toolName") == name]
    require(len(matching) == 1, "Expected one real native " + name + " execution")
    event = matching[0]
    result = event.get("result", {})
    require(not event.get("isError") and not result.get("isError"), "Native " + name + " failed")
    return result


def fixture_main(args):
    fixture = Fixture(args)
    try:
        send(sys.stdout.buffer, {"type": "ready", "data": fixture.start()})
        for line in sys.stdin.buffer:
            require(len(line) <= MAX_LINE, "Fixture command exceeds bound")
            command = json.loads(line)
            if command["type"] == "close":
                fixture.close()
                fixture = None
                send(sys.stdout.buffer, {"type": "response", "id": command["id"],
                                         "success": True, "data": {"cleaned": True}})
                return
            try:
                data = fixture.dispatch(command)
                send(sys.stdout.buffer, {"type": "response", "id": command["id"],
                                         "success": True, "data": data})
            except Failure as error:
                send(sys.stdout.buffer, {"type": "response", "id": command["id"],
                                         "success": False, "error": str(error)})
    except (Failure, OSError, ValueError, subprocess.TimeoutExpired) as error:
        send(sys.stdout.buffer, {"type": "fixture_error", "error": str(error)})
        raise
    finally:
        if fixture is not None:
            fixture.close()


def endpoint_main(root, argv):
    root = Path(root)
    state = json.loads((root / "endpoint.json").read_text())
    process = None
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as guard:
        guard.connect(str(root / "g"))
        guard.settimeout(0.1)
        try:
            process = subprocess.Popen([state["bridge"], *argv], env=state["env"], cwd=state["cwd"],
                                       stdin=sys.stdin.buffer, stdout=sys.stdout.buffer,
                                       stderr=sys.stderr.buffer, start_new_session=True)
            while process.poll() is None:
                try:
                    if not guard.recv(1):
                        return 1
                except socket.timeout:
                    pass
            return process.returncode
        finally:
            stop_process(process)


def eventually(operation, predicate, timeout, description):
    deadline = time.monotonic() + timeout
    while True:
        value = operation()
        if predicate(value):
            return value
        require(time.monotonic() < deadline, "Timed out: " + description)
        threading.Event().wait(0.1)


def receipt(result, expected=None):
    receipts = result.get("details", {}).get("message", {}).get("receipts", [])
    require(len(receipts) == 1, "Missing native delivery receipt")
    outcome = receipts[0].get("outcome")
    require(outcome in ("woken", "injected"), "Native delivery was not confirmed")
    if expected:
        require(outcome == expected, "Expected native receipt " + expected + ", got " + str(outcome))
    return outcome


def check_diagnostics(fixture, version, connected, timeout):
    for command in ("status", "doctor"):
        def ready(result):
            data = result["data"]
            if connected:
                counts = data.get("counts", {})
                if (data.get("state") != "connected" or not data.get("fresh") or
                        counts.get("local", 0) < 1 or counts.get("remote", 0) < 1):
                    return False
            require((result["returncode"] == 0) == connected, "Unexpected diagnostics exit status")
            require(data.get("state") == ("connected" if connected else "disconnected"),
                    "Diagnostics reported incorrect link state")
            require(data.get("live") is connected, "Diagnostics reported incorrect liveness")
            require(data.get("bridge_version") == "0.2.0" and data.get("bridge_protocol") == 3,
                    "Diagnostics reported incorrect bridge identity")
            require(data.get("local_daemon", {}).get("build") == version,
                    "Diagnostics reported incorrect daemon identity")
            if command == "doctor":
                checks = {check.get("name"): check.get("ok") for check in data.get("checks", [])}
                require(checks.get("bridge") is connected and checks.get("daemon") is True,
                        "Doctor did not report fixture bridge and daemon health")
            return True
        eventually(lambda: fixture.command("diagnostics", command=command), ready, timeout,
                   "live fixture diagnostics")


def main(args):
    require(os.name == "posix" and sys.platform in ("linux", "darwin"), "Only Linux/macOS supported")
    require(args.timeout > 0 and args.timeout <= 120, "Timeout must be in (0, 120]")
    require(Path(args.bridge).is_absolute(), "Bridge path must be absolute")
    require(not args.other_omp or not args.ssh, "--other-omp is for two local fixtures only")
    bridge = executable(args.bridge)
    nonce = uuid.uuid4().hex
    script = str(Path(__file__).resolve())
    fixtures = []
    wires = []
    processes = []
    try:
        def launch(argv):
            fixture = JsonProcess(argv, timeout=args.timeout)
            fixtures.append(fixture)
            return fixture, fixture.wait(lambda e: e.get("type") == "ready")["data"]

        local_args = [sys.executable, "-I", script, bridge, "--fixture", "--name", "A", "--nonce", nonce,
                      "--timeout", str(args.timeout)]
        if args.omp:
            local_args += ["--omp", args.omp]
        a, ai = launch(local_args)
        if args.ssh:
            require(args.remote_dir and Path(args.remote_dir).is_absolute(),
                    "--ssh requires absolute --remote-dir")
            require(not args.ssh.startswith("-") and "\0" not in args.ssh, "Invalid SSH destination")
            remote = Path(args.remote_dir)
            remote_args = [args.remote_python, "-I", str(remote / "check.py"), str(remote / "omp-bridge"),
                           "--fixture", "--name", "B", "--nonce", nonce, "--timeout", str(args.timeout)]
            # Otherwise fixture uses OMP_BIN, staged omp, then remote PATH.
            if args.remote_omp:
                remote_args += ["--omp", args.remote_omp]
            b, bi = launch(["ssh", *SSH_OPTIONS, "--", args.ssh, shlex.join(remote_args)])
        else:
            b_args = [sys.executable, "-I", script, bridge, "--fixture", "--name", "B", "--nonce", nonce,
                      "--timeout", str(args.timeout)]
            if args.other_omp or args.omp:
                b_args += ["--omp", args.other_omp or args.omp]
            b, bi = launch(b_args)
        require(a.command("read_peers") == [] and b.command("read_peers") == [],
                "Isolated baseline unexpectedly contains peer sessions")
        print("PASS isolated stock OMP RPC fixtures A=%s (%s) / B=%s (%s), empty baselines" %
              (ai["version"], ai["platform"], bi["version"], bi["platform"]), flush=True)
        if args.ssh:
            # Only production bridge uses this transport. Control fixture SSH is
            # separate and carries no bridge frames or daemon credentials.
            a.command("start_bridge", peer="B", ssh=args.ssh, remote=bi["wrapper"])
        else:
            # Direct full-duplex FD wiring, without parsing/simulating any bridge
            # or OMP mesh protocol. Both ends are the production executable.
            left, right = socket.socketpair()
            wires.extend([left, right])
            for info, stream, name, peer in [(ai, left, "A", "B"), (bi, right, "B", "A")]:
                state = json.loads((Path(info["root"]) / "endpoint.json").read_text())
                process = subprocess.Popen([bridge, "-name", name, "-peer", peer],
                                           stdin=stream, stdout=stream, stderr=subprocess.DEVNULL,
                                           env=state["env"], cwd=state["cwd"], start_new_session=True)
                processes.append(process)
            left.close()
            right.close()
        def discover(fixture, remote_name):
            expected_title = "[" + remote_name + "] smoke-" + remote_name
            def ready(rows):
                require(len(rows) <= 1, "Proxy reflection or duplicate peer detected")
                return bool(rows) and rows[0].get("title") == expected_title
            peers = eventually(lambda: fixture.command("read_peers"), ready,
                               args.timeout, "native peer discovery and title")
            peer = peers[0]
            require(isinstance(peer.get("pid"), int) and peer["pid"] > 0, "Missing local worker PID")
            require(peer.get("sessionFile") is None, "Proxy exposed a foreign session file")
            require(all(agent.get("sessionFile") is None for agent in peer.get("agents", [])),
                    "Proxy exposed a foreign child transcript")
            return peer
        ab = discover(a, "B")
        ba = discover(b, "A")
        print("PASS native discovery/title, one local proxy per end, no transcript paths", flush=True)
        for fixture, info in ((a, ai), (b, bi)):
            check_diagnostics(fixture, info["build"], True, args.timeout)
        print("PASS status/doctor report live isolated fixtures and daemon identity", flush=True)
        before_b = b.command("snapshot")
        require(before_b["settled"] and not before_b["streaming"], "Recipient was not actually idle")
        outcome = receipt(a.command("send_ping", pid=ab["pid"]), "woken")
        def returned(snapshot):
            return any(m.get("message") == "BRIDGE_PONG_" + nonce for m in snapshot["incoming"])
        after_a = eventually(lambda: a.command("snapshot"),
                             lambda s: s["settled"] and returned(s),
                             args.timeout, "native roundtrip reply")
        after_b = eventually(lambda: b.command("snapshot"),
                             lambda s: s["settled"] and len(s["writes"]) == 1,
                             args.timeout, "idle wake reply completion")
        pings = [m for m in after_b["incoming"] if m.get("message") == "BRIDGE_PING_" + nonce]
        pongs = [m for m in after_a["incoming"] if m.get("message") == "BRIDGE_PONG_" + nonce]
        require(len(pings) == len(pongs) == 1, "Missing or duplicated native IRC delivery")
        require(pings[0].get("from") == str(ba["pid"]) and pongs[0].get("from") == str(ab["pid"]),
                "Native sender/reply proxy identity changed")
        require(after_b["starts"] > before_b["starts"] and len(after_b["wakes"]) == 1,
                "No actual unsolicited stock OMP model wake observed")
        reply_outcome = receipt(after_b["writes"][0])
        require(len(a.command("read_peers")) == len(b.command("read_peers")) == 1,
                "Peer reflected after traffic")
        print("PASS native write roundtrip; idle wake, scripted model reply, receipts %s/%s; no reflection" %
              (outcome, reply_outcome), flush=True)
        b.command("spawn_child")
        def child_advertised(rows):
            require(len(rows) == 1, "Proxy reflected while advertising named child")
            return any(child.get("id") == "Child" and child.get("status") == "idle"
                       for child in rows[0].get("agents", []))
        child_peers = eventually(lambda: a.command("read_peers"), child_advertised,
                                 args.timeout, "native named child advertisement")
        require(child_peers[0]["pid"] == ab["pid"], "Named child changed its proxy identity")
        require(all(child.get("sessionFile") is None for child in child_peers[0].get("agents", [])),
                "Named child exposed a foreign transcript")
        child_send = a.command("send_child_ping", pid=ab["pid"])
        child_outcome = receipt(child_send, "woken")
        require(child_send["details"]["message"]["receipts"][0].get("to") == str(ab["pid"]) + "/Child",
                "Named-child receipt lost its target")
        child_reply = eventually(
            lambda: a.command("snapshot"),
            lambda s: s["settled"] and any(m.get("message") == "BRIDGE_CHILD_PONG_" + nonce
                                          for m in s["incoming"]),
            args.timeout, "native named-child reply")
        child = eventually(lambda: b.command("child_snapshot"), lambda s: len(s["writes"]) == 1,
                           args.timeout, "named-child native write receipt")
        child_pings = [m for m in child["incoming"] if m.get("message") == "BRIDGE_CHILD_PING_" + nonce]
        child_pongs = [m for m in child_reply["incoming"] if m.get("message") == "BRIDGE_CHILD_PONG_" + nonce]
        require(len(child_pings) == len(child_pongs) == 1,
                "Named-child delivery missing or duplicated: pings=%d pongs=%d" %
                (len(child_pings), len(child_pongs)))
        require(child_pings[0].get("from") == str(ba["pid"]) and
                child_pongs[0].get("from") == str(ab["pid"]) + "/Child",
                "Named-child native sender/reply routing changed")
        child_reply_outcome = receipt(child["writes"][0])
        print("PASS stock task Child: native PID/Child write, child reply identity, receipts %s/%s" %
              (child_outcome, child_reply_outcome), flush=True)
        if args.ssh:
            a.command("stop_bridge")
        else:
            stop_process(processes.pop(0))
            processes[0].wait(timeout=args.timeout)
        for fixture in (a, b):
            eventually(lambda: fixture.command("read_peers"), lambda rows: rows == [],
                       args.timeout, "proxy withdrawal on link loss")
        print("PASS link teardown withdraws both proxies", flush=True)
        for fixture, info in ((a, ai), (b, bi)):
            check_diagnostics(fixture, info["build"], False, args.timeout)
        print("PASS status/doctor reject the disconnected link after teardown", flush=True)
    finally:
        already_failing = sys.exc_info()[0] is not None
        for wire in wires:
            wire.close()
        for process in processes:
            stop_process(process)
        failures = []
        for fixture in reversed(fixtures):
            try:
                require(fixture.command("close").get("cleaned"), "Fixture did not confirm cleanup")
                fixture.process.wait(timeout=10)
                require(fixture.process.returncode == 0, "Fixture cleanup process failed")
            except (Failure, OSError, subprocess.TimeoutExpired) as error:
                failures.append(str(error))
            finally:
                fixture.close(grace=12)
        if failures:
            detail = "Cleanup failed: " + "; ".join(failures)
            if already_failing:
                print("FAIL " + detail, file=sys.stderr)
            else:
                raise Failure(detail)
    print("PASS cleanup: isolated children reaped and temporary state removed", flush=True)


def arguments():
    if len(sys.argv) >= 3 and sys.argv[1] == "--endpoint":
        return argparse.Namespace(endpoint=sys.argv[2]), sys.argv[3:]
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                    epilog="""Local gate (does start isolated OMP processes):
  python3 smoke/check.py /absolute/path/to/omp-bridge --omp /absolute/path/to/omp

Two hosts, either Linux or macOS initiating (uses the real bridge -ssh mode):
  python3 check.py /absolute/local/omp-bridge --omp '/absolute/local/omp' --ssh HOST --remote-dir /absolute/staging --remote-omp '/absolute/remote/omp'

Two local executables (no SSH):
  python3 check.py /absolute/omp-bridge --omp /absolute/omp-a --other-omp /absolute/omp-b

Prerequisites on EACH host: Python 3.10+, executable stable stock omp >=19.5.1
and a native omp-bridge build. Both ends may use different stable versions;
each isolated daemon must match its own selected OMP executable's version.
Remote staging must contain this identical check.py and
omp-bridge; pass --remote-omp or stage an omp symlink there. Paths containing
spaces are supported. Resolve/install omp beforehand; no installs are performed.
SSH must already work noninteractively, with a verified host key and no prompts.
Python must be on the noninteractive SSH PATH (or pass --remote-python). SSH
configuration/known_hosts are read, never modified. No port forwards or listeners
outside loopback; no production OMP files/daemons/chats are used. HOME, XDG,
config, native extraction, runtime and daemon paths are temporary on BOTH OSes.
Only executable lookup is inherited for OMP; no model credentials or OMP settings.
The production SSH bridge alone may inherit SSH_AUTH_SOCK for existing SSH auth.
The scripted HTTP model is localhost-only, and all OMP tool calls are real.

PASS lines report observations, not mocked mesh operations: isolated baseline;
native peer JSON/title and null transcript paths; native write receipt 'woken';
unsolicited idle model wake and reply using its real IRC sender address; reply
receipt; stock task-spawned Child, native PID/Child send and reply identity with
receipts; no duplicate/reflected peers; both proxy withdrawals; bounded cleanup.
A failure exits nonzero, without dumping model requests or OMP transcripts.
Ctrl-C/TERM or control-SSH EOF triggers cleanup. SIGKILL/power loss cannot promise
cleanup. All artifacts are ephemeral /tmp/omp-bridge-smoke-*; no services enabled.
""")
    parser.add_argument("bridge", nargs="?", help="absolute native bridge executable")
    parser.add_argument("--omp", help="OMP executable (default OMP_BIN, then PATH)")
    parser.add_argument("--other-omp", help="second local fixture executable (default --omp)")
    parser.add_argument("--ssh", help="existing SSH destination for the far fixture")
    parser.add_argument("--remote-dir", help="absolute remote staging directory")
    parser.add_argument("--remote-omp", help="remote OMP (default OMP_BIN, staged omp, then PATH)")
    parser.add_argument("--remote-python", default="python3", help="remote Python executable")
    parser.add_argument("--timeout", type=float, default=30, help="per-step timeout, maximum 120 seconds")
    parser.add_argument("--fixture", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--name", choices=("A", "B"), help=argparse.SUPPRESS)
    parser.add_argument("--nonce", help=argparse.SUPPRESS)
    parser.add_argument("--endpoint", help=argparse.SUPPRESS)
    args, extra = parser.parse_known_args()
    if args.endpoint:
        # Endpoint arguments are private production bridge flags and are not
        # interpreted by the test driver's argparse interface.
        return args, extra
    if extra:
        parser.error("unrecognized arguments: " + " ".join(extra))
    if not args.bridge:
        parser.error("bridge is required")
    if args.other_omp and args.ssh:
        parser.error("--other-omp cannot be combined with --ssh")
    return args, []


def interrupted(signum, _frame):
    raise KeyboardInterrupt("Signal " + str(signum))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        options, endpoint_args = arguments()
        if options.endpoint:
            sys.exit(endpoint_main(options.endpoint, endpoint_args))
        elif options.fixture:
            fixture_main(options)
        else:
            main(options)
    except (Failure, OSError, ValueError, subprocess.TimeoutExpired, KeyboardInterrupt) as error:
        print("FAIL " + (str(error) or "interrupted"), file=sys.stderr)
        sys.exit(1)
