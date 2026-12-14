#!/usr/bin/env python3
"""Discover stable OMP releases and run the isolated, digest-verified smoke gate."""

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

FLOOR = "19.5.1"
UPSTREAM = "can1357/oh-my-pi"
PLATFORMS = ("linux-x64", "darwin-arm64")
RUNTIMES = {"linux-x64": {"os": "ubuntu-24.04", "kernel": "Linux", "arch": "x86_64"},
            "darwin-arm64": {"os": "macos-15", "kernel": "Darwin", "arch": "arm64"}}
MAX_TARGETS = 6
MATRIX_TITLE = "OMP compatibility matrix"
MARKER = "<!-- omp-bridge-compatibility-v1 -->"
BOT = "github-actions[bot]"
VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", re.ASCII)
DIGEST = re.compile(r"sha256:([a-f0-9]{64})", re.ASCII)


class GateError(RuntimeError):
    pass


def version_key(value):
    if not isinstance(value, str) or len(value) > 60 or not VERSION.fullmatch(value):
        raise GateError("Invalid stable version")
    return tuple(map(int, value.split(".")))


def stable_tag(release):
    if release.get("draft") is not False or release.get("prerelease") is not False:
        return None
    tag = release.get("tag_name", "")
    if not isinstance(tag, str) or not tag.startswith("v"):
        return None
    try:
        return tag[1:] if version_key(tag[1:]) >= version_key(FLOOR) else None
    except GateError:
        return None


class API:
    def __init__(self, token=""):
        self.token = token

    def request(self, path, method="GET", data=None):
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
                   "User-Agent": "omp-bridge-compatibility"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        body = None if data is None else json.dumps(data).encode()
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request("https://api.github.com" + path, data=body,
                                         headers=headers, method=method)
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)

    def pages(self, path):
        separator = "&" if "?" in path else "?"
        for page in range(1, 101):
            rows = self.request(path + separator + "per_page=100&page=" + str(page))
            if not isinstance(rows, list):
                raise GateError("Unexpected GitHub list response")
            yield from rows
            if len(rows) < 100:
                return
        raise GateError("GitHub pagination bound exceeded")


def matrix_issue(api, repo):
    for issue in api.pages("/repos/" + repo + "/issues?state=all&creator=" + urllib.parse.quote(BOT, safe="")):
        if (issue.get("title") == MATRIX_TITLE and "pull_request" not in issue and
                issue.get("user", {}).get("login") == BOT and
                MARKER in (issue.get("body") or "")):
            return issue
    return None


def empty_state():
    return {"schema": 1, "passed": {platform: {} for platform in PLATFORMS}, "cursor": ""}


def validate_passed(passed):
    if not isinstance(passed, dict) or set(passed) != set(PLATFORMS):
        raise GateError("Invalid compatibility state platforms")
    for targets in passed.values():
        if not isinstance(targets, dict):
            raise GateError("Invalid compatibility state targets")
        for target, previous in targets.items():
            if not isinstance(previous, list):
                raise GateError("Invalid compatibility comparisons")
            validate_pairs([[target, FLOOR], *[[target, value] for value in previous]])


def job_name(platform, target):
    return "Compatibility (" + platform + " / " + target + ")"


def read_state(issue):
    if issue is None:
        return empty_state()
    body = issue["body"]
    try:
        encoded = body.split("<!-- state:", 1)[1].split(" -->", 1)[0]
        state = json.loads(encoded)
        if state["schema"] != 1:
            raise GateError("Invalid compatibility state schema")
        validate_passed(state["passed"])
        if state["cursor"]:
            validate_pairs([[state["cursor"], FLOOR]])
        return state
    except (KeyError, IndexError, TypeError, ValueError) as error:
        raise GateError("Cannot read previous compatibility results") from error


def validate_pairs(pairs):
    if not isinstance(pairs, list):
        raise GateError("Invalid compatibility pairs")
    for pair in pairs:
        if not isinstance(pair, list) or len(pair) != 2:
            raise GateError("Invalid compatibility pair")
        if any(version_key(value) < version_key(FLOOR) for value in pair):
            raise GateError("Compatibility pair is below the supported floor")


def release_catalog(api):
    releases = {}
    for release in api.pages("/repos/" + UPSTREAM + "/releases"):
        version = stable_tag(release)
        if version:
            if version in releases:
                raise GateError("Duplicate stable release version")
            releases[version] = release
    if FLOOR not in releases:
        raise GateError("Supported floor release is missing")
    return releases


def target_pairs(target, previous):
    pairs = {(target, target), (target, previous), (previous, target),
             (target, FLOOR), (FLOOR, target)}
    return [list(pair) for pair in sorted(pairs, key=lambda p: (version_key(p[0]), version_key(p[1])))]


def already_passed(state, platform, target, previous):
    return previous in state["passed"][platform].get(target, [])


def select_targets(versions, pending, cursor, force, requested):
    latest = versions[-1]
    priority = [latest] if force or latest in pending else []
    if requested and requested not in priority:
        priority.append(requested)
    backlog = [target for target in pending if target not in priority]
    if cursor:
        after = [target for target in backlog if version_key(target) > version_key(cursor)]
        before = [target for target in backlog if version_key(target) <= version_key(cursor)]
        backlog = after + before
    rotation = backlog[:MAX_TARGETS - len(priority)]
    return priority + rotation, rotation[-1] if rotation else cursor


def asset_metadata(release, platform):
    name = "omp-" + platform
    assets = [asset for asset in release.get("assets", []) if asset.get("name") == name]
    if len(assets) != 1:
        return {"digest": ""}
    digest = assets[0].get("digest")
    return {"digest": digest if isinstance(digest, str) and DIGEST.fullmatch(digest) else ""}


def make_plan(releases, state, force=False, requested=""):
    versions = sorted(releases, key=version_key)
    if requested:
        version_key(requested)
        if requested not in releases:
            raise GateError("Requested stable release is unavailable")
    previous = {target: versions[max(0, index - 1)] for index, target in enumerate(versions)}
    pending = [target for target in versions if any(
        not already_passed(state, platform, target, previous[target]) for platform in PLATFORMS)]
    selected, cursor = select_targets(versions, pending, state["cursor"], force, requested)
    targets = {target: previous[target] for target in selected}
    jobs = planned_jobs(targets, state, versions[-1] if force else "", requested)
    return {"targets": targets, "include": jobs, "assets": plan_assets(releases, targets), "cursor": cursor,
            "deferred": len(set(pending) - set(selected))}


def plan_assets(releases, targets):
    used = {value for target, older in targets.items() for pair in target_pairs(target, older) for value in pair}
    return {version: {platform: asset_metadata(releases[version], platform)
                      for platform in PLATFORMS} for version in sorted(used, key=version_key)}


def planned_jobs(targets, state, forced, requested):
    jobs = []
    for target, previous in targets.items():
        for platform in PLATFORMS:
            if target in (forced, requested) or not already_passed(state, platform, target, previous):
                jobs.append({"platform": platform, "target": target, **RUNTIMES[platform]})
    return jobs


def validate_plan(plan):
    if not isinstance(plan["targets"], dict) or not isinstance(plan["include"], list):
        raise GateError("Invalid compatibility plan")
    validate_pairs([[target, previous] for target, previous in plan["targets"].items()])
    seen = set()
    for job in plan["include"]:
        key = (job["platform"], job["target"])
        if key in seen or key[0] not in PLATFORMS or key[1] not in plan["targets"]:
            raise GateError("Invalid compatibility job")
        seen.add(key)
    if plan.get("cursor"):
        validate_pairs([[plan["cursor"], FLOOR]])


def download(url, destination):
    # URLs are constructed solely from validated versions and fixed asset names.
    request = urllib.request.Request(url, headers={"User-Agent": "omp-bridge-compatibility"})
    with urllib.request.urlopen(request, timeout=180) as response, destination.open("wb") as output:
        while block := response.read(1024 * 1024):
            output.write(block)


def sums_digest(text, name):
    matches = []
    for line in text.splitlines():
        match = re.fullmatch(r"([a-fA-F0-9]{64}) [ *](.+)", line)
        if match and match[2] == name:
            matches.append(match[1].lower())
    if len(matches) != 1:
        raise GateError("Missing or duplicate binary checksum")
    return matches[0]


def verified_binary(version, platform, metadata, root):
    version_key(version)
    if platform not in PLATFORMS:
        raise GateError("Unsupported compatibility platform")
    match = DIGEST.fullmatch(metadata.get("digest", ""))
    if not match:
        raise GateError("Missing GitHub binary digest or asset")
    name = "omp-" + platform
    base = "https://github.com/" + UPSTREAM + "/releases/download/v" + version + "/"
    binary = root / ("omp-" + version)
    checksums = root / ("sums-" + version)
    download(base + "SHA256SUMS.txt", checksums)
    expected = sums_digest(checksums.read_text(encoding="utf-8"), name)
    if expected != match[1]:
        raise GateError("GitHub metadata and checksum manifest disagree")
    download(base + name, binary)
    digest = hashlib.sha256()
    with binary.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
    if digest.hexdigest() != expected:
        raise GateError("Downloaded binary digest mismatch")
    binary.chmod(0o700)
    return binary


def run_gate(command, environment):
    process = subprocess.Popen(command, env=environment, start_new_session=True)
    try:
        return process.wait(timeout=480) == 0
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)
        return False


def run_pairs(plan, platform, bridge, root, smoke):
    validate_pairs(plan["pairs"])
    binaries = {}
    failed = False
    for version in sorted({v for pair in plan["pairs"] for v in pair}, key=version_key):
        try:
            binaries[version] = verified_binary(version, platform, plan["assets"][version][platform], root)
        except (GateError, OSError, ValueError):
            # Never publish upstream-controlled exception strings or command output.
            print("FAIL asset verification: " + platform + " / " + version, flush=True)
            failed = True
    for left, right in plan["pairs"]:
        if left not in binaries or right not in binaries:
            continue
        print("Checking " + platform + ": " + left + " -> " + right, flush=True)
        command = [sys.executable, "-I", str(smoke), str(bridge), "--omp", str(binaries[left]),
                   "--other-omp", str(binaries[right]), "--timeout", "60"]
        # The harness itself strips the environment again before launching OMP.
        environment = {"PATH": os.defpath, "LANG": "C.UTF-8", "TMPDIR": str(root)}
        passed = run_gate(command, environment)
        failed = not passed or failed
    if failed:
        raise GateError("One or more compatibility gates failed")


def repository(value):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", value):
        raise GateError("Invalid repository")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    discover = sub.add_parser("discover")
    discover.add_argument("--repo", required=True, type=repository)
    discover.add_argument("--force", action="store_true")
    discover.add_argument("--target", default="", help="additional stable release to retest")
    run = sub.add_parser("run")
    run.add_argument("--platform", required=True, choices=PLATFORMS)
    run.add_argument("--target", required=True)
    run.add_argument("--bridge", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "discover":
        api = API(os.environ.get("GH_TOKEN", ""))
        plan = make_plan(release_catalog(api), read_state(matrix_issue(api, args.repo)), args.force, args.target)
        encoded = json.dumps(plan, separators=(",", ":"))
        if len(encoded.encode()) > 400000:
            raise GateError("Compatibility plan exceeds workflow output bound")
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write("plan=" + encoded + "\n")
            output.write("matrix=" + json.dumps({"include": plan["include"]}, separators=(",", ":")) + "\n")
            output.write("pending=" + str(bool(plan["include"])).lower() + "\n")
    else:
        plan = json.loads(os.environ["COMPAT_PLAN"])
        validate_plan(plan)
        if not any(job["target"] == args.target and job["platform"] == args.platform for job in plan["include"]):
            raise GateError("Requested job is absent from the trusted plan")
        gate = {"pairs": target_pairs(args.target, plan["targets"][args.target]), "assets": plan["assets"]}
        smoke = Path(__file__).resolve().parents[1] / "smoke" / "check.py"
        with tempfile.TemporaryDirectory(prefix="omp-compat-") as temporary:
            run_pairs(gate, args.platform, args.bridge.resolve(), Path(temporary), smoke)


if __name__ == "__main__":
    try:
        main()
    except (GateError, OSError, ValueError, KeyError) as failure:
        print("Compatibility gate failed (" + type(failure).__name__ + ")", file=sys.stderr)
        sys.exit(1)
