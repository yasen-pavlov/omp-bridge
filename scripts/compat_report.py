#!/usr/bin/env python3
"""Publish compatibility results using only GitHub's trusted job conclusions."""

import argparse
import json
import os
from pathlib import Path
import sys
import urllib.parse

# -I intentionally excludes the working directory; this is our checked-in module.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from compat import (API, BOT, GateError, MARKER, MATRIX_TITLE, PLATFORMS, empty_state,
                    job_name, matrix_issue, read_state, repository, target_pairs,
                    validate_plan, version_key)

RECENT_TARGETS = 20


def job_conclusions(api, repo, run_id):
    jobs = {}
    for page in range(1, 101):
        data = api.request("/repos/%s/actions/runs/%s/jobs?filter=latest&per_page=100&page=%s" %
                           (repo, run_id, page))
        rows = data.get("jobs", [])
        for job in rows:
            name = job.get("name")
            if name in jobs:
                raise GateError("Duplicate compatibility job name")
            jobs[name] = job.get("conclusion") if job.get("status") == "completed" else None
        if len(rows) < 100:
            return jobs
    raise GateError("Job pagination bound exceeded")


def merge_passes(state, plan, conclusions):
    merged = empty_state()
    merged["cursor"] = plan.get("cursor", state["cursor"])
    for platform in PLATFORMS:
        merged["passed"][platform] = {target: list(previous)
                                      for target, previous in state["passed"][platform].items()}
    for job in plan["include"]:
        platform, target = job["platform"], job["target"]
        if conclusions.get(job_name(platform, target)) == "success":
            previous = set(merged["passed"][platform].get(target, []))
            previous.add(plan["targets"][target])
            merged["passed"][platform][target] = sorted(previous, key=version_key)
    return merged


def recent_rows(state):
    targets = sorted({target for results in state["passed"].values() for target in results},
                     key=version_key, reverse=True)[:RECENT_TARGETS]
    rows = ["| Platform | Target OMP | Verified previous OMP |", "| --- | --- | --- |"]
    for target in targets:
        for platform in PLATFORMS:
            previous = state["passed"][platform].get(target)
            if previous:
                rows.append("| %s | %s | %s |" % (platform, target, ", ".join(previous)))
    return rows


def report_body(state, plan, conclusions, link, discovery_ok):
    rows = [MARKER, "# OMP compatibility matrix", "",
            "Real isolated native-message gates on Linux x64 and macOS arm64. "
            "Each target verifies itself, its previous stable release and floor 19.5.1, "
            "deduplicated in both directions. Each pair exercises idle wake, named children, "
            "diagnostics and teardown. Upstream executables must match both GitHub asset "
            "SHA256 metadata and SHA256SUMS.txt before execution.", "",
            "Latest workflow: " + link, "", "## Latest gates", "",
            "| Platform | Target | Result |", "| --- | --- | --- |"]
    for job in plan["include"]:
        platform, target = job["platform"], job["target"]
        result = conclusions.get(job_name(platform, target))
        label = "passed" if result == "success" else "not verified"
        rows.append("| %s | %s | %s |" % (platform, target, label))
    if not plan["include"]:
        rows.append("No pending releases." if discovery_ok else "Release discovery did not complete.")
    count = sum(len(targets) for targets in state["passed"].values())
    rows += ["", "Failed, skipped or missing gates never add passing observations. "
             "Earlier passing observations are retained, not a promise about later builds.", "",
             "Up to six targets run per workflow. Latest is prioritized; older pending/failed "
             "targets rotate fairly, so an old outage cannot block new results. Deferred targets: " +
             str(plan.get("deferred", 0)) + ". Manually dispatch with a target to retest it after a fix.", "",
             "## Recent passing observations", "",
             str(count) + " platform/target observations retained in the compact state below. "
             "The table shows only the latest " + str(RECENT_TARGETS) + " targets. "
             "Every recorded previous version also implies target↔floor and target↔itself passed.", ""]
    rows += recent_rows(state)
    rows += ["", "<!-- state:" + json.dumps(state, separators=(",", ":")) + " -->"]
    body = "\n".join(rows)
    if len(body) > 60000:
        raise GateError("Compatibility state is full; refusing to discard history")
    return body


def upsert_matrix(api, repo, issue, body):
    data = {"title": MATRIX_TITLE, "body": body, "state": "open"}
    path = "/repos/" + repo + "/issues"
    if issue:
        return api.request(path + "/" + str(issue["number"]), "PATCH", data)
    return api.request(path, "POST", data)


def matching_failure(api, repo, title):
    path = "/repos/" + repo + "/issues?state=all&creator=" + urllib.parse.quote(BOT, safe="")
    for issue in api.pages(path):
        if (issue.get("title") == title and "pull_request" not in issue and
                issue.get("user", {}).get("login") == BOT and MARKER in (issue.get("body") or "")):
            return issue
    return None


def failure_issue(api, repo, platform, target, pairs, link, recovered=False):
    title = "OMP compatibility failure: " + platform + " / " + target
    issue = matching_failure(api, repo, title)
    path = "/repos/" + repo + "/issues"
    if recovered:
        if issue and issue.get("state") != "closed":
            return api.request(path + "/" + str(issue["number"]), "PATCH",
                               {"state": "closed", "state_reason": "completed",
                                "body": issue["body"] + "\n\nRecovered: " + link})
        return None
    body = (MARKER + "\nThe " + platform + " compatibility gate for target " + target +
            " did not complete successfully.\n\nWorkflow and actionable logs: " + link + "\n\n"
            "Requested pairs: " + (", ".join(left + " → " + right for left, right in pairs) or
                                    "Release discovery / prerequisite gate") +
            "\n\nCheck release assets and both SHA256 sources, the build/prerequisite steps, "
            "then the isolated messaging and diagnostics gate. A missing asset, digest or failed "
            "prerequisite is not compatibility success. No individual pair is claimed to pass "
            "from this failing target job. Fix the cause and manually dispatch Compatibility "
            "with target " + target + " to retest it; the default manual run also retests latest.")
    if issue:
        return api.request(path + "/" + str(issue["number"]), "PATCH", {"body": body, "state": "open"})
    return api.request(path, "POST", {"title": title, "body": body})


def update_failures(api, repo, plan, jobs, link):
    for job in plan["include"]:
        platform, target = job["platform"], job["target"]
        result = jobs.get(job_name(platform, target))
        pairs = target_pairs(target, plan["targets"][target])
        failure_issue(api, repo, platform, target, pairs, link, recovered=result == "success")


def publish(api, repo, run_id, plan):
    validate_plan(plan)
    jobs = job_conclusions(api, repo, run_id)
    discovery_ok = jobs.get("Discover stable releases") == "success"
    link = "https://github.com/%s/actions/runs/%s" % (repo, run_id)
    if not discovery_ok:
        failure_issue(api, repo, "discovery", "discovery", [], link)
        plan = {"targets": {}, "include": []}
    else:
        failure_issue(api, repo, "discovery", "discovery", [], link, recovered=True)
        update_failures(api, repo, plan, jobs, link)
    issue = matrix_issue(api, repo)
    try:
        # Upstream-executing jobs supply no artifacts, outputs or report text.
        merged = merge_passes(read_state(issue), plan, jobs)
        body = report_body(merged, plan, jobs, link, discovery_ok)
    except GateError:
        failure_issue(api, repo, "reporting", "reporting", [], link)
        raise
    upsert_matrix(api, repo, issue, body)
    failure_issue(api, repo, "reporting", "reporting", [], link, recovered=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=repository)
    parser.add_argument("--run-id", required=True, type=int)
    args = parser.parse_args()
    if args.run_id <= 0:
        raise GateError("Invalid workflow run ID")
    encoded = os.environ.get("COMPAT_PLAN", "")
    plan = json.loads(encoded) if encoded else {"targets": {}, "include": []}
    publish(API(os.environ["GH_TOKEN"]), args.repo, args.run_id, plan)


if __name__ == "__main__":
    try:
        main()
    except (GateError, OSError, ValueError, KeyError) as failure:
        print("Compatibility reporting failed (" + type(failure).__name__ + ")", file=sys.stderr)
        sys.exit(1)
