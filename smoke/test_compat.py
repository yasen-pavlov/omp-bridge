"""Offline failure-path tests; never download or execute an upstream binary."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[1]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


compat = load("compat", ROOT / "scripts" / "compat.py")
report = load("compat_report", ROOT / "scripts" / "compat_report.py")
check = load("smoke_check", ROOT / "smoke" / "check.py")
PAYLOAD = b"isolated stock binary fixture\n"
SHA = hashlib.sha256(PAYLOAD).hexdigest()
REPO = "example/bridge"


def release(version):
    return {"tag_name": "v" + version, "draft": False, "prerelease": False,
            "assets": [{"name": "omp-" + platform, "digest": "sha256:" + SHA}
                       for platform in compat.PLATFORMS]}


def catalog(*versions):
    return {version: release(version) for version in versions}


def issue(snapshot=None, **fields):
    data = {"number": 7, "title": compat.MATRIX_TITLE, "user": {"login": compat.BOT},
            "body": compat.MARKER + "\n<!-- state:" + json.dumps(snapshot or compat.empty_state()) + " -->"}
    data.update(fields)
    return data


def successful_jobs(plan):
    return {"Compatibility (" + job["platform"] + " / " + job["target"] + ")": "success"
            for job in plan["include"]}


def gate_plan():
    plan = compat.make_plan(catalog("19.5.1", "19.6.0"), compat.empty_state())
    return {"pairs": compat.target_pairs("19.6.0", "19.5.1"), "assets": plan["assets"]}


class PlanningTests(unittest.TestCase):
    def test_only_stable_versions_at_or_above_floor(self):
        for version in ("19.5.1", "19.6.0", "20.0.0"):
            self.assertEqual(compat.stable_tag(release(version)), version)
        for version in ("19.5.0", "019.6.0", "19.6", "19.6.0-rc.1", "19.6.0+1", "19.6.0\n"):
            self.assertIsNone(compat.stable_tag(release(version)))
        for field in ("draft", "prerelease"):
            value = release("19.6.0")
            value[field] = True
            self.assertIsNone(compat.stable_tag(value))
        self.assertIsNone(compat.stable_tag({"tag_name": "v19.6.0"}))

    def test_catalog_includes_out_of_order_stable_releases(self):
        api = mock.Mock()
        api.pages.return_value = [release("20.0.0"), release("19.5.1"), release("19.6.0")]
        self.assertEqual(set(compat.release_catalog(api)), {"19.5.1", "19.6.0", "20.0.0"})

    def test_missing_floor_and_duplicate_release_fail_closed(self):
        for releases in ([release("19.6.0")], [release("19.5.1"), release("19.5.1")]):
            with self.subTest(releases=releases), self.assertRaises(compat.GateError):
                compat.release_catalog(mock.Mock(pages=mock.Mock(return_value=releases)))

    def test_target_gate_deduplicates_previous_and_floor_both_directions(self):
        self.assertEqual(compat.target_pairs("19.6.0", "19.5.1"),
                         [["19.5.1", "19.6.0"], ["19.6.0", "19.5.1"], ["19.6.0", "19.6.0"]])
        self.assertEqual(compat.target_pairs("19.5.1", "19.5.1"), [["19.5.1", "19.5.1"]])
        pairs = compat.target_pairs("20.0.0", "19.6.0")
        self.assertEqual(set(map(tuple, pairs)), {("20.0.0", "20.0.0"), ("20.0.0", "19.6.0"),
                                                  ("19.6.0", "20.0.0"), ("20.0.0", "19.5.1"),
                                                  ("19.5.1", "20.0.0")})

    def test_multiple_releases_have_separate_trusted_result_keys(self):
        plan = compat.make_plan(catalog("19.5.1", "19.6.0", "19.7.0", "20.0.0"), compat.empty_state())
        self.assertEqual(plan["targets"]["19.7.0"], "19.6.0")
        self.assertEqual(plan["targets"]["20.0.0"], "19.7.0")
        self.assertEqual(len(plan["include"]), 8)
        self.assertEqual(compat.job_name("darwin-arm64", "20.0.0"), "Compatibility (darwin-arm64 / 20.0.0)")

    def test_success_skips_schedule_but_manual_retests_latest_and_requested(self):
        releases = catalog("19.5.1", "19.6.0")
        plan = compat.make_plan(releases, compat.empty_state())
        state = report.merge_passes(compat.empty_state(), plan, successful_jobs(plan))
        self.assertEqual(compat.make_plan(releases, state)["include"], [])
        forced = compat.make_plan(releases, state, force=True, requested="19.5.1")
        self.assertEqual(set(forced["targets"]), {"19.5.1", "19.6.0"})
        self.assertEqual(len(forced["include"]), 4)
        for requested in ("19.9.0", "19.6.0-rc.1"):
            with self.assertRaises(compat.GateError):
                compat.make_plan(releases, state, requested=requested)

    def test_bounded_rotation_covers_backlog_despite_old_failures_and_new_arrivals(self):
        releases = catalog("19.5.1", *("19.6." + str(index) for index in range(20)))
        original = set(releases)
        state = compat.empty_state()
        seen = set()
        old_attempts = 0
        for day in range(12):
            latest = "19.6." + str(20 + day)
            releases[latest] = release(latest)
            plan = compat.make_plan(releases, state)
            self.assertLessEqual(len(plan["targets"]), compat.MAX_TARGETS)
            self.assertIn(latest, plan["targets"])
            seen.update(plan["targets"])
            old_attempts += "19.6.0" in plan["targets"]
            # Every historical gate fails; cursor must still advance.
            state = report.merge_passes(state, plan, {})
        self.assertTrue(original.issubset(seen))
        self.assertGreater(old_attempts, 1)
        self.assertLess(old_attempts, 12)

    def test_out_of_order_release_retests_changed_previous_and_preserves_old_coverage(self):
        releases = catalog("19.5.1", "19.6.0")
        plan = compat.make_plan(releases, compat.empty_state())
        state = report.merge_passes(compat.empty_state(), plan, successful_jobs(plan))
        releases["19.5.2"] = release("19.5.2")
        changed = compat.make_plan(releases, state)
        self.assertEqual(changed["targets"]["19.6.0"], "19.5.2")
        merged = report.merge_passes(state, changed, successful_jobs(changed))
        self.assertEqual(merged["passed"]["linux-x64"]["19.6.0"], ["19.5.1", "19.5.2"])

    def test_asset_metadata_requires_unique_asset_and_sha256(self):
        value = release("19.6.0")
        self.assertEqual(compat.asset_metadata(value, "linux-x64"), {"digest": "sha256:" + SHA})
        for assets in ([], value["assets"] + [value["assets"][0]],
                       [{"name": "omp-linux-x64", "digest": "sha512:bad"}]):
            self.assertEqual(compat.asset_metadata({"assets": assets}, "linux-x64"), {"digest": ""})

    def test_state_roundtrip_rejects_corrupt_or_untrusted_versions(self):
        self.assertEqual(compat.read_state(issue()), compat.empty_state())
        self.assertEqual(compat.read_state(None), compat.empty_state())
        invalid = ["not-json", json.dumps({"schema": 2}),
                   json.dumps({"schema": 1, "cursor": "", "passed": {
                       platform: {"19.6.0": ["19.4.0"]} for platform in compat.PLATFORMS}})]
        for encoded in invalid:
            with self.subTest(encoded=encoded), self.assertRaises(compat.GateError):
                compat.read_state(issue(body=compat.MARKER + "<!-- state:" + encoded + " -->"))
        for pairs in (None, ["19.6.0"], [["19.6.0", "$(shell)"]]):
            with self.assertRaises(compat.GateError):
                compat.validate_pairs(pairs)

    def test_invalid_plan_cannot_duplicate_or_invent_trusted_jobs(self):
        plan = compat.make_plan(catalog("19.5.1"), compat.empty_state())
        compat.validate_plan(plan)
        plan["include"].append(dict(plan["include"][0]))
        with self.assertRaises(compat.GateError):
            compat.validate_plan(plan)
        plan["include"] = [{"target": "20.0.0", "platform": "linux-x64"}]
        with self.assertRaises(compat.GateError):
            compat.validate_plan(plan)

    def test_matrix_requires_exact_bot_issue_not_user_or_pull_request(self):
        api = mock.Mock()
        api.pages.return_value = [issue(user={"login": "someone"}), issue(pull_request={}),
                                 issue(body="missing marker"), issue()]
        self.assertEqual(compat.matrix_issue(api, REPO)["number"], 7)
        self.assertIn("creator=github-actions%5Bbot%5D", api.pages.call_args.args[0])
        api.pages.return_value = []
        self.assertIsNone(compat.matrix_issue(api, REPO))

    def test_repository_path_rejects_url_or_control_characters(self):
        self.assertEqual(compat.repository(REPO), REPO)
        for value in ("owner/repo/issues", "https://example.test/x", "owner/repo\n", "owner"):
            with self.assertRaises(compat.GateError):
                compat.repository(value)


class CLITests(unittest.TestCase):
    def test_manual_discovery_emits_safe_matrix_and_schedule_skips_completed(self):
        releases = catalog("19.5.1", "19.6.0")
        original = compat.make_plan(releases, compat.empty_state())
        state = report.merge_passes(compat.empty_state(), original, successful_jobs(original))
        with tempfile.TemporaryDirectory(prefix="omp-compatci-") as temporary:
            for force in (False, True):
                output = Path(temporary) / "output"
                output.write_text("")
                argv = ["compat.py", "discover", "--repo", REPO] + (["--force"] if force else [])
                with mock.patch.object(sys, "argv", argv), \
                        mock.patch.dict(os.environ, {"GITHUB_OUTPUT": str(output), "GH_TOKEN": "placeholder"}), \
                        mock.patch.object(compat, "API"), \
                        mock.patch.object(compat, "release_catalog", return_value=releases), \
                        mock.patch.object(compat, "matrix_issue", return_value=issue(state)):
                    compat.main()
                emitted = dict(line.split("=", 1) for line in output.read_text().splitlines())
                plan = json.loads(emitted["plan"])
                self.assertEqual(emitted["pending"], str(force).lower())
                self.assertEqual(bool(plan["include"]), force)
                self.assertEqual(json.loads(emitted["matrix"])["include"], plan["include"])

    def test_local_gate_only_executes_its_selected_target(self):
        plan = compat.make_plan(catalog("19.5.1", "19.6.0"), compat.empty_state())
        with mock.patch.object(sys, "argv", ["compat.py", "run", "--platform", "darwin-arm64",
                                            "--target", "19.6.0", "--bridge", "/bridge"]), \
                mock.patch.dict(os.environ, {"COMPAT_PLAN": json.dumps(plan)}), \
                mock.patch.object(compat, "run_pairs") as run:
            compat.main()
        gate, platform, bridge, temporary, _ = run.call_args.args
        self.assertEqual((platform, bridge), ("darwin-arm64", Path("/bridge")))
        self.assertEqual(gate["pairs"], [["19.5.1", "19.6.0"], ["19.6.0", "19.5.1"], ["19.6.0", "19.6.0"]])
        self.assertFalse(temporary.exists())

    def test_local_gate_rejects_unplanned_target(self):
        plan = compat.make_plan(catalog("19.5.1"), compat.empty_state())
        with mock.patch.object(sys, "argv", ["compat.py", "run", "--platform", "linux-x64",
                                            "--target", "20.0.0", "--bridge", "/bridge"]), \
                mock.patch.dict(os.environ, {"COMPAT_PLAN": json.dumps(plan)}), \
                mock.patch.object(compat, "run_pairs") as run, self.assertRaises(compat.GateError):
            compat.main()
        run.assert_not_called()

    def test_reporting_reads_only_plan_and_run_identity(self):
        with mock.patch.object(sys, "argv", ["report.py", "--repo", REPO, "--run-id", "42"]), \
                mock.patch.dict(os.environ, {"COMPAT_PLAN": "", "GH_TOKEN": "placeholder"}), \
                mock.patch.object(report, "API"), mock.patch.object(report, "publish") as publish:
            report.main()
        self.assertEqual(publish.call_args.args[1:], (REPO, 42, {"targets": {}, "include": []}))
        with mock.patch.object(sys, "argv", ["report.py", "--repo", REPO, "--run-id", "-1"]), \
                self.assertRaises(compat.GateError):
            report.main()


class APITests(unittest.TestCase):
    def test_request_only_attaches_token_to_github_api(self):
        response = mock.MagicMock()
        response.__enter__.return_value = io.BytesIO(b'{"ok":true}')
        with mock.patch.object(compat.urllib.request, "urlopen", return_value=response) as opened:
            self.assertEqual(compat.API("test-placeholder").request("/repos/example/bridge", "POST", {}),
                             {"ok": True})
        request = opened.call_args.args[0]
        self.assertEqual(request.full_url, "https://api.github.com/repos/example/bridge")
        self.assertEqual(request.get_header("Authorization"), "Bearer test-placeholder")
        self.assertEqual(request.data, b"{}")

    def test_pagination_reads_all_pages_and_preserves_filters(self):
        api = compat.API()
        with mock.patch.object(api, "request", side_effect=[list(range(100)), [100]]) as request:
            self.assertEqual(list(api.pages("/items?state=all")), list(range(101)))
        self.assertIn("state=all&per_page=100&page=2", request.call_args.args[0])

    def test_pagination_rejects_unexpected_and_unbounded_responses(self):
        api = compat.API()
        with mock.patch.object(api, "request", return_value={}):
            with self.assertRaises(compat.GateError):
                list(api.pages("/items"))
        with mock.patch.object(api, "request", return_value=[{}] * 100):
            with self.assertRaises(compat.GateError):
                list(api.pages("/items"))


class VerificationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="omp-compatci-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def fake_download(self, url, path):
        path.write_bytes((SHA + "  omp-linux-x64\n").encode()
                         if url.endswith("SHA256SUMS.txt") else PAYLOAD)

    def verify(self, digest="sha256:" + SHA, platform="linux-x64"):
        return compat.verified_binary("19.6.0", platform, {"digest": digest}, self.root)

    def test_binary_becomes_executable_only_after_both_digest_checks(self):
        with mock.patch.object(compat, "download", side_effect=self.fake_download):
            binary = self.verify()
        self.assertEqual(binary.read_bytes(), PAYLOAD)
        self.assertEqual(stat.S_IMODE(binary.stat().st_mode), 0o700)

    def test_missing_metadata_or_platform_prevents_any_download(self):
        with mock.patch.object(compat, "download") as download:
            for digest, platform in (("", "linux-x64"), ("sha256:bad", "linux-x64"),
                                     ("sha256:" + SHA, "unsupported")):
                with self.assertRaises(compat.GateError):
                    self.verify(digest, platform)
        download.assert_not_called()

    def test_metadata_manifest_disagreement_never_downloads_binary(self):
        with mock.patch.object(compat, "download", side_effect=self.fake_download) as download:
            with self.assertRaises(compat.GateError):
                self.verify("sha256:" + "0" * 64)
        self.assertEqual(download.call_count, 1)

    def test_payload_mismatch_never_makes_binary_executable(self):
        def corrupt(url, path):
            self.fake_download(url, path)
            if not url.endswith("SHA256SUMS.txt"):
                path.write_bytes(b"corrupt")
        with mock.patch.object(compat, "download", side_effect=corrupt):
            with self.assertRaises(compat.GateError):
                self.verify()
        self.assertEqual((self.root / "omp-19.6.0").stat().st_mode & 0o111, 0)

    def test_manifest_requires_exact_unique_name(self):
        self.assertEqual(compat.sums_digest(SHA.upper() + " *omp-linux-x64\n", "omp-linux-x64"), SHA)
        for text in (SHA + "  ../omp-linux-x64", "garbage", (SHA + "  omp-linux-x64\n") * 2):
            with self.assertRaises(compat.GateError):
                compat.sums_digest(text, "omp-linux-x64")

    def test_download_streams_bytes_without_authentication(self):
        response = mock.MagicMock()
        response.__enter__.return_value = io.BytesIO(PAYLOAD)
        destination = self.root / "download"
        with mock.patch.object(compat.urllib.request, "urlopen", return_value=response) as opened:
            compat.download("https://github.com/example/download", destination)
        self.assertEqual(destination.read_bytes(), PAYLOAD)
        self.assertIsNone(opened.call_args.args[0].get_header("Authorization"))

    def test_all_pairs_continue_after_failure_without_inherited_credentials(self):
        plan = gate_plan()
        with mock.patch.object(compat, "verified_binary", return_value=self.root / "stock"), \
                mock.patch.object(compat, "run_gate", side_effect=[False, True, True]) as run, \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaises(compat.GateError):
            compat.run_pairs(plan, "linux-x64", self.root / "bridge", self.root, self.root / "check.py")
        self.assertEqual(run.call_count, 3)
        command, environment = run.call_args.args
        self.assertIn("--other-omp", command)
        self.assertEqual(set(environment), {"PATH", "LANG", "TMPDIR"})

    def test_missing_asset_does_not_skip_other_version_gates(self):
        plan = gate_plan()
        with mock.patch.object(compat, "verified_binary", side_effect=[compat.GateError("missing"),
                                                                      self.root / "stock"]), \
                mock.patch.object(compat, "run_gate", return_value=True) as run, \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaises(compat.GateError):
            compat.run_pairs(plan, "linux-x64", self.root / "bridge", self.root, self.root / "check.py")
        self.assertEqual(run.call_count, 1)

    def test_successful_gate_and_timeout_group_cleanup(self):
        process = mock.Mock(pid=123)
        process.wait.return_value = 0
        with mock.patch.object(compat.subprocess, "Popen", return_value=process):
            self.assertTrue(compat.run_gate(["fake"], {}))
        process.wait.side_effect = [subprocess.TimeoutExpired("fake", 480),
                                    subprocess.TimeoutExpired("fake", 30), 0]
        with mock.patch.object(compat.subprocess, "Popen", return_value=process), \
                mock.patch.object(compat.os, "killpg") as kill:
            self.assertFalse(compat.run_gate(["fake"], {}))
        self.assertEqual(kill.call_args_list, [mock.call(123, signal.SIGTERM), mock.call(123, signal.SIGKILL)])


class ReportingTests(unittest.TestCase):
    def test_old_platform_failure_cannot_block_new_target_success(self):
        plan = compat.make_plan(catalog("19.5.1", "19.6.0", "19.7.0", "19.8.0"), compat.empty_state())
        conclusions = successful_jobs(plan)
        conclusions["Compatibility (darwin-arm64 / 19.7.0)"] = "failure"
        state = report.merge_passes(compat.empty_state(), plan, conclusions)
        self.assertNotIn("19.7.0", state["passed"]["darwin-arm64"])
        self.assertEqual(state["passed"]["darwin-arm64"]["19.8.0"], ["19.7.0"])
        self.assertEqual(state["passed"]["linux-x64"]["19.7.0"], ["19.6.0"])
        retry = compat.make_plan(catalog("19.5.1", "19.6.0", "19.7.0", "19.8.0"), state)
        self.assertEqual([(job["platform"], job["target"]) for job in retry["include"]],
                         [("darwin-arm64", "19.7.0")])

    def test_only_official_success_adds_rows_and_preserves_history(self):
        plan = compat.make_plan(catalog("19.5.1", "19.6.0"), compat.empty_state())
        for conclusion in ("failure", "cancelled", "skipped", None, "success"):
            state = compat.empty_state()
            state["passed"]["linux-x64"]["19.5.1"] = ["19.5.1"]
            merged = report.merge_passes(state, plan, {"Compatibility (darwin-arm64 / 19.6.0)": conclusion})
            self.assertEqual(merged["passed"]["linux-x64"], {"19.5.1": ["19.5.1"]})
            self.assertEqual(merged["passed"]["darwin-arm64"],
                             {"19.6.0": ["19.5.1"]} if conclusion == "success" else {})

    def test_more_than_200_releases_retain_compact_history_and_recent_table(self):
        releases = catalog("19.5.1", *("19.6." + str(index) for index in range(220)))
        state = compat.empty_state()
        for _ in range(50):
            plan = compat.make_plan(releases, state)
            if not plan["include"]:
                break
            state = report.merge_passes(state, plan, successful_jobs(plan))
        self.assertEqual(len(state["passed"]["linux-x64"]), 221)
        body = report.report_body(state, {"include": []}, {}, "workflow-link", True)
        self.assertLess(len(body), 60000)
        self.assertLessEqual(len(report.recent_rows(state)), 2 + report.RECENT_TARGETS * 2)
        self.assertEqual(compat.read_state(issue(body=body)), state)
        self.assertEqual(compat.make_plan(releases, state)["include"], [])

    def test_job_results_use_latest_attempt_and_ignore_running_conclusion(self):
        api = mock.Mock()
        api.request.return_value = {"jobs": [{"name": "Compatibility (linux-x64 / 19.6.0)",
                                             "status": "in_progress", "conclusion": "success"}]}
        self.assertEqual(report.job_conclusions(api, REPO, 1), {"Compatibility (linux-x64 / 19.6.0)": None})
        self.assertIn("filter=latest", api.request.call_args.args[0])
        api.request.return_value = {"jobs": [{"name": "same"}, {"name": "same"}]}
        with self.assertRaises(compat.GateError):
            report.job_conclusions(api, REPO, 1)

    def test_failure_dedup_is_exact_target_and_requires_bot_marker(self):
        title = "OMP compatibility failure: linux-x64 / 19.6.0"
        api = mock.Mock()
        api.pages.return_value = [issue(title=title, user={"login": "someone"}),
                                 issue(title="OMP compatibility failure: linux-x64 / 20.0.0"),
                                 issue(title=title, state="closed")]
        report.failure_issue(api, REPO, "linux-x64", "19.6.0", [["19.6.0", "19.5.1"]], "workflow-link")
        path, method, data = api.request.call_args.args
        self.assertTrue(path.endswith("/7"))
        self.assertEqual(method, "PATCH")
        self.assertEqual(data["state"], "open")
        self.assertIn("target 19.6.0", data["body"])
        self.assertIn("workflow-link", data["body"])
        api.pages.return_value = []
        report.failure_issue(api, REPO, "discovery", "discovery", [], "workflow-link")
        self.assertEqual(api.request.call_args.args[1], "POST")

    def test_exact_recovered_bot_issue_closes_without_creating_new_issue(self):
        api = mock.Mock()
        title = "OMP compatibility failure: darwin-arm64 / 19.6.0"
        api.pages.return_value = [issue(title=title, state="open")]
        report.failure_issue(api, REPO, "darwin-arm64", "19.6.0", [], "recovery-link", recovered=True)
        self.assertEqual(api.request.call_args.args[2]["state"], "closed")
        self.assertIn("recovery-link", api.request.call_args.args[2]["body"])
        api.request.reset_mock()
        api.pages.return_value = [issue(title=title, state="closed")]
        report.failure_issue(api, REPO, "darwin-arm64", "19.6.0", [], "link", recovered=True)
        api.request.assert_not_called()
        api.pages.return_value = []
        report.failure_issue(api, REPO, "darwin-arm64", "19.6.0", [], "link", recovered=True)
        api.request.assert_not_called()

    def test_cancelled_individual_target_opens_failure_issue(self):
        plan = compat.make_plan(catalog("19.5.1"), compat.empty_state())
        jobs = {name: "cancelled" for name in successful_jobs(plan)}
        api = mock.Mock()
        with mock.patch.object(report, "failure_issue") as failed:
            report.update_failures(api, REPO, plan, jobs, "link")
        self.assertEqual(failed.call_args_list, [
            mock.call(api, REPO, job["platform"], "19.5.1", [["19.5.1", "19.5.1"]],
                      "link", recovered=False) for job in plan["include"]])

    def test_publish_records_target_success_and_opens_only_actual_target_failure(self):
        api = mock.Mock()
        plan = compat.make_plan(catalog("19.5.1", "19.6.0"), compat.empty_state())
        jobs = {"Discover stable releases": "success", **successful_jobs(plan)}
        jobs["Compatibility (darwin-arm64 / 19.5.1)"] = "failure"
        with mock.patch.object(report, "job_conclusions", return_value=jobs), \
                mock.patch.object(report, "matrix_issue", return_value=None), \
                mock.patch.object(report, "failure_issue") as failed, \
                mock.patch.object(report, "upsert_matrix") as matrix:
            report.publish(api, REPO, 3, plan)
        failures = [call for call in failed.call_args_list if not call.kwargs.get("recovered")]
        self.assertEqual([(call.args[2], call.args[3]) for call in failures], [("darwin-arm64", "19.5.1")])
        state = compat.read_state(issue(body=matrix.call_args.args[3]))
        self.assertEqual(state["passed"]["darwin-arm64"], {"19.6.0": ["19.5.1"]})

    def test_discovery_failure_cannot_create_passing_rows(self):
        jobs = {"Discover stable releases": "failure", "Compatibility (linux-x64 / 19.6.0)": "success"}
        plan = compat.make_plan(catalog("19.5.1", "19.6.0"), compat.empty_state())
        with mock.patch.object(report, "job_conclusions", return_value=jobs), \
                mock.patch.object(report, "matrix_issue", return_value=None), \
                mock.patch.object(report, "failure_issue") as failed, \
                mock.patch.object(report, "upsert_matrix") as matrix:
            report.publish(mock.Mock(), REPO, 3, plan)
        self.assertEqual(failed.call_args_list[0].args[2], "discovery")
        self.assertEqual(compat.read_state(issue(body=matrix.call_args.args[3])), compat.empty_state())

    def test_corrupt_state_opens_actionable_issue_without_overwriting_history(self):
        with mock.patch.object(report, "job_conclusions", return_value={}), \
                mock.patch.object(report, "matrix_issue", return_value=issue(body="corrupt")), \
                mock.patch.object(report, "failure_issue") as failed, \
                mock.patch.object(report, "upsert_matrix") as matrix, self.assertRaises(compat.GateError):
            report.publish(mock.Mock(), REPO, 3, {"targets": {}, "include": []})
        self.assertEqual([call.args[2] for call in failed.call_args_list], ["discovery", "reporting"])
        matrix.assert_not_called()

    def test_upsert_creates_or_updates_same_persistent_matrix(self):
        api = mock.Mock()
        report.upsert_matrix(api, REPO, None, "body")
        self.assertEqual(api.request.call_args.args[1], "POST")
        report.upsert_matrix(api, REPO, issue(), "updated")
        self.assertEqual(api.request.call_args.args[1], "PATCH")
        self.assertEqual(api.request.call_args.args[2]["body"], "updated")


class SmokeDriverTests(unittest.TestCase):
    def test_future_stable_and_decimal_build_stamp_are_accepted(self):
        for version in ("19.5.1", "19.6.0+123", "20.0.0", "21.3.4+0"):
            self.assertEqual(check.fixture_version("omp/" + version), version)
        for version in ("19.5.0", "19.6", "19.6.0-rc.1", "019.6.0", "19.6.0+junk", "20.0.0\n"):
            with self.assertRaises(check.Failure):
                check.fixture_version("omp/" + version)

    def test_clean_profiles_strip_credentials_and_keep_all_state_isolated(self):
        with tempfile.TemporaryDirectory(prefix="omp-compatci-") as temporary, \
                mock.patch.dict(os.environ, {"GH_TOKEN": "placeholder", "OMP_DAEMON_DIR": "/not-used"}):
            root = Path(temporary)
            env, agent = check.clean_environment(root, "/bin/omp")
            self.assertNotIn("GH_TOKEN", env)
            self.assertTrue(agent.is_relative_to(root))
            for key in ("HOME", "TMPDIR", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "OMP_DAEMON_DIR"):
                self.assertTrue(Path(env[key]).is_relative_to(root))
                self.assertEqual(stat.S_IMODE(Path(env[key]).stat().st_mode), 0o700)

    def test_local_mixed_executable_argument_and_ssh_conflict(self):
        with mock.patch.object(sys, "argv", ["check.py", "/bridge", "--omp", "/a", "--other-omp", "/b"]):
            args, extra = check.arguments()
        self.assertEqual((args.omp, args.other_omp, extra), ("/a", "/b", []))
        with mock.patch.object(sys, "argv", ["check.py", "/bridge", "--other-omp", "/b", "--ssh", "host"]), \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            check.arguments()

    def diagnostic(self, connected, command):
        return {"returncode": 0 if connected else 1, "data": {
            "state": "connected" if connected else "disconnected", "live": connected,
            "fresh": True, "bridge_version": "0.2.0", "bridge_protocol": 3,
            "local_daemon": {"build": "19.6.0+123"}, "counts": {"local": 1, "remote": 1},
            "checks": [{"name": "bridge", "ok": connected}, {"name": "daemon", "ok": True}]
            if command == "doctor" else []}}

    def test_status_and_doctor_cover_connected_and_teardown(self):
        for connected in (True, False):
            fixture = mock.Mock()
            fixture.command.side_effect = lambda _, command: self.diagnostic(connected, command)
            check.check_diagnostics(fixture, "19.6.0+123", connected, 1)
            self.assertEqual(fixture.command.call_count, 2)

    def test_diagnostics_wait_for_rate_limited_count_snapshot(self):
        fixture = mock.Mock()
        pending = self.diagnostic(True, "status")
        pending["data"]["counts"] = {"local": 0, "remote": 0}
        fixture.command.side_effect = [pending, self.diagnostic(True, "status"),
                                       self.diagnostic(True, "doctor")]
        with mock.patch.object(check.threading.Event, "wait", return_value=None):
            check.check_diagnostics(fixture, "19.6.0+123", True, 1)
        self.assertEqual(fixture.command.call_count, 3)

    def test_diagnostics_reject_wrong_identity_and_false_success(self):
        for field, value in (("bridge_protocol", 2), ("live", False), ("local_daemon", {"build": "20.0.0"})):
            result = self.diagnostic(True, "status")
            result["data"][field] = value
            fixture = mock.Mock()
            fixture.command.return_value = result
            with self.assertRaises(check.Failure):
                check.check_diagnostics(fixture, "19.6.0+123", True, 1)
        result = self.diagnostic(False, "status")
        result["returncode"] = 0
        with self.assertRaises(check.Failure):
            check.check_diagnostics(mock.Mock(command=mock.Mock(return_value=result)),
                                    "19.6.0+123", False, 1)


if __name__ == "__main__":
    unittest.main()
