# Copyright (c) ByteDance Ltd. and/or its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check the compile gate and nightly workflow against their GitHub contracts."""

import importlib.util
import re
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

ROOT = Path(__file__).resolve().parents[3]
WORKFLOWS = ROOT / ".github/workflows"
MIRROR = "gluten-ci.yaml"


def workflow(name):
    return yaml.load((WORKFLOWS / name).read_text(), Loader=yaml.BaseLoader)


def condition(expression, context):
    """Evaluate the boolean and equality subset used by these job conditions."""
    source = expression.strip().removeprefix("${{").removesuffix("}}").strip()
    source = re.sub(r"(?:needs|github)\.[\w.-]+", lambda m: repr(context[m[0]]), source)
    source = (
        source.replace("always()", "True").replace("&&", " and ").replace("||", " or ")
    )
    source = re.sub(r"!(?!=)", " not ", source)
    tokens = re.compile(r"(?:True|False|and|or|not|==|!=|[()\s]|'[A-Za-z0-9_./-]*')+")
    if not tokens.fullmatch(source):
        raise AssertionError(f"Unsupported test expression: {source}")
    return eval(" ".join(source.split()), {"__builtins__": {}}, {})


class GlutenCIWorkflowsTest(unittest.TestCase):
    def assert_candidate_caller(self, job, mode):
        self.assertEqual(job["uses"], f"./.github/workflows/{MIRROR}")
        self.assertNotIn("secrets", job)
        self.assertEqual(
            job["with"],
            {
                "mode": mode,
                "bolt_sha": "${{ github.sha }}",
                "gluten_sha": "main",
            },
        )

    def test_nightly_matrix_preserves_all_38_downstream_tasks(self):
        cells = workflow(MIRROR)["jobs"]["spark"]["strategy"]["matrix"]["include"]
        self.assertEqual(len(cells), 38)
        self.assertEqual(len({cell["id"] for cell in cells}), 38)
        self.assertEqual(
            {cell["spark"] for cell in cells}, {"3.5", "4.0", "4.1", "4.2"}
        )
        self.assertEqual(sum(c["stage"] == "package" for c in cells), 12)
        for version in ("3.5", "4.0", "4.1", "4.2"):
            stages = {c["stage"] for c in cells if c["spark"] == version}
            self.assertTrue(
                {"spark-1", "spark-2", "spark-3", "extended", "slow-hive"} <= stages
            )

    def test_gluten_runs_and_must_pass_even_when_bolt_results_are_reused(self):
        build = workflow("build-test.yml")
        self.assertEqual(set(build["on"]), {"pull_request", "merge_group"})
        jobs = build["jobs"]
        compile_job = jobs["gluten-backend-compile"]
        self.assert_candidate_caller(compile_job, "native")
        self.assertNotIn("needs", compile_job)
        self.assertNotIn("if", compile_job)
        source = jobs["source-result"]
        self.assertIn("gluten-backend-compile", source["needs"])
        self.assertIn("gluten-ci-check", source["needs"])

        context = {
            "needs.reuse-check.result": "success",
            "needs.changes.result": "success",
            "needs.gluten-ci-check.result": "success",
            "needs.build-test.result": "skipped",
            "needs.build-only.result": "skipped",
            "needs.changes.outputs.source_code": "false",
        }
        for reused, result, publish in (
            ("false", "success", True),
            ("false", "skipped", False),
            ("false", "failure", False),
            ("false", "cancelled", False),
            ("true", "success", True),
            ("true", "skipped", False),
            ("true", "failure", False),
            ("true", "cancelled", False),
        ):
            with self.subTest(reused=reused, result=result):
                status = context | {
                    "needs.reuse-check.outputs.hit": reused,
                    "needs.gluten-backend-compile.result": result,
                }
                self.assertEqual(condition(source["if"], status), publish)
                self.assertFalse(
                    condition(
                        source["if"], status | {"needs.reuse-check.result": "failure"}
                    )
                )
                for check_result in ("failure", "cancelled", "skipped"):
                    self.assertFalse(
                        condition(
                            source["if"],
                            status | {"needs.gluten-ci-check.result": check_result},
                        )
                    )

    def test_compile_prerequisite_scripts_exist(self):
        steps = workflow("build-test.yml")["jobs"]["reuse-check"]["steps"]
        for step in steps:
            for path in re.findall(
                r"python3 (\.github/scripts/[\w.-]+\.py)", step.get("run", "")
            ):
                self.assertTrue((ROOT / path).is_file(), path)

    def test_nightly_requires_main_and_only_upstream_can_schedule(self):
        nightly = workflow("gluten-backend-nightly.yml")
        self.assertEqual(
            nightly["on"],
            {"schedule": [{"cron": "0 18 * * *"}], "workflow_dispatch": ""},
        )
        self.assertNotEqual(
            nightly["concurrency"]["group"],
            workflow("build-test.yml")["concurrency"]["group"],
        )
        (job,) = nightly["jobs"].values()
        self.assert_candidate_caller(job, "full")
        for event, repo, ref, expected in (
            ("schedule", "bytedance/bolt", "refs/heads/main", True),
            ("schedule", "contributor/bolt", "refs/heads/main", False),
            ("workflow_dispatch", "bytedance/bolt", "refs/heads/main", True),
            ("workflow_dispatch", "bytedance/bolt", "refs/heads/feature", False),
        ):
            with self.subTest(event=event, repo=repo, ref=ref):
                self.assertEqual(
                    condition(
                        job["if"],
                        {
                            "github.event_name": event,
                            "github.repository": repo,
                            "github.ref": ref,
                        },
                    ),
                    expected,
                )

    def test_partial_nightly_retry_downloads_successful_native_artifact(self):
        jobs = workflow(MIRROR)["jobs"]
        upload = next(
            s for s in jobs["native"]["steps"] if s.get("if") == "inputs.mode == 'full'"
        )
        download = next(
            s["with"]
            for s in jobs["spark"]["steps"]
            if s.get("uses", "").startswith("actions/download-artifact@")
        )

        def render(value, context):
            return re.sub(r"\$\{\{\s*(.*?)\s*\}\}", lambda m: context[m[1]], value)

        # Native completed in attempt 1; only the failed downstream job reruns.
        native_context = {
            "github.run_attempt": "1",
            f"steps.{upload.get('id')}.outputs.artifact-id": "101",
        }
        retry_context = {"github.run_attempt": "2"}
        retry_context.update(
            {
                f"needs.native.outputs.{key}": render(value, native_context)
                for key, value in jobs["native"].get("outputs", {}).items()
            }
        )
        requested = render(
            download.get("artifact-ids", download.get("name", "")), retry_context
        )
        self.assertEqual(requested, "101")
        self.assertEqual(download["merge-multiple"], "true")
        self.assertNotIn("run-id", download)
        self.assertNotIn("repository", download)

    def test_workflow_uses_candidate_checkout_without_cache_deployment_details(self):
        definition = workflow(MIRROR)
        self.assertEqual(set(definition["on"]), {"workflow_call", "workflow_dispatch"})
        self.assertEqual(definition["jobs"]["spark"]["if"], "inputs.mode == 'full'")
        for name in ("native", "spark"):
            checkouts = [
                s["with"]
                for s in definition["jobs"][name]["steps"]
                if s.get("uses", "").startswith("actions/checkout@")
            ]
            self.assertEqual(len(checkouts), 2)
            self.assertEqual(checkouts[0]["ref"], "${{ env.BOLT_SHA }}")
            self.assertEqual(checkouts[1]["repository"], "apache/gluten")
            self.assertEqual(checkouts[1]["ref"], "${{ env.GLUTEN_SHA }}")
        text = (WORKFLOWS / MIRROR).read_text()
        for forbidden in (
            "actions/cache/",
            "bolt-arrow",
            "configure-local",
            "PIP_CACHE_DIR",
            "GLUTEN_CACHE_ROOT",
            "GLUTEN_MAVEN_REPO",
        ):
            self.assertNotIn(forbidden, text)
        self.assertIn("CCACHE_SECONDARY_STORAGE", text)


class ARMCIIntegrationTest(unittest.TestCase):
    def test_x86_container_jobs_exclude_arm_runners(self):
        checked = 0
        for path in sorted(WORKFLOWS.glob("*.y*ml")):
            for job_id, job in workflow(path.name).get("jobs", {}).items():
                container = job.get("container", {})
                image = (
                    container.get("image") if isinstance(container, dict) else container
                )
                if image != "bolt-registry:5000/bolt-ci:20260921":
                    continue
                checked += 1
                with self.subTest(workflow=path.name, job=job_id):
                    labels = set(job["runs-on"])
                    self.assertIn("self-hosted", labels)
                    self.assertIn("X64", labels)
                    self.assertNotIn("ARM64", labels)
                    self.assertFalse(
                        labels
                        <= {"self-hosted", "ARM64", "medium", "small", "bolt-arm64"}
                    )
        self.assertGreater(checked, 0)

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "merge_queue_ci", ROOT / ".github/scripts/merge_queue_ci.py"
        )
        cls.gate = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.gate)

    def test_arm_completion_reconciles_gate(self):
        arm = workflow("build-test-arm.yml")
        gate = workflow("merge-queue-gate.yml")
        self.assertIn(arm["name"], gate["on"]["workflow_run"]["workflows"])
        self.assertIn("pull_request", arm["on"])
        self.assertIn("merge_group", arm["on"])
        for event in ("pull_request", "merge_group", "workflow_dispatch"):
            self.assertEqual(
                condition(
                    gate["jobs"]["reconcile"]["if"],
                    {"github.event.workflow_run.event": event},
                ),
                event != "workflow_dispatch",
            )

    def test_gate_waits_for_arm_and_rejects_failed_or_cancelled_arm(self):
        for event in ("pull_request", "merge_group"):
            for arm_state, expected in (
                (None, ("in_progress", None)),
                (("queued", None), ("in_progress", None)),
                (("in_progress", None), ("in_progress", None)),
                (("completed", "failure"), ("completed", "failure")),
                (("completed", "cancelled"), ("completed", "failure")),
                (("completed", "success"), ("completed", "success")),
            ):
                with self.subTest(event=event, arm_state=arm_state):
                    source = {
                        "head_sha": "a" * 40,
                        "event": event,
                        "created_at": "2026-12-08T00:00:00Z",
                    }

                    def runs(api, repository, name, head_sha, source_event):
                        state = (
                            arm_state
                            if name == "build-test-arm.yml"
                            else ("completed", "success")
                        )
                        if state is None:
                            return []
                        return [
                            {
                                **source,
                                "id": 1,
                                "run_attempt": 1,
                                "status": state[0],
                                "conclusion": state[1],
                            }
                        ]

                    with patch.object(
                        self.gate, "list_workflow_runs", side_effect=runs
                    ):
                        correlated = self.gate.correlated_ci_runs(
                            Mock(), "owner/repo", source
                        )
                    self.assertEqual(self.gate.check_state(correlated), expected)

    def test_arm_source_evidence_participates_in_merge_identity(self):
        salt = "test-config"
        config = self.gate.config_hash(salt)
        merge_sha, head_sha = "a" * 40, "b" * 40
        runs = {
            name: {
                "id": i,
                "path": f".github/workflows/{name}",
                "head_sha": head_sha,
                "run_attempt": 1,
            }
            for i, name in enumerate(self.gate.REQUIRED_WORKFLOWS, 1)
        }
        self.assertIn("build-test-arm.yml", runs)
        for mismatched in (False, True):
            with self.subTest(mismatched=mismatched):
                artifacts = {
                    run["id"]: [
                        {
                            "id": run["id"],
                            "name": self.gate.source_artifact_name(
                                name,
                                run["id"],
                                1,
                                "c" * 40
                                if mismatched and name == "build-test-arm.yml"
                                else merge_sha,
                                config,
                            ),
                        }
                    ]
                    for name, run in runs.items()
                }
                api = Mock()
                api.request.return_value = {
                    "parents": [{"sha": "d" * 40}, {"sha": head_sha}],
                    "tree": {"sha": "e" * 40},
                }
                with patch.object(
                    self.gate,
                    "list_run_artifacts",
                    side_effect=lambda api, repo, run_id: artifacts[run_id],
                ):
                    if mismatched:
                        with self.assertRaisesRegex(
                            RuntimeError, "different merge commits"
                        ):
                            self.gate.reusable_pr_result(api, "owner/repo", runs, salt)
                    else:
                        result = self.gate.reusable_pr_result(
                            api, "owner/repo", runs, salt
                        )
                        self.assertEqual(result["merge_sha"], merge_sha)
                        self.assertIn("build-test-arm.yml", result["source_runs"])
