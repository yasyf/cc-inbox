from graphlib import TopologicalSorter
import json
from pathlib import Path
import subprocess
import unittest

EXPECTED_CANCEL = "${{ inputs.commit == '' }}"


def load_yaml(path):
    return json.loads(subprocess.check_output(["ruby", "-rjson", "-ryaml", "-e", "puts JSON.generate(YAML.load_file(ARGV[0]))", str(path)], text=True))


def load_workflow(name):
    return load_yaml(Path(".github/workflows") / name)


class NativeReleaseGateTest(unittest.TestCase):
    def setUp(self):
        self.release = load_workflow("release.yml")
        self.ci = load_workflow("ci.yml")

    def test_cask_clears_quarantine_before_first_execution(self):
        casks = load_yaml(Path(".goreleaser.yaml"))["homebrew_casks"]
        cask = next(cask for cask in casks if cask["name"] == "cci")
        self.assertEqual(cask["binaries"], ["cci", "cci-core"])
        self.assertEqual(cask["hooks"]["pre"]["install_steps"].splitlines(), [
            "on_macos do",
            '  run "/usr/bin/xattr", args: ["-dr", "com.apple.quarantine", "{{ .StagedPath }}/cci"]',
            '  run "/usr/bin/xattr", args: ["-dr", "com.apple.quarantine", "{{ .StagedPath }}/cci-core"]',
            '  run "{{ .StagedPath }}/cci", args: ["--version"]',
            "end",
        ])

    def test_exact_commit_and_native_failure_dependencies(self):
        jobs = self.release["jobs"]
        descriptor = jobs["descriptor"]
        self.assertEqual(descriptor["needs"], "release")
        self.assertEqual(descriptor["outputs"], {"commit": "${{ steps.commit.outputs.sha }}"})
        commit_steps = [step for step in descriptor["steps"] if step.get("id") == "commit"]
        self.assertEqual(len(commit_steps), 1)
        self.assertIn('echo "sha=$(git rev-parse HEAD)" >> "$GITHUB_OUTPUT"', commit_steps[0]["run"])
        guides = jobs["post-release-guides"]
        self.assertEqual(guides["needs"], "descriptor")
        self.assertEqual(guides["with"], {"commit": "${{ needs.descriptor.outputs.commit }}", "parallel_commits": True})
        for key in ["if", "continue-on-error", "concurrency", "steps"]:
            self.assertNotIn(key, guides)
        self.assertNotIn("descriptor-agreement", jobs)
        self.assertNotIn("plugin-archive", jobs)
        steps = descriptor["steps"]
        upload_index = next(i for i, step in enumerate(steps) if step.get("name") == "Upload descriptor to release")
        agreement_index, agreement = next((i, step) for i, step in enumerate(steps) if step.get("name") == "Plugin manifest version equals the pinned binrun descriptor")
        archive_index, archive = next((i, step) for i, step in enumerate(steps) if step.get("name") == "Publish the plugin tree with its checksum, which a Sprite's plugin pin installs")
        self.assertGreater(agreement_index, upload_index)
        self.assertGreater(archive_index, upload_index)
        self.assertEqual(agreement["env"]["LANDED_SHA"], "${{ steps.commit.outputs.sha }}")
        self.assertIn('git show "${LANDED_SHA}:plugin/.claude-plugin/plugin.json"', agreement["run"])
        self.assertIn('test "$manifest" = "$pinned"', agreement["run"])
        self.assertEqual(archive["env"]["LANDED_SHA"], "${{ steps.commit.outputs.sha }}")
        self.assertIn('archive --format=tar "${LANDED_SHA}:plugin"', archive["run"])
        self.assertNotIn("concurrency", self.release)
        graph = {name: ([job["needs"]] if isinstance(job.get("needs"), str) else job.get("needs", [])) for name, job in jobs.items()}
        for parents in graph.values():
            self.assertTrue(set(parents) <= jobs.keys())
        self.assertEqual(set(TopologicalSorter(graph).static_order()), jobs.keys())

    def test_permissions_and_single_validation_calls(self):
        jobs = self.release["jobs"]
        guides = jobs["post-release-guides"]
        self.assertFalse(any(job.get("uses") == "./.github/workflows/ci.yml" for job in jobs.values()))
        self.assertRegex(guides["uses"], r"^yasyf/cc-guides/\.github/workflows/guides\.yml@[0-9a-f]{40}$")
        self.assertEqual(guides["permissions"], {"contents": "write"})
        self.assertEqual(guides["secrets"], "inherit")
        self.assertEqual(jobs["descriptor"]["permissions"], {"contents": "write"})
        self.assertEqual(sum(job.get("uses") == guides["uses"] for job in jobs.values()), 1)

    def test_read_only_pr_native_call_fixture_matches_release(self):
        fixture = load_workflow("native-release-contract.yml")
        jobs = fixture["jobs"]
        self.assertEqual(set(jobs), {"source", "native-guides"})
        self.assertEqual(fixture["permissions"], {"contents": "read"})
        self.assertNotIn("concurrency", fixture)
        self.assertEqual(jobs["source"]["outputs"], {"commit": "${{ steps.commit.outputs.sha }}"})
        self.assertEqual(jobs["source"]["steps"][0]["with"], {"ref": "${{ github.event.pull_request.head.sha }}"})
        expected = dict(self.release["jobs"]["post-release-guides"])
        expected["needs"] = "source"
        expected["with"] = dict(expected["with"], commit="${{ needs.source.outputs.commit }}")
        self.assertEqual(jobs["native-guides"], expected)
        source = Path(".github/workflows/native-release-contract.yml").read_text()
        self.assertIn("  pull_request:", source)
        self.assertNotIn("workflow_dispatch", source)
        self.assertNotIn("  push:", source)

    def test_polling_and_redispatch_removed(self):
        source = Path(".github/workflows/release.yml").read_text()
        for command in ["gh run watch", "gh run view", "workflow_run_id", "/dispatches", "wait_for_run"]:
            self.assertNotIn(command, source)
        self.assertFalse(Path(".github/scripts/test-release-observer.py").exists())

    def test_exact_commit_profile_and_cancellation(self):
        self.assertEqual(self.ci["permissions"], {"contents": "read"})
        self.assertEqual(self.ci["concurrency"]["group"], "${{ github.workflow }}-${{ inputs.commit || github.event.pull_request.number || github.ref }}")
        self.assertEqual(self.ci["concurrency"]["cancel-in-progress"], EXPECTED_CANCEL)
        self.assertNotIn("schedule", self.ci["true"])
        for job in self.ci["jobs"].values():
            self.assertEqual(job["runs-on"], "ubuntu-latest")
            self.assertIn("timeout-minutes", job)

    def test_weekly_runs_the_slow_tests_and_macos(self):
        weekly = load_workflow("weekly.yml")
        self.assertEqual(weekly["true"]["schedule"], [{"cron": "17 9 * * 1"}])
        self.assertIn("workflow_dispatch", weekly["true"])
        self.assertEqual({job["runs-on"] for job in weekly["jobs"].values()}, {"ubuntu-latest", "macos-latest"})
        for job in weekly["jobs"].values():
            self.assertIn("timeout-minutes", job)


if __name__ == "__main__":
    unittest.main(verbosity=2)
