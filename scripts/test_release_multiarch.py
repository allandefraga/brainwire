"""Exercise the manifest guard embedded in the release workflow."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/release.yml"


def manifest_guard():
    text = WORKFLOW.read_text()
    section = text.split("      - name: Create the manifest from tested digests", 1)[1]
    source = section.split("          python - <<'PY'\n", 1)[1].split("          PY\n", 1)[0]
    return textwrap.dedent(source)


class MultiarchManifestTests(unittest.TestCase):
    def test_release_branches_run_ci_before_tagging(self):
        ci = WORKFLOW.with_name("ci.yml").read_text()
        self.assertIn('branches: [main, "release/**"]', ci)
        self.assertIn("  workflow_dispatch:", ci)
        self.assertIn("python scripts/check_docs_links.py", ci)
        self.assertIn("python scripts/check_docs_site.py", ci)

    def validate(self, entries):
        with tempfile.TemporaryDirectory(prefix="brainwire-manifest-test-") as temporary:
            root = Path(temporary)
            (root / "image-metadata").mkdir()
            for arch, digit in (("amd64", "a"), ("arm64", "b")):
                (root / "image-metadata" / f"{arch}.digest").write_text("sha256:" + digit * 64 + "\n")
            (root / "manifest.json").write_text(json.dumps({"manifests": entries}))
            return subprocess.run([sys.executable, "-c", manifest_guard()], cwd=root,
                                  capture_output=True, text=True).returncode

    def entries(self):
        return [{"platform": {"os": "linux", "architecture": arch},
                 "digest": "sha256:" + digit * 64}
                for arch, digit in (("amd64", "a"), ("arm64", "b"))]

    def test_publication_follows_native_acceptance_and_uses_commit_identity(self):
        workflow = WORKFLOW.read_text()
        self.assertIn('runner: ubuntu-24.04-arm', workflow)
        self.assertIn('$RELEASE_TAG-$GITHUB_SHA-$ARCH', workflow)
        self.assertLess(workflow.index('name: Verify the exact image and retained-volume recovery'),
                        workflow.index('docker push "$CANDIDATE"'))
        self.assertIn('test "$revision" = "$GITHUB_SHA"', workflow)
        self.assertLess(workflow.index('virtual_container.py --image "$CANDIDATE"'),
                        workflow.index('docker push "$CANDIDATE"'))
        # Publication needs both images, and they need a green verification, here or on main.
        self.assertIn("    needs: image\n    if: ${{ !cancelled() && needs.image.result == 'success' }}", workflow)
        self.assertIn("needs.verify.result == 'success' ||\n      (needs.verify.result == 'skipped' && "
                      "needs.ci.outputs.green == 'true')", workflow)

    def ci_is_green(self, gh):
        """Runs the step that looks for a green CI run, with `gh` replaced by a shell script."""
        step = WORKFLOW.read_text().split("      - id: ci\n", 1)[1].split("        run: |\n", 1)[1]
        step = textwrap.dedent(step.split("\n\n", 1)[0])
        with tempfile.TemporaryDirectory(prefix="brainwire-ci-gate-test-") as temporary:
            root = Path(temporary)
            (root / "gh").write_text("#!/bin/sh\n" + gh)
            (root / "gh").chmod(0o755)
            subprocess.run(["bash", "-e", "-c", step], check=True, capture_output=True, env={
                **os.environ, "PATH": f"{root}:{os.environ['PATH']}", "GITHUB_SHA": "abc",
                "GITHUB_REPOSITORY": "o/r", "GITHUB_OUTPUT": str(root / "out"),
                "GITHUB_STEP_SUMMARY": str(root / "summary")})
            return (root / "out").read_text().strip() == "green=true"

    @unittest.skipUnless(shutil.which("jq"), "needs jq")
    def test_only_a_green_main_run_of_this_commit_skips_verification(self):
        def runs(*changes):
            run = {"head_sha": "abc", "head_branch": "main", "event": "push", "run_number": 1,
                   "status": "completed", "conclusion": "success"}
            return f"echo '{json.dumps({'workflow_runs': [{**run, **c} for c in changes]})}'"
        self.assertTrue(self.ci_is_green(runs({})))
        self.assertTrue(self.ci_is_green(runs({"conclusion": "failure"}, {"run_number": 2})))
        for gh in (runs(), runs({"conclusion": "failure"}), runs({"conclusion": "cancelled"}),
                   runs({"status": "in_progress", "conclusion": None}),
                   runs({}, {"run_number": 2, "conclusion": "failure"}),
                   runs({"head_sha": "abd"}), runs({"head_branch": "release/1"}), runs({"event": "pull_request"}),
                   "echo '{\"message\": \"Not Found\"}'; exit 1", "exit 1", "echo garbage", "true"):
            self.assertFalse(self.ci_is_green(gh), gh)

    def test_accepts_exactly_both_tested_architectures(self):
        self.assertEqual(self.validate(self.entries()), 0)

    def test_missing_architecture_fails(self):
        self.assertNotEqual(self.validate(self.entries()[:1]), 0)

    def test_untested_digest_fails(self):
        entries = self.entries()
        entries[1]["digest"] = "sha256:" + "c" * 64
        self.assertNotEqual(self.validate(entries), 0)

    def test_duplicate_architecture_fails(self):
        entries = self.entries()
        self.assertNotEqual(self.validate(entries + entries[:1]), 0)

    def test_wrong_operating_system_fails(self):
        entries = self.entries()
        entries[1]["platform"]["os"] = "windows"
        self.assertNotEqual(self.validate(entries), 0)


if __name__ == "__main__":
    unittest.main()
