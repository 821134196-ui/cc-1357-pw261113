"""Real-process restart test: the archive driver is killed with ``os._exit(7)``
mid-task (no in-process exception handling), then a fresh Python process
resumes and verifies the invariants."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DRIVER = REPO_ROOT / "scripts" / "restart_driver.py"


def run_driver(*args, env_extra=None, expect_rc=None):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    if env_extra:
        env.update(env_extra)
    proc = subprocess.run(
        [sys.executable, "-I", str(DRIVER), *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    if expect_rc is not None:
        assert proc.returncode == expect_rc, (
            f"driver {args} rc={proc.returncode} expected {expect_rc}\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc


def parse_result_json(stdout: str) -> dict:
    for line in stdout.splitlines():
        if line.startswith("RESULT_JSON "):
            return json.loads(line[len("RESULT_JSON "):])
    raise AssertionError(f"no RESULT_JSON line in stdout:\n{stdout}")


class TestSubprocessRestart(unittest.TestCase):
    def test_hard_kill_then_resume_in_new_process(self):
        tmp = tempfile.mkdtemp(prefix="pfdb-subproc-")
        root = Path(tmp) / "db"

        # Phase 1: seed + archive, hard exit(7) after 2026-02.
        seed = run_driver("seed", str(root), env_extra={"PFDB_CRASH_PID": "2026-02"},
                          expect_rc=7)
        self.assertIn("hard crash", seed.stderr)
        # The database directory and durable task state exist on disk.
        self.assertTrue((root / "catalog.json").exists())
        self.assertTrue((root / "commit.log").exists())

        # Phase 2: resume in a brand-new process.
        resume = run_driver("resume", str(root), expect_rc=0)
        summary = parse_result_json(resume.stdout)
        self.assertEqual(summary["task_status"], "completed")
        self.assertEqual(summary["events_total"], 200)
        self.assertEqual(summary["comments_total"], 40)
        self.assertEqual(summary["bad_location"], [])
        self.assertEqual(summary["unresolved_fk_comments"], [])
        progress = summary["progress"]
        for pid in ("2026-01", "2026-02", "2026-03", "2026-04"):
            self.assertEqual(progress[pid]["phase"], "reconciled", pid)
        # Feb was interrupted after archive (phase archived) and reconciled on resume.
        self.assertEqual(progress["2026-02"].get("changed"), False)

        # Phase 3: independent verify process re-checks everything.
        verify = run_driver("verify", str(root), expect_rc=0)
        vsummary = parse_result_json(verify.stdout)
        self.assertEqual(vsummary["task_status"], "completed")
        self.assertEqual(vsummary["bad_location"], [])
        self.assertEqual(vsummary["unresolved_fk_comments"], [])

        # Commit log + journals are consistent and the catalog is at a real txid.
        catalog = json.loads((root / "catalog.json").read_text())
        self.assertGreater(catalog["version"], 0)
        self.assertTrue((root / "catalogs" / f"catalog-{catalog['version']:010d}.json").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
