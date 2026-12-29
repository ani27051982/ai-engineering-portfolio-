"""Tests of coverage_badge.py and publish_coverage_badges.sh with small sample reports.

Usage: python3 .github/scripts/test_coverage_badge.py

Every project's CI relies on these two scripts for its 90% gate and its badge, but a project's workflow
runs only when that project changes. The coverage-scripts workflow runs this file when they change.

Author: Animesh Kumar Dubey
"""
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import coverage_badge  # noqa: E402


def lcov(hit, found):
    return f"SF:src/a.ts\nLF:{found}\nLH:{hit}\nend_of_record\n"


def cobertura(hit, found):
    lines = "".join(f'<line number="{n}" hits="{1 if n <= hit else 0}"/>' for n in range(1, found + 1))
    # The same lines again under <methods>, as cargo-llvm-cov writes them: they must count once.
    return (f'<?xml version="1.0"?><coverage><packages><package><classes><class name="a" filename="a.py">'
            f"<methods><method><lines>{lines}</lines></method></methods><lines>{lines}</lines>"
            f"</class></classes></package></packages></coverage>")


def jacoco(hit, found):
    return (f'<?xml version="1.0"?><!DOCTYPE report PUBLIC "-//JACOCO//DTD Report 1.1//EN" "report.dtd">'
            f'<report name="a"><counter type="BRANCH" missed="9" covered="1"/>'
            f'<counter type="LINE" missed="{found - hit}" covered="{hit}"/></report>')


def istanbul(hit, found):
    return json.dumps({"total": {"lines": {"total": found, "covered": hit}}})


def go_profile(hit, found):
    # The second pair repeats the first block, as a profile over several packages does.
    return (f"mode: atomic\na.go:1.1,2.2 {hit} 1\na.go:3.1,4.2 {found - hit} 0\n"
            f"a.go:1.1,2.2 {hit} 0\n")


FORMATS = {"lcov": lcov, "cobertura": cobertura, "jacoco": jacoco, "istanbul": istanbul, "go": go_profile}


class CoverageBadge(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.out = self.dir / "badges"
        summary = os.environ.pop("GITHUB_STEP_SUMMARY", None)
        if summary is not None:
            self.addCleanup(os.environ.__setitem__, "GITHUB_STEP_SUMMARY", summary)

    def run_badge(self, *args, name="p"):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return coverage_badge.main([*args, "--name", name, "--out", str(self.out)])

    def report(self, text, name="report"):
        path = self.dir / name
        path.write_text(text, encoding="utf-8")
        return str(path)

    def message(self, name="p"):
        return json.loads((self.out / f"{name}.json").read_text(encoding="utf-8"))["message"]

    def test_the_gate_in_every_format(self):
        for fmt, make in FORMATS.items():
            for hit, code in ((90, 0), (89, 1), (100, 0), (0, 1)):
                with self.subTest(format=fmt, hit=hit):
                    self.assertEqual(self.run_badge("--report", self.report(make(hit, 100))), code)
                    self.assertEqual(self.message(), f"{hit}%")

    def test_a_figure_just_below_the_minimum_is_not_rounded_up(self):
        self.assertEqual(self.run_badge("--report", self.report(lcov(8999, 10000))), 1)
        self.assertEqual(self.message(), "89.9%")

    def test_several_reports_count_as_one(self):
        good, bad = self.report(lcov(100, 100), "good"), self.report(lcov(0, 100), "bad")
        self.assertEqual(self.run_badge("--report", good, "--report", bad), 1)
        self.assertEqual(self.message(), "50%")

    def test_an_empty_report_fails(self):
        self.assertEqual(self.run_badge("--report", self.report(lcov(0, 0))), 1)

    def test_a_missing_or_unknown_report_stops_the_step(self):
        with self.assertRaises(FileNotFoundError):
            self.run_badge("--report", str(self.dir / "nothing"))
        with self.assertRaises(SystemExit) as stopped:
            self.run_badge("--report", self.report("hello"))
        self.assertNotIn(stopped.exception.code, (0, None))

    def test_a_group_shows_its_lowest_figure(self):
        self.assertEqual(self.run_badge("--percent", "97", name="java--a"), 0)
        self.assertEqual(self.run_badge("--percent", "91.5", name="java--b"), 0)
        self.assertEqual(self.run_badge("--group", "java", name="java"), 0)
        self.assertEqual(self.message("java"), "91.5%")

    def test_the_command_returns_the_exit_code(self):
        run = subprocess.run([sys.executable, str(HERE / "coverage_badge.py"), "--report", self.report(lcov(89, 100)),
                              "--name", "p", "--out", str(self.out)], capture_output=True, text=True)
        self.assertEqual(run.returncode, 1, run.stderr)
        self.assertIn("is below the 90% minimum", run.stdout)


class PublishBadges(unittest.TestCase):
    """The publish script against a bare repository on disk."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.origin, self.clone = self.dir / "origin.git", self.dir / "clone"
        self.git("init", "-q", "--bare", "-b", "main", str(self.origin), cwd=self.dir)
        self.git("clone", "-q", str(self.origin), str(self.clone), cwd=self.dir)
        (self.clone / "README.md").write_text("x\n", encoding="utf-8")
        self.git("add", ".")
        self.git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "first")
        self.git("push", "-q", "origin", "HEAD:main")

    def git(self, *args, cwd=None):
        return subprocess.run(["git", *args], cwd=cwd or self.clone, check=True, capture_output=True, text=True).stdout

    def publish(self, name, event="push"):
        badges = self.clone / "badges-out"
        badges.mkdir(exist_ok=True)
        (badges / f"{name}.json").write_text(json.dumps({"message": "95%"}), encoding="utf-8")
        env = {**os.environ, "GITHUB_EVENT_NAME": event, "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": "0" * 40}
        run = subprocess.run(["bash", str(HERE / "publish_coverage_badges.sh"), str(badges)], cwd=self.clone, env=env,
                             capture_output=True, text=True, timeout=120)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        (badges / f"{name}.json").unlink()

    def branch_files(self):
        return set(self.git("ls-tree", "--name-only", "badges", cwd=self.origin).split())

    def test_the_first_push_makes_the_branch_and_the_next_adds_to_it(self):
        self.publish("one")
        self.publish("two")
        self.assertLessEqual({"one.json", "two.json"}, self.branch_files())

    def test_a_pull_request_publishes_nothing(self):
        self.publish("one", event="pull_request")
        self.assertEqual(self.git("branch", "--list", "badges", cwd=self.origin), "")


if __name__ == "__main__":
    unittest.main()
