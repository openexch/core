#!/usr/bin/env python3
"""Fails a nightly step whose -Dtest list did not really run.

A nightly step runs surefire on an explicit -Dtest list with -Dsurefire.failIfNoSpecifiedTests=false, and JUnit
reports an assumption that did not hold as a skip, which surefire counts as a pass. So a nightly step can go green
while a renamed class ran nothing, a Class#method filter matched no method, or a row that never reached its window
skipped itself. This script reads the step's surefire reports and fails on any of these:

  - a class of the list with no TEST-<class>.xml report (it ran nothing),
  - a class whose report holds no test case, or a Class#method entry with no test case of that name (a
    parameterized case m[...] counts for Class#m),
  - any skipped test case, or a test suite whose skipped count is above 0 (each skipped case is named with its
    message),
  - any flaky test case (a failure or error that passed on a rerun: flakyFailure, flakyError).

Every failing test case (a failure or error element) is also printed as one ::error:: line with its message, so the
run page names each failing case without opening the log; Maven has already failed the step for these.

Reports are keyed by fully qualified class name; a list entry without a package matches the class of that simple
name in any package, and an entry with a package matches only that class.

Usage: nightly-gate.py --dir core-cluster/target/surefire-reports --tests '<the -Dtest value>'
The caller empties the reports directory before the step, so the reports are this step's only.
"""
import argparse
import glob
import os
import sys
import xml.etree.ElementTree as ET


def annotation(text: str, limit: int = 600) -> str:
    """One workflow-command value: at most limit characters, with %, CR and LF escaped as GitHub requires."""
    text = text.strip()
    if len(text) > limit:
        text = text[:limit] + " ..."
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--tests", required=True)
    args = ap.parse_args()

    # every report of the step, keyed by the fully qualified class name of its file
    suites = {}
    for path in sorted(glob.glob(os.path.join(args.dir, "TEST-*.xml"))):
        suite = ET.parse(path).getroot()
        fqcn = os.path.basename(path)[len("TEST-"):-len(".xml")]
        suites[fqcn] = suite

    def reports_of(cls):
        if "." in cls:
            return [f for f in suites if f == cls]
        return [f for f in suites if f == cls or f.endswith("." + cls)]

    def method_matches(name, method):
        return name == method or (name or "").startswith(method + "[")

    problems = []
    for entry in [t.strip() for t in args.tests.split(",") if t.strip()]:
        cls, _, method = entry.partition("#")
        found = reports_of(cls)
        if not found:
            problems.append(f"{entry}: no surefire report (the class ran nothing)")
            continue
        cases = [c for f in found for c in suites[f].iter("testcase")]
        if not cases:
            problems.append(f"{entry}: the report holds no test case")
        elif method and not any(method_matches(c.get("name"), method) for c in cases):
            problems.append(f"{entry}: no test case named {method}")

    failing = []
    for fqcn, suite in sorted(suites.items()):
        for c in suite.iter("testcase"):
            for kind in ("failure", "error"):
                for f in c.findall(kind):
                    message = f.get("message") or (f.text or "").strip().split("\n", 1)[0] or f.get("type") or ""
                    failing.append(f"{fqcn}#{c.get('name')} {kind.upper()} ({f.get('type') or '?'}): {message}")

    skipped = 0
    flaky = 0
    for fqcn, suite in sorted(suites.items()):
        suite_skipped = int(suite.get("skipped") or 0)
        case_skipped = 0
        for c in suite.iter("testcase"):
            s = c.find("skipped")
            if s is not None:
                case_skipped += 1
                message = (s.get("message") or s.text or "").strip()
                problems.append(f"{fqcn}#{c.get('name')} SKIPPED: {message or '(no message)'}")
            for kind in ("flakyFailure", "flakyError"):
                for f in c.findall(kind):
                    flaky += 1
                    message = (f.get("message") or f.get("type") or "").strip()
                    problems.append(f"{fqcn}#{c.get('name')} FLAKY ({kind}): {message or '(no message)'}")
        if suite_skipped > case_skipped:
            problems.append(f"{fqcn}: the suite reports {suite_skipped} skipped, {case_skipped} named in its cases")
        skipped += max(suite_skipped, case_skipped)

    total = sum(len(list(s.iter("testcase"))) for s in suites.values())
    print(f"nightly gate: {len(suites)} classes, {total} test cases, {len(failing)} failing, {skipped} skipped,"
          f" {flaky} flaky")
    for f in failing:
        print(f"::error::{annotation(f)}")
    for p in problems:
        print(f"::error::{annotation(p)}")
    return 1 if problems or failing else 0


if __name__ == "__main__":
    sys.exit(main())
