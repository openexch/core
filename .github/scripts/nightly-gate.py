#!/usr/bin/env python3
"""Fails a nightly step whose -Dtest list did not really run.

A nightly step runs surefire on an explicit -Dtest list with -Dsurefire.failIfNoSpecifiedTests=false, and JUnit
reports an assumption that did not hold as a skip, which surefire counts as a pass. So a nightly step can go green
while a renamed class ran nothing, a Class#method filter matched no method, or a row that never reached its window
skipped itself. This script reads the step's surefire reports and fails on any of these:

  - a class of the list with no TEST-<class>.xml report (it ran nothing),
  - a class whose report holds no test case, or a Class#method entry with no test case of that name,
  - any skipped test case in the reports (each one is named with its message).

Usage: nightly-gate.py --dir core-cluster/target/surefire-reports --tests '<the -Dtest value>'
The caller empties the reports directory before the step, so the reports are this step's only.
"""
import argparse
import glob
import os
import sys
import xml.etree.ElementTree as ET


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--tests", required=True)
    args = ap.parse_args()

    # every report of the step, keyed by the simple class name (the -Dtest list names simple classes)
    cases = {}
    for path in sorted(glob.glob(os.path.join(args.dir, "TEST-*.xml"))):
        suite = ET.parse(path).getroot()
        fqcn = os.path.basename(path)[len("TEST-"):-len(".xml")]
        cases.setdefault(fqcn.rsplit(".", 1)[-1], []).extend(suite.iter("testcase"))

    problems = []
    for entry in [t.strip() for t in args.tests.split(",") if t.strip()]:
        cls, _, method = entry.partition("#")
        cls = cls.rsplit(".", 1)[-1]
        if cls not in cases:
            problems.append(f"{entry}: no surefire report (the class ran nothing)")
        elif not cases[cls]:
            problems.append(f"{entry}: the report holds no test case")
        elif method and not any(c.get("name") == method for c in cases[cls]):
            problems.append(f"{entry}: no test case named {method}")

    skipped = 0
    for cls, tcs in sorted(cases.items()):
        for c in tcs:
            s = c.find("skipped")
            if s is not None:
                skipped += 1
                message = (s.get("message") or s.text or "").strip()
                problems.append(f"{cls}#{c.get('name')} SKIPPED: {message or '(no message)'}")

    total = sum(len(v) for v in cases.values())
    print(f"nightly gate: {len(cases)} classes, {total} test cases, {skipped} skipped")
    for p in problems:
        print(f"::error::{p}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
