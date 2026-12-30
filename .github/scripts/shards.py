#!/usr/bin/env python3
"""Splits the CI test gate into jobs: one `unit` job and N `cluster` shards.

The test classes are DISCOVERED from every module's src/test/java with surefire's own rules (the default includes
**/Test*.java, **/*Test.java, **/*Tests.java, **/*TestCase.java; no nested classes; no abstract classes; no classes
without a JUnit 4 test), with the profile's excludes read from core-cluster/pom.xml (the `fast` profile's <excludes>
on a pull request, a branch push or the schedule; none on a tag). A new test class therefore lands in a job without
anyone editing this file or the timings file.

Groups:
  unit     every test class of core-common, core-loadgen, core-bridge and core-projector, plus the core-cluster
           classes that are not cluster tests.
  cluster  the core-cluster classes named *ClusterTest or *ProcessTest, or under a `cluster` package, split into N
           shards by greedy bin packing on the recorded per-class seconds (.github/scripts/test-timings.tsv); a class
           with no recorded time weighs DEFAULT_SECONDS. Same tree, same timings, same N: same shards.

Every job runs surefire with an explicit -Dtest list of fully qualified class names, so the jobs are disjoint and
their union is the discovered set by construction; `verify` checks the same thing again against the surefire
reports the jobs actually wrote.

Commands:
  matrix  --shards N                       the cluster matrix as JSON, e.g. [1,2,3,4,5]
  plan    --profile P --shards N           a markdown table of every job's classes and estimated seconds
  tests   --profile P --group unit         the -Dtest value of the unit job
  tests   --profile P --group cluster --shard K --shards N
  check   --profile P --shards N --job J --out F
                                           this job's surefire reports as TSV rows in F; fails on a failed, missing
                                           or unplanned class
  verify  --profile P --shards N --dir D   checks the jobs' summaries against the plan; markdown totals on stdout
  timings --dir D                          updates the timings file from a green run's summaries
"""
import argparse
import json
import os
import re
import sys
import xml.etree.ElementTree as ET

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
TIMINGS = os.path.join(ROOT, ".github", "scripts", "test-timings.tsv")
CLUSTER_MODULE = "core-cluster"
# A cluster class nobody has timed yet: most of them boot a cluster, which costs tens of seconds.
DEFAULT_SECONDS = 30.0
INCLUDE = re.compile(r"^(Test\w*|\w*Test|\w*Tests|\w*TestCase)\.java$")
POM_NS = "{http://maven.apache.org/POM/4.0.0}"


def modules():
    pom = ET.parse(os.path.join(ROOT, "pom.xml")).getroot()
    return [m.text.strip() for m in pom.find(POM_NS + "modules").findall(POM_NS + "module")]


def ant_to_regex(pattern):
    """surefire's exclude patterns are ant globs over the path relative to src/test/java."""
    out, i = "", 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out, i = out + "(?:.*/)?", i + 3
        elif pattern.startswith("**", i):
            out, i = out + ".*", i + 2
        elif pattern[i] == "*":
            out, i = out + "[^/]*", i + 1
        elif pattern[i] == "?":
            out, i = out + "[^/]", i + 1
        else:
            out, i = out + re.escape(pattern[i]), i + 1
    return re.compile("^" + out + "$")


def profile_excludes(profile):
    if profile == "full":
        return []
    if profile != "fast":
        sys.exit(f"unknown profile {profile!r}: fast or full")
    pom = ET.parse(os.path.join(ROOT, CLUSTER_MODULE, "pom.xml")).getroot()
    for p in pom.find(POM_NS + "profiles").findall(POM_NS + "profile"):
        if p.findtext(POM_NS + "id") == "fast":
            found = [e.text.strip() for e in p.iter(POM_NS + "exclude")]
            if not found:
                sys.exit("core-cluster/pom.xml's fast profile has no <exclude> entries; refusing to guess")
            return [ant_to_regex(e) for e in found]
    sys.exit("core-cluster/pom.xml has no fast profile; refusing to guess")


def is_cluster(fqcn):
    simple = fqcn.rsplit(".", 1)[-1]
    return simple.endswith("ClusterTest") or simple.endswith("ProcessTest") or ".cluster." in "." + fqcn + "."


MARKER = re.compile(r"@Test\b|@RunWith\b|\bextends\s+TestCase\b")


def test_sources():
    """Simple class name -> source text of every test source file, to follow `extends` to a base class."""
    sources = {}
    for module in modules():
        for dirpath, _, filenames in os.walk(os.path.join(ROOT, module, "src", "test", "java")):
            for name in filenames:
                if name.endswith(".java"):
                    with open(os.path.join(dirpath, name), encoding="utf-8") as f:
                        sources.setdefault(name[:-5], f.read())
    return sources


def has_tests(simple, sources, depth=0):
    """surefire's JUnit 4 provider runs a class only if it (or a superclass) has a @Test method, a @RunWith or is a
    JUnit 3 TestCase; helpers such as TestAuth match the include pattern and are rightly never run."""
    text = sources.get(simple)
    if text is None or depth > 10:
        return False
    if MARKER.search(text):
        return True
    m = re.search(r"\bclass\s+" + re.escape(simple) + r"\b[^{]*?\bextends\s+([\w.]+)", text)
    return bool(m) and has_tests(m.group(1).rsplit(".", 1)[-1], sources, depth + 1)


def discover(profile):
    """[(module, fqcn)] in a stable order."""
    excludes = profile_excludes(profile)
    sources = test_sources()
    found = []
    for module in modules():
        base = os.path.join(ROOT, module, "src", "test", "java")
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames.sort()
            for name in sorted(filenames):
                if "$" in name or not INCLUDE.match(name):
                    continue
                rel = os.path.relpath(os.path.join(dirpath, name), base).replace(os.sep, "/")
                if module == CLUSTER_MODULE and any(x.match(rel) for x in excludes):
                    continue
                simple = name[:-5]
                with open(os.path.join(dirpath, name), encoding="utf-8") as f:
                    if re.search(r"\babstract\s+(?:\w+\s+)*class\s+" + re.escape(simple) + r"\b", f.read()):
                        continue
                if not has_tests(simple, sources):
                    continue
                found.append((module, rel[:-5].replace("/", ".")))
    return found


def read_timings():
    times = {}
    if os.path.exists(TIMINGS):
        with open(TIMINGS, encoding="utf-8") as f:
            for line in f:
                if line.strip() and not line.startswith("#"):
                    cls, secs = line.rstrip("\n").split("\t")
                    times[cls] = float(secs)
    return times


def plan(profile, shards):
    """{'unit': [fqcn], 1: [fqcn], ..., N: [fqcn]} and the weight of every cluster class."""
    if shards < 1:
        sys.exit("--shards must be at least 1")
    times = read_timings()
    unit, cluster = [], []
    for module, cls in discover(profile):
        (cluster if module == CLUSTER_MODULE and is_cluster(cls) else unit).append(cls)
    weight = {c: times.get(c, DEFAULT_SECONDS) for c in cluster}
    jobs = {"unit": sorted(unit)}
    load = {k: 0.0 for k in range(1, shards + 1)}
    for k in load:
        jobs[k] = []
    # Longest first, each to the least loaded shard (lowest number on a tie): deterministic.
    for c in sorted(cluster, key=lambda c: (-weight[c], c)):
        k = min(load, key=lambda k: (load[k], k))
        jobs[k].append(c)
        load[k] += weight[c]
    for k in load:
        jobs[k].sort()
    return jobs, {**{c: times.get(c, 0.0) for c in unit}, **weight}


def job_name(key):
    return "unit" if key == "unit" else f"cluster-{key}"


def cmd_matrix(a):
    print(json.dumps(list(range(1, a.shards + 1))))


def cmd_quick(a):
    # Unknown timings stay in the PR suite so new unit tests run immediately.
    jobs, seconds = plan("fast", 1)
    integration = (
        "IntegrationTest", "ArchiveJournalSourceTest", "SnapshotChunkingTransportTest",
        "PgTest", "MoneyJournalRequestIdSchemaTest", "BalanceMovementsViewTest",
        "ProjectorPruneConcurrencyTest", "MoneyHistoryRetentionTest", "ProjectorPayloadCompareTest",
        "ProjectorPrunedReplayTest", "ProjectorSourceSwitchTest",
        # starts the HTTP endpoint, which needs CPUs of its own: test-mvn gives them, the PR suite's plain mvn does not
        "StateCheckRouteTest",
    )
    tests = [c for c in jobs["unit"] if not is_cluster(c) and seconds[c] <= 2
             and not c.endswith(integration)]
    if not tests:
        sys.exit("empty PR suite")
    print(",".join(tests))


def cmd_tests(a):
    jobs, _ = plan(a.profile, a.shards)
    key = "unit" if a.group == "unit" else a.shard
    if key not in jobs:
        sys.exit(f"no shard {a.shard} of {a.shards}")
    if not jobs[key]:
        sys.exit(f"{job_name(key)} has no test classes; lower --shards")
    print(",".join(jobs[key]))


def cmd_plan(a):
    jobs, weight = plan(a.profile, a.shards)
    print(f"| job | classes | estimated seconds |\n|---|---:|---:|")
    for key, classes in jobs.items():
        print(f"| {job_name(key)} | {len(classes)} | {sum(weight[c] for c in classes):.0f} |")
    print(f"\nprofile `{a.profile}`, {sum(len(c) for c in jobs.values())} test classes")


def job_key(job):
    if job == "unit":
        return "unit"
    m = re.fullmatch(r"cluster-(\d+)", job)
    if not m:
        sys.exit(f"unknown job {job!r}: unit or cluster-<k>")
    return int(m.group(1))


def cmd_check(a):
    """Summarizes this job's surefire reports into --out and fails unless every planned class wrote a report, nothing
    else did, and no class has a failure or an error. Maven runs with -Dmaven.test.failure.ignore so that a failure in
    one module does not skip the modules that depend on it; this step is where the job goes red."""
    jobs, _ = plan(a.profile, a.shards)
    planned = set(jobs.get(job_key(a.job), []))
    rows = []
    for module in modules():
        d = os.path.join(ROOT, module, "target", "surefire-reports")
        if not os.path.isdir(d):
            continue
        for name in sorted(os.listdir(d)):
            if name.startswith("TEST-") and name.endswith(".xml"):
                s = ET.parse(os.path.join(d, name)).getroot()
                rows.append([a.job, module, s.get("name"), s.get("tests", "0"), s.get("skipped", "0"),
                             s.get("failures", "0"), s.get("errors", "0"), s.get("time", "0").replace(",", "")])
    with open(a.out, "w", encoding="utf-8") as f:
        for r in rows:
            f.write("\t".join(r) + "\n")
    ran = {r[2] for r in rows}
    problems = [f"{r[2]}: {r[5]} failures, {r[6]} errors" for r in rows if int(r[5]) or int(r[6])]
    problems += [f"{c} was planned for {a.job} but wrote no surefire report (a crashed or timed-out fork, or a compile "
                 f"failure)" for c in sorted(planned - ran)]
    problems += [f"{c} ran in {a.job} but was not planned for it" for c in sorted(ran - planned)]
    run = sum(int(r[3]) for r in rows)
    skipped = sum(int(r[4]) for r in rows)
    print(f"{a.job}: {len(rows)} of {len(planned)} planned classes reported, {run} tests run, {skipped} skipped")
    if problems:
        print("\n".join(f"::error::{p}" for p in problems))
        sys.exit(1)


def read_summaries(directory):
    rows = []
    for dirpath, _, filenames in os.walk(directory):
        for name in sorted(filenames):
            if name.endswith(".tsv"):
                with open(os.path.join(dirpath, name), encoding="utf-8") as f:
                    rows += [line.rstrip("\n").split("\t") for line in f if line.strip()]
    return rows


def cmd_verify(a):
    jobs, _ = plan(a.profile, a.shards)
    expected = {c: job_name(k) for k, classes in jobs.items() for c in classes}
    rows = read_summaries(a.dir)
    seen, problems = {}, []
    for job, module, cls, *_ in rows:
        if cls in seen:
            problems.append(f"{cls} ran twice ({seen[cls]} and {job})")
        seen[cls] = job
        if cls not in expected:
            problems.append(f"{cls} ran in {job} but is in no job's plan")
        elif expected[cls] != job:
            problems.append(f"{cls} ran in {job}, planned for {expected[cls]}")
    for cls, job in sorted(expected.items()):
        if cls not in seen:
            problems.append(f"{cls} was planned for {job} but wrote no surefire report")

    def totals(key):
        t = {}
        for r in rows:
            k = r[key]
            run, skip, fail, err, secs = int(r[3]), int(r[4]), int(r[5]), int(r[6]), float(r[7])
            c, n, s, f, e, x = t.get(k, (0, 0, 0, 0, 0, 0.0))
            t[k] = (c + 1, n + run, s + skip, f + fail, e + err, x + secs)
        return t

    for title, key in (("module", 1), ("job", 0)):
        print(f"| {title} | classes | tests run | skipped | failures | errors | seconds in tests |")
        print("|---|---:|---:|---:|---:|---:|---:|")
        t = totals(key)
        for k in sorted(t):
            c, n, s, f, e, x = t[k]
            print(f"| {k} | {c} | {n} | {s} | {f} | {e} | {x:.0f} |")
        print()
    if problems:
        print("**The jobs did not run the plan:**\n")
        print("\n".join(f"- {p}" for p in problems))
        sys.exit(1)
    print(f"Every planned class ran exactly once, in its planned job ({len(expected)} classes).")


TIMINGS_HEADER = """\
# Seconds per test class from green CI runs' surefire reports; .github/scripts/shards.py balances the cluster shards
# with them, and a class missing here weighs its DEFAULT_SECONDS. The nightly-only classes (run on a tag) carry their
# nightly job's times. Refresh: download a run's test-summary-* artifacts into one directory and run
# `python3 .github/scripts/shards.py timings --dir <that directory>`; classes that run did not report keep their time.
"""


def cmd_timings(a):
    rows = read_summaries(a.dir)
    if not rows:
        sys.exit(f"no summaries under {a.dir}")
    times = read_timings()
    times.update({r[2]: float(r[7]) for r in rows})
    with open(TIMINGS, "w", encoding="utf-8") as f:
        f.write(TIMINGS_HEADER)
        for cls, secs in sorted(times.items()):
            f.write(f"{cls}\t{secs:.2f}\n")
    print(f"updated {len(rows)} of {len(times)} classes in {TIMINGS}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("quick", help="PR unit classes, at most two recorded seconds each")
    m = sub.add_parser("matrix")
    m.add_argument("--shards", type=int, required=True)
    for name in ("plan", "tests", "check", "verify"):
        s = sub.add_parser(name)
        s.add_argument("--profile", required=True, choices=["fast", "full"])
        s.add_argument("--shards", type=int, required=True)
        if name == "tests":
            s.add_argument("--group", required=True, choices=["unit", "cluster"])
            s.add_argument("--shard", type=int)
        if name == "check":
            s.add_argument("--job", required=True)
            s.add_argument("--out", required=True)
        if name == "verify":
            s.add_argument("--dir", required=True)
    s = sub.add_parser("timings")
    s.add_argument("--dir", required=True)
    a = p.parse_args()
    if a.cmd == "tests" and a.group == "cluster" and a.shard is None:
        p.error("--group cluster needs --shard")
    {"quick": cmd_quick, "matrix": cmd_matrix, "plan": cmd_plan, "tests": cmd_tests, "check": cmd_check,
     "verify": cmd_verify, "timings": cmd_timings}[a.cmd](a)


if __name__ == "__main__":
    main()
