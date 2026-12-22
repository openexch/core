#!/usr/bin/env bash
# Runs one nightly test step: surefire on an explicit -Dtest list in core-cluster, then .github/scripts/nightly-gate.py
# on that step's reports.
#
# The gate runs whether or not Maven failed, so a red step reports both the failing tests and any test that was
# skipped, flaky or never ran. The step fails when either fails. On a failure the failing classes' JVM diagnostics
# are collected at once into nightly-diagnostics/<label>/: the next step empties the surefire reports and the fork pid
# map, so a collection at the end of the job would only see the last step. The gate prints one ::error:: line per
# failing test case. While the step runs, core-cluster/target/nightly-step-running names it: a step the job's timeout
# cut off never reaches its own collection, and the job's always() step collects for it (see ci.yml).
#
# Usage: nightly-step.sh <label> <the -Dtest value> [more Maven arguments...]
set -uo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: nightly-step.sh <label> <tests> [maven args...]" >&2
  exit 64
fi
label=$1
tests=$2
shift 2

# this step's reports only: surefire's, the ci-diagnostics fork pid map (appended per class) with its watchdog files,
# and the rigs' image diffs and member error logs under the test JVMs' temp dir
rm -rf core-cluster/target/surefire-reports core-cluster/target/jvm-pids.tsv core-cluster/target/fork-timeout-*.txt \
  /tmp/image-diff-* /tmp/rig-errors
mkdir -p core-cluster/target
echo "${label}" > core-cluster/target/nightly-step-running

mvn_rc=0
./test-mvn -B -s .mvn-settings.xml -pl core-cluster -am test -Pci-diagnostics \
  -Dtest="${tests}" -Dsurefire.failIfNoSpecifiedTests=false "$@" || mvn_rc=$?

gate_rc=0
python3 .github/scripts/nightly-gate.py --dir core-cluster/target/surefire-reports --tests "${tests}" || gate_rc=$?

echo "nightly step ${label}: maven exit ${mvn_rc}, nightly gate exit ${gate_rc}"
rm -f core-cluster/target/nightly-step-running
if [ "${mvn_rc}" -ne 0 ] || [ "${gate_rc}" -ne 0 ]; then
  rm -rf jvm-diagnostics
  bash .github/scripts/collect-jvm-diagnostics.sh || true
  mkdir -p nightly-diagnostics
  mv jvm-diagnostics "nightly-diagnostics/${label}" || true
  exit 1
fi
