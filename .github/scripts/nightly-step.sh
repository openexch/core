#!/usr/bin/env bash
# Runs one nightly test step: surefire on an explicit -Dtest list in core-cluster, then .github/scripts/nightly-gate.py
# on that step's reports.
#
# The gate runs whether or not Maven failed, so a red step reports both the failing tests and any test that was
# skipped, flaky or never ran. The step fails when either fails. On a failure the failing classes' JVM diagnostics
# are collected at once into nightly-diagnostics/<label>/: the next step empties the surefire reports and the fork pid
# map, so a collection at the end of the job would only see the last step.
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

# this step's reports only: surefire's, and the ci-diagnostics fork pid map (appended per class) with its watchdog files
rm -rf core-cluster/target/surefire-reports core-cluster/target/jvm-pids.tsv core-cluster/target/fork-timeout-*.txt

mvn_rc=0
mvn -B -s .mvn-settings.xml -pl core-cluster -am test -Pci-diagnostics \
  -Dtest="${tests}" -Dsurefire.failIfNoSpecifiedTests=false "$@" || mvn_rc=$?

gate_rc=0
python3 .github/scripts/nightly-gate.py --dir core-cluster/target/surefire-reports --tests "${tests}" || gate_rc=$?

echo "nightly step ${label}: maven exit ${mvn_rc}, nightly gate exit ${gate_rc}"
if [ "${mvn_rc}" -ne 0 ] || [ "${gate_rc}" -ne 0 ]; then
  rm -rf jvm-diagnostics
  bash .github/scripts/collect-jvm-diagnostics.sh || true
  mkdir -p nightly-diagnostics
  mv jvm-diagnostics "nightly-diagnostics/${label}" || true
  exit 1
fi
