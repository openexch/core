#!/usr/bin/env bash
# Collects the failing test classes' JVM diagnostics after a failed Maven test step.
#
# The ci-diagnostics profile writes each forked test JVM's GC and safepoint log (target/jvm-<pid>.log, at most 5 MB
# plus one rotated file) and core-cluster's pid-to-class map (target/jvm-pids.tsv). Only the failing classes' logs,
# their surefire reports and their outputs are copied, into jvm-diagnostics/<module>/<class>/. The cluster rigs' image
# diffs (/tmp/image-diff-*: both images of a failed equality) and member error logs (/tmp/rig-errors/<rig>/member-<id>.log)
# are copied into jvm-diagnostics/tmp/.
set -u
mkdir -p jvm-diagnostics
for rep in $(grep -lE '<(failure|error)[ >]' */target/surefire-reports/TEST-*.xml 2>/dev/null); do
  mod=${rep%%/target/*}
  cls=$(basename "$rep" .xml); cls=${cls#TEST-}
  dest="jvm-diagnostics/$mod/$cls"
  mkdir -p "$dest"
  cp "$rep" "$dest/"
  cp "$mod/target/surefire-reports/$cls-output.txt" "$dest/" 2>/dev/null || true
  if [ -f "$mod/target/jvm-pids.tsv" ]; then
    for pid in $(awk -F'\t' -v c="$cls" '$2 == c { print $1 }' "$mod/target/jvm-pids.tsv"); do
      cp "$mod"/target/jvm-"$pid".log* "$dest/" 2>/dev/null || true
    done
  fi
done
# A class whose fork was killed (the surefire fork timeout, or a crash) wrote no report, so the loop above misses it:
# every class in a pid map without a TEST-<class>.xml is named here, with its JVM logs and, under a fork timeout, the
# listener's report (the class still running and a thread dump, target/fork-timeout-<pid>.txt).
for map in */target/jvm-pids.tsv; do
  [ -f "$map" ] || continue
  mod=${map%%/target/*}
  while IFS=$'\t' read -r pid cls; do
    [ -n "$cls" ] || continue
    [ -f "$mod/target/surefire-reports/TEST-$cls.xml" ] && continue
    echo "::error::$mod: $cls wrote no surefire report: its fork (pid $pid) was killed by the fork timeout or crashed"
    dest="jvm-diagnostics/$mod/$cls"
    mkdir -p "$dest"
    cp "$mod"/target/jvm-"$pid".log* "$dest/" 2>/dev/null || true
    cp "$mod/target/fork-timeout-$pid.txt" "$dest/" 2>/dev/null || true
  done < "$map"
done
for d in /tmp/image-diff-* /tmp/rig-errors; do
  [ -d "$d" ] || continue
  mkdir -p jvm-diagnostics/tmp
  cp -r "$d" jvm-diagnostics/tmp/ 2>/dev/null || true
done
du -sh jvm-diagnostics || true
