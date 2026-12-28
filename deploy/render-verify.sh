#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# render-verify.sh: render the core deploy files for a 3-member cluster plus the replica host, then check them.
#
# Usage: deploy/render-verify.sh [--out DIR] [--cluster-tools DIR] [--self-test]
#   --out DIR            render into DIR (default: a temporary dir, removed at exit)
#   --cluster-tools DIR  a cluster-tools checkout: its deploy/systemd/aeronmd@.service joins every host, so the
#                        driver dependency is verified against the real unit (default: ../cluster-tools next to
#                        this repo when present; otherwise a minimal stand-in unit is used and said so)
#   --self-test          also run the negative controls: each check, fed a broken render, must fail with its text
#
# Each host is a root tree: etc/systemd/system (the units), etc/openexchange (the env files), opt/openexchange (the
# launcher and a stand-in jar). Checks:
#   identity  every host carries byte-identical units and an identical cluster.env; member.env files differ only in
#             the id-derived lines (CLUSTER_NODE, CORE_NODE_PORT)
#   ports     the node endpoint port is base + id * stride + 6, computed by the engine; an explicit CORE_NODE_PORT
#             override must equal it. Rendered at stride 0 (one member per host, no override) and at stride 100
#             (several members per host, with the override written)
#   settings  cluster.env (rendered from env/cluster.env.example) sets every cluster-kit setting the engine requires
#             (no default), and the journals' required readers name their projectors
#   secrets   every member's secrets.env carries the same CORE_AUTH_KEYS and its own CORE_AUTH_CREDENTIAL: class
#             REPLICA, an entry of that table (same class and secret), a keyId no other member or the replica uses
#   http-cpu  host.env (rendered from env/host.env.example) gives the HTTP endpoint CPUs of its own: CPU_SET and
#             NODE_HTTP_CPU_SET are both set and share no CPU
#   units     every unit restarts on failure but not on 78, backs off and runs as the engine user; the external units
#             set AERON_DIR (the engine has no default) and bind to, order after and are wanted by their own driver,
#             whose AERON_DIR they share; an embedded unit names its driver directory in ExecStart (an
#             EnvironmentFile= would override an Environment=AERON_DIR), sets no AERON_DIR, and its directory is no
#             other unit's
#   analyze   systemd-analyze verify --root=<host> on every unit (when systemd-analyze exists)
#   launcher  sh -n and shellcheck (local binary, else the pinned koalaman/shellcheck image when docker has it);
#             core-launch refuses contradictions with 78 and builds the expected java command
# Exit: 0 all checks pass, 1 a check failed (each failure printed as FAIL <check>: <text>).
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
OUT=""
CT=""
SELF_TEST=0
while [ $# -gt 0 ]; do
    case "$1" in
        --out) OUT=$2; shift 2 ;;
        --cluster-tools) CT=$2; shift 2 ;;
        --self-test) SELF_TEST=1; shift ;;
        *) echo "usage: $0 [--out DIR] [--cluster-tools DIR] [--self-test]" >&2; exit 64 ;;
    esac
done
if [ -z "$OUT" ]; then
    OUT=$(mktemp -d)
    trap 'rm -rf "$OUT"' EXIT
fi
if [ -z "$CT" ] && [ -f "$HERE/../../cluster-tools/deploy/systemd/aeronmd@.service" ]; then
    CT=$(cd "$HERE/../../cluster-tools" && pwd)
fi
SHELLCHECK_IMAGE=koalaman/shellcheck:v0.10.0@sha256:2097951f02e735b613f4a34de20c40f937a6c8f18ecb170612c88c34517221fb

BASE=9300
MEMBERS=3
REPLICA_SLOT=3
FAILS=0
fail() { echo "FAIL $1: $2"; FAILS=$((FAILS + 1)); }
pass() { echo "ok   $1: $2"; }

# ---------------------------------------------------------------- render

# A render-only stand-in secret (never a real key): keyId 100+id, class REPLICA, 32 bytes of one id-derived byte.
member_key() { # id
    printf '%s:REPLICA:' $((100 + $1))
    local i
    for i in $(seq 32); do printf 'a%x' "$1"; done
}

# the table every member carries: one REPLICA key per member and the replica's
key_table() {
    local i t=""
    for i in $(seq 0 $((MEMBERS - 1))) "$REPLICA_SLOT"; do t="${t:+$t;}$(member_key "$i")::users=*"; done
    printf '%s' "$t"
}

render_host() { # root kind(member|replica) id stride
    local root=$1 kind=$2 id=$3 stride=$4
    mkdir -p "$root/etc/systemd/system" "$root/etc/openexchange/core" "$root/opt/openexchange/core/bin"
    cp "$HERE"/systemd/*.service "$root/etc/systemd/system/"
    if [ -n "$CT" ]; then
        cp "$CT/deploy/systemd/aeronmd@.service" "$root/etc/systemd/system/"
        mkdir -p "$root/opt/openexchange/cluster-tools/bin"
        cp "$CT/deploy/bin/aeronmd-launch" "$root/opt/openexchange/cluster-tools/bin/"
    else
        printf '[Unit]\nDescription=stand-in driver %%i\n[Service]\nEnvironment=AERON_DIR=/dev/shm/aeron-openexchange-%%i\nExecStart=/bin/true\n' \
            > "$root/etc/systemd/system/aeronmd@.service"
    fi
    cp "$HERE/bin/core-launch" "$root/opt/openexchange/core/bin/"
    : > "$root/opt/openexchange/core/core-cluster.jar"
    local hosts="" i
    for i in $(seq 0 $((MEMBERS - 1))); do hosts="${hosts:+$hosts,}core-$i.example.internal"; done
    # the shipped example with this render's addresses, base and stride
    { printf 'CLUSTER_ADDRESSES=%s\nCLUSTER_PORT_BASE=%s\nCLUSTER_PORT_STRIDE=%s\n' "$hosts" "$BASE" "$stride"
      grep -v -E '^(CLUSTER_ADDRESSES|CLUSTER_PORT_BASE|CLUSTER_PORT_STRIDE)=' "$HERE/env/cluster.env.example"
    } > "$root/etc/openexchange/core/cluster.env"
    local port=$((BASE + id * stride + 6))
    if [ "$kind" = member ]; then
        printf 'CLUSTER_NODE=%s\n' "$id" > "$root/etc/openexchange/core/member.env"
        # the engine computes the endpoint port; the stride-100 render also writes the optional override
        [ "$stride" = 0 ] || printf 'CORE_NODE_PORT=%s\n' "$port" >> "$root/etc/openexchange/core/member.env"
        cp "$HERE/env/host.env.example" "$root/etc/openexchange/core/host.env"
        printf 'CORE_AUTH_KEYS=%s\nCORE_AUTH_CREDENTIAL=%s\n' "$(key_table)" "$(member_key "$id")" \
            > "$root/etc/openexchange/core/secrets.env"
    else
        mkdir -p "$root/etc/openexchange/core-replica"
        printf 'CLUSTER_REPLICA_SLOT=%s\nCLUSTER_REPLICA_ADDRESS=core-replica.example.internal\n' \
            "$id" > "$root/etc/openexchange/core-replica/replica.env"
        [ "$stride" = 0 ] || printf 'CORE_NODE_PORT=%s\n' "$port" >> "$root/etc/openexchange/core-replica/replica.env"
        cp "$HERE/env/host.env.example" "$root/etc/openexchange/core-replica/host.env"
        printf 'CORE_AUTH_KEYS=%s\nCORE_AUTH_CREDENTIAL=%s\n' "$(key_table)" "$(member_key "$id")" \
            > "$root/etc/openexchange/core-replica/secrets.env"
    fi
}

render() { # dir stride
    local dir=$1 stride=$2 i
    rm -rf "$dir"
    for i in $(seq 0 $((MEMBERS - 1))); do render_host "$dir/core-$i" member "$i" "$stride"; done
    render_host "$dir/core-replica" replica "$REPLICA_SLOT" "$stride"
}

# ---------------------------------------------------------------- checks (each prints its own failures)

envval() { sed -n "s/^$2=//p" "$1" | tail -1; }

check_identity() { # dir
    local dir=$1 ok=1 i u
    for i in $(seq 1 $((MEMBERS - 1))) replica; do
        local other=$dir/core-$i
        for u in "$dir"/core-0/etc/systemd/system/*.service; do
            if ! cmp -s "$u" "$other/etc/systemd/system/$(basename "$u")"; then
                fail identity "$(basename "$u") differs between core-0 and $(basename "$other")"; ok=0
            fi
        done
        if ! cmp -s "$dir/core-0/etc/openexchange/core/cluster.env" "$other/etc/openexchange/core/cluster.env"; then
            fail identity "cluster.env differs between core-0 and $(basename "$other")"; ok=0
        fi
    done
    for i in $(seq 1 $((MEMBERS - 1))); do
        local a b
        a=$(grep -v -E '^(CLUSTER_NODE|CORE_NODE_PORT)=' "$dir/core-0/etc/openexchange/core/member.env" || true)
        b=$(grep -v -E '^(CLUSTER_NODE|CORE_NODE_PORT)=' "$dir/core-$i/etc/openexchange/core/member.env" || true)
        if [ "$a" != "$b" ]; then fail identity "member.env of core-$i differs from core-0 beyond the id lines"; ok=0; fi
        if [ "$(envval "$dir/core-$i/etc/openexchange/core/member.env" CLUSTER_NODE)" != "$i" ]; then
            fail identity "core-$i member.env does not carry CLUSTER_NODE=$i"; ok=0
        fi
    done
    [ $ok = 1 ] && pass identity "units and cluster.env identical on $MEMBERS member hosts and the replica host"
    return 0
}

check_ports() { # dir
    local dir=$1 ok=1 h env node want got base stride
    for h in "$dir"/core-*; do
        base=$(envval "$h/etc/openexchange/core/cluster.env" CLUSTER_PORT_BASE)
        stride=$(envval "$h/etc/openexchange/core/cluster.env" CLUSTER_PORT_STRIDE)
        if [ -f "$h/etc/openexchange/core/member.env" ]; then
            env=$h/etc/openexchange/core/member.env; node=$(envval "$env" CLUSTER_NODE)
        else
            env=$h/etc/openexchange/core-replica/replica.env; node=$(envval "$env" CLUSTER_REPLICA_SLOT)
        fi
        want=$((base + node * stride + 6))
        got=$(envval "$env" CORE_NODE_PORT)
        # unset: the engine computes the rule's port; set: an override, which must equal it
        if [ -n "$got" ] && [ "$got" != "$want" ]; then
            fail ports "$(basename "$h"): CORE_NODE_PORT=$got, the rule gives $want (base $base + id $node x stride $stride + 6)"
            ok=0
        fi
    done
    [ $ok = 1 ] && pass ports "node endpoint = base + id x stride + 6 on every host ($(basename "$dir"))"
    return 0
}

# every setting cluster-kit and the core require of the members and the replica (no default); cluster.env carries them all
KIT_SETTINGS="ENGINE_SHUTDOWN_TIMEOUT_MS ENGINE_FATAL_EXIT_GRACE_MS TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS
    TRANSPORT_DRIVER_CLIENT_LIVENESS_MS TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS ENGINE_QUORUM_WAIT_MS
    ENGINE_REJOIN_WAIT_MS ENGINE_REJOIN_PEER_WINDOW_MS ENGINE_LEADER_ELECT_WAIT_MS ENGINE_REJOIN_PROBE_TERM_LENGTH
    ENGINE_REJOIN_PROBE_STREAM_ID ENGINE_CATCHUP_REFUSALS ENGINE_CATCHUP_REFUSAL_WAIT_MS RETENTION_FLOOR
    RETENTION_MEMBER_WAIT_MS RETENTION_MEMBER_WAIT_BYTES RETENTION_RECHECK_MAX_MS RETENTION_PROBE_TIMEOUT_MS
    RETENTION_OFFBOX RETENTION_OFFBOX_ALARM_BYTES RETENTION_OFFBOX_STALE_MS RETENTION_OFFBOX_MAX_HOLD_BYTES
    JOURNAL_RETENTION_MONEY JOURNAL_RETENTION_ORDER JOURNAL_RETENTION_REQUIRED_READERS_MONEY JOURNAL_RETENTION_REQUIRED_READERS_ORDER
    JOURNAL_RETENTION_POLL_MS JOURNAL_RETENTION_PASS_TIMEOUT_MS JOURNAL_RETENTION_ALARM_BYTES
    JOURNAL_RETENTION_STALE_MS CLUSTER_PORT_STRIDE CORE_MAX_CLIENT_SESSIONS"

check_settings() { # dir
    local dir=$1 ok=1 env name readers
    env=$dir/core-0/etc/openexchange/core/cluster.env
    for name in $KIT_SETTINGS; do
        [ -n "$(envval "$env" "$name")" ] || { fail settings "cluster.env does not set $name (no default)"; ok=0; }
    done
    readers=",$(envval "$env" JOURNAL_RETENTION_REQUIRED_READERS_MONEY),"
    case "$readers" in *,money-projector,*) ;; *) fail settings "JOURNAL_RETENTION_REQUIRED_READERS_MONEY does not name money-projector"; ok=0 ;; esac
    readers=",$(envval "$env" JOURNAL_RETENTION_REQUIRED_READERS_ORDER),"
    case "$readers" in *,oe-projector,*) ;; *) fail settings "JOURNAL_RETENTION_REQUIRED_READERS_ORDER does not name oe-projector"; ok=0 ;; esac
    [ $ok = 1 ] && pass settings "cluster.env sets every required setting; the projectors are required readers"
    return 0
}

check_secrets() { # dir
    local dir=$1 ok=1 i env keys cred keys0 id seen=" "
    keys0=$(envval "$dir/core-0/etc/openexchange/core/secrets.env" CORE_AUTH_KEYS)
    for i in $(seq 0 $((MEMBERS - 1))) replica; do
        if [ "$i" = replica ]; then
            env=$dir/core-replica/etc/openexchange/core-replica/secrets.env
        else
            env=$dir/core-$i/etc/openexchange/core/secrets.env
        fi
        keys=$(envval "$env" CORE_AUTH_KEYS)
        [ "$keys" = "$keys0" ] || { fail secrets "core-$i CORE_AUTH_KEYS differs from core-0's"; ok=0; }
        cred=$(envval "$env" CORE_AUTH_CREDENTIAL)
        case "$cred" in
            *:REPLICA:*) ;;
            *) fail secrets "core-$i CORE_AUTH_CREDENTIAL is unset or not of class REPLICA"; ok=0; continue ;;
        esac
        case ";$keys0;" in
            *";$cred::"*) ;;
            *) fail secrets "core-$i CORE_AUTH_CREDENTIAL (keyId ${cred%%:*}) is not a key of CORE_AUTH_KEYS"; ok=0 ;;
        esac
        id=${cred%%:*}
        case "$seen" in
            *" $id "*) fail secrets "core-$i CORE_AUTH_CREDENTIAL keyId $id is another host's too"; ok=0 ;;
        esac
        seen="$seen$id "
    done
    [ $ok = 1 ] && pass secrets "one key table on every member and the replica; each member and the replica present a REPLICA key of it of their own"
    return 0
}

cpus() { # a CPU list, one number per line
    local part
    for part in ${1//,/ }; do seq "${part%-*}" "${part#*-}"; done
}

check_http_cpu() { # dir
    local dir=$1 ok=1 f engine http shared
    while IFS= read -r f; do
        engine=$(envval "$f" CPU_SET)
        http=$(envval "$f" NODE_HTTP_CPU_SET)
        if [ -z "$engine" ] || [ -z "$http" ]; then
            fail http-cpu "${f#"$dir"/}: CPU_SET='$engine' NODE_HTTP_CPU_SET='$http', both are needed"; ok=0; continue
        fi
        shared=$(comm -12 <(cpus "$engine" | sort) <(cpus "$http" | sort) | paste -sd,)
        [ -z "$shared" ] || { fail http-cpu "${f#"$dir"/}: the engine and the HTTP endpoint share CPU $shared"; ok=0; }
    done < <(find "$dir" -name host.env)
    [ $ok = 1 ] && pass http-cpu "the HTTP endpoint has CPUs of its own on every host"
    return 0
}

unit_has() { grep -F -qx -- "$2" "$1"; }

# the driver directory an embedded unit names: the third argument of its ExecStart
embedded_dir() { sed -n 's/^ExecStart=//p' "$1" | awk '{print $4}'; }

check_units() { # dir
    local dir=$1 ok=1 u name line drv
    for u in "$dir"/core-0/etc/systemd/system/core-*.service; do
        name=$(basename "$u")
        for line in Restart=on-failure RestartPreventExitStatus=78 SuccessExitStatus=143 RestartSec=2s \
            RestartSteps=6 RestartMaxDelaySec=60s StartLimitIntervalSec=0 User=openexchange; do
            unit_has "$u" "$line" || { fail units "$name lacks $line"; ok=0; }
        done
        case "$name" in
            *-embedded.service)
                if grep -q aeronmd@ "$u"; then fail units "$name (embedded) depends on a driver unit"; ok=0; fi
                grep -q -- '^ExecStart=.* embedded /' "$u" ||
                    { fail units "$name does not start the embedded driver mode with its driver directory"; ok=0; }
                # an env file would override it: the directory is the ExecStart argument, never Environment=AERON_DIR
                if grep -q '^Environment=AERON_DIR=' "$u"; then
                    fail units "$name sets Environment=AERON_DIR (an EnvironmentFile= overrides it; name the directory in ExecStart)"
                    ok=0
                fi
                # an embedded engine never shares its directory with another unit or the aeronmd an external unit uses
                local own uses
                own=$(embedded_dir "$u")
                uses=$( (for x in "$dir"/core-0/etc/systemd/system/core-*.service; do
                    sed -n 's/^Environment=AERON_DIR=//p' "$x"
                    case "$x" in *-embedded.service) embedded_dir "$x" ;; esac
                done) | grep -F -c -x -- "$own" || true)
                [ "$uses" = 1 ] || { fail units "$name driver directory '$own' is also another unit's"; ok=0; }
                ;;
            *)
                [ -n "$(sed -n 's/^Environment=AERON_DIR=//p' "$u")" ] ||
                    { fail units "$name sets no AERON_DIR (the engine has no default)"; ok=0; }
                drv=$(sed -n 's/^BindsTo=//p' "$u")
                case "$drv" in aeronmd@*.service) ;; *) fail units "$name has no BindsTo=aeronmd@<name>.service"; ok=0; continue ;; esac
                unit_has "$u" "After=$drv" || { fail units "$name is not ordered After=$drv"; ok=0; }
                sed -n 's/^WantedBy=//p' "$u" | tr ' ' '\n' | grep -qx "$drv" ||
                    { fail units "$name is not WantedBy=$drv (a restarted driver would not bring it back)"; ok=0; }
                grep -q -- 'external$' <(sed -n 's/^ExecStart=//p' "$u") ||
                    { fail units "$name does not start the external driver mode"; ok=0; }
                local inst=${drv#aeronmd@}; inst=${inst%.service}
                local mine theirs
                mine=$(sed -n 's/^Environment=AERON_DIR=//p' "$u")
                theirs=$(sed -n 's/^Environment=AERON_DIR=//p' "$dir/core-0/etc/systemd/system/aeronmd@.service" | sed "s/%i/$inst/g")
                [ "$mine" = "$theirs" ] ||
                    { fail units "$name AERON_DIR '$mine' is not its driver's '$theirs'"; ok=0; }
                ;;
        esac
    done
    [ $ok = 1 ] && pass units "restart policy, driver binding and driver directory agreement on every unit"
    return 0
}

check_analyze() { # dir
    if ! command -v systemd-analyze >/dev/null 2>&1; then
        echo "skip analyze: systemd-analyze not installed"
        return 0
    fi
    local dir=$1 ok=1 h u out
    for h in "$dir"/core-*; do
        # the distribution's own units (sysinit.target, network-online.target, ...) resolve inside the root
        if [ -d /usr/lib/systemd/system ] && [ ! -d "$h/usr/lib/systemd/system" ]; then
            mkdir -p "$h/usr/lib/systemd"
            cp -r /usr/lib/systemd/system "$h/usr/lib/systemd/"
        fi
        for u in "$h"/etc/systemd/system/core-*.service; do
            out=$(cd "$h/etc/systemd/system" && systemd-analyze verify --man=no --root="$h" "$(basename "$u")" 2>&1) || true
            if [ -n "$out" ]; then fail analyze "$(basename "$h")/$(basename "$u"): $out"; ok=0; fi
        done
    done
    [ $ok = 1 ] && pass analyze "systemd-analyze verify clean on every host's units${CT:+ (with the cluster-tools driver unit)}"
    [ -n "$CT" ] || echo "note analyze: no cluster-tools checkout, the driver unit was a stand-in"
    return 0
}

check_launcher() { # launcher
    local launcher=$1 ok=1 tmp rc out
    sh -n "$launcher" || { fail launcher "sh -n rejects $launcher"; ok=0; }
    if command -v shellcheck >/dev/null 2>&1; then
        out=$( (shellcheck -s sh "$launcher" && shellcheck "$HERE/render-verify.sh" "$HERE/oci/smoke.sh") 2>&1) ||
            { fail launcher "shellcheck: $out"; ok=0; }
    elif command -v docker >/dev/null 2>&1 && docker image inspect "$SHELLCHECK_IMAGE" >/dev/null 2>&1; then
        out=$(docker run --rm -v "$launcher:/w/launch:ro" -v "$HERE/render-verify.sh:/w/render-verify.sh:ro" \
            "$SHELLCHECK_IMAGE" -s sh /w/launch 2>&1 && docker run --rm \
            -v "$HERE/render-verify.sh:/w/render-verify.sh:ro" -v "$HERE/oci/smoke.sh:/w/smoke.sh:ro" \
            "$SHELLCHECK_IMAGE" /w/render-verify.sh /w/smoke.sh 2>&1) ||
            { fail launcher "shellcheck: $out"; ok=0; }
    else
        echo "skip shellcheck: neither shellcheck nor the $SHELLCHECK_IMAGE image is available"
    fi
    tmp=$(mktemp -d)
    # shellcheck disable=SC2016 # the stand-in java expands its own arguments
    printf '#!/bin/sh\nprintf "%%s\\n" "$TRANSPORT_DRIVER_MODE" "$@" > "%s/args"\n' "$tmp" > "$tmp/java"
    chmod +x "$tmp/java"
    : > "$tmp/core-cluster.jar"
    run() { # expected-rc VAR=value... -- launcher-args...
        local want=$1 vars=()
        shift
        while [ "$1" != -- ]; do vars+=("$1"); shift; done
        shift
        rc=0
        out=$(env -i PATH="$tmp:/usr/bin:/bin" CORE_JAR="$tmp/core-cluster.jar" BASE_DIR="$tmp/state" "${vars[@]}" \
            sh "$launcher" "$@" 2>&1) || rc=$?
        [ "$rc" = "$want" ]
    }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 TRANSPORT_DRIVER_MODE=embedded AERON_DIR=/x -- member external ||
        { fail launcher "a contradicting TRANSPORT_DRIVER_MODE was not refused with 78 (rc $rc): $out"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 TRANSPORT_DRIVER_MODE=external -- member embedded /dev/shm/x ||
        { fail launcher "embedded unit with TRANSPORT_DRIVER_MODE=external was not refused with 78 (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 CORE_ROLE=replica -- member embedded /dev/shm/x ||
        { fail launcher "a contradicting CORE_ROLE was not refused with 78 (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g -- member embedded /dev/shm/x ||
        { fail launcher "a member without CLUSTER_NODE was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g -- replica embedded /dev/shm/x ||
        { fail launcher "a replica without CLUSTER_REPLICA_SLOT was not refused (rc $rc)"; ok=0; }
    run 78 CLUSTER_NODE=0 -- member embedded /dev/shm/x ||
        { fail launcher "a start without JAVA_HEAP was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 -- member external ||
        { fail launcher "external without AERON_DIR was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 -- member embedded ||
        { fail launcher "embedded without its driver directory was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 -- member embedded dev/shm/x ||
        { fail launcher "embedded with a relative driver directory was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 AERON_DIR=/dev/shm/aeron-openexchange-core -- member embedded /dev/shm/x ||
        { fail launcher "an env AERON_DIR other than the embedded directory was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 CPU_SET=a-b -- member embedded /dev/shm/x ||
        { fail launcher "a malformed CPU_SET was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 AERON_DIR=/x -- member external extra ||
        { fail launcher "a third argument to external was not refused (rc $rc)"; ok=0; }
    run 78 JAVA_HEAP=1g CLUSTER_NODE=0 -- member embedded /dev/shm/x extra ||
        { fail launcher "a fourth argument was not refused (rc $rc)"; ok=0; }
    # the embedded directory reaches the engine as AERON_DIR, with an agreeing env AERON_DIR too
    # shellcheck disable=SC2016 # the stand-in java expands its own variable
    printf '#!/bin/sh\nprintf "%%s\\n" "$AERON_DIR" > "%s/dir"\n' "$tmp" > "$tmp/java"
    if run 0 JAVA_HEAP=1g CLUSTER_NODE=0 AERON_DIR=/dev/shm/x -- member embedded /dev/shm/x &&
        [ "$(cat "$tmp/dir")" = /dev/shm/x ] && run 0 JAVA_HEAP=1g CLUSTER_NODE=0 -- member embedded /dev/shm/y &&
        [ "$(cat "$tmp/dir")" = /dev/shm/y ]; then
        :
    else
        fail launcher "an embedded start did not run the engine on its driver directory (rc $rc): $out"; ok=0
    fi
    # shellcheck disable=SC2016 # the stand-in java expands its own arguments
    printf '#!/bin/sh\nprintf "%%s\\n" "$TRANSPORT_DRIVER_MODE" "$@" > "%s/args"\n' "$tmp" > "$tmp/java"
    if run 0 JAVA_HEAP=1g CLUSTER_NODE=1 AERON_DIR=/dev/shm/x JAVA_OPTS="-Da=1 -Db=2" -- member external; then
        local args; args=$(tr '\n' ' ' < "$tmp/args")
        case "$args" in
            "external "*"-Xms1g -Xmx1g -Da=1 -Db=2 -jar $tmp/core-cluster.jar member ") ;;
            *) fail launcher "unexpected java command: $args"; ok=0 ;;
        esac
        # the archives' record checksum (CRC-32C) needs java.util.zip opened; without it every archive refuses
        case "$args" in
            *"--add-opens java.base/java.util.zip=ALL-UNNAMED "*) ;;
            *) fail launcher "the java command does not open java.util.zip: $args"; ok=0 ;;
        esac
    else
        fail launcher "a valid member start did not exec java (rc $rc): $out"; ok=0
    fi
    rm -rf "$tmp"
    [ $ok = 1 ] && pass launcher "syntax, lint and refusals (78) of core-launch"
    return 0
}

run_all() { # dir0 dir100
    check_identity "$1"
    check_settings "$1"
    check_secrets "$1"
    check_ports "$1"
    check_ports "$2"
    check_http_cpu "$1"
    check_units "$1"
    check_analyze "$1"
}

# ---------------------------------------------------------------- main

render "$OUT/stride0" 0
render "$OUT/stride100" 100
echo "rendered: $OUT/stride0 (one member per host) and $OUT/stride100"
run_all "$OUT/stride0" "$OUT/stride100"
check_launcher "$HERE/bin/core-launch"

if [ $SELF_TEST = 1 ]; then
    expect_fail() { # name expected-text command...
        local name=$1 text=$2 out before=$FAILS; shift 2
        out=$("$@" 2>&1) || true
        FAILS=$before
        if grep -q -- "$text" <<<"$out"; then
            pass "self-test" "$name fails with '$text'"
        else
            fail "self-test" "$name did not fail with '$text'; got: $out"
        fi
    }
    neg=$OUT/neg
    render "$neg" 0
    printf '# host edit\n' >> "$neg/core-1/etc/systemd/system/core-member.service"
    expect_fail "a unit edited on one host" "core-member.service differs between core-0 and core-1" check_identity "$neg"
    render "$neg" 0
    printf 'CORE_NODE_PORT=9701\n' >> "$neg/core-1/etc/openexchange/core/member.env"
    expect_fail "a node port off the rule" "CORE_NODE_PORT=9701, the rule gives 9306" check_ports "$neg"
    render "$neg" 0
    sed -i '/^RestartPreventExitStatus=78$/d' "$neg/core-0/etc/systemd/system/core-member.service"
    expect_fail "a unit without RestartPreventExitStatus=78" "core-member.service lacks RestartPreventExitStatus=78" check_units "$neg"
    render "$neg" 0
    sed -i 's/^WantedBy=.*/WantedBy=multi-user.target/' "$neg/core-0/etc/systemd/system/core-replica.service"
    expect_fail "an external unit not wanted by its driver" "core-replica.service is not WantedBy=aeronmd@core-replica.service" check_units "$neg"
    render "$neg" 0
    sed -i 's|^Environment=AERON_DIR=.*|Environment=AERON_DIR=/dev/shm/elsewhere|' "$neg/core-0/etc/systemd/system/core-member.service"
    expect_fail "a member AERON_DIR off its driver's" "AERON_DIR '/dev/shm/elsewhere' is not its driver's" check_units "$neg"
    render "$neg" 0
    sed -i '/^Environment=AERON_DIR=/d' "$neg/core-0/etc/systemd/system/core-replica.service"
    expect_fail "an external unit without AERON_DIR" "core-replica.service sets no AERON_DIR" check_units "$neg"
    render "$neg" 0
    sed -i 's|embedded /dev/shm/aeron-openexchange-core-embedded$|embedded /dev/shm/aeron-openexchange-core|' \
        "$neg/core-0/etc/systemd/system/core-member-embedded.service"
    expect_fail "an embedded unit on its driver's directory" "core-member-embedded.service driver directory '/dev/shm/aeron-openexchange-core' is also another unit's" check_units "$neg"
    render "$neg" 0
    sed -i 's|^Environment=BASE_DIR=|Environment=AERON_DIR=/dev/shm/aeron-openexchange-core-replica-embedded\nEnvironment=BASE_DIR=|' \
        "$neg/core-0/etc/systemd/system/core-replica-embedded.service"
    expect_fail "an embedded unit with Environment=AERON_DIR" "core-replica-embedded.service sets Environment=AERON_DIR" check_units "$neg"
    render "$neg" 0
    sed -i 's| embedded /dev/shm/aeron-openexchange-core-replica-embedded$| embedded|' \
        "$neg/core-0/etc/systemd/system/core-replica-embedded.service"
    expect_fail "an embedded unit without its directory" "core-replica-embedded.service does not start the embedded driver mode with its driver directory" check_units "$neg"
    render "$neg" 0
    sed -i '/^ENGINE_REJOIN_PROBE_STREAM_ID=/d' "$neg/core-0/etc/openexchange/core/cluster.env"
    expect_fail "a cluster.env without a kit setting" "cluster.env does not set ENGINE_REJOIN_PROBE_STREAM_ID" check_settings "$neg"
    render "$neg" 0
    sed -i 's/^JOURNAL_RETENTION_REQUIRED_READERS_ORDER=.*/JOURNAL_RETENTION_REQUIRED_READERS_ORDER=none/' \
        "$neg/core-0/etc/openexchange/core/cluster.env"
    expect_fail "an order journal without its projector" "JOURNAL_RETENTION_REQUIRED_READERS_ORDER does not name oe-projector" check_settings "$neg"
    render "$neg" 0
    sed -i '/^CORE_AUTH_CREDENTIAL=/d' "$neg/core-1/etc/openexchange/core/secrets.env"
    expect_fail "a member without its credential" "core-1 CORE_AUTH_CREDENTIAL is unset or not of class REPLICA" check_secrets "$neg"
    render "$neg" 0
    sed -i 's/^CORE_AUTH_CREDENTIAL=\([0-9]*\):REPLICA:/CORE_AUTH_CREDENTIAL=\1:GATEWAY:/' "$neg/core-2/etc/openexchange/core/secrets.env"
    expect_fail "a member credential of another class" "core-2 CORE_AUTH_CREDENTIAL is unset or not of class REPLICA" check_secrets "$neg"
    render "$neg" 0
    sed -i "s/^CORE_AUTH_CREDENTIAL=.*/CORE_AUTH_CREDENTIAL=$(member_key 0)/" "$neg/core-1/etc/openexchange/core/secrets.env"
    expect_fail "two members sharing a credential" "core-1 CORE_AUTH_CREDENTIAL keyId 100 is another host's too" check_secrets "$neg"
    render "$neg" 0
    sed -i 's/^CORE_AUTH_CREDENTIAL=101:REPLICA:a1/CORE_AUTH_CREDENTIAL=101:REPLICA:ff/' "$neg/core-1/etc/openexchange/core/secrets.env"
    expect_fail "a member credential that is not a key of the table" "core-1 CORE_AUTH_CREDENTIAL (keyId 101) is not a key of CORE_AUTH_KEYS" check_secrets "$neg"
    render "$neg" 0
    sed -i 's/^CORE_AUTH_KEYS=.*/CORE_AUTH_KEYS=/' "$neg/core-2/etc/openexchange/core/secrets.env"
    expect_fail "a member with another key table" "core-2 CORE_AUTH_KEYS differs from core-0's" check_secrets "$neg"
    render "$neg" 0
    sed -i '/^CORE_AUTH_KEYS=/d' "$neg/core-replica/etc/openexchange/core-replica/secrets.env"
    expect_fail "a replica without the key table" "core-replica CORE_AUTH_KEYS differs from core-0's" check_secrets "$neg"
    if command -v systemd-analyze >/dev/null 2>&1; then
        render "$neg" 0
        sed -i 's/^Restart=on-failure$/Restart=sometimes/' "$neg/core-2/etc/systemd/system/core-member-embedded.service"
        expect_fail "a unit systemd cannot parse" "Failed to parse service restart specifier" check_analyze "$neg"
        render "$neg" 0
        rm "$neg/core-1/etc/systemd/system/aeronmd@.service"
        expect_fail "a host without the driver unit" "Unit aeronmd@core.service not found" check_analyze "$neg"
    fi
    render "$neg" 0
    sed -i '/^NODE_HTTP_CPU_SET=/d' "$neg/core-1/etc/openexchange/core/host.env"
    expect_fail "a host without CPUs for the endpoint" "NODE_HTTP_CPU_SET='', both are needed" check_http_cpu "$neg"
    render "$neg" 0
    sed -i 's/^NODE_HTTP_CPU_SET=.*/NODE_HTTP_CPU_SET=1-2/' "$neg/core-1/etc/openexchange/core/host.env"
    expect_fail "an endpoint on the engine's CPU" "share CPU 2" check_http_cpu "$neg"
    neglaunch=$OUT/core-launch-broken
    sed 's/refuse "TRANSPORT_DRIVER_MODE=/: "TRANSPORT_DRIVER_MODE=/' "$HERE/bin/core-launch" > "$neglaunch"
    expect_fail "a launcher that accepts a contradicting driver mode" "contradicting TRANSPORT_DRIVER_MODE was not refused" check_launcher "$neglaunch"
    # shellcheck disable=SC2016 # the launcher's own text, not expanded here
    sed 's/refuse "AERON_DIR=\$AERON_DIR in the environment/: "AERON_DIR=$AERON_DIR in the environment/' \
        "$HERE/bin/core-launch" > "$neglaunch"
    expect_fail "a launcher that accepts an env AERON_DIR off the embedded directory" "an env AERON_DIR other than the embedded directory was not refused" check_launcher "$neglaunch"
fi

if [ $FAILS -gt 0 ]; then
    echo "render-verify: $FAILS check(s) failed"
    exit 1
fi
echo "render-verify: all checks passed"
