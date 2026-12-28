# Deploying the core

Units, a launcher and an image definition for running core cluster members and the core replica on hosts you
manage. One member per host; the unit files are the same on every host, and the host's identity is one env file.

| Path | What |
|---|---|
| `systemd/core-member.service` | a member with the external media driver (production) |
| `systemd/core-member-embedded.service` | a member with the driver inside the JVM (development and demo) |
| `systemd/core-replica.service`, `core-replica-embedded.service` | the replica, the same two modes |
| `bin/core-launch` | the command every unit and the image run: checks the role, the driver mode and the knobs it owns, then execs the JVM |
| `env/*.env.example` | the env files, one per scope |
| `oci/Dockerfile`, `oci/smoke.sh` | the image (published jar + Java 21, non-root, read-only root) and its smoke test |
| `render-verify.sh` | renders a 3-member cluster plus the replica host and checks the result |

The external media driver unit, `aeronmd@.service`, ships with cluster-tools (`deploy/systemd`).

## Install on a member host

1. Create the user both the engine and its driver run as: `useradd --system --no-create-home --shell /usr/sbin/nologin openexchange`.
2. Put the published `core-cluster.jar` at `/opt/openexchange/core/core-cluster.jar` and `bin/core-launch` at
   `/opt/openexchange/core/bin/core-launch` (mode 0755). Install Java 21 (`java` on the unit's PATH, or set `JAVA`).
3. Copy the units to `/etc/systemd/system/`. For the external driver, install the cluster-tools set at
   `/opt/openexchange/cluster-tools/` and its `aeronmd@.service`.
4. Write the env files under `/etc/openexchange/core/`:

   | File | Scope | Holds |
   |---|---|---|
   | `cluster.env` | the same on every host (members and replica) | `CLUSTER_ADDRESSES`, `CLUSTER_PORT_BASE`, `CLUSTER_PORT_STRIDE`, `TRANSPORT_IDLE_MODE` (all three required), the four archive durability settings (`ARCHIVE_FILE_SYNC_LEVEL`, `ARCHIVE_HOST_RESTART_VERIFY`, `ARCHIVE_HOST_RESTART_MIN_SEGMENTS`, `ARCHIVE_EVIDENCE_MAX_BYTES`, required), `CLUSTER_TIME_UNIT` (required by the members and the replica), `CORE_MAX_CLIENT_SESSIONS` (required by the members), the cluster-kit settings (required, no default: the lifecycle bounds `ENGINE_SHUTDOWN_TIMEOUT_MS`, `ENGINE_FATAL_EXIT_GRACE_MS`, `TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS` and the driver client timeouts for every process; the member watchdogs `ENGINE_*`, the retention floor `RETENTION_*` and the journal retention `JOURNAL_RETENTION_*` for the members; see `env/cluster.env.example`), transport settings |
   | `member.env` | this host | `CLUSTER_NODE` (and `CORE_NODE_PORT` only as an optional override) |
   | `host.env` | this host | `JAVA_HEAP`, `CPU_SET`, `NODE_HTTP_CPU_SET`, `JAVA_OPTS` |
   | `secrets.env` | root:root 0600 | `CORE_AUTH_KEYS` (the same table on every member and on the replica) and `CORE_AUTH_CREDENTIAL`, this member's own `keyId:REPLICA:secretHex`, a REPLICA key of that table that no other member uses (required: the member presents it to its peers' archives; unset, another class or not in the table refuses the boot with 78). systemd reads it before dropping privileges |

5. `systemctl enable --now core-member.service` (or `core-member-embedded.service`; the two conflict).
   Enabling the external unit also links it into `aeronmd@core.service.wants/`.

The replica host carries the same `cluster.env` plus `/etc/openexchange/core-replica/{replica.env,host.env,secrets.env}`
(`CLUSTER_REPLICA_SLOT`, `CLUSTER_REPLICA_ADDRESS`, optionally `CORE_NODE_PORT`; in `secrets.env` the members' `CORE_AUTH_KEYS`, required, and the replica's own
`CORE_AUTH_CREDENTIAL` of class REPLICA).

## Ports

`port = CLUSTER_PORT_BASE + id * CLUSTER_PORT_STRIDE + offset`: offsets 1 to 5 are UDP (archive control, client,
member, log, transfer), offset 6 is the node HTTP endpoint (`/health`, `/ready`, `/metrics`). With stride 0 (one
member per host) every host uses the same ports: 9301 to 9306 at the default base. The replica uses its slot as the
id. The engine computes the node endpoint port from the rule; `CORE_NODE_PORT` is an optional explicit override,
accepted only when it equals the rule's number (any other value refuses the boot).

## Driver modes and restarts

- External: the member unit `BindsTo=` and is ordered `After=` its driver, `aeronmd@core.service`, which turns active
  only once its `cnc.dat` exists. When the driver stops or dies, systemd stops the member; when systemd restarts the
  driver, the member comes back with it (the member is `WantedBy=` its driver). Stopping only the member keeps it
  stopped. Stopping the driver stops both.
- Embedded: the driver runs inside the JVM; no driver unit. Its directory is the third argument of the unit's
  `ExecStart` (`core-launch member embedded <dir>`), which is no driver unit's, so a host `aeronmd` left running is
  never taken over. It is an argument, not `Environment=AERON_DIR`, because systemd lets an `EnvironmentFile=`
  override the unit's own `Environment=`: an `AERON_DIR` in `cluster.env` would silently move the embedded engine
  onto another directory. `core-launch` refuses (78) an `AERON_DIR` in the environment that differs from the
  argument, and exports the argument as `AERON_DIR`.
- External units set `Environment=AERON_DIR` to their driver's directory; the engine has no default for it.
- `core-launch` sets `TRANSPORT_DRIVER_MODE` from the unit and refuses an env file that says otherwise; the engine
  refuses a `-Dtransport.driver.mode` or `-Dcore.role` in `JAVA_OPTS` that disagrees with it (exit 78).
- `Restart=on-failure` with a backoff from 2 s to 60 s; exit 78 (a refused setting, or a member version this build
  cannot run with in the member's own state) is not restarted, 0 and 143 (SIGTERM) are a clean stop. Every other
  status is restarted: 1 (a fatal fault, another member that sent an incompatible version, or a cluster termination;
  stop the unit to keep a member down), 2 (the same error over and over), 3 (a decided restart) and 4 (an error such as
  out of memory in one of the member's agents).

## Memory and CPU

`JAVA_HEAP` (required), `CPU_SET` (taskset list), `NODE_HTTP_CPU_SET` and `JAVA_OPTS` are env knobs in `host.env`.
`NODE_HTTP_CPU_SET` names the CPUs of the HTTP endpoint. It must lie on physical cores outside `CPU_SET`, inside the CPUs
the unit or container may use, and `/usr/bin/taskset` must be installed. Unset, or sharing a core with the engine
(always the case when `CPU_SET` is empty), a member runs, but nothing answers `/health`, `/ready` or `/metrics`; the replica does not start. cgroup limits are unit
properties, which systemd does not take from env files; set them per host in a drop-in:

```ini
# /etc/systemd/system/core-member.service.d/limits.conf
[Service]
MemoryMax=12G
CPUQuota=400%
# a state root outside /var/lib/openexchange/core also needs:
#ReadWritePaths=/data/core
```

## Image

```sh
docker build -f deploy/oci/Dockerfile --build-context deploy=deploy -t openexchange/core <dir with core-cluster.jar, LICENSE, NOTICE>
docker run --read-only --tmpfs /tmp --shm-size 1g -v core-state:/var/lib/openexchange/core \
    -e BASE_DIR=/var/lib/openexchange/core \
    --env-file cluster.env --env-file member.env --env-file host.env --env-file secrets.env \
    openexchange/core member embedded /dev/shm/aeron-core
```

The image runs as uid 10001 with a read-only root; state lives on the `/var/lib/openexchange/core` volume, which the
run names as `BASE_DIR`; the embedded driver's directory on the container's tmpfs is the last argument (the image
sets no setting). For the
external driver, run the cluster-tools image's `aeronmd` as a sidecar: the member shares its network namespace
(`--network container:<driver>`) and its driver directory (a shared tmpfs volume, `AERON_DIR` in both), and is
started with `member external`.

The image ships `LICENSE` and `NOTICE` under `/usr/share/doc/openexchange/core/`; `NOTICE` lists every third-party
component in the jar and the base image, with its licence.

CI publishes the image for linux/amd64 and linux/arm64 as `ghcr.io/openexch/core`, built from the same jar the
publish job uploads: every main push is tagged with its full commit sha, and `nightly` moves to it unless it already
names a newer commit. Pull requests build the image for both platforms and push nothing. Each pushed image carries
a GitHub build provenance attestation:

```sh
gh attestation verify oci://ghcr.io/openexch/core:<sha> -R openexch/core
```

## Tests

- `deploy/render-verify.sh [--cluster-tools <checkout>] [--self-test]`: renders a 3-member cluster and the replica
  host at stride 0 and 100 (`cluster.env` from `env/cluster.env.example`), then checks unit identity across hosts,
  that `cluster.env` carries every required cluster-kit setting, the port rule, the restart and driver wiring,
  `systemd-analyze verify` on every unit, and the launcher (syntax, shellcheck, its refusals). `--self-test` feeds
  each check a broken render and requires it to fail with its message.
- `deploy/oci/smoke.sh --jar <core-cluster.jar> [--cluster-tools-image <image>]`: builds the image and starts a
  one-member cluster in it until `/health` answers 200; with the cluster-tools image it also runs the member on an
  external driver sidecar and requires the member to exit non-zero when the driver is killed.

### Archive authentication

Upgrade members, replica, projectors, bundle tools and Console configuration together. Generate a new key set before starting the upgraded services. Do not load it on earlier members.

* Member replication and archive listings use the member or replica REPLICA key. The replica's backup queries prove its key through a challenge, and its own archive admits only REPLICA keys of `CORE_AUTH_KEYS`, which the replica needs too. A member and a replica of different releases cannot complete a backup query with each other: replace them together.
* Set CORE_ARCHIVE_READER_KEY_IDS on each member to the comma-separated GATEWAY key IDs of the Money Projector and each history projector. An empty list admits no journal readers. Each listed key and each REPLICA key needs `users=*`; a member refuses to start (exit 78) on one limited to listed users. Archive read access covers the shared catalog and replay, including both journals.
* Reserve GATEWAY key ID 2147483647 for the Money Projector. Supply its own CORE_AUTH_CREDENTIAL to that process. Core excludes this key from consensus ingress. Give the process a second key of class PROJECTOR (`users=*`) in PROJECTOR_CORE_SESSION_CREDENTIAL: with it the projector answers the core's start check, and without that answer the exchange does not open after a stop of the whole core. History projectors keep their individual cluster keys.
* Use a private network and isolate each media driver directory. Archive challenge authentication does not encrypt recordings or traffic. Only local clients get the per-process owner credential.
