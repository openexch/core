# core

The order and ledger core of Open Exchange: one Java Aeron Cluster service that runs the order lifecycle, risk checks, holds and the money ledger (balances, holds, settlement) as a deterministic, replicated state machine.

Status: nightly prerelease. Not for production use.

User documentation (architecture, configuration, operations): https://openexchange.dev/docs

## Trade binding compatibility

This build requires member generation **g8.0** and a fresh genesis ID, cluster directory and archive.
Every trade is now bound to the core's own orders before any money moves: each side must name a live
order of that party on the trade's market and side, on a leg the core accepts, within that leg's
remaining quantity, the order's limit price and the order's hold. A trade that fails any of these is
refused with nothing moved and the feed halts on it, where an earlier member settled it first. A settle
debit draws only on the order's hold, never on the available balance. Members of generation g7 cannot
replay a log written by g8 (or the reverse) and the generations cannot share a cluster. Keep earlier data
with a compatible build. The wire schemas and snapshot layouts are unchanged.

The same generation also changes these rules, each decided when the log is applied:

- A deposit to a user id that is not positive is refused with `OrderReject` reason `INVALID` naming the Deposit
  template; no account, remembered request or journal record is written.
- Deposits and withdrawals no longer use up `requestPerUserCap`. The cap counts a user's create, cancel and amend
  requests. Money requests are still remembered for the request TTL and have no cap of their own.
- `RequestBalanceSnapshot` and `RequestHoldSnapshot` need an ADMIN or TOOL key with `users=*`, and
  `RequestPendingDispatch` a FORWARDER key with `users=*`. A key limited to listed users gets `NOT_OWNER`.
  The key a genesis or a tool uses to read the snapshots therefore has to be written with `users=*`.

## Trade batch ingress compatibility

Member generation **g7.0** introduced a fresh genesis ID, cluster directory and archive.
MeJournalTradeBatch now enforces its schema-declared 64-entry cap at the replicated ingress fence. A g6 member
would apply entries above the cap while a g7 member refuses the same logged frame, so the generations cannot share
a cluster or replay one another's logs. Keep earlier data with a compatible build. The wire schemas and snapshot
layouts are unchanged.

## Reserved position limit compatibility

Member generation **g6.0** introduced a fresh genesis ID, cluster directory and archive
for every behaviour. Replaying earlier logs can change admission, holds and dispatches. Keep earlier
data with a compatible build. The wire schemas and snapshot layouts are unchanged. The package
manifest provides `reserved-position-limit` 1 when the staged Core cluster jar carries that marker.

For each user and market the position plus all remaining buys must stay at or below the limit.
The position minus all remaining sells must stay at or above the negative limit. This includes
armed stops, hidden iceberg quantity and orders awaiting dispatch or cancellation. An amendment
reserves the larger remainder until the matching engine resolves it. A fill transfers quantity
from the reservation to the signed position. Recovery rebuilds reservations from live orders.
A lower risk limit is refused when any existing position or possible fill would breach it.

## Recorded catalog compatibility

The first build that adopts a recorded catalog requires member generation **g4.0** and a fresh genesis ID,
cluster directory and archive. A behaviour-5 proposal inside an old log could have been rejected on every
original member. Replaying it with catalog support could change the ledger. The startup, member, snapshot
and log validators refuse earlier generations, including during a shadow tail replay. Preserve existing data
with a compatible build. Never bypass a refusal by removing the member version file or reusing an archive.
Behaviour 4 and layout 9 remain available within the new generation.

## Where it fits in v1

v1 is six repositories:

| repo | role |
|---|---|
| [match](https://github.com/openexch/match) | matching engine, its own Aeron Raft cluster (Java) |
| **core** (this repo) | order and ledger core cluster (Java) |
| [cluster-kit](https://github.com/openexch/cluster-kit) | cluster machinery shared by both engines (Java) |
| [cluster-tools](https://github.com/openexch/cluster-tools) | C++ cluster client, ME forwarder, settlement bridge |
| [gateway](https://github.com/openexch/gateway) | user-facing C++ gateway: REST, WebSocket user streams, market data, order history projector |
| [tools](https://github.com/openexch/tools) | probe and test tooling |

## Modules

| module | what it is | jar |
|---|---|---|
| `core-common` | shared kernel: money value objects and the SBE wire codecs, generated at build time from `src/main/resources/sbe/money-schema.xml` (schema id 2, version 12; version 11 appended the fill liquidity, the cumulative quote quantity and the clientOrderId on the other side of a replace to OrderEvent, cumulative quantities to OrderAck, a new clientOrderId to AmendOrder, and cumQuoteQty and the correlationId to OrderSnapshotBatch; version 12 removes the manual Hold and Release commands with their HoldAck, HoldReject and HoldAckBatch replies, and the legacy Settle, TerminalRelease, SettleBatch and InitTradeHighWater templates; the ingress accepts version 12 only and takes each frame in exactly the layout of its header's version: the root block, every group entry and the frame's end, no byte more or less) and `money-journal-schema.xml` (schema id 3, version 2: every record carries `logPosition`, the core log position of the entry that produced it, and a deposit or withdrawal the requestId of the command that applied it) | library |
| `core-cluster` | the engine: domain model, deterministic engine, Aeron cluster service. Entry point `com.openexchange.core.Main` | `core-cluster/target/core-cluster.jar` |
| `core-bridge` | core client tools: `dump` (the money check's read-only ledger dump), `set-money-journal on\|off`, `quarantine-order` / `quarantine-exit` (see Quarantined orders), `market-halt` / `market-reopen` (see Halting a market), and `reference-config` / `reference-price` (see Reference price). The settlement bridge is the C++ `ct-bridge` in cluster-tools. Entry point `com.openexchange.core.bridge.BridgeMain` | `core-bridge/target/core-bridge.jar` |
| `core-projector` | follows the money journal (an Aeron Archive recording) and projects every money movement into PostgreSQL, resumable from the PostgreSQL high-water mark. Entry point `com.openexchange.core.projector.ProjectorMain` | `core-projector/target/core-projector.jar` |
| `core-loadgen` | the order load generator `com.openexchange.core.loadgen.CoreOrderLoadGenerator` (see Order load generator), with latencies measured from the scheduled send time | `core-loadgen/target/core-loadgen.jar` |

SBE schema ids are unique across the repos: `sbe-schema-ids.txt` lists every id in use (the same file in core, match, cluster-tools, gateway and tools), and `SbeSchemaIdRegistryTest` (core-common) fails when an id is listed twice or a schema file here is missing from the list or disagrees with its line. A new schema takes a free id in that file, in every repo, first.

The money arithmetic `FixedPoint` exists twice: `com.openexchange.core.domain.FixedPoint` here (the ledger) and `com.match.domain.FixedPoint` in [match](https://github.com/openexch/match) (the matching engine), and the two must agree on every result, rounding and overflow to the last unit. `FixedPointParityVectorsTest` (core-common) guards this: `core-common/src/test/resources/fixedpoint-parity-vectors.txt` holds the inputs and expected results of every shared public static method (the edges of each code path plus seeded random cases), is byte-identical in both repos (the test pins its SHA-256 with the same constant in both), must hold for this copy, must equal what `FixedPointParityVectorsGenerator` writes, and the test fails when the copy's public static methods differ from the list it names (this copy has one more method than match's, `multiplyFits`, tested by `FixedPointMultiplyFitsTest`). When the arithmetic changes on purpose: change both copies (and the generator in both, for a new case), then regenerate the file in each repo and set `VECTORS_SHA256` to the new hash in both tests. Regenerate with `mvn -q -pl core-common test-compile && java -cp core-common/target/classes:core-common/target/test-classes com.openexchange.core.domain.FixedPointParityVectorsGenerator core-common/src/test/resources/fixedpoint-parity-vectors.txt`.

`grafana/` holds Prometheus scrape config and alert rules.

## Recorded asset and market catalogs

For a fresh catalog, every member must run the same build and advertise behaviour 5, layout 10 and money schema 12. Send one `CoreConfig` with a positive genesis ID. Its market IDs, symbols, ticks and bands must match the matching engine's `EngineConfig`. The core binds one matching journal per genesis and keeps the global order gate suspended until the feed binds and an administrator opens it.

- Use 2 to 64 assets with consecutive IDs starting at 0, unique codes of 1 to 8 uppercase ASCII letters or digits, and scale 8.
- Use 1 to 64 markets with consecutive IDs starting at 1. Each unique symbol must be `BASE-QUOTE` with two distinct declared assets and at most 16 characters.
- Tick size, lot size and minimum price must be positive. Both price endpoints must fall on the tick, with maximum above minimum. The inclusive number of price levels must fit a signed 32-bit integer. Check matching engine memory requirements separately.

The core sorts both tables by ID and records them in the log and snapshot. Tables are immutable for the lifetime of the ledger. Snapshot layout 10 restores the catalog before the balances, positions, risk rules and gates that depend on it. Behaviour 4 retains the original identities and layout 9.

A behaviour is recorded only with a `maxWireVersion` that covers the money schema version it writes: a genesis or a switch below it is refused with `INVALID` and changes nothing. The raise may come in the same command or in one before. Within a member generation a build never drops a behaviour or a wire version that an earlier build of it had.

## Ingress refusals

Every ingress frame is judged from its header before any field is read: the money schema id, a version in the jar's range and at or below the recorded ceiling (before a `CoreConfig` is recorded only 14, the lowest version of the generation, in every build), a known template, and exactly the layout of the header's version (the root block, each group entry, and the frame ending where the last field or entry ends). A frame that fails any of these is refused and never applied; the cluster keeps serving. The refusal is counted (`schemaRejectCount`, `aboveCeilingDropCount`, `unknownTemplateCount`, `decodeRejectCount` with `frameShapeRejectCount`), logged (`INGRESS REFUSED (...)` with the session, the first of each kind and then one in a thousand), and answered to a GATEWAY, ADMIN, TOOL or TREASURY session with an `OrderReject` of reason `INVALID` naming the template (`refTemplateId`), the frame's correlationId when its template carries one, and in `detail` the offending version, block length or frame length. A feed (FORWARDER, BRIDGE), a REPLICA and an unknown session get no answer.

## Build and test

Requirements: Java 21 and Maven.

Two dependencies come from other repos, at the exact versions pinned in `pom.xml`: `com.openexchange:cluster-kit` (`cluster-kit.version`) and `com.match:match-common` (`match.version`, `match.journal.version`). Either install them into `~/.m2` from local checkouts of cluster-kit and match, or resolve them from GitHub Packages with the CI settings file, which reads `GITHUB_ACTOR` and `GITHUB_TOKEN` (a token with `read:packages`):

```bash
export GITHUB_ACTOR=<your-github-user> GITHUB_TOKEN=<token>
make test MVN_FLAGS="-B -s .mvn-settings.xml"
```

With the dependencies already in `~/.m2`, the Makefile targets work without `-s`:

| target | runs |
|---|---|
| `make build` | `mvn clean package -DskipTests` |
| `make test` or `make fast` | PR unit tests in a shared JVM per module |
| `make full` | Maven tests followed by the nightly and shadow targets |
| `make determinism` | the in-process determinism, snapshot-replay, conservation and recovery tests |
| `make update-goldens` | regenerates the determinism golden files after an intentional output change; review the diff before committing |
| `make integration` | boots a real single-node embedded-driver cluster in-process and drives it over the wire |
| `make nightly` | the slow tests (100k-account restore, 1M sizing, large scenario, the long replica process tests) that CI runs on its nightly schedule |

The PR test job has five minutes including setup. `.github/scripts/shards.py quick` selects unit classes with at most two recorded seconds, includes new unit classes and excludes process, cluster and database scenarios. Beside it the `critical` job runs the cluster and database tests of `.github/critical-tests.txt`, which says why each one is there. A push to main runs the same two jobs. The daily run, a manual run, a release tag and a PR labelled `full-ci` require the full shards and both large harnesses. A red daily run opens an issue, and the next green one closes it. The daily or manual full run on main also publishes `core-common` and `core-cluster` to GitHub Packages. Add the label before the next push. The `build` check enforces the selected suite.

The nightly replica load rows (lag, supplier loss, leader loss, replica kill, wipe and re-bootstrap under order load) take every bound as a `-Dcore.lag.*` property; the supplier-loss bound `core.lag.peerloss.bound.s` defaults to 30 s because the recovery is the supplier's liveness timeout (about 3 s), the backup's 12 s cool-down, one backup query and the catch-up of the bytes written meanwhile, measured at 16 to 28 s on the dev box; 20 s failed one run in four. `integration` and `nightly` launch clusters. On a machine that also runs a live engine, pin them to spare cores, for example `taskset -c 20-23 make integration`.

The feed harness jar used by cluster-tools' compatibility tests is built with `mvn -s .mvn-settings.xml -pl core-cluster -am -Pfeed-harness -DskipTests package` and published on demand by `.github/workflows/feed-harness.yml` (run it by hand on the commit to publish) as the asset `core-feed-harness-<sha>.jar` of the single `feed-harness` prerelease.

## Package manifest

Every package carries `manifest.json` (contract 2). Besides the build's identity and its files it states:

- `provides`: each interface the package serves and its version. Each jar prints its own from the code
  (`java -cp core-cluster.jar com.openexchange.core.CoreInterfaces`, `...core.projector.ProjectorInterfaces`,
  `...core.bridge.BridgeInterfaces`); capability markers in the jars add `market-catalog` and
  `reserved-position-limit`.
- `requires`: the inclusive `[min, max]` range of each interface the package reads, from `interfaces.json`.
  `money-wire` and `core-behaviour` are what a member can replay from a cluster's recorded log and config.
  `market-worst-price-bound` is the matching engine keeping to the worst price of a market order; the core provides
  `market-worst-price-sent`, that it sends one. Each side requires the other's, so neither is installed without it.
  `CoreInterfacesTest` fails when a range differs from the floor and ceiling in the code.
- `moneySchemaSha256`: the sha256 of the money schema inside the cluster jar.
- `settings`: the environment variables `core-cluster.jar`'s strict settings reader accepts.

The packaging refuses an interface name it does not know and a range whose min is above its max.

## Manual Edge packages

In GitHub Actions, select **package → Run workflow** on `main`. Enter the
full 40-character lowercase commit SHA as `ref`. Leave `dry_run` checked
to verify the package locally on the runner. Uncheck it only to publish
a public package at `ghcr.io/openexch/core-package:<sha>`.

The commit must be on main with a successful daily or manual CI run. For a
commit without one, start **CI → Run workflow** on `main` first; the `edge`
suite is enough and leaves out the two nightly jobs. The workflow checks that
run again before publishing. It reuses an existing SHA without
overwriting it. Edge creates no version tag or GitHub Release and does not
run the release-tag test suite. Check automatic rollout settings on any
Dev box tracking Edge before publishing.

Both packaging artifacts expire after one day. To prune GHCR, pause rollout
changes and check every Console environment for installed, pending and rollback
Core SHAs. Enter their full comma-separated values in `active_shas` and select
`inventory_verified` only if the inventory is complete. Keep rollouts paused
until the workflow finishes. If unsure, leave the fields blank to skip deletion.
GitHub cannot detect an omitted installation. Reruns never prune packages.
Start a new manual run with a fresh inventory to retry cleanup.

Cleanup after Edge verification keeps the newest five Edge packages plus
protected versions. It excludes release manifests, Git-tagged commits and
multi-tag versions from deletion. The workflow needs package admin access
for deletion. A cleanup failure can occur after a successful publication.

## Configuration

Every setting is read from the environment first, then from a JVM system property. Most then fall back to a default; a setting marked required (for example `CLUSTER_NODE` and `CLUSTER_ADDRESSES`) has none. Every setting is read and checked before anything is launched: a missing, malformed or ambiguous one refuses the boot with exit 78 and one line naming it (`[CORE] setting refused: ...`, or the reader's own prefix), which the units never restart. The state of the host (what the kernel grants, a directory that cannot be written, a file that cannot be read) is not a setting: it fails the start with exit 1. The role has no default: `java -jar core-cluster.jar member|replica`, or `CORE_ROLE` where an image cannot pass an argument. `CORE_ROLE` and `-Dcore.role`, `TRANSPORT_DRIVER_MODE` and `-Dtransport.driver.mode`, and every other required membership and transport setting go through one check: the environment value and the property both set and different refuse the boot (exit 78) with the setting named. A number that does not parse refuses as `<NAME>=<value>: not an integer`. `CORE_AUTH_KEYS` is parsed in that same phase, from the environment only: a malformed table or a set `-Dcore.auth.keys` refuses the boot with 78, and so does a member's `CORE_AUTH_CREDENTIAL` that is unset, malformed, of a class other than `REPLICA` or not a key of `CORE_AUTH_KEYS` (the message names the setting and at most the keyId, never the secret). The sources of truth are:

- `core-cluster/src/main/java/com/openexchange/core/infrastructure/persistence/ClusterMembership.java`: cluster membership (`CLUSTER_NODE`, `CLUSTER_ADDRESSES`, `CLUSTER_PORT_BASE`, `CLUSTER_PORT_STRIDE`, `BASE_DIR`; an environment value and a property that disagree are refused).
- `core-cluster/src/main/java/com/openexchange/core/infrastructure/persistence/AeronCluster.java`: port base and state directory.
- `core-cluster/src/main/java/com/openexchange/core/infrastructure/TransportConfig.java`: media driver and transport.
- `core-cluster/src/main/java/com/openexchange/core/infrastructure/persistence/SnapshotModeSettings.java`: snapshot stub and restore settings, each with its default and allowed range.
- `core-bridge/.../BridgeConfig.java` for the client tools and `core-projector/.../ProjectorConfig.java` for the projector.

The main engine settings:

| variable | default | meaning |
|---|---|---|
| `CLUSTER_NODE` | required | this member's id: an index into `CLUSTER_ADDRESSES` |
| `CLUSTER_ADDRESSES` | required | comma-separated member hosts, in member-id order, no empty entry |
| `CLUSTER_PORT_BASE` | required | base of the member's port range, 1..65529 |
| `CLUSTER_PORT_STRIDE` | required | per-member port offset, 0..10000: `0` when each member has its own host, `100` when several share one (cluster-kit computes the ports from it) |
| `BASE_DIR` | required | cluster and archive state, the durable ledger; an absolute path. A path under `/tmp` or `/dev/shm` logs a warning at startup |
| `TRANSPORT_DRIVER_MODE` | none, required (members and the replica) | `embedded`, or `external` to attach to a running `aeronmd` |
| `AERON_DIR` | required (members and the replica) | media driver directory in both driver modes: the host `aeronmd`'s with `external`, the engine's own driver with `embedded`; transport state only, never the money record. The deploy units pass an embedded engine's directory as `core-launch`'s argument, which refuses a different `AERON_DIR` from an env file (deploy/README.md) |
| `TRANSPORT_DRIVER_THREADING` | `dedicated` (members only) | `shared` runs the embedded driver and archive on one thread each. `shared_network` shares sender and receiver and uses a shared archive. External drivers keep their own threading. JVM property `transport.driver.threading`. |
| `TRANSPORT_IDLE_MODE` | required (members and the replica) | `backoff` (a shared host), `busy_spin` (dedicated cores) or `sleep` (a small host, 1 ms sleeps) |
| `TRANSPORT_MTU` (`8192`), `TRANSPORT_TERM_LENGTH` (`16m`), `TRANSPORT_LOG_TERM_LENGTH` (`64m`), `TRANSPORT_SNAPSHOT_TERM_LENGTH` (`64m`) | | transport tuning |
| `TRANSPORT_LOG_RCV_WINDOW` | min(16m, term/2), logged at boot | the log channel's receiver window (`rcv-wnd`), 64k..`TRANSPORT_LOG_TERM_LENGTH`/2. Unset, it derives min(16m, `TRANSPORT_LOG_TERM_LENGTH`/2) (a 16m term gets 8m, the fixture's 1m term 512k, 32m and 64m terms 16m) and the boot guard's line names it: `[BOOT-GUARD] log channel <uri> rcv-wnd 8m derived (min(16m, term/2) of 16m): ...`; a term below 128k cannot derive a legal window and refuses. An explicit value is taken as given (`rcv-wnd <w> set`); above half the term it refuses the boot |
| `TRANSPORT_LOG_SO_RCVBUF`, `TRANSPORT_LOG_SO_SNDBUF` | `16m` | the log channel's socket buffers (64k..1g); `SO_RCVBUF` below the window refuses the boot |
| `TRANSPORT_CONSENSUS_TERM_LENGTH` | `1m`, logged at boot | the consensus channel's term (members and the replica). Without it the channel took the driver's term (16m): two publications and two images of 48 MB per member of three. A power of two in [64k, 1g]; anything else refuses the boot (`[BOOT-GUARD] consensus term 1m default (aeron:udp?term-length=1m)`). Consensus messages are under 300 B, so even 64k carries them |
| `ARCHIVE_SEGMENT_LENGTH` | max(64m, `TRANSPORT_LOG_TERM_LENGTH`), logged at boot | the archive's segment file length (members and the replica). A log purge removes whole segments only, so a log keeps up to one segment below the floor; a small box or a test fixture sets it down (the docker fixture runs 1m) so its logs actually purge. A power of two in [64k, 1g] and at least `TRANSPORT_LOG_TERM_LENGTH` (Aeron would raise the log's segments to the term silently); anything else refuses the boot. The boot guard's line names it: `[BOOT-GUARD] archive segment 1m set (1048576 B; ...)`. `-Daeron.archive.segment.file.length` is not read: the core sets the length explicitly |
| `ARCHIVE_FILE_SYNC_LEVEL` | none, required | the file sync level (`0`, `1` or `2`) of the member archive (which also holds the money and order journals), of the consensus module and of the replica archive; set on the archive and the consensus module before launch and checked after. Missing or malformed refuses the start with exit 78, as does an Aeron `aeron.archive.file.sync.level`, `aeron.archive.catalog.file.sync.level` or `aeron.cluster.file.sync.level` property that differs |
| `ARCHIVE_HOST_RESTART_VERIFY`, `ARCHIVE_HOST_RESTART_MIN_SEGMENTS`, `ARCHIVE_EVIDENCE_MAX_BYTES` | none, required (profiles: `recent`, `2`, `268435456`) | after a host restart: check the newest segments of each recording (`recent`, at least the given count) or `all`; the bytes the archive boot removes are kept beside the archive up to the bound. Missing or malformed refuses with exit 78 |
| `CLUSTER_TIME_UNIT` | none, required (members and the replica) | the cluster time unit: it selects the consensus module's clock, and the replica's reading of the followed log. Exactly `us`, lowercase: cluster time is microseconds of the epoch. Absent, misspelled, `ms`, or an `aeron.cluster.clock` property refuses the start with exit 78. The member binds the unit its log reports (the snapshot, else the first term event) and halts (exit 1, `[CLUSTER-TIME] log unit X != configured Y`) on a mismatch. The same value on every member; it changes only with a clean genesis |
| `CORE_DRIVER_DIR_ACTIVE_MS` | `10000` | embedded mode: a driver directory whose heartbeat is at most this old belongs to a live driver and refuses the boot (2000..600000); external mode ignores it |
| `TRANSPORT_DRIVER_CLIENT_LIVENESS_MS` | none, required (members and the replica, either driver mode; profiles `5000`) | embedded mode: the member driver's client liveness timeout (1000..600000). It is also the longest whole-process pause (a frozen VM, a stopped container) a member survives: after a longer stall the member's own Aeron clients close themselves and the member exits 1 for a supervised restart. External mode takes `aeron.client.liveness.timeout` from the aeronmd's properties instead |
| `TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS` | none, required (members and the replica, either driver mode; profiles `10000`) | embedded mode: the member driver's publication unblock timeout (2000..1200000); it must exceed `TRANSPORT_DRIVER_CLIENT_LIVENESS_MS` or the boot refuses (Aeron's rule). External mode: `aeron.publication.unblock.timeout` |
| `CORE_LEADER_HEARTBEAT_INTERVAL_MS` | `100` | how often the leader sends a heartbeat |
| `CORE_LEADER_HEARTBEAT_TIMEOUT_MS` | `1000` | how long followers wait without a heartbeat before they start an election; at least 3 x the interval |
| `CORE_ELECTION_TIMEOUT_MS` | `1000` | election round timeout |
| `CORE_AUTH_KEYS` | unset (a member rejects every session; the replica refuses to start) | the key table, the same on every member and on the replica: `keyId:CLASS:secretHex:identity:users=...` entries separated by `;`. A malformed table refuses the boot (exit 78), and so does, on a member, a `PRICE` key whose identity (blank = the key id) another key has: the message names both key ids. Environment only; a set `-Dcore.auth.keys` property (any value) refuses the start (exit 78), since a property would put the secrets on the process command line |
| `CORE_AUTH_CREDENTIAL` | none, required on a member | this member's own credential `keyId:REPLICA:secretHex`, a key of `CORE_AUTH_KEYS`; each member has a key of its own. The member presents it to its peers' archives (see "Archive access"). Unset, malformed, another class or not in the table refuses the boot (exit 78). The replica and the client tools read the same setting for their own credential; the replica's backup queries prove it through a challenge, so members and replica must run the same release. It is read from the environment only (`secrets.env` on a deployed node): it is a secret, and a set `-Dcore.auth.credential` (any value) refuses the start, since a property would put it on the process command line |
| `CORE_NODE_PORT` | computed: `CLUSTER_PORT_BASE + node id x CLUSTER_PORT_STRIDE + 6` | HTTP probe port (`/health`, `/ready`, `/metrics`): the same on every host at stride 0. Optional; a value that disagrees with the computed port refuses the boot |
| `NODE_HTTP_CPU_SET` | none, required for the HTTP endpoint | the CPUs of `/health`, `/ready` and `/metrics` (a list such as `0-1`), on physical cores the engine does not run on (`CPU_SET` in the deploy files). Without it, or when a core is shared, a member runs, but nothing answers `/health`, `/ready` or `/metrics`; the replica does not start |

The log channel's socket buffers are probed at boot in both driver modes: when the kernel grants less than `TRANSPORT_LOG_SO_RCVBUF` / `TRANSPORT_LOG_SO_SNDBUF`, the member exits 1 (the state of the host, not a setting) with `CORE BOOT GUARD:` naming `net.core.rmem_max` / `net.core.wmem_max`, the current and the needed value. Every member host needs `net.core.rmem_max` and `net.core.wmem_max` >= 16777216 with the defaults (`sysctl -w`, persisted in `/etc/sysctl.d`). In external mode the URI's `rcv-wnd`, `so-rcvbuf` and `so-sndbuf` override the aeronmd's own defaults for the log image. A restart within `CORE_DRIVER_DIR_ACTIVE_MS` of a kill of the member's own embedded driver refuses until the bound passes: the process manager's restart delay must cover it.

The three timing settings decide the leaderless window after a leader dies (about heartbeat timeout plus one election) and how often load or a GC pause on a healthy leader is taken for a death. No client is acked before a quorum commits and applies its command, so a failover never loses an acked command; during the window ingress is refused and clients retry with their request id. Every member of a cluster must use the same values.

### Archive boot

Every archive a core process launches (the member archive in both driver modes, the replica archive, the bundle
capture's staging archive) passes cluster-kit's `ArchiveBoot` first: CRC-32C record checksums (the JVM needs
`--add-opens java.base/java.util.zip=ALL-UNNAMED`; `deploy/bin/core-launch` sets it), the profile's file sync level,
an exclusive lock per directory, the repair of a torn tail after a hard stop, and after a host restart a check of the
newest segments with a cut at the first lost write. A shape the boot cannot explain stops the process with exit 78 and
one `[ARCHIVE-TAIL] REFUSED reason=<NAME> ... step=<manual step>` line; a refused boot changes no file. Archive
directories from builds before the archive boot are refused (no format marker): a new archive starts at a clean
genesis or a member restore.

A cut after a host restart raises a loss flag (`<archive>/oe-host-restart-loss.pending`): `/metrics` carries
`core_archive_host_restart_loss_unacked{archive="core"} 1` and `/health` the text "rejoined after host restart with
possible loss of acknowledged data; cut at <position>" until an operator acknowledges with
`java -cp core-cluster.jar com.openexchange.cluster.ArchiveLossAck <archiveDir> --operator <name> --note <text>`;
readiness is unchanged. A member that cut below what its peers still hold is refused at boot (external driver mode
reads the peers' log starts first) or stopped by the catch-up watchdog with exit 78. The counters are on `/metrics`:
`core_archive_tail_repairs_total`, `core_archive_tail_stop_set_total`, `core_archive_host_restart_verifications_total`,
`core_archive_host_restart_cuts_total`, `core_archive_host_restart_cut_bytes_total` (labels `archive`, `kind`) and
`core_archive_host_restart_cut_position{archive,recording}`, each this boot's count; the history is the archive's
`oe-tail-repairs.log`. A cut of the money journal or the order journal after a host restart is refused
(`HOST_RESTART_CUT_UNSUPPORTED_KIND`, reseed the member): their continuity after a cut is not shown yet.

### Archive access

A member presents its own `CORE_AUTH_CREDENTIAL` (class `REPLICA`) on every session it opens to a peer's archive:
the replication of a peer's log and snapshots (the member archive's replication client), the peers' log-start read at
boot (external driver mode), the catch-up watchdog's and the retention floor's read of the leader's log start, the
shadow puller (startup and running) and the leader's remote floor. The bundle capture
(`com.openexchange.core.infrastructure.persistence.BundleCaptureMain`) presents the same setting from its staging
archive to the member's archive; unset, malformed or of another class, it exits 78 before anything is opened.

The member archive authenticates every session by challenge and proof against `CORE_AUTH_KEYS`. `REPLICA` keys, and the
`GATEWAY` keys listed in `CORE_ARCHIVE_READER_KEY_IDS`, may list and replay recordings and nothing else. A recording
holds every user's records, so each of these keys needs `users=*`: a member refuses the boot (exit 78) on one limited to
listed users and names its key id. Only the member's own process owns the archive, with a credential drawn at each
start. Any other session is refused, and a peer whose credential is missing or not in the table fails with a
configuration error, not as an unreachable peer.

Refused requests and unreadable frames do not end the member, however often a client repeats them.
`core_archive_refused_requests_total` counts the requests the archive refused and reported (not authorised, on another
connection's session, or on no session) and the control sessions it ended (login rejected or too late).
`core_malformed_client_frames_total` counts the frames of the archive's control stream, the cluster's ingress and its
consensus stream that could not be read, and the connect requests whose response channel or client name cannot be used;
with the embedded driver, `core_driver_refused_channels_total` counts the channels the member's own media driver
refused and the streams of the member a receiver refused. Each kind is logged at most every 10 seconds. `core_aeron_errors_total` counts the member's own errors; it
leaves these out, as does the exit after 200 consecutive identical errors. Text a client sent is logged on one line, cut to
300 characters, with every character outside printable ASCII replaced.

Aeron also keeps each distinct error in a buffer of its own in the mark files, 1 MB each, and prints an error with its
stack trace once that buffer is full. The member turns this printing off (`aeron.fallback.logger=no_op`, whatever the
start sets): its log has every error of the member itself. The buffers can fill with what clients sent, so read the
log and `core_aeron_errors_total`, not the buffers.

A member never runs on without one of its agents (archive, consensus module, service container, media driver, journal
writer). A Java `Error` in one of them, an `OutOfMemoryError` for example, halts the process at once with exit 4 and
one line naming the agent and the error; nothing is closed first. An agent whose thread ends for any other reason is a fatal
fault (exit 1). The deploy units restart both.

### Network trust

Authentication is per session. Traffic between members, replicas, archives and clients is neither encrypted nor signed
per message, so the cluster network and every host that can reach an ingress, consensus, log or archive port are
trusted. Run the members on a private network, open each port only to the hosts that need it, and keep each media
driver directory private to its service. Untrusted clients connect to a gateway, never to a member.

### Log retention and catch-up

The pruner and the cluster watchdogs come from cluster-kit; the core arms them on every member in both driver modes, with no setting of its own. Every setting below is required, none has a default (cluster-kit's `EngineLifecycle.installMember` reads them before anything starts): an unset, malformed or out-of-range value refuses the boot with exit 78. The member reads them before its settings phase, so a missing one is named first. The retention floor applies when `SNAPSHOT_PRUNE_ENABLED` is on (the default). Details in cluster-kit's README ("Log retention and a member that was away", "Rejoin and peer reachability").

| variable | default | meaning |
|---|---|---|
| `RETENTION_FLOOR` | none, required (profiles `apply`) | `apply`: a member never purges log that another member may still need (the leader holds its purge at the lowest member position, a follower at the leader's log start). `report` only logs the floor |
| `RETENTION_MEMBER_WAIT_MS` | none, required (profiles `1800000`) | how long the floor waits for a member that does not move before the purge goes on without it (1000..604800000) |
| `RETENTION_MEMBER_WAIT_BYTES` | none, required (profiles `2147483648`) | how far behind the newest snapshot a member may fall before the floor stops waiting for it (1048576..1099511627776) |
| `RETENTION_PROBE_TIMEOUT_MS` | none, required (profiles `5000`) | bound on one read of the leader's log start from the leader's archive (100..60000) |
| `RETENTION_RECHECK_MAX_MS` | none, required (profiles `60000`) | longest wait between re-checks of a retention floor that stopped the last purge pass; a floor that rose is purged behind at once, without a new snapshot (1000..3600000) |
| `RETENTION_OFFBOX` | none, required (profiles `off`) | `required`: the purge never passes this member's off-box watermark (the position up to which the log is durably stored off the cluster's hosts), and a watermark that is missing, invalid, from another cluster or above the commit position holds the whole log until a correct one is set or an operator releases it. `report`: evaluated, logged and exported, not applied. `off` with a watermark file present refuses the start |
| `RETENTION_OFFBOX_ALARM_BYTES` | none, required (profiles `2147483648`) | log bytes held for the off-box copy above which every purge pass prints a CRITICAL line; an alarm, not a limit (1048576..1099511627776) |
| `RETENTION_OFFBOX_STALE_MS` | none, required (profiles `3600000`) | age of the watermark file above which every purge pass prints a CRITICAL line; it does not change the floor (1000..604800000) |
| `ENGINE_CATCHUP_REFUSALS` | none, required (profiles `3`) | failed catch-up attempts in a row after which a member reads the leader's log start; a member below it exits 1 (1..1000) |
| `ENGINE_CATCHUP_REFUSAL_WAIT_MS` | none, required (profiles `30000`) | the time bound next to the count: catch-up failing this long triggers the same check (1000..3600000) |
| `ENGINE_REJOIN_PEER_WINDOW_MS` | none, required (profiles `10000`) | how long a gap in the evidence of a reachable quorum is bridged before the rejoin watchdog's clock is cleared (1000..600000); keep it at or above the driver's publication connection timeout. `ENGINE_REJOIN_WAIT_MS` must exceed it or the boot refuses |
| `ENGINE_LEADER_ELECT_WAIT_MS` | none, required (profiles `300000`) | how long a leader elect may stay in LEADER_LOG_REPLICATION or LEADER_READY (Aeron gives these no timeout) while a quorum of members is reachable before it exits 1 for a supervised restart (10000..3600000); must exceed `ENGINE_REJOIN_PEER_WINDOW_MS` |
| `ENGINE_REJOIN_PROBE_TERM_LENGTH` | none, required (profiles `65536`) | term length in bytes of the rejoin watchdog's idle peer probe publications, opened sparse on their own term instead of the consensus channel's (a power of two, 65536..1073741824) |
| `ENGINE_REJOIN_PROBE_STREAM_ID` | none, required (profiles `4306`) | stream id of the rejoin watchdog's participation subscription on each member's own consensus endpoint, opened once the consensus module runs; the peer probes publish to it, so a member still loading its snapshot reads unreachable to its peers (1..2147483647, must differ from the consensus stream id; use the same value on every member) |
| `ENGINE_QUORUM_WAIT_MS` | none, required (profiles `120000`) | how long a member waits for a quorum before it exits 1 for a supervised restart |
| `ENGINE_REJOIN_WAIT_MS` | none, required (profiles `60000`) | after this member has known a leader, how long it may stay without one while a quorum of members is reachable before it exits 1; above `ENGINE_REJOIN_PEER_WINDOW_MS` |
| `ENGINE_SHUTDOWN_TIMEOUT_MS`, `ENGINE_FATAL_EXIT_GRACE_MS`, `TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS` | none, required (profiles `4000`, `5000`, `30000`) | every process (members, the replica and the money projector, `EngineLifecycle.install`): the SIGTERM close bound, the grace before a fatal exit, the wait for an external driver's `cnc.dat` |

A `CORE_*` environment variable or `core.*` system property that `core-cluster.jar` does not read (a misspelt name, another process's setting) refuses the boot with exit 78, one line naming every such name and the names the jar reads, never a value. The list is `core-cluster/src/main/java/com/openexchange/core/CoreSettingNames.java`; `core-launch` unsets its own `CORE_JAR` before the JVM starts. A process manager that passes its whole environment to the engine must leave its own `CORE_*` names out.

`TRANSPORT_INTERFACE` (`transport.interface`) is no longer read: set at all, it refuses the member and the replica with exit 78. A client session keeps the send address of the leader that opened it, so a member's own address there left the next leader unable to reach any client after a leader change. The host's routes choose the send address; on a host with several addresses the members still listen only on their `CLUSTER_ADDRESSES` entry.

Settings renamed from earlier releases (for example `ASSETS_ROLE` to `CORE_ROLE`, `AE_AUTH_CREDENTIAL` to `CORE_AUTH_CREDENTIAL`, `BRIDGE_AE_PORT_BASE` to `BRIDGE_CORE_PORT_BASE`, `RCS_MODE` to `SNAPSHOT_MODE`) are refused: a process that still sees an old name, as a variable, property or flag, exits 78 and names the new one. The table is `core-common/src/main/java/com/openexchange/core/config/RetiredSettings.java`.

Ports are `CLUSTER_PORT_BASE + node id * CLUSTER_PORT_STRIDE + offset`, with offsets 1 archive control, 2 client ingress, 3 member, 4 log, 5 catchup transfer. With the port base of the example profiles (9300), clients connect to port 9302.

#### A copy off the cluster's hosts (`RETENTION_OFFBOX`)

With `RETENTION_OFFBOX=required` a member purges to the lowest of its own floor, the retention floor and its off-box watermark: the position, in bytes of the cluster log, up to which the log is durably stored off every host of the cluster. The watermark is a file on the member (`<clusterDir>/retention/offbox-watermark`) written by a command run on that member's host; this jar carries it:

```
java -cp core-cluster.jar com.openexchange.cluster.OffBoxWatermarkTool set --cluster-dir <dir> --engine core --cluster-id <n> --genesis-id <g> --log-position-bytes <p> --source <name>
```

`release`, `show` and `clear` are the other commands; the file format, the states and the exit codes are in the cluster-kit README. A lost, invalid or foreign watermark, or one above the member's commit position, holds the whole log: there is no wait and no give-up, only a correct `set` or an operator's `release`. `/ready` stays 200 while a member holds; the hold is the pruner's error, a CRITICAL line on every purge pass, and the gauges `core_retention_offbox_mode`, `core_retention_offbox_state`, `core_retention_offbox_position_bytes`, `core_retention_offbox_held_bytes`, `core_retention_offbox_age_ms` and `core_retention_offbox_released_bytes`. The file must carry `engine=core`, the member's cluster id and the genesis id of its recorded `CoreConfig`; a member that has not adopted a genesis yet is unbound and holds.

Turn it on only when every member runs a build that knows the setting: write the watermark on every member, then restart each with `RETENTION_OFFBOX=required`. To turn it off, `clear` the file on the member and restart with `off`; `off` with a file present refuses the start (exit 1).

#### Journal retention (`JOURNAL_RETENTION_MONEY`, `JOURNAL_RETENTION_ORDER`)

Every setting below is required, none has a default, and an environment value and a `-D` property that disagree refuse the boot with 78 naming both. Each member keeps its money journal (stream 4101) and its order journal (stream 4102) as recordings in its own archive, and every process run opens a new recording. With the mode `readers` a member purges them itself, on its own thread (`journal-retention`, cluster-kit's `JournalRetention`): a record goes only when every registered reader has durably applied it, an active recording keeps two whole archive segments below its head, and a stopped recording of an earlier run is deleted whole once every reader has applied it and a newer recording has passed it. The tail the restore rules read is the same after a pass as before it. This does not depend on `SNAPSHOT_PRUNE_ENABLED`.

| variable | default | meaning |
|---|---|---|
| `JOURNAL_RETENTION_MONEY`, `JOURNAL_RETENTION_ORDER` | none, required (profiles `off`) | `off`: nothing of that journal is ever purged. `report`: evaluated, logged and exported, nothing purged. `readers`: purge behind the registered readers |
| `JOURNAL_RETENTION_REQUIRED_READERS_MONEY`, `JOURNAL_RETENTION_REQUIRED_READERS_ORDER` | none, required (profiles `money-projector`, `oe-projector`) | reader names, separated by commas, that must have a valid file on the member; one that has none holds the journal. In every mode the money journal's list must include `money-projector` and the order journal's `oe-projector` (the names the projectors are registered under); a list without its projector, cluster-kit's `none` included, refuses the boot with exit 78 |
| `JOURNAL_RETENTION_POLL_MS` | none, required (profiles `60000`) | the interval between two passes (1000..3600000) |
| `JOURNAL_RETENTION_PASS_TIMEOUT_MS` | none, required (profiles `10000`) | the budget of one pass over one journal (1000..600000) |
| `JOURNAL_RETENTION_ALARM_BYTES` | none, required (profiles `2147483648`) | bytes of one journal a member holds above which every pass prints a CRITICAL line; an alarm, not a limit (1048576..1099511627776) |
| `JOURNAL_RETENTION_STALE_MS` | none, required (profiles `3600000`) | age of the oldest reader file above which every pass prints a CRITICAL line; it does not change the bound (1000..604800000) |

A reader is registered by a file on each member (`<clusterDir>/retention/journal-readers/<money|order>/<reader>`), written by a command run on that member's host; this jar carries it:

```
java -cp core-cluster.jar com.openexchange.cluster.journal.JournalReaderTool set --cluster-dir <dir> --engine core --cluster-id <n> --genesis-id <g> --journal money|order --reader <name> --applied-journal-seq <s> --source <name>
```

The first `set` registers the reader (0 is legal) and is done before the reader first starts; later ones deliver its cursor: every record of this genesis with `journalSeq` at or below the value is durably applied by that reader. `release`, `clear-release`, `remove` and `show` are the other commands; the file format, the states and the exit codes are in the cluster-kit README ("Journal retention"). A journal with no reader file, with an invalid or foreign file, or with a reader above the member's own journal tail is held: there is no wait and no give-up, so a reader that died holds the journal until an operator's `release` or `remove` (a projector cannot be released or removed: it holds until it applies, see below). With `RETENTION_OFFBOX=required` no record is purged whose log position is above the off-box watermark. The money journal's records carry no epoch, so its identity is the reader file's genesis id against the member's; the order journal's records carry the genesis id and a recording of another genesis is never touched.

The two projectors are release-forbidden, declared in code (`CoreJournalProfiles.RELEASE_FORBIDDEN`, cluster-kit's `JournalRetention.Settings.releaseForbidden`; no setting changes it): `money-projector` for the money journal and `oe-projector` for the order journal. Their unapplied records are never purged on an operator's word: for such a reader the bound is what it applied, and it is required whatever `JOURNAL_RETENTION_REQUIRED_READERS_<JOURNAL>` says. Any other reader may still be released.

| state | when | effect |
|---|---|---|
| `RELEASE_FORBIDDEN` (11) | the file of `money-projector` (money) or `oe-projector` (order) carries any release, from the tool before the member's first pass or edited by hand | nothing of that journal is purged; a CRITICAL line on every pass, the `/health` detail line and `core_journal_retention_state 11`. It clears with `clear-release`, or once the reader's applied `journalSeq` reaches the release |

Each pass rewrites the declaration at `<clusterDir>/retention/journal-release-forbidden/<journal>` (with the member's genesis, its pass interval and the time of the pass); from then on `JournalReaderTool release` and `remove` refuse either projector with exit 65. The one exception is a projector's reader file left from an earlier genesis (the journal holds `FOREIGN` naming it): `remove --genesis-id <current genesis> --journal money|order --reader <name> --reason <text>` removes it when the declaration is fresh (on 65 "declaration stale", wait one pass interval and run it again); then `set` the projector for the current genesis to the journalSeq it has really applied in that genesis, 0 if none, never the old file's value (cluster-kit README, "Journal retention"). The way out of the hold:

```
java -cp core-cluster.jar com.openexchange.cluster.journal.JournalReaderTool clear-release --cluster-dir <dir> --genesis-id <g> --journal money|order --reader <name> --reason <text>
```

`clear-release` drops the reader's release and keeps its applied `journalSeq` exactly (it never raises it); it works for any reader.

`/ready` stays 200 while a member holds; under `readers` the hold is named in the detail line of `/health` (`journal-retention: ...`), in the log (`[JOURNAL-RETENTION] CRITICAL: ...` on every pass; a reader without a file is said when it begins, once an hour and when the file is there, as a WARNING until the reader has registered once and as CRITICAL when a file the member has seen is gone) and by the gauges, each labelled `journal="money"` or `journal="order"`: `core_journal_retention_mode`, `_state`, `_safe_seq`, `_tail_seq`, `_retained_bytes`, `_recordings`, `_recordings_foreign`, `_recordings_anomaly`, `_oldest_reader_age_ms`, `_purged_bytes_total`, `_purge_failures_total`, `_last_pass_age_ms`, `_last_pass_duration_ms`, `_tail_read_bytes` (what the last pass asked the archive to replay to read the journal's tail), `_tail_read_bytes_total`, and per reader `core_journal_retention_reader_applied_seq` and `_reader_released_seq`. `_retained_bytes` is exported under `off` too. The thread itself is `core_journal_retention_agent_state` (0 not running, 1 running, 2 the last pass failed, 3 dead until the member restarts, 4 did not start) with `core_journal_retention_pass_failures_total` per journal; one journal's failing pass does not stop the other's. `_recordings_anomaly` counts recordings that cannot be cut as far as their readers allow: a `journalSeq` that does not rise, or an unreadable record at the recording's start or at a segment base. A history reader that starts below what the members still hold (an empty projection database, a rebuild) finds a gap and stops: after retention the projection database is the only copy on the cluster's hosts of history below the bound. With age-based retention of the money history on as well (the projection's own delete, see "Money projector"), movements older than its window exist nowhere on the hosts, neither in a journal nor in the projection; only their per-asset totals are kept.

Turning it on, in this order, on a build every member runs:

1. Roll every member with both modes `off` and the projectors as the required readers: nothing changes, and `core_journal_retention_retained_bytes` and `core_journal_retention_agent_state` appear.
2. Register every reader on every member (the first `set`, with its current cursor) and start whatever delivers the cursors.
3. Add any other registered reader to `JOURNAL_RETENTION_REQUIRED_READERS_MONEY` and `JOURNAL_RETENTION_REQUIRED_READERS_ORDER` on every member, so a reader file that is lost holds the journal instead of releasing it.
4. Set both modes to `report` on every member. Per member, `core_journal_retention_state` must be 0, `_safe_seq` must follow the readers' cursors, and the `report: would purge` lines must name what you expect.
5. `JOURNAL_RETENTION_ORDER=readers` only once the order projector has been tested against a member that purges under it (a purged source is left for another, a resume position below a recording's new start is dropped). Until then the order journal stays at `report`. Start with one follower, since readers prefer followers, and watch the projector for a halt or a gap before the other members follow.
6. `JOURNAL_RETENTION_MONEY` stays at `report` until it is confirmed on the installation that a genesis wipes the member's archive directory: the money journal's records carry no epoch, so recordings a previous genesis left in the same archive would be read as this genesis'.

Alert on the gauges and on their absence: a series that is missing (a member on an older build, an endpoint that does not answer, an agent that did not start) must page like a bad value. At least: `core_journal_retention_agent_state` absent or not 1; `core_journal_retention_last_pass_age_ms` absent or above three poll intervals; under `readers`, `core_journal_retention_state` absent or not 0 or 2; `core_journal_retention_recordings_anomaly` above 0; `core_journal_retention_pass_failures_total` rising; and `core_journal_retention_mode` 0 with `_retained_bytes` above the alarm bound.

### Stalls, snapshot time and log lines

A member's `/metrics` carries the counters Aeron keeps for its slowest work cycle and its slowest snapshot, read by cluster-kit's `StallMetrics` on a thread of its own (once a second, from a read-only mapping of the media driver's counters file; both driver modes). Durations are seconds.

| series | what |
|---|---|
| `core_consensus_module_max_cycle_time_seconds`, `core_consensus_module_cycle_time_exceeded_total` | the consensus module's work cycle: the maximum since it started, and the cycles over its threshold |
| `core_service_max_cycle_time_seconds`, `core_service_cycle_time_exceeded_total` | the clustered service's work cycle |
| `core_snapshot_total_max_duration_seconds`, `core_snapshot_total_duration_exceeded_total` | a snapshot as the consensus module times it |
| `core_snapshot_service_max_duration_seconds`, `core_snapshot_service_duration_exceeded_total` | the service's snapshot as its container times it |
| `core_driver_{conductor,sender,receiver}_max_cycle_time_seconds`, `core_driver_{conductor,sender,receiver}_cycle_time_exceeded_total` | the media driver's agents |
| `core_archive_max_cycle_time_seconds{archive_id,agent}`, `core_archive_cycle_time_exceeded_total{archive_id,agent}` | each archive agent of the member |

Each maximum `M_seconds` has `M_recent_seconds` (the maximum when it rose within the last 300 s, else 0) and `M_last_rise_age_seconds` (seconds since it last rose, -1 when not since the member began to sample). Each count `C_total` has `C_recent` (its rise over the last 300 one-second samples) and `C_last_age_seconds`. `core_stall_sampler_age_seconds` is the time since the counters were last read. A source whose Aeron counter does not exist on the member has no series; a member whose sampler did not start says so on a `CORE CRITICAL:` line and has none of them. The replica does not export these series.

What a line a member, the replica or the money projector writes starts with depends on where it goes. In the systemd journal it is the priority, `<4>[JOURNAL-RETENTION] ...`, which systemd takes off and stores: 2 for `CRITICAL` and `FATAL`, 3 for `ERROR`, 4 for `WARN` and `WARNING`, 6 for `INFO` and for a line without a level, 7 for `DEBUG`. The time is not written, the journal has it, and a level word that only repeats the priority is left out; `CRITICAL` and `FATAL` stay. A line of a stack trace has the priority of the line above it. `journalctl -p warning` shows the warnings and everything above them. Anywhere else (a terminal, a file, a container's log) a line starts with its time in ISO-8601 UTC with milliseconds: `2026-11-27T11:44:31.654Z [INFO ] AeronCluster - ...` from the logger, `2026-11-27T11:44:31.654Z [JOURNAL-RETENTION] ...` for the tagged lines. There the frames of a stack trace and its `Caused by:` lines carry none and belong to the line above them; the head line of a printed trace has its time, and the text after the time is unchanged. The command line tools (`core-bridge.jar`, `core-loadgen.jar`, the reader and watermark commands) print their output as before, without a time or a priority. That a watchdog was armed at boot is an `[INFO ]` line; `[ERROR]` is for a fault.

### Snapshot feed cursor

`core_snapshot_feed_cursor` and `core_snapshot_feed_epoch` are the match engine feed cursor (`lastAppliedJournalSeq`) and the bound ME epoch held by the full snapshot image at `core_snapshot_last_log_position`, read together with that position. They move only when the member takes a snapshot or restores a full image; later applies do not move them. The contract for anything that prunes the match engine's settlement journal from them:

- `-1` means do not purge: no full image yet, the last snapshot was a stub (`SNAPSHOT_MODE=shadow`), or the feed was unbound.
- Take the minimum cursor across all members, and refuse a member whose series is missing.
- A cursor is meaningful only with its epoch: refuse a cursor whose epoch is not the match engine's current epoch (another genesis).
- The gauge can lead the RecordingLog snapshot entry briefly: it is stamped while the service writes the snapshot, before the consensus module records it. The entries up to the cursor stay in the core log until a RecordingLog snapshot covers them, so a restart before then replays them from the log, not from the match engine.

### Journal tail reads

A restore that considers a SKIP reads the money journal's tail (and, after the image is loaded, the order journal's), and while the newest snapshot is a stub the housekeeping reads it periodically. Each read replays up to one journal term of every recording through a replay publication in the media driver's directory, which stays there for a few seconds after the replay (the driver's publication linger, 5 s by default). The readers of one member share one budget, so many recordings (retention off, many restarts) cannot fill a small `/dev/shm` at boot:

| variable | default | meaning |
|---|---|---|
| `JOURNAL_TAIL_READ_BUDGET_BYTES` | `33554432` | bytes the tail readers may replay per window (65536..2^40); 8 terms of the 4m journal term. A window grants its budget, or one replay above it as its first. With the window longer than the linger, the worst-case transient is `2 * max(budget, journal term)`: 64 MiB with the defaults |
| `JOURNAL_TAIL_READ_WINDOW_MS` | `10000` | the budget's window (100..3600000); keep it above the driver's publication linger |
| `JOURNAL_TAIL_RESTORE_BUDGET_MS` | `300000` | how long one restore may read the money journal's tail over every attempt (1000..86400000): an attempt that runs out of `SHADOW_LOAD_TIMEOUT_MS` after it made progress is read again and resumes where it stopped, so a restore reaches what the housekeeping reaches over several periods |

A read whose deadline passes while it waits is unknown and the SKIP is not taken. `core_journal_tail_read_ms` is the last read's duration (a restore's over all its attempts), `core_journal_tail_read_retries_total` the restore's attempts after the first, `core_journal_tail_budget_bytes_total` and `core_journal_tail_budget_wait_ms_total` what the budget granted and how long readers waited; the restore prints `[shadow restore] money journal tail ... read_ms= attempts= replayed_bytes=`. At the defaults a window holds about 8 first looks of a full term, so a restore reads about 240 recordings with full last terms in `JOURNAL_TAIL_RESTORE_BUDGET_MS`, more when their last terms are partly filled.

### Order journal

Every member records one 240-byte record per order event (schema id 5, version 2, `core-common/src/main/resources/sbe/order-journal-schema.xml`) on stream 4102 in its own archive: journalSeq equals the event sequence, the epoch is the recorded CoreConfig genesis id, and each fill names its ME record. History readers follow it over the archive; the engine writes it after the event is applied, through a ring and a writer agent, so the service thread never waits on the archive while the ring has room.

| variable | default | meaning |
|---|---|---|
| `CORE_ORDER_JOURNAL_RING_BYTES` | `16777216` | the ring between the service thread and the writer (at least 2048) |
| `CORE_ORDER_JOURNAL_TERM_LENGTH` | `4m` | term length of the journal publication |
| `CORE_ORDER_JOURNAL_RING_ALARM_PCT`, `CORE_ORDER_JOURNAL_RING_ALARM_MS` | `50`, `5000` | readiness closes while, for the ALARM_MS, the ring stays above PCT full, or records wait and the archive-confirmed `recordedSeq` does not move. `PCT=100` switches off only the fill alarm |
| `CORE_ORDER_JOURNAL_STALL_LOG_MS`, `CORE_ORDER_JOURNAL_WRITER_IDLE_MAX_US` | `1000`, `1000` | stall log interval; the writer's longest idle sleep |
| `CORE_ORDER_JOURNAL_CLOSE_DRAIN_MS` | `2000` | a graceful stop drains the ring for at most this long; a kill does not drain |
| `CORE_ARCHIVE_MAX_CONCURRENT_REPLAYS` | `10` | the member archive's replay cap |
| `CORE_ARCHIVE_CLUSTER_RESERVED_REPLAYS` | `2` | replays kept free for cluster catch-up; readers' budget is the cap minus this (shown on `/health`). The archive has one cap for all clients, so this is a budget readers hold to, not a slot the archive sets aside |
| `CORE_ARCHIVE_REPLAY_PROBE_STREAM` | `0` | the replay stream whose open replays `core_archive_replays_active` counts (0: the gauge reads -1) |

Restore: a SKIP whose image event sequence the local journal does not hold is abandoned for a path that replays the log; when none exists the SKIP is taken and the hole is declared, because the money state is correct. Holes are declared as `(D,S]` on `/health` and in `core_order_journal_holes_total`; an unreadable tail shows `unknown(,S]` and counts in `core_order_journal_tail_unreadable_total`. Hole ranges are kept in memory only, so after another restart at the same snapshot `/health` can read `holes=none` while the gap remains in the archive: a reader finds it by density. When a leader's archive stalls the leader stays leader and order entry stops.

### Quarantined orders

A quarantined order stays in the book: the core sends nothing more for it and refuses its owner's cancel and amend
(`NOT_OPEN`), fills still settle, and its hold stays locked. The core quarantines an order itself when the matching engine
answers one of its commands with CONFLICT; an operator does it by hand with an ADMIN key:

```
java -jar core-bridge.jar quarantine-order <orderId>
java -jar core-bridge.jar quarantine-exit <userId> <orderId> [<requestIdHigh>:<requestIdLow>]
```

`quarantine-exit` has the order cancelled at the matching engine, and the engine's answer releases the hold. On the wire it is
a `CancelOrder` from an ADMIN session, with the order's owner, the order id and a request id; from a GATEWAY session the same
frame is still the user's own cancel. While a create or an amend of the order is in flight the cancel waits for its answer.
The order stays quarantined until it ends, so when the engine refuses the cancel, a second exit (a new request id) is
accepted. The core ends an order itself only when it cannot trade: a stop that never fired, or an iceberg whose slice is filled
and whose next one was not sent; during a start check it ends after the opening. An order whose create the engine answered with CONFLICT may have a leg the core does not know:
that exit is refused with `ME_UNKNOWN_LEG` and changes nothing.

The tool prints the request and the whole answer, waits until the order left the book, and exits 5 when it did not within a
minute. After "no answer" (exit 3), repeat it with the printed request id. Its driver, address and credential settings are
those of `order-dump` (`COREDUMP_DRIVER_MODE`, `AERON_DIR`, `BRIDGE_CORE_*`, `CORE_AUTH_CREDENTIAL`).

`core_order_quarantined` counts the live ones (alert `OrderQuarantined` after 5 minutes),
`core_quarantine_exits_total{result="sent|waiting|ended|duplicate|refused"}` what each node answered; every exit is one
`QUARANTINE EXIT:` log line on each member.

### Start check

A log entry can be lost when the whole core stops at once: what no member had on disk yet is gone. The match engine and the money database may still have them. So after a new leader took over, the core does not take orders or withdrawals until it knows that it is not older than they are.

Every leader change after the genesis opens a check. When the new leader was already running through an earlier leader change it lost nothing, and it closes its check at once with an entry of its own; a leader change of a running core costs a few milliseconds. When it came from its own disk the check waits for two answers, each repeated every second:

- match: the forwarder reports how far the match engine's journal goes. The part passes when the core has read that far without finding something it does not know.
- money: the money projector reports the highest movement its database holds from before the check. The part passes when the core has written that movement too. It does not apply while the money journal is off.

While a check is open, a new order, an amend and a withdrawal are refused with `START_CHECK` (try again), and stops do not trigger. Cancels, deposits, the feed and queries go on. An order that waits in the core (a stop that did not fire, an iceberg between two slices) may have been sent in the lost part, so its cancel or expiry is accepted (the answer is `PENDING_CANCEL`) but the order and its hold stay; it ends within a second of the opening, also in a quiet or halted market, and before any stop fires. After `CORE_BEHIND` it stays. The metrics `core_start_checks_open` and `core_start_check_open_parts` (1 match, 2 money) say what is missing.

If a part cannot answer, an ADMIN session passes it with `StartCheckPass`, which names the check and the part. A part that answered and is older than the other side cannot be passed. If the match engine is older than the core the gate says `MATCH_BEHIND`; that ends by itself when the match engine answers with a higher head.

If the core is older, the exchange closes with `CORE_BEHIND`, for good: the feed stops before the entry that proved it, withdrawals are refused, customers can still cancel, and this release has no command that leaves the state. `core_behind_cause` says what proved it: 1 an order this core does not know, 2 a command of a known order that this core has not sent (seen by its outcome, which has a higher number than the last one sent or the same number and another kind, or by a trade on a leg no command of this core can have made), 3 a money database that is ahead.

At every leader change the next order id also jumps to the microseconds since the genesis, so an id given out in a lost part of the log is not given out again.

### When nothing matches

The core closes the global gate with `NO_MATCHING` when no FORWARDER session or no BRIDGE session has been registered for five seconds of log time, and opens it in the log entry that registers the missing one. Nobody has to act. The five seconds are part of the behaviour, not a setting.

- One copy of each service is enough. A leader change, a restart of one of two copies, and a restart of the only copy within five seconds close nothing.
- A service that stops cleanly closes its session at once, so the gate closes after five seconds. A service that is killed keeps its session until it times out, so the gate closes about 15 seconds after the kill. A service that hangs with a live session is not seen.
- While it is closed, new orders and amends are refused with `NO_MATCHING` (try again) when that is the only reason, and with `GATE_CLOSED`, `START_CHECK` or `CORE_BEHIND` when one of those holds too. Stops do not fire. Cancels, deposits, withdrawals and queries go on.
- An operator cannot open past it: `ADMIN OPEN` of the global gate is refused with `NO_MATCHING` and clears nothing. The other reasons of the gate stay when the services are back.
- In a new installation the time runs from the genesis, and the first opening is still the operator's: start the forwarder and the bridge first, then open.
- `core_order_entry_gate_reasons` shows it as bit 13 (8192).
- The log of every member says why: `NO MATCHING` names the missing service and since when, and `SESSION OPEN`, `SESSION REGISTERED`, `SESSION REGISTRATION REFUSED` and `SESSION CLOSE` name the session, its class, its registered identity and the reason of the close. A member that replays its log after a start does not print them again.

### Orders that trade now or not at all

A MARKET, IOC or FOK order does not trade when it reaches the match engine more than 10 seconds after the core took it, for example because the forwarder or the match engine was away. The customer would get the price of another moment. The core writes the limit into the command (`executeBeforeUs`, microseconds of its own cluster time; 0 means no limit), and the match engine judges it with its cluster time. The 10 seconds are part of the behaviour, not a setting.

- The order ends `REJECTED` with `ME_REJECTED` and `meReason` 19, nothing filled, and the whole hold is released. Words for the customer: "not executed in time, your money is back".
- Resting orders (GTC, GTD, post-only, iceberg), amends and cancels have no limit. Neither has the order that a fired stop sends: it protects the customer and runs however late it is.
- The two times come from two clusters. A match clock that is ahead shortens the 10 seconds, and from 10 seconds on every such order is refused; one that is behind lengthens them. No order is lost or booked twice.
- `core_match_clock_ahead_min_seconds` and `core_match_clock_ahead_max_seconds` say how far the match clock is ahead, at least and at most, from the creates answered in the last full 10 seconds of log time. They have no sample when none was answered. The alerts are `MatchClockAhead` and `MatchClockBehind`, at one second.
- `core_wrongly_late_orders_total` counts orders refused as too late before their 10 seconds had passed in the core, which only a clock can cause (alert `OrdersWronglyLate`). Repair the clocks of the hosts. Nothing switches the limit off.
- These three are what one member saw while it was live, not while it replayed its log after a start, and they decide nothing.
- `core_immediate_without_limit_total` counts the creates that trade now or not at all in the match engine and went out without a limit, which only fired stops do. The match engine counts the same as `match_immediate_without_limit_total` when it applies such a create for the first time. If the match engine's number grows faster, the limit is lost on the way. A restarted member counts its replay again, so compare the least growth of the match members with the most of the core members.

### Halting a market

An operator stops trading in one market with an ADMIN key, and opens it again:

```
java -jar core-bridge.jar market-halt <marketId>
java -jar core-bridge.jar market-reopen <marketId>
```

They trip and reset the market's circuit breaker. In a halted market the core refuses new orders and amends with
`CIRCUIT_BREAKER`; cancels are taken, and fills of what was already sent to the matching engine settle.
Stops wait: none fires in the halt, and after the reopening they are judged from the first trade on. An iceberg whose slice
is used up gets its next slice at the reopening.

The tool prints the request and the whole answer, then reads the breaker back from the core and says `done` only when it is
as asked. A market that was already halted, or already open, is a success and is named so. `market-reopen` also prints the
gate of the market and the global one: while either is closed the market takes no orders although its breaker is reset.

Exit codes: 0 done; 1 no active external media driver; 3 no answer (repeat it, a repeat is harmless); 4 the core refused,
for example `UNKNOWN_MARKET`; 5 the core took the command and the read-back says otherwise or did not come; 64 a wrong
command line; 78 a refused setting. The settings are those of `order-dump`.

### Reference price

The core can hold an outside price per market next to the market's own last trade. It checks, stores and shows that price;
no order, stop, limit or halt is decided by it. Every market is off after the genesis. Prices are taken during a start check
and in `CORE_BEHIND` too, and change neither.

A price sender uses a key of class `PRICE`, which may send prices and nothing else. A market follows one sender at a time,
by the key's identity: every price key needs an identity no other key of any class has (a blank identity field is the key
id), else a member refuses to start (exit 78). Another sender
is refused with `NOT_FOLLOWED` until the followed sender's price is stale or it says it has none.

An operator switches a market on with an ADMIN key, and a test price is sent with a PRICE key:

```
java -jar core-bridge.jar reference-config <marketId> <configVersion> record <sourceId> <maxAgeUs> <stepBps> <stepConfirm> <maxSkewUs>
java -jar core-bridge.jar reference-config <marketId> <configVersion> off
java -jar core-bridge.jar reference-price <marketId> <sourceId> <price>|none
```

`configVersion` rises with every change of the market. `maxAgeUs` (1 s to 300 s) is how old a price may be; an older one is
stale. A price more than `stepBps` (1 to 10000) from the one in use is `STEP_PENDING` until `stepConfirm` (1 to 100) further
prices in a row stay within one step of the one before; until then the old price stays in use. `maxSkewUs` (0 to 60 s) is how
far a price time may run ahead of the cluster's time. Another source or mode ends the stored price.

Exit codes: 0 the core took it; 1 no active external media driver; 3 no answer; 4 the core refused, by name; 64 a wrong
command line; 78 a refused setting. The settings are those of `order-dump`.

Each member shows, by market: `core_market_reference_state` (0 off, 1 live, 2 stale, 3 none), `_price`, `_age_ms`,
`_valid_until_cluster_ms`, `_sources`, `_difference_bps` (against the own last trade), `_candidate_waiting` and
`_followed_sender`, and the recorded settings as `_config_version` (0 = none), `_source_id`, `_max_age_us`, `_step_bps`,
`_step_confirm` and `_max_skew_us`; `core_reference_price_refused_total{reason}` counts refused prices and `core_market_halted_by` says who
holds a market halted.

### Money projector

#### One writer

One projector writes one database. The writer holds a PostgreSQL session advisory lock on the connection it writes with, so the lock and the right to write end together: PostgreSQL rolls back an open transaction before it frees the lock. A projector that finds the lock taken waits up to 30 seconds, writing nothing, then exits 1 with one line that names the holder:

`money-projector FATAL (exit 1): [PROJECTOR] another money projector writes this database: PostgreSQL session pid <pid> (money-projector writer, process <pid>, from <address>, since <time>) still holds the writer lock after 30000 ms. ...`

The units restart exit 1, so a second projector acts as a standby and takes over once the holder is gone. If it is not meant to be one, stop it or give it its own database. The connection must reach PostgreSQL directly, or through a pooler in session mode.

#### Parked, and how to recover

A stored row is never overwritten, skipped or deleted by the projector, and no setting changes that. When the journal and the database disagree it parks: the process stays up and projects nothing, `/health` answers 503, `projector_halted` is 1, and one `*** HALTED - <reason> ***` line says what it found. A restart alone parks again at the same record. PAYLOAD_CONFLICT prints the journal record, its source and the stored row. Compare every member's money journal at that `journalSeq`; there are two recoveries:

- One member differs from the others: take it out of `PROJECTOR_CORE_JOURNAL_ARCHIVES` until it is rebuilt, and restart the projector.
- The members agree and the stored row differs: keep the database as evidence, and restart the projector on an empty database if the journal still holds every record from the first, else on a backup from before the difference.

MISSING_ROWS means that a row below the high-water is gone, retention did not delete it, and the source no longer holds its record. It has the second recovery only. Rows an owner deleted on purpose at the start of the history are recorded with `money_history_adopt_v2` (below).

GAP means that a record is missing from every source it could read: bring back a member whose journal holds the record, then restart.

#### The schema

The projector applies its own schema at start, before it reads a journal: the migrations packaged in `core-projector.jar` (`db/migration/V001__...sql` to `V005__...sql`), in order, each in its own transaction together with its row in `core_money_schema_migrations` (version, file name, sha256 of the file). Two projectors, or a projector and another applier of the same record, starting at once take turns on one PostgreSQL advisory lock; the second finds the work done. A restart with nothing new applies nothing.

What an install provides: an empty database and the projector's login as its owner (`PROJECTOR_POSTGRES_URL`, `PROJECTOR_POSTGRES_USER`, `PROJECTOR_POSTGRES_PASSWORD`). V002 and V003 create the roles `oe_money_reader` (the gateway's read role) and `oe_history_pruner` (the retention job's role) when they do not exist, which needs CREATEROLE: a login without it needs them created first by a superuser (`CREATE ROLE oe_money_reader NOLOGIN; CREATE ROLE oe_history_pruner NOLOGIN;`). Nothing is applied by hand.

The projector refuses its start with one line, `money-projector FATAL (exit 78): money schema refused: ...`, and changes nothing, when:

- a recorded migration's file name or sha256 differs from the one the jar carries (a file edited after it was applied, or another build);
- the record has a gap, or records a version the jar does not carry (the database is ahead: an older projector over a newer schema; run the newer build);
- the database holds relations of the money schema but no record: it was migrated by hand with `psql`, and which revision of each file ran is unknown, so it is not adopted by guess. Point the projector at an empty database (it rebuilds the history from the journal) or drop those relations;
- the database refuses a migration (V004 and V005 refuse a history projected from a journal of the previous layout or time unit): the migration's transaction rolls back, nothing of it and no record row stays.

Exit 78 is not restarted by the units. A failure a restart may fix (the connection, a lock or statement timeout) rolls back the same way and exits 1.

The money journal is schema 3 version 2: every record carries `logPosition`, the core log position of the entry that produced it, the same on every member. The projector reads version 2 only (it parks with reason VERSION otherwise). The journal holds templates 1 to 4 only (opening, deposit, withdrawal, settle), each in exactly its block: a foreign schema id, another template, a fragment shorter than its header, or a record with a trailing or a missing byte parks the projector with reason RECORD, naming the stream position the record ends at and the replay session, and nothing past it is projected. No template is known and ignored, and `money_journal.log_position` is NOT NULL. `log_position` is not unique (an epoch row and the movement it engages share one): consumers order by `(log_position, journal_seq)`.

A deposit and a withdrawal also carry `requestIdHigh`/`requestIdLow`, the 128-bit requestId of the Deposit or Withdraw command that applied it. 0/0 only for a command that carried none: an ADMIN or TOOL session (or the in-process trusted dispatch) may omit it, a TREASURY session's 0/0 is refused before the engine, and a GATEWAY session cannot send a Deposit or Withdraw. The core remembers a requestId for one TTL (`requestTtlMs` of the limits record). After that, a record found by the user and the requestId proves the request was applied. A record not found proves nothing, in three cases:

- the journal was dark: `SetMoneyJournal` off, or a movement applied before the journal was armed. The core applies it and journals nothing;
- retention removed it: `JOURNAL_RETENTION_MONEY=readers` purges journal records every registered reader has applied, and the projection's age retention (V003) deletes the row; `money_journal_pruned_totals` keeps sums, no requestId;
- the reader lags or is parked: the projection's high-water is below the movement.

A rail adapter that decides from the journal registers as a retention reader (its name in `JOURNAL_RETENTION_REQUIRED_READERS_MONEY`, so the records it has not read are kept). On the projection it reads the retention mark (`money_journal_pruned`) and the high-water (`MAX(journal_seq)` and its `cluster_time_us`) before it concludes "not applied", and concludes it only when all three hold: the journal was armed before the request was sent, retention removed nothing from that time on (the mark's `max_before_us` is at or below the send time, both in epoch microseconds), and the projection has reached a movement whose cluster time is past the last moment the request could have been applied. `(user, requestId)` is unique only within the TTL: a request sent again past it is applied and journaled again, so the adapter reads before it sends again.

The fields were appended inside version 2, so a version 2 deposit or withdrawal of the shorter block (written before them) parks the projector with reason VERSION as well. Migration `V004__money_journal_request_id.sql` (applied by the projector after V003, in one transaction) adds `money_journal.request_id_high` and `request_id_low`, set on every deposit and withdrawal row and NULL on the others (a check holds it, so V004 refuses, and changes nothing on, a database that holds deposit or withdrawal rows projected before the requestId), and an index on `(user_id, request_id_high, request_id_low)` for the rows that carry one. The projector of this build writes the columns; a schema that loses them under a running projector parks it with reason SCHEMA.

Migration `V005__cluster_time_us.sql` (applied by the projector after V004, in one transaction) moves the history to the cluster time unit, epoch microseconds: `money_journal.cluster_time_ms` becomes `cluster_time_us`, the balance movements view `gateway_balance_movements_v1` (`at_ms`) becomes `gateway_balance_movements_v2` (`at_us`), the retention mark's `max_before_ms` becomes `max_before_us`, and the retention functions become `money_history_prune_v2(before_us, max_rows)` and `money_history_adopt_v2(max_before_us)` (the v1 view and functions are dropped, so a reader of the old unit fails by name). It refuses, and changes nothing, on a database that holds a movement with a time: those are milliseconds of a journal of the previous unit, which the clean genesis does not carry over; project the new journal into an empty history. The projector of this build writes `cluster_time_us`; a schema that loses it under a running projector parks it with reason SCHEMA.

Migration `V006__money_check_reader.sql` creates the money check's read role `oe_money_check_reader` (NOLOGIN; create it first where the projector's login has no CREATEROLE) with SELECT on `money_journal`, `money_journal_pruned` and `money_journal_pruned_totals` and nothing else. The money check's login is made a member (`GRANT oe_money_check_reader TO <role>`); it can read those three tables and write none of them.

A record at or below the PostgreSQL high-water is never inserted. It is compared field by field (legs and log position included) with its stored rows, and a difference or a missing row parks the projector with PAYLOAD_CONFLICT. A dense gap on one source commits everything below it, and the next epoch reads the next configured source; only a gap that every source shows at the same high-water parks the projector (GAP). While no source has filled a gap, `projector_gap_pending` is 1 and `projector_gap_high_water` is the committed high-water below it; if no other source delivers anything within `PROJECTOR_GAP_UNFILLED_PARK_MS` (default 60000) the projector parks with reason GAP. `PROJECTOR_HALT_ON_GAP` is no longer a setting: set to anything, it refuses the start with exit 78.

Required, no default: `PROJECTOR_CORE_JOURNAL_ARCHIVES` (the core members' archive control endpoints, `host:port` separated by commas), `PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID` (the members' archive control request stream id, `10` unless they set another), `PROJECTOR_CORE_GENESIS_ID` (the positive genesis of the core journal it follows; stored in the database before the first movement and checked at every start, so a database of another genesis, or one with a history but no stored genesis, refuses the start with exit 78), `PROJECTOR_POSTGRES_URL` (no credential in it), `PROJECTOR_POSTGRES_USER`, `PROJECTOR_METRICS_PORT` (`/metrics` and `/health` on `127.0.0.1`, 0..65535, 0 for an ephemeral port), `PROJECTOR_LOCAL_HOST` (the host the members' archives and the core reply to), `PROJECTOR_CORE_INGRESS_ENDPOINTS` (the core members' client endpoints, `memberId=host:port` separated by commas) and `PROJECTOR_CORE_SESSION_CREDENTIAL` (below); unset refuses the start, exit 78. A number that does not parse refuses as `<NAME>=<value>: not an integer`. An invalid setting exits 78 with `[PROJECTOR] setting refused: ...`; a `PROJECTOR_POSTGRES_PASSWORD_FILE` that cannot be read is the state of the host, exit 1. cluster-kit's lifecycle settings are required too, before any other: `ENGINE_SHUTDOWN_TIMEOUT_MS`, `ENGINE_FATAL_EXIT_GRACE_MS` and `TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS` (unset or invalid: `[money-projector] REFUSED (exit 78): [LIFECYCLE] REFUSED ...`).

The projector answers the core's start check (above) on a session of its own, with a key of its own: `PROJECTOR_CORE_SESSION_CREDENTIAL`, `keyId:PROJECTOR:secretHex`, a key of the members' `CORE_AUTH_KEYS` with `users=*`. It is read from the environment only (a `-Dprojector.core.session.credential` refuses the start) and never logged. It is not `CORE_AUTH_CREDENTIAL`, which reads the archives and opens no session. The core sends its answers to a port the kernel picks on `PROJECTOR_LOCAL_HOST`. The projection does not depend on this session: a core that is away is tried again every second, and a parked projector still answers. When the database cannot be read, or retention deleted movements from after the check's time, it answers nothing and the exchange stays closed. Metrics: `projector_core_session_connected`, `projector_start_checks_open`, `projector_start_check_reports_total`, `projector_start_check_unanswered_total`.

Idle mode: `PROJECTOR_IDLE_MODE=busy_spin|backoff|sleep` (default `backoff`; an unknown value refuses the start, exit 78), the stack profile's idle setting as the core members read it from `TRANSPORT_IDLE_MODE`. It sets the agent's idle, the archive clients' idle and, with `PROJECTOR_DRIVER_MODE=embedded`, every idle strategy of the projector's own media driver (an external driver is not the projector's to set). `sleep` is a 1 ms sleep: up to 1 ms of wake-up latency, nothing of the process spins or yields. The start log prints the effective mode (`[PROJECTOR] idle mode ...`, and `idleMode=` in the `starting` line).

The canonical dump (`PostgresMoneyJournalStore.CANONICAL_DUMP`) lists every column except `ingested_at`; two projections of one journal dump equal. Metrics: `projector_duplicate_records_total`, `projector_payload_conflicts_total`, `projector_pruned_records_total`, `projector_source_switches_total`, `projector_version_refusals_total`, `projector_gap_pending`, `projector_gap_high_water`.

A reader that purges the money journal takes `max(projector_epoch_high_water, projector_last_journal_seq)` as the projector's cursor, only while both are present, `projector_halted` is 0 and `projector_journal_genesis_id` is the core's genesis. `projector_epoch_high_water` is absent from the start of every epoch until the source's records up to the stored high-water, without a hole and with the last stored one among them, were compared with their rows and every row between the retention mark and the high-water was counted; absent means no cursor, never zero. A source that lacks one of those records keeps it absent for that epoch, and the log names the record. Records that the source no longer holds before its first one cannot be compared; their rows are only counted. `projector_last_journal_seq` goes back when the database loses rows.

Age-based retention of the money history (migration `V003__money_history_retention.sql`, applied by the projector as its own login: the functions run as their owner and the projector reads the mark as the owner). The core's state and the money journal are the authority for every balance, and the gateway's movements view is display only; two kinds of reader still compute from the history, and the schema's own delete keeps both right:

- `money_history_prune_v2(before_us, max_rows)`, called by an operator's retention job as a member of the role `oe_history_pruner` (EXECUTE on the function, no right on any table), deletes the oldest movements: a run of `journal_seq` without a hole from the first stored one, each with all of its legs. It stops before the newest movement (the projector's resume point), before the first movement whose `cluster_time_us` is at or above `before_us`, and after `max_rows`. An opening balance (no time) is as old as the next movement that has a time. It refuses (raises, deletes nothing) when a movement is stored at or below the mark, when the first stored one is not right above the mark, or when the rows it is about to delete have a hole, a movement without exactly its legs, or an unknown type: a lost row is never deleted around. A `before_us` in the future is refused (every cutoff is epoch microseconds, the unit of the cluster times it is compared with); there is no lower bound on the window (how long history must be kept is the operator's rule). It returns the rows deleted and what the history starts with afterwards (`first_kept_seq`, `first_kept_us`, `newest_seq`).
- The mark, `money_journal_pruned`, written in the transaction that deletes: `through_seq` (every `journal_seq` at or below it was deleted, and no other) and `max_before_us` (the greatest cutoff). The projector accepts a replayed record with no stored row only when its `journal_seq` is at or below `through_seq`, its time (when it has one) is below `max_before_us`, and the first stored `journal_seq` is `through_seq + 1`, read in one snapshot after the rows; it counts it in `projector_pruned_records_total`. Every other missing row and every differing row parks it as before. Only the schema's functions write the mark, so rows deleted any other way are missing rows; `TRUNCATE money_journal` resets it. The money journal's records carry no genesis id, so the mark cannot name its journal: a journal of a later genesis read over a pruned database parks on its first timed record (its opening balances, which have no time, are accepted first). A mark the projector's login may not read (V003 applied as another role) parks it with reason RETENTION_MARK.
- The totals, `money_journal_pruned_totals`, written in the same transaction: per movement type and asset, the exact sum of `amount` (NUMERIC, no fraction, cannot overflow) and the number of the deleted openings, deposits and withdrawals; `money_journal_pruned.settles` counts the deleted settles, which add to no asset's sum. A reconciliation that sums the history (conservation per asset: deposits less withdrawals) reads the stored rows and the totals in one statement and gets the same number before and after a delete. A reader that needs every single movement (a replay from the first, a per-movement match) cannot be served: it must read the mark and report that it cannot judge.
- `money_history_adopt_v2(max_before_us)`, owner only, for a database whose old rows another delete removed (first `journal_seq` above 1, mark 0; the delete function refuses there): it checks that the stored rows have no hole and every movement has its legs, sets the mark right below the first stored row with the cutoff the operator states, and records `totals_unknown_through`: a summing reader must then report that it cannot judge. The cutoff must be above every deleted movement's `cluster_time_us`: the oldest kept movement's time + 1, or any later time up to now. The projector accepts a deleted movement only when its time is strictly below the cutoff, and a deleted movement can share its microsecond with the first kept one.

After a delete the balance movements view lists only the kept movements, and shows `delta` NULL for the oldest kept settle leg of a user and asset whose earlier leg is gone. With the money journal in `readers` mode as well, a movement older than the window then exists nowhere on the hosts: neither in a member's journal nor in the projection; only the totals of it remain. Applying V003 to a database that holds history takes one lock, SHARE ROW EXCLUSIVE on `money_journal` for the length of the migration's transaction, which reads no table: the projector's inserts wait for it, reads go on, and the cluster is not involved. The migration bounds its own wait (`lock_timeout` 5 s, `statement_timeout` 30 s): behind a long transaction it fails and changes nothing, the projector exits 1 and applies it again at its next start.

No rollback below this build once a delete has run: a projector older than V003 does not read the mark, so it parks with PAYLOAD_CONFLICT the first time a source delivers a deleted movement again (the next epoch that replays from below the mark), and a projector that applies its own schema refuses an older jar over the newer schema (exit 78). Go forward, or rebuild the history from a journal that still holds it.

### Shadow pulls and the purge anchor

A member in `SNAPSHOT_MODE=shadow` can copy shadows from other archives (a peer member's, the replica's) with the shadow puller. It talks to a source only through the source's archive control channel and verifies every copy locally before it counts. Details in cluster-kit's `docs/shadow.md` ("Pulling shadows").

| variable | default | meaning |
|---|---|---|
| `SHADOW_PULL_SOURCES` | empty (disabled) | ordered `host:port` list of archive control endpoints (port offset 1) to pull from; empty disables the puller: `shadow puller disabled: SHADOW_PULL_SOURCES is empty` at boot, a CRITICAL line on a member in `SNAPSHOT_MODE=shadow` (its stubs depend on copies it can only pull), a WARNING on a member in `off` mode (a newest snapshot that is a stub, left by a switch from shadow mode or taken in a skip window, restores only from a shadow, and without sources a restore that finds none in the member's own archive halts) and on the replica (its self-recovery is off: a replica behind the members' pruned log refuses and stays down, and under `SHADOW_ANCHOR_RULE=two-producers` the members then stop purging); this node's own endpoint is refused at boot |
| `SHADOW_PULL_PERIOD_MS` | `5000` | listing period (500..3600000) |
| `SHADOW_PULL_STARTUP_WAIT_MS` | `60000` | the one bound of the startup pull (1000..86400000) |
| `SHADOW_PULL_TIMEOUT_MS` | `120000` | one steady-state copy (1000..86400000) |
| `SHADOW_PULL_RETRY_BACKOFF_MS` | `5000` | retry wait, doubling to 8x (100..3600000); keep it at or above 5000 when the endpoints below are fixed |
| `SHADOW_PULL_MAX_INFLIGHT` | `1` | copies at once (1..3); sources per node x inflight must stay at or below 3 per source |
| `SHADOW_PULL_KINDS` | `ALIGNED` | comma list of `ALIGNED,STANDBY,CADENCE,LOCAL`; anything wider logs CRITICAL |
| `SHADOW_PULL_REPLICATION_ENDPOINT`, `SHADOW_PULL_RESPONSE_ENDPOINT` | empty (`<host>:0`) | fixed `host:port` a source sends the copy to and answers on; set both on an isolated host and open them to every source |
| `SHADOW_ANCHOR_RULE` | `two-producers` | below the newest snapshot a member purges its log only behind an ALIGNED shadow two distinct producers wrote with one digest, each copy read from its producer's own archive (after a restart a member counts them again from the next snapshot on); `any-verified` (one producer is enough) boots with a CRITICAL line |

The leader never pulls: while a member leads, its puller lists nothing (`shadow_pull_skipped_leader_total`) and aborts any copy in flight (`shadow_pull_aborted_leader_total`). A member that holds one producer's ALIGNED at a position pulls another producer's copy of that position once, as the second witness the anchor needs. While it runs, a member asks each archive only for the copies that archive's own producer wrote (`shadow_pull_relayed_skipped_total`): list the replica and every member once in `SHADOW_PULL_SOURCES`. At start, when a stub snapshot has no local shadow to restore from (EQUAL, SKIP, TAIL), the member pulls one from its sources before it considers virtual genesis; the halt text then names what the pull tried (`(3) pull: tried <n> sources, <c> candidates, refused <r>, last: <reason>` or `(3) pull: disabled: SHADOW_PULL_SOURCES empty`). The consensus module waits for the service without a bound, so restart one member at a time while pulls are enabled. Metrics: `shadow_pull_total`, `shadow_pull_bytes_total`, `shadow_pull_retries_total`, `shadow_pull_refused_total{reason}`, `shadow_pull_source_unreachable_total`, `shadow_pull_skipped_leader_total`, `shadow_pull_aborted_leader_total`, `shadow_anchor_witnesses`, `shadow_floor_no_witness_total`, `shadow_anchor_rule_two_producers`.

### Follower producer

In `SNAPSHOT_MODE=shadow` one follower per term (the member after the leader in `CLUSTER_ADDRESSES` order, wrapping) writes an ALIGNED shadow of its own image at each committed snapshot position into its own archive; with the replica's copy it is the second producer the purge anchor needs. Details in cluster-kit's `docs/shadow.md` ("The follower producer").

| variable | default | meaning |
|---|---|---|
| `SHADOW_PRODUCER` | `designated-follower` | `none`: this member never writes an ALIGNED (CRITICAL at boot); set explicitly to `designated-follower` with `SNAPSHOT_MODE=off` logs CRITICAL and is ignored |
| `SHADOW_PRODUCER_BUFFER_MB` | `512` | the image buffer (1..2047); an image above it is a counted skip. `shadow_producer_serialize_bytes_last` against `shadow_producer_buffer_bytes` shows how full it was |
| `SHADOW_TERM_LENGTH` | `4m` | the shadow IPC term (64k..16m, power of two) |
| `SHADOW_WRITE_CONNECT_TIMEOUT_MS`, `SHADOW_WRITE_OFFER_TIMEOUT_MS`, `SHADOW_WRITE_RECORD_TIMEOUT_MS` | `10000`, `30000`, `60000` | writer timeouts (1..86400000) |
| `SHADOW_PRODUCER_WINDOW_BUDGET_PCT` | `50` | share of the log receiver window a serialize may fill at the recent ingress rate (1..100) |
| `SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS` | `1000` | serialize time assumed before the first one (1..600000) |
| `SHADOW_PRODUCER_RATE_WINDOW_MS` | `10000` | ingress rate horizon (1000..3600000) |
| `SHADOW_WITNESS_ALARM_MS` | `7200000` | how long the newest ALIGNED may have fewer than two producers before the floor-side CRITICAL (1000..604800000) |
| `SHADOW_LEADER_REMOTE_FLOOR` | `true` | while a member leads it purges its log behind VERIFIED ALIGNED shadows the other members attest they hold (it never pulls); `false`: a leader's log grows while it leads |
| `SHADOW_LEADER_REMOTE_HOLDERS` | `1` | how many other members must attest a floor before the leader purges behind it (1..64) |
| `SHADOW_LEADER_REMOTE_MAX_AGE_MS` | `30000` | a listing of the other members' attestations older than this feeds nothing (1000..3600000) |

The leader's archive is never a pull source while it leads (`shadow_pull_source_skipped_leader_total`); a `SHADOW_PULL_SOURCES` entry that names a member's archive endpoint under another spelling than `CLUSTER_ADDRESSES` refuses the boot. Metrics: `shadow_producer_designated` (1, 0, -1 leader unknown), `shadow_producer_written_total`, `shadow_producer_serialize_total`, `shadow_producer_serialize_ms_last`, `shadow_producer_last_position`, `shadow_producer_skipped_total{reason}`, `shadow_producer_deferred_window_total`, `shadow_producer_aborted_leader_total`, `shadow_producer_leader_mismatch_total`, `shadow_producer_serialize_failed_total`, `shadow_crashed_writes_purged_total`, `shadow_floor_witness_missing{kind}`, `shadow_pull_source_skipped_leader_total`. The floor-side line `no two-producer anchor for <n> min ... missing kind <R|F>` is raised by every follower; a leader does not evaluate it.

### Replica

`java -jar core-cluster.jar replica` (or `CORE_ROLE=replica`) starts a fourth process that is not a member: it follows the cluster through Aeron `ClusterBackup`, applies the log into its own engine and writes the shadow images members restore from. Behaviour, trust after a restart, fences and readiness are in cluster-kit's `docs/replica.md`. Every setting is parsed and range-checked at boot; a bad value exits 78 (never restarted) with a `CORE REPLICA BOOT GUARD:` line before anything starts. The cluster settings above (`CLUSTER_ADDRESSES`, `CLUSTER_PORT_BASE`, `CLUSTER_PORT_STRIDE`, `TRANSPORT_*`, `AERON_DIR`) apply as well, with the same rules: `CLUSTER_PORT_STRIDE`, `TRANSPORT_DRIVER_MODE`, `TRANSPORT_IDLE_MODE` and `AERON_DIR` are required, and an environment value and a `-D` property that disagree are refused (78).

| variable | default | meaning |
|---|---|---|
| `CLUSTER_REPLICA_SLOT` | required | port slot, 0..1000; must not collide with a member on the same host |
| `CLUSTER_REPLICA_ADDRESS` | `localhost` (only when every member is local) | address the members reach the replica on |
| `BASE_DIR` | required | the replica's archive: log copy and shadows; an absolute path. Keep it on disk. As for `CLUSTER_PORT_BASE` and `CLUSTER_REPLICA_SLOT`, an environment value and a `-D` property that disagree are refused (78) |
| `CORE_AUTH_KEYS` | required | the members' key table: the replica's archive admits a remote session only with a proof of a `REPLICA` key of it, and lets it list and replay only. Missing, empty or without a `REPLICA` key refuses the start (78) |
| `CORE_NODE_PORT` | computed: `CLUSTER_PORT_BASE + slot x CLUSTER_PORT_STRIDE + 6` | `/health`, `/ready`, `/metrics`, `/activity`; optional, a disagreeing value refuses the boot |
| `REPLICA_BACKUP_SOURCE` | `FOLLOWER` | `FOLLOWER`, `LEADER` or `ANY`; `FOLLOWER` needs two or more members |
| `REPLICA_BACKUP_QUERY_INTERVAL_MS` | `60000` | how often the backup queries a member |
| `REPLICA_BACKUP_COOLDOWN_MS` | `12000` | wait after a backup reset |
| `REPLICA_VERIFY_WAIT_MS` | `180000` | stall bound for an unverified replica; at least 2 x query interval + cooldown |
| `REPLICA_ALIGNED_WAIT_MS` | `90000` | how long an ALIGNED trigger waits for a busy writer before it fences |
| `REPLICA_READY_MAX_LAG_BYTES` | `67108864` | recorded minus applied allowed for `/ready` |
| `REPLICA_READY_SHADOW_AGE_MS` | `1800000` | newest shadow age allowed for `/ready`; `0` disables |
| `REPLICA_READY_TIME_LAG_MS` | `3000` | wall clock minus cluster time of the last applied frame; `0` disables |
| `REPLICA_SHADOW_BUFFER_MB` | `512` | serialize buffer; an image larger than this fences |
| `REPLICA_MISMATCH_HOLD_MS` | `0` | an oracle mismatch holds the replica until it is stopped; a value (1..604800000) exits 1 after that long |
| `REPLICA_MISMATCH_DUMP_MAX_MB` | `2048` | cap per dumped image file (0..16384); `0` writes the report only |
| `REPLICA_FENCE_PURGE_WAIT_MS` | `30000` | how long a history fence waits for the purge of its suspect shadows before exit 1 (1000..600000) |
| `REPLICA_MEMBER_CADENCE_MS` | `0` | the members' snapshot cadence; when set, `REPLICA_READY_SHADOW_AGE_MS` must cover it plus `REPLICA_VERIFY_WAIT_MS` |
| `SHADOW_PULL_SOURCES` (and the other `SHADOW_PULL_*` above) | empty (disabled) | members' archive endpoints; a fresh replica on a pruned log pulls an ALIGNED shadow from them (`restore_path` PULLED_SHADOW, code 3) |
| `SHADOW_REBOOTSTRAP_REPLAY_FAILURES` | `3` | replay-below-start refusals in a row before a re-bootstrap (0..1000; 0 counts and never acts) |
| `SHADOW_REBOOTSTRAP_MAX_CONSECUTIVE`, `SHADOW_REBOOTSTRAP_WINDOW_MS` | `3`, `3600000` | the loop guard: more re-bootstraps than this inside the window refuse with exit 1 (1..100; 60000..604800000) |
| `SHADOW_REBOOTSTRAP_KEEP` | `2` | moved-aside `cluster.rebootstrap-*` dirs kept (1..100) |
| `SHADOW_REBOOTSTRAP_NOT_TAKEN_LOG_MS` | `60000` | at most one `re-bootstrap not taken` line per interval (1000..86400000) |
| `REPLICA_ACTIVITY_CAPACITY` | `1024` | events the activity feed keeps in memory, served newest first on `GET /activity` (16..65536) |
| `REPLICA_ACTIVITY_APPLIED_SAMPLE_MS` | `10000` | at most one `APPLIED` activity event per interval while the log moves (1000..3600000) |
| `REPLICA_DRIVER_DIR_ACTIVE_MS` | `10000` | embedded driver only: an existing `AERON_DIR` whose driver heartbeat is at most this old belongs to a live driver, and the replica refuses to start instead of taking over an aeronmd (2000..600000); a crashed driver's directory counts as stale only after this long |
| `TRANSPORT_DRIVER_CLIENT_LIVENESS_MS`, `TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS` | none, required (profiles `5000`, `10000`) | used by the embedded driver: the members' client liveness and publication unblock timeouts, with the same ranges and the same rule (unblock above liveness), apply to the replica's driver too |

The remaining `REPLICA_*` settings (backup timeouts, catch-up buffers, driver MTU and term length, stream ids) are listed with their ranges in `core-cluster/src/main/java/com/openexchange/core/replica/ReplicaSettings.java`. After a normal restart the replica reports 503 `unverified continuation` until it has compared its state with the next member snapshot, about one member snapshot interval.

When the members pruned their logs past what the replica holds, the replica re-bootstraps instead of looping. After `SHADOW_REBOOTSTRAP_REPLAY_FAILURES` refusals it takes a VERIFIED ALIGNED above its log's stop position: one it already holds, or one it pulls from `SHADOW_PULL_SOURCES` and verifies. It logs `CRITICAL replica re-bootstrap: ...`, reads 503 `rebootstrap: restarting`, moves `BASE_DIR/cluster` to `BASE_DIR/cluster.rebootstrap-<utc>` after its backup and archive closed, and exits 3. Run the unit with `RestartForceExitStatus=3` (and `Restart=on-failure`); the restart restores from that shadow. When no source lists a newer shadow, the replica keeps running and reads 503 `re-bootstrap not taken: ...` (a single replica stays there until a second producer writes one; copy a VERIFIED shadow into `BASE_DIR/archive` or wipe `BASE_DIR`). Refusals start with `FATAL replica: re-bootstrap refused: ` and exit 1: the loop guard, or no sources and no local shadow above the stop position. Keep `CLUSTER_REPLICA_SLOT` stable for the life of `BASE_DIR`: the slot is the replica's producer identity for the two-producer anchor.

At every ALIGNED position the replica compares its state with the member snapshot its backup retrieved there. A
difference of the same history holds the replica instead of exiting: nothing is applied or written, `/ready` reads 503
`recovery=fenced:oracle mismatch at <P>: <detail>`, `/metrics` keeps serving (`shadow_oracle_mismatch_total`,
`shadow_oracle_mismatch_position`), and both images plus `report.txt` are in `BASE_DIR/mismatch/<P>/`. That
directory is created and checked writable at boot (one that cannot be written exits 1). Read `/metrics`, copy the dump,
adjudicate offline, then stop the replica (exit 143) and wipe or keep `BASE_DIR`. The hold survives a restart: `/ready`
reads 503 `held: oracle mismatch at <P> on record in <dir>` until the replica compared again at P with the disputed copy
and matched. When that compare cannot run, or only the archive was wiped, it stays held until an operator stops the
replica and moves `<P>/` out of `BASE_DIR/mismatch`. While `/ready` says the hold is not on record, do not restart the
replica. A member copy of another genesis, or a member snapshot the replica applied past
without a SNAPSHOT action, is a history fence: the replica's own shadows above its last equal compare are purged (on a restore start, only those above the restore point), then
it exits 1; wipe `BASE_DIR`. Switch a member to `SNAPSHOT_MODE=shadow` only when, over the agreed window,
`shadow_oracle_mismatch_total` and `shadow_oracle_other_genesis_total` did not move, `shadow_oracle_match_total` rose
by as much as `shadow_trigger_total{kind="ALIGNED"}`, and `shadow_replica_verified` is 1. Details in cluster-kit's
`docs/replica.md` ("Live oracle").

HTTP endpoints: each engine member serves `/health`, `/ready` and `/metrics` on its probe port. The projector serves `/health` and `/metrics` on `127.0.0.1` at `PROJECTOR_METRICS_PORT` (required). It uses two HTTP workers and queues up to 16 requests from the local agent. Excess work is rejected. Each answers only a GET of exactly its path with no query and no body: another method is 405, a longer path 404, a query or a body 400.

## Order load generator

`CoreOrderLoadGenerator` drives the core alone through one authenticated GATEWAY session (`CORE_AUTH_CREDENTIAL`): a ramp places `--open-orders` resting LIMIT GTC orders over `--users` and `--markets`, then a steady open-loop phase sends `--rate` slots per second for `--duration` seconds, a slot being one CreateOrder plus one CancelOrder of the oldest open order (`--mix create-only` sends the create alone). It is the jar's main class:

```
java -jar core-loadgen/target/core-loadgen.jar \
  --core-hosts 10.0.0.1,10.0.0.2,10.0.0.3 --core-port-base 9300 --rate 1000 --duration 60 --out results
```

- The cluster needs a registered forwarder and a registered bridge. Without them the core closes its gate five seconds after they left, or after the genesis, and refuses every create with `NO_MATCHING` (see When nothing matches); the generator has no way around it.
- Identity: every CreateOrder, CancelOrder and Deposit carries a fresh 128-bit requestId (the core rejects a create without one); the clientOrderId is the requestId; the correlationId is the slot number.
- Elections: on a NewLeader event, or when an answer is older than `--reoffer-after-ms` (default 2000, the heartbeat timeout plus one election), the unanswered commands are offered once more with the same ids. The core answers a command it already applied with its stored decision (`duplicate` set) and applies nothing; such answers are counted as `replayed`. A command still unanswered when the run drains is `unanswered` and the run exits 1.
- The user-count rule: the core keeps 256 order requestId decisions per user for 15 minutes, and the ramp's creates count against it. The generator also reserves two decisions per user for the `--prefund` deposits, which the core no longer counts, so its minimum is slightly high with `--prefund`: the run needs `--users` >= ceil((2 x rate x 900 + open orders) / (256 - deposits)), deposits 2 with `--prefund` and 0 without (7032 at 1000 slots/s with no ramp and no prefunding, 7481 with the default 100000 open orders and `--prefund`); below it the generator refuses to start rather than measure `TOO_MANY_PENDING_REQUESTS`.
- Prices: seven levels on each side of a fixed base price per market, all multiples of 0.005, the finest tick of a catalog whose prices go up to 10 million. A catalog with a coarser tick can refuse some of them (`PRICE_OFF_TICK`).
- Measurement: create and cancel to their OrderAck from the slot's scheduled time (a stall is never hidden), the warm-up (`--warmup`) excluded; `summary.json` (build sha, settings, counts, rejects by reason, percentiles, the leader's `core_log_position` growth when `--metrics-url` is given) and `seconds.tsv` (per-second maxima) under `--out`.
- Optional: `--prefund` deposits to every user through a TOOL session (`CORE_TOOL_AUTH_CREDENTIAL`), `--gate-open` opens the global gate through an ADMIN session (`CORE_ADMIN_AUTH_CREDENTIAL`). `--aeron-dir` attaches to an external aeronmd, otherwise an embedded driver runs with `--idle busy_spin|backoff`. A bad setting exits 2 with one line naming the flag; `--help` lists them.
- In a test JVM the same `CoreOrderLoadGenerator.Session` runs against a rig's sessions (`tick` on the polling thread, the session as the egress listener).

## Releases

Release notes are in [GitHub Releases](https://github.com/openexch/core/releases). One version spans the v1 repos.

## License

Apache License 2.0.

### Recorded market history

PROJECTOR_CORE_GENESIS_ID is always required. For a recorded catalog, also set
PROJECTOR_MARKET_ASSETS to the ordered base and quote asset IDs, starting with market 1.
For example, 1:0,2:1 maps market 2 to base 2 and quote 1. Generate both values from the
same immutable plan used for the core. Fixed-market installations omit the mapping.

V007 binds the asset map before the projector consumes its first movement. A different
genesis, a changed mapping, or a nonempty history without a binding refuses startup.
Use a separate empty history database for a new catalog. The money check reader can read the
identity and asset count in money_catalog. It cannot change the mapping.

### Offline restore verifier

Run the following command on a read-only copy of an authenticated offline export, inside a resource-limited sandbox with no network or credentials. The process starts a fresh CoreLogApplier with discard sinks. No Aeron member or archive is needed.

```sh
java --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED \
  -cp core-cluster/target/core-cluster.jar \
  com.openexchange.core.infrastructure.persistence.OfflineRestoreMain /data
```

The input consists of two files.

* `snapshot.bin` contains one complete reassembled CoreLogApplier image, including the snapshot envelope.
* `replay.bin` starts with ASCII `OER2`, positive snapshot and strictly later target positions (each i64), time unit (u8, 1 ms, 2 µs, 3 ns, subject to engine support), callback count (positive i32), and the 32 raw SHA-256 bytes of the uninterrupted writer's sealed image at the target. All integers use big-endian byte order.
* Each callback has a u8 kind, i64 frame-end position, i64 cluster timestamp, i64 id, i32 payload length and up to 16 MiB of payload. Kinds 1 through 3 use session id and carry an open principal, one CloseReason byte, or an SBE message, respectively. Kind 4 carries timer correlation id without payload. Kind 5 carries leadership term id and the app version of the term event as an i32 payload; a term without it is refused. Positions strictly increase from the snapshot and end exactly at the target. No trailing bytes are allowed.

Require exit zero and one JSON result on stdout. The verifier rechecks restored ledger, feed and order invariants after replay, refuses an unbound or halted feed, pending dispatch, backlog, quarantine and observed replay faults, and compares the reserialized state digest to the writer's. Compare the resulting positions and digest to independently authenticated metadata. Across Core and Match require equal genesis epoch, journal cursor, trade id, live OMS order count and SHA-256 of ascending big-endian i64 live OMS ids. Armed stops and trailing stops retain their Core holds but have no Match leg until triggered, so they are excluded from this paired count and digest. Compare the entire Core result between separately pinned current and rollback readers using the same files. Older engines need a compatible verifier adapter compiled against that engine. An unsupported format or missing adapter cannot pass.

`OfflineRestoreMainTest` has a test-only main taking an existing empty directory. It generates a synthetic configured snapshot and three callbacks that open a bridge session, register it and bind the first Match journal entry. The witness comes from the uninterrupted writer. This fixture contains no trades.

OER2 is a service callback export. It requires a separate exporter and integrity checks covering both files, their origin, positions and completeness. Increasing positions alone cannot prove no callback was omitted. This reader does not convert raw archive segments, establish arbitrary point-in-time recovery, or start an older cluster. Matching ids do not compare quantities, and replay diagnostics cannot rule out historical skips or settlement faults before the snapshot.
