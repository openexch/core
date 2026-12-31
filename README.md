# core

The order and ledger core of Open Exchange: one Java Aeron Cluster service that runs the order lifecycle, risk checks, holds and the money ledger (balances, holds, settlement) as a deterministic, replicated state machine.

Status: nightly prerelease. Not for production use.

User documentation (architecture, configuration, operations): https://openexchange.dev/docs

## Trade binding compatibility

This build requires member generation **g10.0** and a fresh genesis ID, cluster directory and archive. It keeps match entries
that were reported and not read across start checks (see Start check), which a g9 member forgets, and after a stop of the whole core it opens only with an operator's pass: the two would apply one log
differently and cannot share a cluster, log or snapshot. It reads money schema 15 and money journal version 3 only. A
market can be added while the exchange runs (see Adding a market while running), and one account can be locked against
withdrawals and new orders (see Locking one account).

Member generation **g9.0** introduced behaviour 5 as the only behaviour, with money schema 14 and snapshot layout 12
only. The log says which build leads each term, and a switch of the behaviour or a raise of the wire ceiling is judged
by it. A g8 member would apply the same log differently, so the two cannot share a cluster, log or snapshot.

Member generation **g8.0** introduced the rules below.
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
- `RequestLedgerPage` (every balance and hold) needs an ADMIN or TOOL key with `users=*`, and
  `RequestPendingDispatch` a FORWARDER key with `users=*`. A key limited to listed users gets `NOT_OWNER`.
  The key a genesis or a tool uses to read the snapshots therefore has to be written with `users=*`.

## Repeated requests

The core remembers its decision on a request under the user and the `requestId`, and answers a repeat from it. The limits
record (`CoreLimitsSet`) holds two times: `orderRequestTtlMs` for create, cancel, amend and quarantine exit (genesis value
60000, from 10000 to 900000) and `moneyRequestTtlMs` for deposit and withdraw (genesis value 900000, from 60000 to
86400000). It also holds `maxRememberedRequests`, from 1000 to 16000000: how many requests of all users and of both kinds the
engine remembers at once. There is no default. A `CoreLimitsSet` without it is refused. Before a `CoreLimitsSet` is
recorded every deposit is refused and the global gate does not open (`LIMITS_MISSING`).

- The time is cluster time and ends exactly: a repeat one minute after the order request, or later, is a new request. The time
  in which the exchange was held or the cluster had no leader does not count: every leadership term gives it back. After more
  than `orderRequestTtlMs` without an answer, look the order up before sending it again.
- A create or an amend refused with `RATE_LIMIT` is not remembered: send the same `requestId` again in the next window.
- The requests of before a hold or an outage are kept beside the new ones, so for one minute after it there can be
  twice as many.
- At `maxRememberedRequests` a new create is refused with `TOO_MANY_PENDING_REQUESTS`, and so is an amend unless it lowers
  the quantity and needs no more hold. Nothing changed and nothing is remembered: send the same `requestId` again later.
  Cancels, reducing amends, quarantine exits, deposits and withdrawals have a reserve of a quarter of the bound on top and
  are refused in the same way when that is used up too. A request that is remembered is always answered, and one without a
  `requestId` needs no room.
- A remembered request takes 95 to 125 bytes of heap on every member and 58 bytes of the snapshot. While a shadow snapshot is
  checked the state is there twice, so plan for `1.25 x maxRememberedRequests x 310` bytes: 3.9 GB at 10000000
  (`CoreCapacity`, see "Users and open orders").
- One `requestId` names one request of a user, of any kind. While it is remembered, another request under it is refused.

## Users and open orders

The same limits record holds two more bounds of the whole engine. Neither has a default: a `CoreLimitsSet` without one of them
is refused. Until a complete record is there every deposit is refused with `LIMITS_MISSING`, nothing is booked or remembered for
it, and the global gate stays closed for the same reason. So the order at a genesis is: the limits, the deposits, the opening.

`maxUsers`, from 1 to 10000000: how many users the engine holds. A user exists from the first deposit on and is never
removed.

- The first deposit of a new user at the bound is refused with `TOO_MANY_USERS`. Nothing is booked and nothing is remembered,
  so the same request with the same request id succeeds after the bound was raised.
- **The money stays with the sender of the request.** The treasury or custody side must keep it on its own books as not
  credited and send the same request again. The core holds no trace of it.
- No command of a user who already exists is refused by this bound, a deposit in a new currency included.
- A create of a user who never had a deposit is refused with `INSUFFICIENT_FUNDS`, leaves nothing in the engine and is not
  remembered.

`maxOpenOrders`, from 1 to 5000000: how many orders are open in all markets together.

- An order counts once from its create to its end: working, waiting for the matching engine, an armed stop, an iceberg with
  all its slices, a cancel on its way, in quarantine, or on hold after a start check. After its end it keeps its place until the
  matching engine has confirmed that it forgot the order. While the matching engine does not answer, ended orders therefore
  still count, and creates are refused once all places are taken.
- At the bound a new create is refused with `TOO_MANY_OPEN_ORDERS` and is not remembered. Nothing else is refused. An amend
  is the same order, also when the matching engine carries it out as cancel and create, so it needs no free place. A fired stop
  and the next slice of an iceberg need none either. The bound never ends an accepted order.

- `core_open_orders_parked` above 0: the matching engine reported that a leg of an ended order still rests, and the cancel for it
  did not help. The core closed that market (`ME_LEG_LIVE`) and sends nothing more for the order. Compare the market with the
  matching engine and open it again with an ADMIN OPEN. No command frees such a place: raise `maxOpenOrders` by the number of
  parked orders if the places are needed and the table of the matching engine allows it.

- It must be below 80 % of `commandLedgerCapacity`, the table of the matching engine: 200000 open orders need a table above
  250000. The matching engine keeps one place for each resting order and refuses a create for good when none is left, also a
  stop that has just fired. A record that does not fit is refused with `LIMIT_ABOVE_MATCH`. One sent before the matching engine
  was bound is taken, and the ADMIN OPEN of the global gate is refused with the same reason. No record lowers a bound before the
  opening, so in that case start again with a new genesis. The size of the table is part of the genesis too and never changes.

After the opening both can be changed at any time with a `CoreLimitsSet` of a higher `configVersion`. A value below what is in
use is refused with `LIMIT_BELOW_USE`. Between the first record and the opening a further record may only raise the three bounds,
for example when the opening balances have more users than planned: one that lowers a bound or changes a time or the replay ring
is refused with `GATE_CLOSED`. The same holds while the exchange is held, so an exchange that is full gets its room
before the lift; any other record is refused with `EXCHANGE_HELD`, and every record of a sealed exchange with `EXCHANGE_SEALED`.

`CoreCapacity.check` answers whether the three bounds, the catalog and the replay ring fit the heap of the member and the
replica (at most 85 % of it) and the shadow producer buffer. Run it before a record is sent: the core cannot see the heap of
the other members and does not check. The egress queues are not in it, because they are not heap: up to 256 MiB for all sessions
together, which the machine needs besides the heap ([Egress queues](#egress-queues)). A member whose heap is full stops, and it stops again at the same place when it replays
its log.

Gauges, each with its limit: `core_accounts` and `core_accounts_limit`, `core_open_orders` (places taken) and `core_open_orders_limit`,
`core_remembered_requests` and `core_remembered_requests_limit`.

`core_limit_refusals_total{limit="users"|"open_orders"|"remembered_requests"}` counts what the bounds refused on this node
since its start. A restarted node applies old log entries again; an entry whose cluster time is before the start is not
counted, whether it comes from the own log or was missed while the node was down. The boundary is this node's own clock, so
refusals within the clock difference to the leader around the start may fall on the wrong side. The replica reads no
clock and does not serve this counter; the members count the same refusals.

`core_heap_live_bytes` is the heap in use when the last collection of any kind ended (-1 before the first), and
`core_heap_max_bytes` the largest heap allowed. After a collection of the young generation alone the first still holds
garbage of the old one, so it reads high rather than low.

The replica serves the same series on its own `/metrics` with a cluster-kit that has `ReplicaEngine.metrics()`.

## Egress queues

What a session has not taken yet waits on the leader in memory outside the heap. One session may hold 64 MiB
(`core.egress.max.capacity.bytes`), all sessions together 256 MiB (`core.egress.total.capacity.bytes`), whatever their number.
Both count the memory held, in segments of 64 KiB, not the bytes queued in it, and a queue gives a segment back when its last
frame has left. The first must be at least 65536 and the second at least the first, else the member does not start.

- A session at its own bound is closed; it connects again and reads what it missed. The engine never waits for a session.
- When all sessions together are at their bound, the one that holds most is closed, not the one the next message is for.
  Between two commands that is a slow one, because the queues of the others are empty.
- Within one command nothing drains, so one price tick that fires very many stops fills all queues alike. 256 MiB are enough
  for 200,000 stops on one tick with five gateway sessions and the forwarder. With each further gateway session one of them
  is closed although it kept up; it connects again and reads what it missed. Raise the bound for more, and the memory
  limit of the member with it.
- When the machine has no memory for a queue, the session that holds most is closed too, and the log line names the refused size.
- The log line says which bound it was. `core_resumable_sessions_closed_total` counts both and
  `core_egress_total_limit_closes_total` the second.
- `core_egress_held_bytes` is what is held now, `core_egress_held_limit_bytes` the bound.

The bounds belong to one member. They are not replicated, and no state depends on them.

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
Behaviour 5 is now the oldest one there is, and the snapshot has layout 12 only.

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
| `core-common` | shared kernel: money value objects and the SBE wire codecs, generated at build time from `src/main/resources/sbe/money-schema.xml` (schema id 2, version 15; version 11 appended the fill liquidity, the cumulative quote quantity and the clientOrderId on the other side of a replace to OrderEvent, cumulative quantities to OrderAck, a new clientOrderId to AmendOrder, and cumQuoteQty and the correlationId to OrderSnapshotBatch; version 12 removes the manual Hold and Release commands with their HoldAck, HoldReject and HoldAckBatch replies, and the legacy Settle, TerminalRelease, SettleBatch and InitTradeHighWater templates; version 14 adds the reference price, the start check and the time limit of immediate orders; version 15 adds a market added to a running core, and the count of feed duplicates whose content differs with the block of the session that sent one and the last entry a copy is compared with (`FeedPositionReport`, `QueryFeedPosition`, `LANE_DIFFERS`); the ingress accepts version 15 only and takes each frame in exactly the layout of its header's version: the root block, every group entry and the frame's end, no byte more or less) and `money-journal-schema.xml` (schema id 3, version 3, which adds the record of a market added to a running core; every record carries `logPosition`, the core log position of the entry that produced it, and a deposit or withdrawal the requestId of the command that applied it) | library |
| `core-cluster` | the engine: domain model, deterministic engine, Aeron cluster service. Entry point `com.openexchange.core.Main` | `core-cluster/target/core-cluster.jar` |
| `core-bridge` | core client tools: `dump` (the money check's read-only ledger dump, see Ledger dump), `set-money-journal on\|off`, `quarantine-order` / `quarantine-exit` (see Quarantined orders), `market-halt` / `market-reopen` (see Halting a market), `feed-latch-clear` / `start-check-pass` (see Leaving a halt), and `reference-config` / `reference-price` (see Reference price). The settlement bridge is the C++ `ct-bridge` in cluster-tools. Entry point `com.openexchange.core.bridge.BridgeMain` | `core-bridge/target/core-bridge.jar` |
| `core-projector` | follows the money journal (an Aeron Archive recording) and projects every money movement into PostgreSQL, resumable from the PostgreSQL high-water mark. Entry point `com.openexchange.core.projector.ProjectorMain` | `core-projector/target/core-projector.jar` |
| `core-loadgen` | the order load generator `com.openexchange.core.loadgen.CoreOrderLoadGenerator` (see Order load generator), with latencies measured from the scheduled send time | `core-loadgen/target/core-loadgen.jar` |

SBE schema ids are unique across the repos: `sbe-schema-ids.txt` lists every id in use (the same file in core, match, cluster-tools, gateway and tools), and `SbeSchemaIdRegistryTest` (core-common) fails when an id is listed twice or a schema file here is missing from the list or disagrees with its line. A new schema takes a free id in that file, in every repo, first.

The money arithmetic `FixedPoint` exists twice: `com.openexchange.core.domain.FixedPoint` here (the ledger) and `com.match.domain.FixedPoint` in [match](https://github.com/openexch/match) (the matching engine), and the two must agree on every result, rounding and overflow to the last unit. `FixedPointParityVectorsTest` (core-common) guards this: `core-common/src/test/resources/fixedpoint-parity-vectors.txt` holds the inputs and expected results of every shared public static method (the edges of each code path plus seeded random cases), is byte-identical in both repos (the test pins its SHA-256 with the same constant in both), must hold for this copy, must equal what `FixedPointParityVectorsGenerator` writes, and the test fails when the copy's public static methods differ from the list it names (this copy has one more method than match's, `multiplyFits`, tested by `FixedPointMultiplyFitsTest`). When the arithmetic changes on purpose: change both copies (and the generator in both, for a new case), then regenerate the file in each repo and set `VECTORS_SHA256` to the new hash in both tests. Regenerate with `mvn -q -pl core-common test-compile && java -cp core-common/target/classes:core-common/target/test-classes com.openexchange.core.domain.FixedPointParityVectorsGenerator core-common/src/test/resources/fixedpoint-parity-vectors.txt`.

## Recorded asset and market catalogs

For a fresh catalog, every member must run the same build and advertise behaviour 5, layout 12 and money schema 15. Send one `CoreConfig` with a positive genesis ID. Its market IDs, symbols, ticks and bands must match the matching engine's `EngineConfig`. The core binds one matching journal per genesis and keeps the global order gate suspended until the feed binds and an administrator opens it.

- Use 2 to 64 assets with consecutive IDs starting at 0, unique codes of 1 to 8 uppercase ASCII letters or digits, and scale 8.
- Use 1 to 64 markets with consecutive IDs starting at 1. Each unique symbol must be `BASE-QUOTE` with two distinct declared assets and at most 16 characters.
- Tick size, lot size and minimum price must be positive. Both price endpoints must fall on the tick, with maximum above minimum. The inclusive number of price levels must fit a signed 32-bit integer. Check matching engine memory requirements separately.

The core sorts both tables by ID and records them in the log and snapshot. A recorded row never changes and never moves; `AddMarket` appends to the tables (see "Adding a market while running"). The snapshot restores the catalog before the balances, positions, risk rules and gates that depend on it.

A behaviour is recorded only with a `maxWireVersion` that covers the money schema version it writes: a genesis or a switch below it is refused with `INVALID` and changes nothing. The raise may come in the same command or in one before. Within a member generation a build never drops a behaviour or a wire version that an earlier build of it had.

## Ingress refusals

Every ingress frame is judged from its header before any field is read: the money schema id, a version in the jar's range and at or below the recorded ceiling (before a `CoreConfig` is recorded only 15, the lowest version of the generation, in every build), a known template, and exactly the layout of the header's version (the root block, each group entry, and the frame ending where the last field or entry ends). A frame that fails any of these is refused and never applied; the cluster keeps serving. The refusal is counted (`schemaRejectCount`, `aboveCeilingDropCount`, `unknownTemplateCount`, `decodeRejectCount` with `frameShapeRejectCount`), logged (`INGRESS REFUSED (...)` with the session, the first of each kind and then one in a thousand), and answered to a GATEWAY, ADMIN, TOOL or TREASURY session with an `OrderReject` of reason `INVALID` naming the template (`refTemplateId`), the frame's correlationId when its template carries one, and in `detail` the offending version, block length or frame length. A feed (FORWARDER, BRIDGE), a REPLICA and an unknown session get no answer.

## Build and test

Requirements: Java 21 and Maven.

Three dependencies come from other repos, at the exact versions pinned in `pom.xml`: `com.openexchange:cluster-kit` (`cluster-kit.version`), `com.openexchange:aeron-all` (`member.aeron.version`, built by `aeron/build.py` in cluster-kit) and `com.match:match-common` (`match.version`, `match.journal.version`). Either install them into `~/.m2` from local checkouts of cluster-kit and match, or resolve them from GitHub Packages with the CI settings file, which reads `GITHUB_ACTOR` and `GITHUB_TOKEN` (a token with `read:packages`):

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

The PR test job has twelve minutes including setup; its tests take about five and a half on four cores. `.github/scripts/shards.py quick` selects unit classes with at most two recorded seconds, includes new unit classes and excludes process, cluster and database scenarios. Beside it the `critical` job runs the cluster and database tests of `.github/critical-tests.txt`, which says why each one is there. A push to main runs the same two jobs. The daily run, a manual run, a release tag and a PR labelled `full-ci` require the full shards and both large harnesses. A red daily run opens an issue, and the next green one closes it. The daily or manual full run on main also publishes `core-common` and `core-cluster` to GitHub Packages. Add the label before the next push. The `build` check enforces the selected suite.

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
  The core also provides `egress-total-bound`: the queues of all its sessions together have one bound
  (`core.egress.total.capacity.bytes`), which the memory limit of a member can count on.
  `cluster-consensus` is the rule by which the members of one cluster count an entry as committed: 2 is
  `com.openexchange:aeron-all` (Aeron 1.54.3 with a changed consensus module, see `aeron/` in cluster-kit), 1 or no
  number the official Aeron. Members of two numbers must never run in one cluster: stop all members before the first
  one starts with a build of another number. The build fails when the number and the Aeron in the jar do not agree.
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
- `com.openexchange.cluster.member.SnapshotModeSettings` in cluster-kit: snapshot stub and restore settings, each with its default and allowed range.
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
| `TRANSPORT_IDLE_MODE` | required (members and the replica) | `backoff` (a shared host), `busy_spin` (dedicated cores) or `sleep` (a small host, 1 ms sleeps). Every agent of the member follows it. Threads that spin with `busy_spin`, each needs a core: the consensus module, the service, the money journal writer, the order journal writer and the member archive (one thread, three with `TRANSPORT_DRIVER_THREADING=dedicated`), so 5 (7 dedicated). The media driver adds 1 (3 with dedicated threads), in its own process with `TRANSPORT_DRIVER_MODE=external`. One more core serves the member's other threads |
| `TRANSPORT_MTU` (`8192`), `TRANSPORT_TERM_LENGTH` (`16m`), `TRANSPORT_LOG_TERM_LENGTH` (`64m`), `TRANSPORT_SNAPSHOT_TERM_LENGTH` (`64m`) | | transport tuning |
| `TRANSPORT_LOG_RCV_WINDOW` | min(16m, term/2), logged at boot | the log channel's receiver window (`rcv-wnd`), 64k..`TRANSPORT_LOG_TERM_LENGTH`/2. Unset, it derives min(16m, `TRANSPORT_LOG_TERM_LENGTH`/2) (a 16m term gets 8m, the fixture's 1m term 512k, 32m and 64m terms 16m) and the boot guard's line names it: `[BOOT-GUARD] log channel <uri> rcv-wnd 8m derived (min(16m, term/2) of 16m): ...`; a term below 128k cannot derive a legal window and refuses. An explicit value is taken as given (`rcv-wnd <w> set`); above half the term it refuses the boot |
| `TRANSPORT_LOG_SO_RCVBUF`, `TRANSPORT_LOG_SO_SNDBUF` | `16m` | the log channel's socket buffers (64k..1g); `SO_RCVBUF` below the window refuses the boot |
| `TRANSPORT_CONSENSUS_TERM_LENGTH` | `1m`, logged at boot | the consensus channel's term (members and the replica). Without it the channel took the driver's term (16m): two publications and two images of 48 MB per member of three. A power of two in [64k, 1g]; anything else refuses the boot (`[BOOT-GUARD] consensus term 1m default (aeron:udp?term-length=1m)`). Consensus messages are under 300 B, so even 64k carries them |
| `ARCHIVE_SEGMENT_LENGTH` | max(64m, `TRANSPORT_LOG_TERM_LENGTH`), logged at boot | the archive's segment file length (members and the replica). A log purge removes whole segments only, so a log keeps up to one segment below the floor; a small box or a test fixture sets it down (the docker fixture runs 1m) so its logs actually purge. A power of two in [64k, 1g] and at least `TRANSPORT_LOG_TERM_LENGTH` (Aeron would raise the log's segments to the term silently); anything else refuses the boot. The boot guard's line names it: `[BOOT-GUARD] archive segment 1m set (1048576 B; ...)`. `-Daeron.archive.segment.file.length` is not read: the core sets the length explicitly |
| `ARCHIVE_FILE_SYNC_LEVEL` | none, required | the file sync level (`0`, `1` or `2`) of the member archive (which also holds the money and order journals), of the consensus module and of the replica archive; set on the archive and the consensus module before launch and checked after. Missing or malformed refuses the start with exit 78, as does an Aeron `aeron.archive.file.sync.level`, `aeron.archive.catalog.file.sync.level` or `aeron.cluster.file.sync.level` property that differs |
| `ARCHIVE_HOST_RESTART_VERIFY`, `ARCHIVE_HOST_RESTART_MIN_SEGMENTS`, `ARCHIVE_EVIDENCE_MAX_BYTES` | none, required (profiles: `recent`, `2`, `268435456`) | after a host restart: check the newest segments of each recording (`recent`, at least the given count) or `all`; the bytes the archive boot removes are kept beside the archive up to the bound. Missing or malformed refuses with exit 78 |
| `CLUSTER_TIME_UNIT` | none, required (members and the replica) | the cluster time unit: it selects the consensus module's clock, and the replica's reading of the followed log. Exactly `us`, lowercase: cluster time is microseconds of the epoch. Absent, misspelled, `ms`, or an `aeron.cluster.clock` property refuses the start with exit 78. The member binds the unit its log reports (the snapshot, else the first term event) and halts (exit 1, `[CLUSTER-TIME] log unit X != configured Y`) on a mismatch. The same value on every member; it changes only with a clean genesis |
| `CORE_MAX_CLIENT_SESSIONS` | none, required (members; example `100`) | how many client sessions the core holds at once (16..1024), the ones still connecting included; the leader refuses the next one. Every gateway, forwarder, bridge, projector, price sender, treasury client and operator tool holds one, and a process that died keeps its session for 10 s: count the processes and double it. A session costs the leader up to 12 MB of the driver directory. The same value on every member. Missing or out of range refuses the start with exit 78 |
| `CORE_DRIVER_DIR_ACTIVE_MS` | `10000` | embedded mode: a driver directory whose heartbeat is at most this old belongs to a live driver and refuses the boot (2000..600000); external mode ignores it |
| `TRANSPORT_DRIVER_CLIENT_LIVENESS_MS` | none, required (members and the replica, either driver mode; profiles `5000`) | embedded mode: the member driver's client liveness timeout (1000..600000). It is also the longest whole-process pause (a frozen VM, a stopped container) a member survives: after a longer stall the member's own Aeron clients close themselves and the member exits 1 for a supervised restart. External mode takes `aeron.client.liveness.timeout` from the aeronmd's properties instead |
| `TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS` | none, required (members and the replica, either driver mode; profiles `10000`) | embedded mode: the member driver's publication unblock timeout (2000..1200000); it must exceed `TRANSPORT_DRIVER_CLIENT_LIVENESS_MS` or the boot refuses (Aeron's rule). External mode: `aeron.publication.unblock.timeout` |
| `CORE_LEADER_HEARTBEAT_INTERVAL_MS` | `100` | how often the leader sends a heartbeat |
| `CORE_LEADER_HEARTBEAT_TIMEOUT_MS` | `1000` | how long followers wait without a heartbeat before they start an election; at least 3 x the interval, at most `1000` (a starting member waits 2000 ms for the others, and the timeout must fit into that twice) and below `ENGINE_REJOIN_PEER_WINDOW_MS`, or the boot refuses |
| `CORE_ELECTION_TIMEOUT_MS` | `1000` | election round timeout |
| `CORE_AUTH_KEYS` | unset (a member rejects every session; the replica refuses to start) | the key table, the same on every member and on the replica: `keyId:CLASS:secretHex:identity:users=...` entries separated by `;`. A malformed table refuses the boot (exit 78), and so does, on a member, a `PRICE` key whose identity (blank = the key id) another key has: the message names both key ids. Environment only; a set `-Dcore.auth.keys` property (any value) refuses the start (exit 78), since a property would put the secrets on the process command line |
| `CORE_AUTH_CREDENTIAL` | none, required on a member | this member's own credential `keyId:REPLICA:secretHex`, a key of `CORE_AUTH_KEYS`; each member has a key of its own. The member presents it to its peers' archives (see "Archive access"). Unset, malformed, another class or not in the table refuses the boot (exit 78). The replica and the client tools read the same setting for their own credential; the replica's backup queries prove it through a challenge, so members and replica must run the same release. It is read from the environment only (`secrets.env` on a deployed node): it is a secret, and a set `-Dcore.auth.credential` (any value) refuses the start, since a property would put it on the process command line |
| `CORE_NODE_PORT` | computed: `CLUSTER_PORT_BASE + node id x CLUSTER_PORT_STRIDE + 6` | HTTP probe port (`/health`, `/ready`, `/metrics`, `/state-check`): the same on every host at stride 0. Optional; a value that disagrees with the computed port refuses the boot |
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
`oe-tail-repairs.log`. A journal's end is cut only when the log writes it again ("A power loss and the journals" below);
any other cut of the money journal or the order journal is refused (`HOST_RESTART_CUT_UNSUPPORTED_KIND`, reseed the member).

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

An error can also come back with other numbers in its text each time, or with other errors in between. Such errors count
by kind: the type and the message without the numbers, and the place that raised it. A kind that comes at least 200
times within 30 seconds, and all through them, is a loop: the member logs one `CRITICAL` line that names the kind,
`core_aeron_error_loop` is 1, and the detail line of `/health` and `/ready` has `aeron-error-loop:` with the type and the
count. This lasts until fewer than 100 are left in the last 30 seconds. A member that was not ready at any time in the
30 seconds ends with exit 2, as after 200 consecutive identical errors; a ready one stays up.

Aeron also keeps each distinct error in a buffer of its own in the mark files, 1 MB each, and prints an error with its
stack trace once that buffer is full. The member turns this printing off (`aeron.fallback.logger=no_op`, whatever the
start sets): its log has every error of the member itself. The buffers can fill with what clients sent, so read the
log and `core_aeron_errors_total`, not the buffers.

A member never runs on without one of its agents (archive, consensus module, service container, media driver, journal
writer). A Java `Error` in one of them, an `OutOfMemoryError` for example, halts the process at once with exit 4 and
one line naming the agent and the error; nothing is closed first. An agent whose thread ends for any other reason is a fatal
fault (exit 1). The deploy units restart both.

Nor does it run on with a journal that is stuck. The service thread writes every record of the money journal and the
order journal into a ring in memory, and waits when the ring is full; it never drops one. While the journal writer takes
records, however slowly, it waits as long as needed. When the ring is full and the writer has taken nothing for 30
seconds the member exits 1 with `MONEY JOURNAL STUCK` or `ORDER JOURNAL STUCK` in its last lines: a blocked leader keeps its
heartbeats, so without this no other member would take over. The restart writes the missing records again from the log.
If the cause is still there (a full disk), it exits again after the same time, and the units' backoff bounds the rate.

A snapshot waits for both journals. A restart replays the log from the newest snapshot on, so a journal record from
before it that is not in the archive could never be written again. A member therefore starts writing a snapshot only
once its archive has recorded every journal record from before it; the wait shows
in `core_snapshot_last_journal_wait_seconds` and `core_snapshot_max_journal_wait_seconds`. When the archive has recorded
nothing for 30 seconds the member exits 1 with `MONEY JOURNAL STUCK AT A SNAPSHOT` or `ORDER JOURNAL STUCK AT A SNAPSHOT`, and
at once with `INCOMPLETE AT A SNAPSHOT` when a record can no longer reach the archive. It has no snapshot at that position
then; the restart replays from the one before and writes the records again. This holds for the snapshot of a cluster shutdown too:
that member stops with exit 1 instead of 0.

`core_money_journal_recording_stalled_seconds` and `core_order_journal_recording_stalled_seconds` name how long records
of each journal have waited while this member's archive recorded nothing, from the first record on, and are 0 while none
waits: alarm on them at 5 seconds, on every member. They rise long before a ring is full or a snapshot comes. When they
rise on every member, on full disks for example, act before the next snapshot: all members would stop at it.

Recorded means that the member's archive has written the record. At `ARCHIVE_FILE_SYNC_LEVEL` 1 or 2 it is then on the
disk; at level 0 it is in the operating system's page cache: it outlives the process, and a power loss or a kernel crash can
lose it, while a snapshot taken after it may survive. The log after that snapshot does not bring the record back. So
after a restore a member compares its money journal with the restored state, before it applies anything. When its newest
record is below the restored `journalSeq` it exits 78 with `FATAL MONEY JOURNAL HOLE`, the missing numbers and what to do:

1. Go back to an older state: `java -cp core-cluster.jar io.aeron.cluster.ClusterTool <cluster directory>
   invalidate-latest-snapshot`, then start. The replay from the older snapshot, or from the start of the log, writes the
   records again. The refusal says whether this member can: it needs an older complete snapshot that its log still reaches
   (or a log that starts at 0), and a log that reaches the newest snapshot. A log that ends below it has lost entries only
   that snapshot holds; never invalidate it then.
2. Reseed the member, its cluster and archive directories together, from a healthy member.
3. Only when neither is possible on any member (one power loss of a server that carries all of them can do that), and only
   when the money database already holds the records: start the member with `MONEY_JOURNAL_ACCEPT_HOLE=<first>-<last>`, the
   value its own refusal names. It is right when `SELECT MAX(journal_seq) FROM money_journal` is `<last>` or more; run the
   money check right after the start, before the exchange opens, and it must be exact. The hole can differ from member to
   member.

`MONEY_JOURNAL_ACCEPT_HOLE` lets a member run with exactly that hole below exactly that restored state. Another range, a
second hole or a hole that is not there (it was healed) refuses with 78. Every start says `MONEY JOURNAL HOLE` for each hole
in the retained journal, with the setting or without it, and `core_money_journal_hole_records` counts the missing records
(-1: not readable). The setting is needed until newer records follow the hole in the archive; remove it then. The money
projector goes on when its high-water is at `<last>` or above, and parks with `GAP` at the first record after the hole when it
is below: those records must first be read from a journal that holds them.

In `SNAPSHOT_MODE=shadow` a member does the first of these itself: when a journal, the money journal or the order journal,
ends below the image at its snapshot, it replays its log from an older image or from its start, which writes the records
again. Only without such a replay does it take the image, and then the money journal refuses as above and the order journal
declares its hole. A replay that was cut off counts by what it left: its recording is named for the record it began with, so
the journal ends there, also when that recording is empty.

A journal must also be of the state's history. A member applies only what its own archive has recorded of the log, and
every journal record carries its log position, so on a member that was stopped, killed or upgraded no record lies above the
end of its log. When the restored state does (another member's snapshot copied here, a newer shadow) and a journal holds
records from above that end up to the state's number, nothing on the disk shows whether the cluster kept those records or
gave their numbers other content:

- In `SNAPSHOT_MODE=shadow` the newer shadow is left, and the member restores an older image and replays its own log. The new
  recording replaces the records in question. `core_skip_refused_by_journals_total` counts it.
- Without an older image, or with a full snapshot, the member exits 78 with `FATAL JOURNAL OF ANOTHER HISTORY`. The line names
  both folders, the journal, the record numbers, where the log ends and where the state is. While a majority of the other
  members runs, go back to an older snapshot, as above, until the newest one is at or below the end of the log; or reseed the
  member. Never invalidate the snapshot while no other member runs. No setting accepts such a journal: Aeron does not join a
  log that ends below the state, so the member would not run with one either.

The rule is the same for the order journal. A host restart that shortened the log below the member's own newest snapshot is
refused before that, by the archive boot (`HOST_RESTART_CUT_BELOW_SNAPSHOT`).

A member whose archive holds no money record at all runs, and its journal starts above the restored state: that is a
member restored from a snapshot it did not journal. A tail that cannot be read proves nothing: the member runs, says so
in its log and counts it in `core_money_journal_tail_unreadable_total`. The order journal is compared in the same way,
and its hole is declared, not refused ("Order journal" below).

Nor does it run on with an archive that no longer records the cluster log. A leader commits nothing that its own archive
has not recorded, and keeps its heartbeats, so with a write that never returns the exchange would stand still behind it.
A follower in that state holds nobody: the log does not wait for its slowest follower (maximum flow control, in both
driver modes). But once its receiver window for the log is full (`TRANSPORT_LOG_RCV_WINDOW`) it loses the log, and it cannot
join again while the recording does not end. A member on which log data waits while its archive records nothing therefore
exits 1 with `CLUSTER LOG RECORDING STUCK`, also after it lost the log, and its restart catches up.

The limit is 30 seconds, and 10 seconds for a follower the others can do without: the leader has committed more than
this follower has recorded. The leader, the member of a single-member cluster and a follower whose record the quorum
needs keep the 30 seconds: the exit of the first costs an election, that of the others frees nobody. So does a member
that has not been level with the leader since its start, so that a slow catch-up is not started over. When a
leader ends, the exchange goes on after the election; client sessions end after 10 seconds without the exchange, so
clients may have to connect again. When both followers are stuck, on one slow
disk, nothing is committed whether they run or not; they exit, and the exchange goes on when one of them is back.

An idle cluster, a slow disk that still writes and a member that catches up never trigger it. A pause longer than the
limit does, whatever its reason; the member is back after its restart. `core_cluster_log_recording_stalled_seconds`
names the time already waited and is 0 while the archive records or nothing waits: alarm on it at 5 seconds, on every
member. `/health` and `/ready` do not change before the exit. Time in which the member could not look at the recording
counts in the metric, never to the exit.

#### A power loss and the journals

The common case: the power goes, the log is whole, and a journal lost its last page, which begins inside a record. The member
starts by itself. The archive boot cuts the torn record, and the member writes what was lost again, because the journals are
derived from the log: a member restores a state, whose last numbers are S (`journalSeq` for the money journal, `eventSeq` for
the order journal), and replays its log from there. That replay writes every record above S, before the member runs and after
it, with the numbers and bytes the records had. The new recording is named from S + 1, and from that number on readers ask no
older one.

| Restore | S | Written again | Not written again |
|---|---|---|---|
| full image, shadow at the snapshot (`EQUAL`) | the newest snapshot | above S | up to S |
| shadow above the snapshot (`SKIP`) | that shadow | above S | up to S |
| older shadow (`TAIL`) | that shadow | above S, the records up to the snapshot too | up to S |
| the whole log, no snapshot | 0 | all | none |

So a cut needs a journal that still reaches S and a log that holds everything above S. The member checks both and stops with
78 when one is false:

1. Before the cut: the torn record is the last thing in the newest recording of that journal (after a hole in the middle
   nothing is cut), and the log does not end below the newest snapshot. A full image is on the disk with its numbers, so the
   journal is compared with it too. The bytes to be cut are copied to `<archive>/oe-journal-cut/` and synced; without the copy
   there is no cut. Each journal gets one attempt.
2. After the cut, when the state is loaded and before anything is replayed: a journal that ends below S stops the member with
   `FATAL JOURNAL CUT BELOW THE STATE` and what to do. This holds for the order journal too, whose other holes are declared.
   A mark in the same folder keeps this comparison open across a kill.

Every cut is one ERROR line, `[JOURNAL-CUT] CUT journal=<money|order> recording= position= bytes= last_record= copy=`, and
counts in `core_journal_cuts_total{journal}` and `core_journal_cut_bytes_total{journal}` (this start's). A cut that is not made
says why in `[JOURNAL-CUT] REFUSED journal=<money|order>`. The copies are small and are never deleted by the member.

When **all** servers lose their power together, the end of the log itself can be lost on every one of them. Nothing on the
disks shows that: a log that lost whole pages at its end looks like a shorter log. Then the last movements are gone, and new
ones get their numbers. A projector that had read the lost ones finds other content under a number it knows and parks with
`PAYLOAD_CONFLICT`; a person decides. This is so with and without a cut. It needs `ARCHIVE_FILE_SYNC_LEVEL=0` and a power
loss of all servers within the time the operating system keeps written pages in memory, about 35 seconds with Linux's
defaults (`vm.dirty_expire_centisecs` 3000 and `vm.dirty_writeback_centisecs` 500; from the settings, not measured). Members in
places with separate power avoid it; levels 1 and 2 sync the log.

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
| `RETENTION_OFFBOX` | none, required (profiles `off`) | `required`: the purge never passes this member's off-box watermark (the position up to which the log is durably stored off the cluster's hosts), and a watermark that is missing, invalid, from another cluster or above the commit position holds the whole log until a correct one is set or an operator releases it; in every case for at most `RETENTION_OFFBOX_MAX_HOLD_BYTES`. `report`: evaluated, logged and exported, not applied. `off` with a watermark file present refuses the start |
| `RETENTION_OFFBOX_ALARM_BYTES` | none, required (profiles `2147483648`) | log bytes held for the off-box copy above which every purge pass prints a CRITICAL line; an alarm, not a limit (1048576..1099511627776) |
| `RETENTION_OFFBOX_STALE_MS` | none, required (profiles `3600000`) | age of the watermark file above which every purge pass prints a CRITICAL line; it does not change the floor (1000..604800000) |
| `RETENTION_OFFBOX_MAX_HOLD_BYTES` | none, required under `RETENTION_OFFBOX=required` (profiles `4294967296`) | the most log, in bytes behind the commit position, held for the off-box copy, for the log and both journals; past it the purge goes on and the log without a copy is recorded as a gap (65536..1099511627776, at least one archive segment) |
| `ENGINE_CATCHUP_REFUSALS` | none, required (profiles `3`) | failed catch-up attempts in a row after which a member reads the leader's log start; a member below it exits 1 (1..1000) |
| `ENGINE_CATCHUP_REFUSAL_WAIT_MS` | none, required (profiles `30000`) | the time bound next to the count: catch-up failing this long triggers the same check (1000..3600000) |
| `ENGINE_REJOIN_PEER_WINDOW_MS` | none, required (profiles `10000`) | how long a gap in the evidence of a reachable quorum is bridged before the rejoin watchdog's clock is cleared (1000..600000). Also, with one poll (1 s) on top, how long a follower may wait for the log image of a leader that is gone before it exits 1, so it must exceed `CORE_LEADER_HEARTBEAT_TIMEOUT_MS` or the boot refuses; keep it at or above the driver's publication connection timeout. `ENGINE_REJOIN_WAIT_MS` must exceed it or the boot refuses |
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

`release`, `show` and `clear` are the other commands; the file format, the states and the exit codes are in the cluster-kit README. A lost, invalid or foreign watermark, or one above the member's commit position, holds the log until a correct `set`, an operator's `release`, or the limit `RETENTION_OFFBOX_MAX_HOLD_BYTES`: an unreachable store costs history off the hosts, never a disk. Log purged without a copy is a gap, recorded in `<clusterDir>/retention/offbox-gaps` (`OffBoxWatermarkTool gaps --cluster-dir <dir>`). `/ready` stays 200 while a member holds; `/health` names the hold and an open gap after `log-pruner:`, as it does a pruner that ended. A purge pass prints a CRITICAL line, and the gauges are `core_retention_offbox_max_hold_bytes`, `core_retention_offbox_behind_bytes`, `core_retention_offbox_gaps`, `core_retention_offbox_gap_open`, `core_retention_log_bytes`, `core_retention_pruner_wake_age_ms`, `core_retention_offbox_mode`, `core_retention_offbox_state`, `core_retention_offbox_position_bytes`, `core_retention_offbox_held_bytes`, `core_retention_offbox_age_ms` and `core_retention_offbox_released_bytes`. The file must carry `engine=core`, the member's cluster id and the genesis id of its recorded `CoreConfig`; a member that has not adopted a genesis yet is unbound and holds.

Turn it on only when every member runs a build that knows the setting: write the watermark on every member, then restart each with `RETENTION_OFFBOX=required`. To turn it off, `clear` the file on the member and restart with `off`; `off` with a file present refuses the start (exit 1).

#### Names of the journal recordings

Every start of a member opens a new recording of the money journal and of the order journal, as soon as the state is loaded and before the member applies anything, so it is there, and empty, on a member that has nothing to write. Its channel carries an alias that says where it starts: `cmj.v1.s<first journalSeq>.g<genesisId>` for the money journal, `coj.v1.s<first eventSeq>.g<genesisId>` for the order journal. The genesis is 0 only while the member knows none, and then the start is 1. The archive keeps the alias in the recording's original channel; a purge does not change it. A member whose first record does not fit the name exits 1 with `MONEY JOURNAL NUMBER MISMATCH` or `ORDER JOURNAL NUMBER MISMATCH` and writes nothing.

A member that lost the end of its log goes on from an earlier state and writes numbers again that an older recording of its own already holds, with other content. So a reader takes an older recording only up to the start of the newer one, and for every number it asks the newest recording that starts at or below it, also when that one lacks the number (`JournalRecordings` in `core-common`; the member's own tail reads, the restore rule and the money projector all use it). A reader does not read a member whose newest recording is stopped, since a member that is down may have lost the end of its log and not said so yet; whose recordings name two geneses; or one of whose recordings has no such name. The money projector also does not read a member whose recordings name another genesis than its `PROJECTOR_CORE_GENESIS_ID`. In each of these cases it goes on from another member and shows the reason as `waits=[...]` in its status line.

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
6. `JOURNAL_RETENTION_MONEY` stays at `report` until it is confirmed on the installation that a genesis wipes the member's archive directory: the money journal's records carry no epoch, and the retention does not compare the genesis in the recordings' names.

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

Every restore reads the money journal's tail (and, after the image is loaded, the order journal's), and while the newest snapshot is a stub the housekeeping reads it periodically. Each read replays up to one journal term of every recording through a replay publication in the media driver's directory, which stays there for a few seconds after the replay (the driver's publication linger, 5 s by default). The readers of one member share one budget, so many recordings (retention off, many restarts) cannot fill a small `/dev/shm` at boot:

| variable | default | meaning |
|---|---|---|
| `JOURNAL_TAIL_READ_BUDGET_BYTES` | `33554432` | bytes the tail readers may replay per window (65536..2^40); 8 terms of the 4m journal term. A window grants its budget, or one replay above it as its first. With the window longer than the linger, the worst-case transient is `2 * max(budget, journal term)`: 64 MiB with the defaults |
| `JOURNAL_TAIL_READ_WINDOW_MS` | `10000` | the budget's window (100..3600000); keep it above the driver's publication linger |
| `JOURNAL_TAIL_RESTORE_BUDGET_MS` | `300000` | how long one restore may read the money journal's tail over every attempt (1000..86400000): an attempt that runs out of `SHADOW_LOAD_TIMEOUT_MS` after it made progress is read again and resumes where it stopped, so a restore reaches what the housekeeping reaches over several periods |

A read whose deadline passes while it waits is unknown and the SKIP is not taken. `core_journal_tail_read_ms` is the last read's duration (a restore's over all its attempts), `core_journal_tail_read_retries_total` the restore's attempts after the first, `core_journal_tail_budget_bytes_total` and `core_journal_tail_budget_wait_ms_total` what the budget granted and how long readers waited; the restore prints `[restore] money journal tail ... read_ms= attempts= replayed_bytes=`. At the defaults a window holds about 8 first looks of a full term, so a restore reads about 240 recordings with full last terms in `JOURNAL_TAIL_RESTORE_BUDGET_MS`, more when their last terms are partly filled.

### Order journal

Every member records one 240-byte record per order event (schema id 5, version 2, `core-common/src/main/resources/sbe/order-journal-schema.xml`) on stream 4102 in its own archive: journalSeq equals the event sequence, the epoch is the recorded CoreConfig genesis id, and each fill names its ME record. History readers follow it over the archive; the engine writes it after the event is applied, through a ring and a writer agent, so the service thread never waits on the archive while the ring has room.

| variable | default | meaning |
|---|---|---|
| `CORE_ORDER_JOURNAL_RING_BYTES` | `16777216` | the ring between the service thread and the writer (at least 2048) |
| `CORE_ORDER_JOURNAL_TERM_LENGTH` | `4m` | term length of the journal publication |
| `CORE_ORDER_JOURNAL_RING_ALARM_PCT`, `CORE_ORDER_JOURNAL_RING_ALARM_MS` | `50`, `5000` | readiness closes while, for the ALARM_MS, the ring stays above PCT full, or records wait and the archive-confirmed `recordedSeq` does not move. `PCT=100` switches off only the fill alarm |
| `CORE_ORDER_JOURNAL_STALL_LOG_MS`, `CORE_ORDER_JOURNAL_WRITER_IDLE_MAX_US` | `1000`, `1000` | stall log interval; the writer's longest idle sleep with `TRANSPORT_IDLE_MODE=backoff` |
| `CORE_ORDER_JOURNAL_CLOSE_DRAIN_MS` | `2000` | a graceful stop drains the ring for at most this long; a kill does not drain |
| `CORE_ARCHIVE_MAX_CONCURRENT_REPLAYS` | `10` | the member archive's replay cap |
| `CORE_ARCHIVE_CLUSTER_RESERVED_REPLAYS` | `2` | replays kept free for cluster catch-up; readers' budget is the cap minus this (shown on `/health`). The archive has one cap for all clients, so this is a budget readers hold to, not a slot the archive sets aside |
| `CORE_ARCHIVE_REPLAY_PROBE_STREAM` | `0` | the replay stream whose open replays `core_archive_replays_active` counts (0: the gauge reads -1) |

Restore: a member's own snapshot waits for the journal ("A snapshot waits for both journals" above), so a journal behind the restored state means state from elsewhere (a shadow, another member's snapshot) or lost journal files. A SKIP whose image event sequence the local journal does not hold is abandoned for a path that replays the log; when none exists the SKIP is taken and the hole is declared, because the money state is correct. Holes are declared as `(D,S]` on `/health` and in `core_order_journal_holes_total`; an unreadable tail shows `unknown(,S]` and counts in `core_order_journal_tail_unreadable_total`. Only after a power loss cut the order journal is such a hole a refused start ("A power loss and the journals" above). Hole ranges are kept in memory only, so after another restart at the same snapshot `/health` can read `holes=none` while the gap remains in the archive: a reader finds it by density. A leader whose journal writer stalls stays leader and order entry stops, until the writer goes on or the member ends itself ("Nor does it run on with a journal that is stuck" above).

### Ledger dump

```
java -jar core-bridge.jar dump
```

prints every balance and every open hold of the core as one JSON object, as of one log position (`asOfLogPosition`), while
the exchange runs. It needs an ADMIN or TOOL key with `users=*`; the settings are those of `order-dump`.

The core answers in pages (`RequestLedgerPage`), each inside one log entry, so orders go on between two pages. The tool first
reads every user in pages of 4096 rows. Then it asks once for every user whose balances or holds changed since the first
page, each with all their rows, and puts those in place of what it had. When the changes do not fit one answer (65536 rows, and
up to 262144 in later rounds) it reads them in the same way again, over the shorter time they took. The answer that ends it
is one log entry, so the result is exactly the ledger at that entry. A page ends between two users; one user with more than
262144 balances and holds cannot be read and is named.

`ledgerChangedAt` is the position of the last entry that changed a balance or a hold: two dumps with the same value saw no
money move between them. After a member restarted it can differ without a movement.

Exit codes: 0 printed; 1 no active external media driver; 3 no page came within 30 s; 4 the core refused; 5 pages came, but
money moved faster than it could be read for 30 s (read again); 78 a refused setting.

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
frame is still the user's own cancel. For an order that is not quarantined the exit is refused (`NOT_OPEN`), at any time: an operator cancels such an order with another command, `AdminCancelOrder` (see Opening for cancels only), which in turn refuses a quarantined one. While a create or an amend of the order is in flight the cancel waits for its answer.
The order stays quarantined until it ends, so when the engine refuses the cancel, a second exit (a new request id) is
accepted. The core ends an order itself only when it cannot trade: a stop that never fired, or an iceberg whose slice is filled
and whose next one was not sent; during a start check it ends after the opening. An order whose create the engine answered with CONFLICT may have a leg the core does not know:
that exit is refused with `ME_UNKNOWN_LEG` and changes nothing.

A cancel that was accepted and then refused by the match engine (`core_order_cancel_refused_total`) leaves the order live with
its hold, and every later cancel is only answered with `PENDING_CANCEL`. A working match engine never refuses the cancel of an
order it has. The way out is `quarantine-order`, then `quarantine-exit`, which sends a new cancel. It frees the hold when the
match engine still has the order.

#### An order the match engine does not have any more

When an operator skipped the entry with an order's end (see Leaving a halt), the match engine answers every cancel of that
order with `UNKNOWN_LEG`, and the hold stays locked. The skipped entry may have been a fill: then a part of the hold is owed to
the other side. The core cannot know that, and **`quarantine-exit` alone never judges it**. So it ends such an order only when an
exit asked for the cancel and the account is locked against withdrawals and new orders when the answer comes. In this order:

1. Lock the account with `account-lock <userId> withdrawals,orders <reason>`. After a skipped fill both users are locked since
   before the skip (see Skipping an entry).
2. `quarantine-order <orderId>`.
3. `quarantine-exit <userId> <orderId>`. The order ends with the reason `ME_UNKNOWN_LEG`, and the whole rest of its hold is
   available again, under the lock.
4. Compare the order with the match engine's journal for that order and leg: what was filled there and is not booked here.
5. Book the difference for each user from an ADMIN session: `Withdraw` (2) what the user gave, `Deposit` (1) what the user got.
   Each needs a request id of its own, never 0/0. Write it down with the reason: the money journal does not say who sent a
   record, so the correction can be found again only by that id or by its journal number.
6. Unlock the account with `account-unlock <userId> <userId again>`.

If something is missing at the answer, the order stays quarantined with its hold, every member writes an
`ORDER WITHOUT A LEG:` line, and an `OrderFault` (113) goes out with kind `SETTLE`, trade id 0 and a **code, not money**, in
`amount`. The codes add up:

| code | missing |
|---|---|
| 1 | no exit asked for this cancel. The owner's cancel was on its way when the order was quarantined |
| 2 | withdrawals are not blocked |
| 4 | new orders are not blocked |

Every refused cancel uses the exit up: do what was missing and send a new exit with a new request id. An exit whose cancel has
no answer yet releases nothing, however long that takes, and it stays in a snapshot.

The tool prints the request and the whole answer, waits until the order left the book, and exits 5 when it did not within a
minute. After "no answer" (exit 3), repeat it with the printed request id. Its driver, address and credential settings are
those of `order-dump` (`COREDUMP_DRIVER_MODE`, `AERON_DIR`, `BRIDGE_CORE_*`, `CORE_AUTH_CREDENTIAL`).

`core_order_quarantined` counts the live ones (alarm on it when it stays above zero for 5 minutes),
`core_quarantine_exits_total{result="sent|waiting|ended|duplicate|refused"}` what each node answered; every exit is one
`QUARANTINE EXIT:` log line on each member.

### Start check

A log entry can be lost when the whole core stops at once: what no member had on disk yet is gone. The match engine and the money database may still have them. So after a new leader took over, the core does not take orders, withdrawals or deposits until it knows that it is not older than they are.

Every leader change after the genesis opens a check. When the new leader was already running through an earlier leader change it lost nothing, and it closes its check at once with an entry of its own; a leader change of a running core costs a few milliseconds. When it came from its own disk the check waits for two answers, each repeated every second, and then for an operator:

- match: the forwarder reports how far the match engine's journal goes. The part passes when the core has read that far without finding something it does not know.
- money: the money projector reports the highest movement its database holds from before the check. The part passes when the core has written that movement too. It does not apply while the money journal is off.
- operator: nothing answers it. The answers show what the match engine and the money database had seen; an order or a cancel that reached neither can still be missing. So after a stop of the whole core a person looks at what happened and opens the exchange with one command (see Opening after the whole core stopped). The pass is refused while another part is open.

While a check is open, a new order, an amend and a withdrawal are refused with `START_CHECK` (try again), and stops do not trigger. A deposit is refused with it until the money part has passed. While only the operator is missing, deposits are taken again and withdrawals still wait. Cancels, the feed and queries go on. An order that waits in the core (a stop that did not fire, an iceberg between two slices) may have been sent in the lost part, so its cancel or expiry is accepted (the answer is `PENDING_CANCEL`) but the order and its hold stay; it ends within a second of the opening, also in a quiet or halted market, and before any stop fires. After `CORE_BEHIND` it stays. The metrics `core_start_checks_open` and `core_start_check_open_parts` (1 match, 2 money, 4 the operator, which is there as long as a check is open) say what is missing.

If the match or the money part cannot answer, an operator passes it with `start-check-pass` (see Leaving a halt; on the wire `StartCheckPass`, which names the check and the part). A part that answered and is older than the other side cannot be passed. The core also keeps the highest head the match engine ever reported above what the feed has read, across leader changes and in the snapshot, until the feed gets there. While it stands, no answer ends the match part and an ordinary pass is refused with `START_CHECK`; such a report also takes back a pass that was given before it. Only a pass that names exactly that head is accepted: the operator states that the entries up to it will never be read, the core keeps the statement, and the trades in those entries are missing in the books. An answer or a pass counts for the newest check only; a ninth open check takes the place of the eighth. If the match engine is older than the core the gate says `MATCH_BEHIND`; that ends by itself when the match engine answers with a higher head.

If the core is older, the exchange closes with `CORE_BEHIND`, for good: the feed stops before the entry that proved it, withdrawals are refused, deposits too when the money database is ahead, customers can still cancel, and this release has no command that leaves the state. `core_behind_cause` says what proved it: 1 an order this core does not know, 2 a command of a known order that this core has not sent (seen by its outcome, which has a higher number than the last one sent or the same number and another kind, or by a trade on a leg no command of this core can have made), 3 a money database that is ahead, 4 a market of the match engine that this core does not have, or has with another row.

The detail line of `/health` and `/ready` then says `exchange=core-behind cause=<n>` with the number of `core_behind_cause`, on every member and after a restore too; a held or sealed exchange keeps `exchange=held` or `exchange=sealed` and ends with `coreBehind=<n>`. Both answers stay 200: the member serves, and customers can still cancel through it.

**Deposits wait for the money part.** Every booking takes the next number of the money journal. A database that is ahead already has other movements under those numbers, so a deposit booked before its answer could give one number two contents. The core refuses it instead: nothing is booked, no number is taken and the request id is not remembered, so the sender sends the same request again.

| When | Answer to a new deposit | It ends |
|---|---|---|
| a check is open and its money part has not passed | `DepositReject` `START_CHECK` | when the projector answers for every open check, when the leader closes its own check (an ordinary leader change), or when an operator passes the money part |
| the money database is ahead of this core | `DepositReject` `CORE_BEHIND` | never: no pass and no later answer ends it |

- A deposit that was booked before still gets its old answer, and another content under its request id still gets `REQUEST_ID_MISMATCH`.
- Before the genesis no check opens, so the first deposits of a new exchange need no database. With the money journal off no number is taken, and deposits do not wait. The core refuses `set-money-journal off` once the journal has a record (`core_money_journal_off_refused_total`): a movement made while it is off would be in no record.
- An exchange that stopped as a whole and has no running projector takes no deposit until the projector runs or an operator passes the money part. The operator's own pass comes after that, and orders and withdrawals wait for it.
- Trades of the match feed go on while a check is open and take numbers too. When the database then turns out to be ahead, such a number can exist twice. That answer closes this exchange for good. The projector then parks with `PAYLOAD_CONFLICT`; in that case the line is expected, and nothing in the database is to be repaired by hand.
- When the match engine proved the loss first, the money part alone decides about deposits: they are taken once the database has answered that it is not ahead.
- `/health` says `deposits wait: START_CHECK of term N, ...` or `deposits wait: CORE_BEHIND, ...`, the log of a live member `[DEPOSITS] deposits wait: ...` and `[DEPOSITS] taken again: they waited N ms of log time`. `core_deposits_wait` is 0, 1 (start check) or 2 (core behind). Alert when it is 2, or 1 for longer than a minute.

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
- `core_match_clock_ahead_min_seconds` and `core_match_clock_ahead_max_seconds` say how far the match clock is ahead, at least and at most, from the creates answered in the last full 10 seconds of log time. They have no sample when none was answered. Alert when the least is above, or the most below minus, one second.
- `core_wrongly_late_orders_total` counts orders refused as too late before their 10 seconds had passed in the core, which only a clock can cause. Alert on any increase, and repair the clocks of the hosts. Nothing switches the limit off.
- These three are what one member saw while it was live, not while it replayed its log after a start, and they decide nothing.
- `core_immediate_without_limit_total` counts the creates that trade now or not at all in the match engine and went out without a limit, which only fired stops do. The match engine counts the same as `match_immediate_without_limit_total` when it applies such a create for the first time. If the match engine's number grows faster, the limit is lost on the way. A restarted member counts its replay again, so compare the least growth of the match members with the most of the core members.

### Holding and sealing an exchange

Two ADMIN commands close an exchange: `ExchangeHold` until it is lifted, `ExchangeSeal` for good. A restore id names the hold; 8 to 64 characters of `a-z 0-9 -`, the first a letter or a digit.

- `ExchangeHold` (87) `HOLD` refuses every command that changes a balance, a hold or an order: deposits, withdrawals, creates, amends and cancels. A request id the core already decided still gets its old answer. The trades of commands that were sent before it are booked, because the match engine has made them. No stop fires, no iceberg gets a slice, and nothing expires; the time of the hold does not count for the memory of request ids. A `CoreLimitsSet` that only raises the three bounds is taken, any other is refused.
- `ExchangeHold` `LIFT` ends it. The global gate stays closed with the reason `ADMIN`, so customers can cancel before an operator opens it. What expired during the hold ends in the lift, before a forwarder can ask: a create or amend without an answer, whose order was cancelled or is over, is forgotten at the match engine (`RELEASE_ID`) and not given. The id of a lifted hold cannot hold again.
- `ExchangeSeal` (88) closes a held exchange for good. It names the restore id, a `successorBranch` (an id of the same form), the money journal sequence the sender compared, and what is missing. It is refused with `HOLD_MISMATCH`, `INVALID`, `MONEY_MOVED` or `SEAL_NOT_READY`, judged in this order; `AdminAck.configVersion` of the last one is what is missing. After it nothing moves: the feed is dropped and its cursor stays, and `RequestPendingDispatch` gives nothing, whatever was still pending.

What is missing, in bits: 1 a command without an answer, 2 a release without a confirmation (more trades of an answered command may come), 4 an open start check, or entries of the match journal that were reported and are not read, 8 `CORE_BEHIND`, 16 a stopped feed, 32 the money journal is off. At 0 every trade of every command this core sent is in the money journal.

A command refused by a hold gets `EXCHANGE_HELD`: nothing was recorded, and the client may send it again after the hold. `EXCHANGE_SEALED` is final. `RequestExchangeHold` (89) asks for the state (`ExchangeHoldState` 124), which is also broadcast at every change. Every member shows its own state at the end of the readiness detail (`exchange=open`, `held` or `sealed`, with the ids, log positions and the money sequence) and in `core_exchange_hold_state` and `core_exchange_hold_missing`.

### Locking one account

`SetAccountLock` (79, ADMIN) sets the whole lock of one account: `blockWithdrawals`, `blockNewOrders`, both, or neither, which unlocks it. A block needs a reason (`UNSETTLED_DEBT`, `SUSPECTED_ABUSE`, `OPERATOR`), and a reason needs a block.

- Blocked withdrawals: a `Withdraw` gets `ACCOUNT_LOCKED` before the balance is read. A repeat of a withdrawal that was accepted before keeps its answer.
- Blocked new orders: creates and amends, also an amend to a smaller quantity, get `ACCOUNT_LOCKED`. Cancels are taken. An amend that was accepted before the lock still takes effect when the match engine answers it. Resting orders stay and may fill, and a resting stop may still fire: whoever wants them gone cancels them. Block both when the customer must not move value away, because an order can also give it to another account.
- A correction is booked under the lock: a `Withdraw` from an ADMIN session passes it. Everything else of a withdrawal stays (only the free balance, never a hold, never below zero), and it needs a request id (else `MISSING_REQUEST_ID`). Each one is an `ADMIN WITHDRAW through the account lock:` line on every member. The exchange takes back the cover of a shortfall the same way. Never send a customer's withdrawal with an ADMIN key.
- The lock refuses no deposit. A refused command records nothing, so the same request id works after the unlock.
- The command names `expectedLockVersion`, the `lockVersion` the decision was made on (0 for an account that was never locked). `AdminAck.configVersion` is the version after it. The last request repeated is `DUPLICATE`. A command that names another version is `STALE` and changes nothing, so a late repeat never undoes a newer decision.
- A user without an account is refused with `UNKNOWN_USER`; a value outside its enum or a missing request id with `INVALID`.
- A held exchange takes a lock, so the accounts are decided before it opens. A sealed one does not.
- A start check that opens after the seal stays open: `start-check-pass` is refused with `EXCHANGE_SEALED`, as every other record. Nothing waits for it, a sealed exchange never opens again.

Two commands of the core-bridge jar set the lock with an ADMIN key, with the settings of `order-dump`:

```
java -jar core-bridge.jar account-lock <userId> withdrawals|orders|withdrawals,orders UNSETTLED_DEBT|SUSPECTED_ABUSE|OPERATOR
java -jar core-bridge.jar account-unlock <userId> <userId again> [withdrawals|orders]
```

Each reads the lock first and prints it (`before:`), sends the new one with the version it read, and reads it again (`after:`). An account that is like that already is a success and nothing is sent. `account-lock` never takes a block away: for an account that is blocked for more it sends nothing. `account-unlock` without a third word takes both blocks away; with one, the other block stays with its reason. Exit codes: 0 done and read back, or nothing to do; 1 no active external media driver; 3 no answer (after the request was printed it is not known whether the core took it: repeat the command); 4 the core refused, `STALE` when somebody else changed the lock in between; 5 taken, but the state afterwards does not show it; 6 nothing was sent, no such account or a block would have gone; 64 a wrong command line; 78 a refused setting.

Every member writes an `ACCOUNT LOCK of user` line for each lock that was taken, also one that did not come from these commands, with the reason, the version, the request id and what was blocked before.

What each key can do with the account while it is locked:

| session class | `Withdraw`, withdrawals blocked | `Deposit` | new order or amend, new orders blocked | cancel |
|---|---|---|---|---|
| GATEWAY | not its command | not its command | `ACCOUNT_LOCKED` | taken |
| TREASURY | `ACCOUNT_LOCKED` | taken | not its command | not its command |
| TOOL | `ACCOUNT_LOCKED` | taken | not its command | not its command |
| ADMIN | **taken**, with a request id | taken | not its command | `quarantine-exit` and `AdminCancelOrder` |

The lock does not stop fills of resting orders, a stop that fires, or an amend accepted before it.

`UserBalances` (117) shows the lock of the user, and `core_accounts_locked` how many accounts are locked. There is no list of them. The lock is part of the replicated state and of the snapshot.

### Opening for cancels only

A core that starts again has commands the match engine never answered, and gives them to the forwarder at once: a crossing order trades before an operator has opened anything. With the gate reason `CANCELS_ONLY` it does not. An ADMIN session sets it with `OrderEntryGate` (73), `SUSPENDED`, market 0. The core takes it only while a start check is open and the match engine has not answered yet (else `INVALID`), so set it before the forwarder starts. It stays over restarts and leader changes; an ordinary `OPEN` ends it. The operator's pass of the start check comes before that `OPEN`.

While it is set, `RequestPendingDispatch` gives no create and no amend; cancels and releases it gives. They keep their place, and a forwarder that asks from 0 after the opening gets each exactly as it was minted, except one that expired by then. New orders and amends are refused with `GATE_CLOSED`, no stop fires, no iceberg gets a slice. Deposits and withdrawals work.

A customer can cancel. If the create or the amend of the order has no answer, the core cannot know whether the match engine has it. So it first tells the match engine to forget that command (`RELEASE_ID`). The order ends when the confirmation is there and the command still has no answer: whatever the command did stands before the confirmation in the journal of the match engine. Until then the answer is `PENDING_CANCEL` and the hold stays. An expiry goes the same way. A command that is to be forgotten is never given again, also after the opening.

An operator can cancel a user's order too, with `AdminCancelOrder` (90, ADMIN): the owner's user id, the order id and a request id. It goes the way of the user's own cancel, with the same answers, and only while the global gate has `CANCELS_ONLY` (else `NOT_CANCELS_ONLY`, 63). `PENDING_CANCEL` says that the cancel was taken; the order ended when its `CANCELLED` event is there, with the reason `CANCELLED_BY_ADMIN` (62). An order whose user had already asked for the cancel ends as the user's cancel, and one the match engine filled first ends filled. An order with a time limit (GTD, IOC, FOK) can end `EXPIRED` without a reason when its time came first. The request id is remembered under the owner: a repeat never cancels twice and keeps its answer after the opening. A request id is not remembered when a cancel of that order was on its way already: the answer is `PENDING_CANCEL` too, and after the opening the same id gets `NOT_CANCELS_ONLY`. A held exchange refuses it (`EXCHANGE_HELD`) as it refuses the user's cancel, because another exchange may already have the order. Every answer is one `ADMIN CANCEL:` log line on each member.

This rests on one property of the match engine: **a command id that was released before it was seen is never executed**, also after a snapshot, a restart, and after its memory of released ids was merged.

`core_dispatch_withheld` counts the creates and amends that are kept back. A confirmation for a command without an answer, of a release this core did not send, proves that a part of the log is lost (`CORE_BEHIND`, cause 2).

### Adding a market while running

An ADMIN session adds one market with `AddMarket` (78): the market's row, up to two new assets, its first risk record and one example order that has to pass the row and the limits. It names the genesis and the config version it expects. The market takes the next market id, new assets the next asset ids, up to 64 of each. The answer is an `AdminAck`:

- `ACCEPTED`: the row is recorded, the config version is one higher, and the money journal has a record of the market.
- `DUPLICATE`: this market and these assets are recorded with the same rows. The risk record is not compared.
- `STALE`: another config version is recorded; the ack names it.
- `REJECTED` `INVALID`: the genesis is another one, the money journal is off, or the rows do not fit (the log line says which). `GATE_CLOSED`: the exchange was never opened, so its catalog is still the genesis. `START_CHECK`, `MATCH_BEHIND`, `CORE_BEHIND`, `ME_LANE_INACTIVE` and `FEED_HALTED`: the core waits or its feed stands.

The market starts closed with the gate reasons `BOOK_PENDING` and `ADMIN`. `BOOK_PENDING` ends only when the match engine reports the market's book with the same row (`MeMarketAdded` 69); until then an OPEN of the market is refused with `BOOK_NOT_READY`, and an OPEN of the whole exchange leaves the reason in place. After that an operator opens the market. When the match engine reports a market the core does not wait for, or one with another row, a recorded market is closed with `BOOK_PENDING` and `ADMIN`, also when it was open; the log names both rows and `core_feed_market_mismatch_total` rises; the other markets go on. A later report with the right row ends `BOOK_PENDING` only, so the market opens again by an operator's OPEN and never by itself. While a start check is open, a report of an unknown market or of another row closes the exchange with `CORE_BEHIND`.

When the feed itself refuses a report (`SOURCE_SCHEMA`), it stops. An operator who skips that entry with `FeedLatchClear` (76) closes the market it was about for good: the match engine reports a book once, so `BOOK_PENDING` never ends. The other markets go on after an OPEN of the whole exchange with the reason `BRIDGE_HALT`.

### Leaving a halt

Two halts wait for an operator: a match journal entry the core refused or cannot read (the feed stops at it), and the start
check, for its last part and for one that does not answer. An operator ends them with an ADMIN key, in two steps:

```
java -jar core-bridge.jar feed-latch-clear                    # shows, changes nothing
java -jar core-bridge.jar feed-latch-clear <confirmation> [--accounts-locked=<user>,<user>|none]
java -jar core-bridge.jar start-check-pass
java -jar core-bridge.jar start-check-pass <confirmation>
```

The first form reads the core (`RequestHaltState`) and prints its state, the `choices` and, under `refused`, what has no safe
exit and why. Each choice says what it does and has a `confirm` text:

| `confirm` | what it does |
|---|---|
| `skip:<reason>:<journalSeq>:<tradeId>` | skips that one entry **for good**. For a trade, no money ever moves here; when those orders end in the match engine their holds are released, so both users differ from the match engine's record: **lock both accounts before you skip it** (see Skipping an entry). When the entry is the book of an added market, that market never opens. `tradeId` is the next one the core expects, 0 = not a trade. When it is the last entry the match engine reported in a start check, the skip also completes the match part of that check |
| `clear:<reason>:<logPosition>` | clears a halt that names no entry; skips nothing |
| `clear:GAP:<expected>:<seen>` | forgets the open gaps; skips nothing, and the feed stops again when the entry is still missing |
| `pass:MATCH:<term>:<checkTimeUs>`, `pass:MONEY:...` | passes that part of that check. If the core did lose something, nobody is told |
| `pass:OPERATOR:<term>:<checkTimeUs>` | the last part: opens the exchange after the whole core stopped. It is a choice only when the other parts have passed |
| `pass:MATCH:<term>:<checkTimeUs>:never-read:<head>` | the exit for match entries that will never come. The tool prints the number under `type`, and `<head>` has to be replaced by it by hand. The trades in those entries are missing in the books |

The second form takes that text as it is. It reads the state again and sends the command only when a choice still has exactly
that text; then it reads the state once more. The core checks the entry, or the check, a last time by itself.

#### Skipping an entry

A skipped trade leaves two customers with balances that are not theirs, and the hold of an order is free as soon as its end is
read. The order of these steps is what keeps the money here:

1. **Find the accounts.** For a trade this core read and refused (`SETTLE_REFUSED`), every member's `MATCH TRADE REFUSED` line
   names both users and orders. For an entry it cannot read, the match engine's journal does: cluster-tools' `ct-journal-tail`
   with `--from-seq <n> --to-seq <n> --hex` prints the record of every member's journal. The numbers in it are little endian,
   counted from the start of the record: a trade (`template=1`) has the taker's order id at byte 44, the taker's user id at 52,
   the maker's order id at 60 and the maker's user id at 68, the core's order ids at 101 and 109; an order's end (`template=2`)
   has the user id at 40 and the core's order id at 61; a command's outcome (`template=3`) the user id at 48 and the core's
   order id at 56.
2. **Lock both** with `account-lock <userId> withdrawals,orders <reason>`. For an entry that is no trade, lock the account of its
   order.
3. **Skip** with `--accounts-locked=<buyer>,<seller>`. The tool asks the core for each of these accounts and sends nothing
   (exit 6) unless both blocks are there. It cannot check that they are the right accounts. For a trade it always wants two, the same
   user twice when he traded with himself; an entry that is no trade takes one or more, or `none` when it names no account (the match engine's settings, an added market).
4. **Correct** both under the lock, from an ADMIN session, as in steps 4 and 5 of the section on an order the match engine does
   not have any more. An order of theirs that stays open is ended the way that section describes.
5. **Unlock** both with `account-unlock <userId> <userId again>`.

Do not send this command outside the tool: skip only with `feed-latch-clear`, after the accounts are locked.

#### Opening after the whole core stopped

When every core member was down at the same time, the exchange stays closed after the start: orders, amends and withdrawals
get `START_CHECK`, cancels run, and deposits run once the money database has answered. A person opens it:

1. **Did a server lose power or was it reset?** Read `/health` of every core member. "possible loss of acknowledged data"
   there (and `core_archive_host_restart_loss_unacked{archive="core"} 1` in `/metrics`) means that this member's disk may have
   lost its last writes (see Archive boot). When only the processes were stopped or killed, the disk has everything they wrote.
   A member that does not answer counts as one that says it: find out first.
2. **Look at the check.** `java -jar core-bridge.jar start-check-pass` changes nothing. When the match and the money part have
   passed it prints one choice, `pass:OPERATOR:<term>:<checkTimeUs>`. When one is still open, start its service (the forwarder
   or the money projector) and run it again.
3. **Open.** `java -jar core-bridge.jar start-check-pass pass:OPERATOR:<term>:<checkTimeUs>`, with the text as it was printed.

When step 1 found a loss on a majority of the members, orders, cancels and withdrawals of the last moment may be gone although
customers had an answer. The core cannot know them; decide with that in mind, and acknowledge the loss flag afterwards. The pass
counts for the check it names: when the core stops again, the exchange asks again. The leader change of a running core needs none
of this, with one exception: a new leader that dies before it could close its own check leaves that check open. So an exchange that
waits for this pass is no proof that the whole core stopped. When the match engine gave a new report between step 2 and step 3, the pass is refused with `START_CHECK` or not sent:
repeat step 2.

There is no choice for what is not clear: a core in `CORE_BEHIND`; another match engine epoch (a new genesis); a part whose
answer is older.

When the feed is halted during a start check: end the halt with `feed-latch-clear` first; the feed then reads on, and the
match part passes by itself at the match engine's head. `start-check-pass` is for a part that does not answer, and for the last one.

`/health` names the entries of the match journal that the core knows of and has not read (`match-feed: match journal entries
5 to 8 are missing ...`). They normally arrive. A head that was reported wrongly is left with the `never-read` pass, and the
feed goes on. That pass moves no feed: when the match engine's journal does not have the entries any more and goes on after
them, the feed stops again at its next entry, and then only a newer backup of the core or a new genesis helps.

After `feed-latch-clear` the order entry gate keeps `BRIDGE_HALT` until an ADMIN session opens it (`OrderEntryGate`).

Stdout is one JSON object: `state`, `choices` and `refused`, or for the second form `outcome` (`DONE`, `NOT_SENT`, `REFUSED`,
`UNKNOWN`, `NOT_CONFIRMED`), `accounts` (the locks it read before a skip), `requestId`, `answer` and the state `before` and `after`. Keep it: it is the record of what
was skipped. Every member also writes a `FEED LATCH CLEAR` or `START CHECK` line with the entry or the check and the request
id; for a skip it says whether the entry was a trade, and whether it was refused or could not be read. Exit codes: 0 shown, or done and read back; 1 no active external media driver; 3 no answer (after a command it is not
known whether the core took it: run the first form); 4 the core refused; 5 taken, but the state afterwards does not show it;
6 nothing was sent, no choice has that text now or an account is not locked; 64 a wrong command line; 78 a refused setting. The settings are those of
`order-dump`.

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

The projector applies its own schema at start, before it reads a journal: the migrations packaged in `core-projector.jar` (`db/migration/V001__...sql` to `V008__...sql`), in order, each in its own transaction together with its row in `core_money_schema_migrations` (version, file name, sha256 of the file). Two projectors, or a projector and another applier of the same record, starting at once take turns on one PostgreSQL advisory lock; the second finds the work done. A restart with nothing new applies nothing.

What an install provides: an empty database and the projector's login as its owner (`PROJECTOR_POSTGRES_URL`, `PROJECTOR_POSTGRES_USER`, `PROJECTOR_POSTGRES_PASSWORD`). V002 and V003 create the roles `oe_money_reader` (the gateway's read role) and `oe_history_pruner` (the retention job's role) when they do not exist, which needs CREATEROLE: a login without it needs them created first by a superuser (`CREATE ROLE oe_money_reader NOLOGIN; CREATE ROLE oe_history_pruner NOLOGIN;`). Nothing is applied by hand.

The projector refuses its start with one line, `money-projector FATAL (exit 78): money schema refused: ...`, and changes nothing, when:

- a recorded migration's file name or sha256 differs from the one the jar carries (a file edited after it was applied, or another build);
- the record has a gap, or records a version the jar does not carry (the database is ahead: an older projector over a newer schema; run the newer build);
- the database holds relations of the money schema but no record: it was migrated by hand with `psql`, and which revision of each file ran is unknown, so it is not adopted by guess. Point the projector at an empty database (it rebuilds the history from the journal) or drop those relations;
- the database refuses a migration (V004 and V005 refuse a history projected from a journal of the previous layout or time unit): the migration's transaction rolls back, nothing of it and no record row stays.

Exit 78 is not restarted by the units. A failure a restart may fix (the connection, a lock or statement timeout) rolls back the same way and exits 1.

The money journal is schema 3 version 3: every record carries `logPosition`, the core log position of the entry that produced it, the same on every member. The projector reads versions 2 and 3, which one archive may hold together (it parks with reason VERSION otherwise). The journal holds templates 1 to 4 (opening, deposit, withdrawal, settle) and, from version 3 on, template 5 (a market added to the running core, "Markets added while running" below), each in exactly its block: a foreign schema id, another template, a fragment shorter than its header, or a record with a trailing or a missing byte parks the projector with reason RECORD, naming the stream position the record ends at and the replay session, and nothing past it is projected. No template is known and ignored, and `money_journal.log_position` is NOT NULL. `log_position` is not unique (an epoch row and the movement it engages share one): consumers order by `(log_position, journal_seq)`.

A deposit and a withdrawal also carry `requestIdHigh`/`requestIdLow`, the 128-bit requestId of the Deposit or Withdraw command that applied it. 0/0 only for a command that carried none: an ADMIN or TOOL session (or the in-process trusted dispatch) may omit it, a TREASURY session's 0/0 is refused before the engine, and a GATEWAY session cannot send a Deposit or Withdraw. The core remembers a requestId for `moneyRequestTtlMs` of the limits record. Time in which the cluster did not run does not count: every leadership term gives the remembered requests the whole time since the last log time, after an election of seconds as after an outage of hours. After that, a record found by the user and the requestId proves the request was applied. A record not found proves nothing, in three cases:

- the journal was dark: `SetMoneyJournal` off, or a movement applied before the journal was armed. The core applies it and journals nothing;
- retention removed it: `JOURNAL_RETENTION_MONEY=readers` purges journal records every registered reader has applied, and the projection's age retention (V003) deletes the row; `money_journal_pruned_totals` keeps sums, no requestId;
- the reader lags or is parked: the projection's high-water is below the movement.

A rail adapter that decides from the journal registers as a retention reader (its name in `JOURNAL_RETENTION_REQUIRED_READERS_MONEY`, so the records it has not read are kept). On the projection it reads the retention mark (`money_journal_pruned`) and the high-water (`MAX(journal_seq)` and its `cluster_time_us`) before it concludes "not applied", and concludes it only when all three hold: the journal was armed before the request was sent, retention removed nothing from that time on (the mark's `max_before_us` is at or below the send time, both in epoch microseconds), and the projection has reached a movement whose cluster time is past the last moment the request could have been applied. `(user, requestId)` is unique only within the TTL: a request sent again past it is applied and journaled again, so the adapter reads before it sends again.

The fields were appended inside version 2, so a version 2 deposit or withdrawal of the shorter block (written before them) parks the projector with reason VERSION as well. Migration `V004__money_journal_request_id.sql` (applied by the projector after V003, in one transaction) adds `money_journal.request_id_high` and `request_id_low`, set on every deposit and withdrawal row and NULL on the others (a check holds it, so V004 refuses, and changes nothing on, a database that holds deposit or withdrawal rows projected before the requestId), and an index on `(user_id, request_id_high, request_id_low)` for the rows that carry one. The projector of this build writes the columns; a schema that loses them under a running projector parks it with reason SCHEMA.

Migration `V005__cluster_time_us.sql` (applied by the projector after V004, in one transaction) moves the history to the cluster time unit, epoch microseconds: `money_journal.cluster_time_ms` becomes `cluster_time_us`, the balance movements view `gateway_balance_movements_v1` (`at_ms`) becomes `gateway_balance_movements_v2` (`at_us`), the retention mark's `max_before_ms` becomes `max_before_us`, and the retention functions become `money_history_prune_v2(before_us, max_rows)` and `money_history_adopt_v2(max_before_us)` (the v1 view and functions are dropped, so a reader of the old unit fails by name). It refuses, and changes nothing, on a database that holds a movement with a time: those are milliseconds of a journal of the previous unit, which the clean genesis does not carry over; project the new journal into an empty history. The projector of this build writes `cluster_time_us`; a schema that loses it under a running projector parks it with reason SCHEMA.

Migration `V006__money_check_reader.sql` creates the money check's read role `oe_money_check_reader` (NOLOGIN; create it first where the projector's login has no CREATEROLE) with SELECT on `money_journal`, `money_journal_pruned` and `money_journal_pruned_totals`; V007 adds `money_catalog`, V008 `money_market_asset` and V009 `money_history_start` and `money_history_start_totals`, so it reads the markets, the asset count and where the history begins from this database. The money check's login is made a member (`GRANT oe_money_check_reader TO <role>`); it can read those seven tables and write none of them.

A record at or below the PostgreSQL high-water is never inserted. It is compared field by field (legs and log position included) with its stored rows, and a difference or a missing row parks the projector with PAYLOAD_CONFLICT. A dense gap on one source commits everything below it, and the next epoch reads the next configured source; only a gap that every source shows at the same high-water parks the projector (GAP). While no source has filled a gap, `projector_gap_pending` is 1 and `projector_gap_high_water` is the committed high-water below it; if no other source delivers anything within `PROJECTOR_GAP_UNFILLED_PARK_MS` (default 60000) the projector parks with reason GAP. `PROJECTOR_HALT_ON_GAP` is no longer a setting: set to anything, it refuses the start with exit 78.

When no member that can be read holds the database's last record for `PROJECTOR_GAP_UNFILLED_PARK_MS`, the log says `[PROJECTOR] ERROR MONEY JOURNAL BEHIND THE DATABASE: ...` with the newest record of each member and the members it could not read, and `projector_journal_behind_records` is how many records the newest of them is short. Either the members lost the end of their log (a power loss of all servers), or this is another exchange's database. A member that is only catching up raises nothing, and the gauge returns to 0 by itself when one of them holds the record. Until then `projector_epoch_high_water` stays absent. Do not repair the database by hand. When the core says `CORE_BEHIND` with cause `MONEY_AHEAD`, that exchange is closed for good, and a `PAYLOAD_CONFLICT` of its projector is expected.

Required, no default: `PROJECTOR_CORE_JOURNAL_ARCHIVES` (the core members' archive control endpoints, `host:port` separated by commas), `PROJECTOR_CORE_ARCHIVE_CONTROL_STREAM_ID` (the members' archive control request stream id, `10` unless they set another), `PROJECTOR_CORE_GENESIS_ID` (the positive genesis of the core journal it follows; stored in the database before the first movement and checked at every start, so a database of another genesis, or one with a history but no stored genesis, refuses the start with exit 78), `PROJECTOR_POSTGRES_URL` (no credential in it), `PROJECTOR_POSTGRES_USER`, `PROJECTOR_METRICS_PORT` (`/metrics` and `/health` on `127.0.0.1`, 0..65535, 0 for an ephemeral port), `PROJECTOR_LOCAL_HOST` (the host the members' archives and the core reply to), `PROJECTOR_CORE_INGRESS_ENDPOINTS` (the core members' client endpoints, `memberId=host:port` separated by commas) and `PROJECTOR_CORE_SESSION_CREDENTIAL` (below); unset refuses the start, exit 78. A number that does not parse refuses as `<NAME>=<value>: not an integer`. An invalid setting exits 78 with `[PROJECTOR] setting refused: ...`; a `PROJECTOR_POSTGRES_PASSWORD_FILE` that cannot be read is the state of the host, exit 1. cluster-kit's lifecycle settings are required too, before any other: `ENGINE_SHUTDOWN_TIMEOUT_MS`, `ENGINE_FATAL_EXIT_GRACE_MS` and `TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS` (unset or invalid: `[money-projector] REFUSED (exit 78): [LIFECYCLE] REFUSED ...`).

The projector answers the core's start check (above) on a session of its own, with a key of its own: `PROJECTOR_CORE_SESSION_CREDENTIAL`, `keyId:PROJECTOR:secretHex`, a key of the members' `CORE_AUTH_KEYS` with `users=*`. It is read from the environment only (a `-Dprojector.core.session.credential` refuses the start) and never logged. It is not `CORE_AUTH_CREDENTIAL`, which reads the archives and opens no session. The core sends its answers to a port the kernel picks on `PROJECTOR_LOCAL_HOST`. The projection does not depend on this session: a core that is away is tried again every second, and a parked projector still answers. When the database cannot be read, or retention deleted movements from after the check's time, it answers nothing and the exchange stays closed. Metrics: `projector_core_session_connected`, `projector_start_checks_open`, `projector_start_check_reports_total`, `projector_start_check_unanswered_total`.

Idle mode: `PROJECTOR_IDLE_MODE=busy_spin|backoff|sleep` (default `backoff`; an unknown value refuses the start, exit 78), the stack profile's idle setting as the core members read it from `TRANSPORT_IDLE_MODE`. It sets the agent's idle, the archive clients' idle and, with `PROJECTOR_DRIVER_MODE=embedded`, every idle strategy of the projector's own media driver (an external driver is not the projector's to set). `sleep` is a 1 ms sleep: up to 1 ms of wake-up latency, nothing of the process spins or yields. The start log prints the effective mode (`[PROJECTOR] idle mode ...`, and `idleMode=` in the `starting` line).

The canonical dump (`PostgresMoneyJournalStore.CANONICAL_DUMP`) lists every column except `ingested_at`; two projections of one journal dump equal. Metrics: `projector_duplicate_records_total`, `projector_payload_conflicts_total`, `projector_pruned_records_total`, `projector_source_switches_total`, `projector_version_refusals_total`, `projector_gap_pending`, `projector_gap_high_water`, `projector_last_log_position` (the core log position of the newest stored movement, absent while there is none; never below the position of the movement `projector_last_journal_seq` names), `projector_pg_commits_durable` (1 while PostgreSQL answers a commit of the projector only once it is on the disk: `fsync` and `full_page_writes` on, `synchronous_commit` not off; absent until read), `projector_history_first_seq` and `projector_history_first_time_us` ("A history that begins later" below).

A reader that purges the money journal takes `max(projector_epoch_high_water, projector_last_journal_seq)` as the projector's cursor, only while both are present, `projector_halted` is 0 and `projector_journal_genesis_id` is the core's genesis. `projector_epoch_high_water` is absent from the start of every epoch until the source's records up to the stored high-water, without a hole and with the last stored one among them, were compared with their rows and every row between the retention mark and the high-water was counted; absent means no cursor, never zero. A source that lacks one of those records keeps it absent for that epoch, and the log names the record. Records that the source no longer holds before its first one cannot be compared; their rows are only counted. `projector_last_journal_seq` goes back when the database loses rows.

Age-based retention of the money history (migration `V003__money_history_retention.sql`, applied by the projector as its own login: the functions run as their owner and the projector reads the mark as the owner). The core's state and the money journal are the authority for every balance, and the gateway's movements view is display only; two kinds of reader still compute from the history, and the schema's own delete keeps both right:

- `money_history_prune_v2(before_us, max_rows)`, called by an operator's retention job as a member of the role `oe_history_pruner` (EXECUTE on the function, no right on any table), deletes the oldest movements: a run of `journal_seq` without a hole from the first stored one, each with all of its legs. It stops before the newest movement (the projector's resume point), before the first movement whose `cluster_time_us` is at or above `before_us`, and after `max_rows`. An opening balance (no time) is as old as the next movement that has a time. It refuses (raises, deletes nothing) when a movement is stored at or below the mark, when the first stored one is not right above the mark, or when the rows it is about to delete have a hole, a movement without exactly its legs, or an unknown type: a lost row is never deleted around. A `before_us` in the future is refused (every cutoff is epoch microseconds, the unit of the cluster times it is compared with); there is no lower bound on the window (how long history must be kept is the operator's rule). It returns the rows deleted and what the history starts with afterwards (`first_kept_seq`, `first_kept_us`, `newest_seq`).
- The mark, `money_journal_pruned`, written in the transaction that deletes: `through_seq` (every `journal_seq` at or below it was deleted, and no other) and `max_before_us` (the greatest cutoff). The projector accepts a replayed record with no stored row only when its `journal_seq` is at or below `through_seq`, its time (when it has one) is below `max_before_us`, and the first stored `journal_seq` is `through_seq + 1`, read in one snapshot after the rows; it counts it in `projector_pruned_records_total`. Every other missing row and every differing row parks it as before. Only the schema's functions write the mark, so rows deleted any other way are missing rows; `TRUNCATE money_journal` resets it. The money journal's records carry no genesis id, so the mark cannot name its journal: a journal of a later genesis read over a pruned database parks on its first timed record (its opening balances, which have no time, are accepted first). A mark the projector's login may not read (V003 applied as another role) parks it with reason RETENTION_MARK.
- The totals, `money_journal_pruned_totals`, written in the same transaction: per movement type and asset, the exact sum of `amount` (NUMERIC, no fraction, cannot overflow) and the number of the deleted openings, deposits and withdrawals; `money_journal_pruned.settles` counts the deleted settles, which add to no asset's sum. A reconciliation that sums the history (conservation per asset: deposits less withdrawals) reads the stored rows and the totals in one statement and gets the same number before and after a delete. A reader that needs every single movement (a replay from the first, a per-movement match) cannot be served: it must read the mark and report that it cannot judge.
- `money_history_adopt_v2(max_before_us)`, owner only, for a database whose old rows another delete removed (first `journal_seq` above 1, mark 0; the delete function refuses there): it checks that the stored rows have no hole and every movement has its legs, sets the mark right below the first stored row with the cutoff the operator states, and records `totals_unknown_through`: a summing reader must then report that it cannot judge. The cutoff must be above every deleted movement's `cluster_time_us`: the oldest kept movement's time + 1, or any later time up to now. The projector accepts a deleted movement only when its time is strictly below the cutoff, and a deleted movement can share its microsecond with the first kept one.

A history that begins later (migration `V009__history_start.sql`, `com.openexchange.core.projector.MoneyHistoryStart`). A database that is lost is restored from its backup, or rebuilt by the projector from a member's journal that still holds `journal_seq` 1. When there is neither, the projector parks with GAP on the empty database, and nothing passes over the hole by itself: no setting does, and no restart. An operator records once where the history begins, with the projector stopped and with its own settings:

- `java -cp core-projector.jar com.openexchange.core.projector.MoneyHistoryStart heads` writes nothing. It reads every configured member's journal and prints from which movement on each one holds all of them. A member that restarted can hold two recordings with a hole between them: retention cut the newer one, or the member went on from a later state than the older one reached. The answer is then above the hole. It reads every recording but the newest to its end, so it can take a while on a long journal.
- `... MoneyHistoryStart begin --first-seq N --reason TEXT [--added-markets id=base:quote,...]` records the start in one transaction. Every configured member has to answer, `N` has to be the lowest of their answers and above 1, no projector may write the database, and the history has to be empty and without a start. The markets added below `N` are named, since their records are gone. A wrong start is not corrected: begin again on a new, empty database. From `N` on every rule is as strict as before; the next hole parks the projector.
- With a start, `money_journal_pruned.totals_unknown_through` is `N - 1`: a reader that sums the history reports that it cannot judge. `... MoneyHistoryStart accept-totals --seq S --totals asset=amount,... --reason TEXT` takes, once, the core's total of every asset (available plus locked, over all users) as of the stored movement `S`, and stores what the core held right before `N` (`money_history_start_totals`). The opening amount plus the deposits less the withdrawals is then the core's total again, to the last unit, and a difference that arises after `S` is found. One from before `S` can no longer be found by anybody, so a reader that judges with these totals has to say that nothing before `totals_time_us` is proven.

It prints one JSON object. Exit 0 done, 1 a member or the database could not be read, 64 usage, 65 refused with nothing changed, 78 a refused setting.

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
| `SHADOW_PRODUCER_WINDOW_BUDGET_PCT` | `50` | share of the log receiver window a serialize may fill at the recent ingress rate (1..100). After two images skipped for it in a row the third is taken: when it fits 90 % of the window whoever is away, above that only while the other members keep up |
| `SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS` | `0` | serialize time assumed before the first one (0..600000; 0: from the size of the newest image) |
| `SHADOW_PRODUCER_RATE_WINDOW_MS` | `10000` | ingress rate horizon (1000..3600000) |
| `SHADOW_WITNESS_ALARM_MS` | `7200000` | how long the newest ALIGNED may have fewer than two producers before the floor-side CRITICAL (1000..604800000) |
| `SHADOW_LEADER_REMOTE_FLOOR` | `true` | while a member leads it purges its log behind VERIFIED ALIGNED shadows the other members attest they hold (it never pulls); `false`: a leader's log grows while it leads |
| `SHADOW_LEADER_REMOTE_HOLDERS` | `1` | how many other members must attest a floor before the leader purges behind it (1..64) |
| `SHADOW_LEADER_REMOTE_MAX_AGE_MS` | `30000` | a listing of the other members' attestations older than this feeds nothing (1000..3600000) |

The leader's archive is never a pull source while it leads (`shadow_pull_source_skipped_leader_total`); a `SHADOW_PULL_SOURCES` entry that names a member's archive endpoint under another spelling than `CLUSTER_ADDRESSES` refuses the boot. Metrics: `shadow_producer_designated` (1, 0, -1 leader unknown), `shadow_producer_written_total`, `shadow_producer_serialize_total`, `shadow_producer_serialize_ms_last`, `shadow_producer_last_position`, `shadow_producer_skipped_total{reason}`, `shadow_producer_deferred_window_total`, `shadow_producer_overdue_taken_total`, `shadow_producer_overdue_fitting_taken_total` (the taken ones that fit the window), `shadow_producer_overdue_taken_disk_total`, `shadow_producer_aborted_leader_total`, `shadow_producer_leader_mismatch_total`, `shadow_producer_serialize_failed_total`, `shadow_crashed_writes_purged_total`, `shadow_floor_witness_missing{kind}`, `shadow_pull_source_skipped_leader_total`. The floor-side line `no two-producer anchor for <n> min ... missing kind <R|F>` is raised by every follower; a leader does not evaluate it.

### State check

`GET /state-check` on a member's node endpoint (`CORE_NODE_PORT`) answers whether the running members hold the same state: each member that was asked computes the digest of its own state at its next snapshot. It needs `SNAPSHOT_MODE=shadow`; on full snapshots the answer is `not_known` with the reason `not_shadow_mode`.

1. Write the request on every member's host as `<cluster dir>/state-check/request.tmp` and rename it to `request`. The six lines, their ranges and every reason are in cluster-kit's `docs/shadow.md` ("The state check on request"). Use a new `id` each time.
2. Wait until every member answers this `id` with `armed`, then take one snapshot.
3. Read `measured` on every member. Equal `digest` at one `position`, with equal `build` and `layout`, is equal state. It is the number that `core_snapshot_image_digest` shows for an image of that position, on a member that compared two of them. Compare the text; a float loses digits.

With `write=true` a follower that is not designated writes its image too; the leader refuses that. The service thread of a member that writes no image at that snapshot, the leader included, stands still for one encoding of the state (`encodeMs` in the answer); a request whose estimated pause is above its `max_pause_ms` is refused with `pause_too_long`. The digest is computed on the image writer's thread. A request never enters the log, and without one a member does nothing more at a snapshot. A restart, a new leader or term, or the end of its time ends a request: the answer is then `not_known`, never a digest. The replica has no such route.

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

HTTP endpoints: each engine member serves `/health`, `/ready`, `/metrics` and `/state-check` on its probe port. The projector serves `/health` and `/metrics` on `127.0.0.1` at `PROJECTOR_METRICS_PORT` (required). It uses two HTTP workers and queues up to 16 requests from the local agent. Excess work is rejected. Each answers only a GET of exactly its path with no query and no body: another method is 405, a longer path 404, a query or a body 400.

## Order load generator

`CoreOrderLoadGenerator` drives the core alone through one authenticated GATEWAY session (`CORE_AUTH_CREDENTIAL`): a ramp places `--open-orders` resting LIMIT GTC orders over `--users` and `--markets`, then a steady open-loop phase sends `--rate` slots per second for `--duration` seconds, a slot being one CreateOrder plus one CancelOrder of the oldest open order (`--mix create-only` sends the create alone). It is the jar's main class:

```
java -jar core-loadgen/target/core-loadgen.jar \
  --core-hosts 10.0.0.1,10.0.0.2,10.0.0.3 --core-port-base 9300 --rate 1000 --duration 60 --out results
```

- The cluster needs a registered forwarder and a registered bridge. Without them the core closes its gate five seconds after they left, or after the genesis, and refuses every create with `NO_MATCHING` (see When nothing matches); the generator has no way around it.
- Prices: the generator reads the price step of each market from the recorded core config and places its orders on seven prices a side, a thousandth of the price apart or one price step where that is more. A market the config does not have is refused (exit 2).
- Identity: every CreateOrder, CancelOrder and Deposit carries a fresh 128-bit requestId (the core rejects a create without one); the clientOrderId is the requestId; the correlationId is the slot number.
- Elections: on a NewLeader event, or when an answer is older than `--reoffer-after-ms` (default 2000, the heartbeat timeout plus one election), the unanswered commands are offered once more with the same ids. The core answers a command it already applied with its stored decision (`duplicate` set) and applies nothing; such answers are counted as `replayed`. A command still unanswered when the run drains is `unanswered` and the run exits 1.
- The user-count rule: without a risk record the core takes 100 creates per second and 1000 per minute from one user, over all markets. The ramp may fall into one second, so the run needs `--users` >= the larger of ceil((open orders + rate) / 100) and ceil((open orders + 60 x rate) / 1000) (1010 at 1000 slots/s with the default 100000 open orders); below it the generator refuses to start rather than measure `RATE_LIMIT`.
- Measurement: create and cancel to their OrderAck from the slot's scheduled time (a stall is never hidden), the warm-up (`--warmup`) excluded; `summary.json` (build sha, settings, counts, rejects by reason, percentiles, the leader's `core_log_position` growth when `--metrics-url` is given) and `seconds.tsv` (per-second maxima) under `--out`.
- Optional: `--prefund` deposits to every user through a TOOL session (`CORE_TOOL_AUTH_CREDENTIAL`), `--gate-open` opens the global gate through an ADMIN session (`CORE_ADMIN_AUTH_CREDENTIAL`); the core refuses it before a `CoreLimitsSet` is recorded. `--aeron-dir` attaches to an external aeronmd, otherwise an embedded driver runs with `--idle busy_spin|backoff`. A bad setting exits 2 with one line naming the flag; `--help` lists them.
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
identity and asset count in money_catalog and the mapping in money_market_asset. It cannot change them.

### Markets added while running

A market added to the running core reaches the history through the money journal, not through PROJECTOR_MARKET_ASSETS.
Its record (template 5) moves no money. In one transaction the projector stores the record as a `money_journal` row
(`movement_type` 5, no legs, with its cluster time, so the start check counts it), inserts the market into
`money_market_asset` and raises `money_catalog.asset_count` (migration `V008__market_added.sql`).
`money_market_asset.journal_seq` is the record's journalSeq; it is NULL for a market from the first start's settings.

At a start the markets of PROJECTOR_MARKET_ASSETS must be the first stored ones. A stored market after them is accepted
only with a `journal_seq`, so the setting may stay as it was; a setting that names a market the history does not hold yet
refuses the start (exit 78). A market record that does not fit the stored markets, and a settle of a market that is not
stored, park the projector with reason MARKET and nothing of the batch is stored. Retention deletes the record's row like
a movement's and keeps the market.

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

Require exit zero and one JSON result on stdout. The verifier rechecks restored ledger, feed and order invariants after replay, refuses an unbound or halted feed, pending dispatch, backlog, quarantine and observed replay faults, and compares the reserialized state digest to the writer's. Compare the resulting positions and digest to independently authenticated metadata. Across Core and Match require equal genesis epoch, journal cursor, trade id, live order count and SHA-256 of ascending big-endian i64 live order ids. Armed stops and trailing stops retain their Core holds but have no Match leg until triggered, so they are excluded from this paired count and digest. Compare the entire Core result between separately pinned current and rollback readers using the same files. Older engines need a compatible verifier adapter compiled against that engine. An unsupported format or missing adapter cannot pass.

`OfflineRestoreMainTest` has a test-only main taking an existing empty directory. It generates a synthetic configured snapshot and three callbacks that open a bridge session, register it and bind the first Match journal entry. The witness comes from the uninterrupted writer. This fixture contains no trades.

OER2 is a service callback export. It requires a separate exporter and integrity checks covering both files, their origin, positions and completeness. Increasing positions alone cannot prove no callback was omitted. This reader does not convert raw archive segments, establish arbitrary point-in-time recovery, or start an older cluster. Matching ids do not compare quantities, and replay diagnostics cannot rule out historical skips or settlement faults before the snapshot.
