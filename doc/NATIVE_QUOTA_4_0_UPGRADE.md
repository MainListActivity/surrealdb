# 4.0.1 upgrade validation status

This development tree merges the original native-quota fork with upstream
4.0.1 and the atomic LIVE event-fence followup. It is not a release candidate.
The active certified-release manifest is deliberately unchanged; readiness and
capability checks must fail closed when its identity differs from this binary.
Do not relabel the old 3.3 certification as 4.0 certification.

## Implemented and locally exercised

- The genuine RocksDB provider is integrated across the KVS workspace, core,
  local engine, SDK typed/Any endpoints, and server storage feature. RocksDB
  endpoints no longer open SurrealKV through an alias.
- Writable native cursors rebase after savepoint rollback. Borrowed affinity
  tasks are synchronously scoped; parallel count workers retain their snapshot
  until joined.
- The quota backend integration target reuses the existing assertions without
  requiring the oversized core unit-test executable. Test hooks are optional
  and are not enabled by ordinary release builds. The v4 held/encoded write
  path participates in business-mutation fault injection.
- The RocksDB crash child selects the exact test name after removing only the
  crate-name prefix, preventing an empty successful child test run.
- Server and Rust remote SDK builds, disposable RocksDB/TiKV conformance,
  TiKV node-loss and full-cluster crash recovery, and JavaScript SDK protocol
  acceptance have been exercised. Detailed counts and failures belong to the
  accompanying handoff evidence rather than being inferred from compilation.
- SDK 2.0.8 rejects server 4.0.1. SDK 2.2.2 supports the tested HTTP and WebSocket
  paths, including atomic quota rejection and LIVE notification. Downstream
  dependency and exact-SDK acceptance pins must move together.

## Outstanding release gates

A debug build using a cached debug native archive is local validation only.
It cannot establish the optimized RocksDB workload/memory regression budget.
Before release, complete the exact-source protected-branch CI, optimized
fixed-workload benchmark on the required macOS runner, amd64 and arm64 CLI/image
builds and smoke tests, matching capability/format/SDK manifest, SBOM,
vulnerability gate, provenance, signatures, and signed immutable candidate.
Canary/staging receipts and downstream signed acceptance are required before
production promotion. No production data or VPS may be used for destructive
backend tests; a different database on an API1 TiKV cluster is not isolation.

The local TiKV tests use an independently created three-node TiKV 8.5.6 API1
cluster with loopback-only published endpoints. Destructive quota tests require
both explicit opt-in and the exact loopback PD endpoint. They must not be
repointed at a deployed store.

## Optional write drain for quota maintenance

`SURREAL_QUOTA_WRITE_FENCE_DRAIN=true` removes per-database quota metadata
and policy-generation writes from business transactions on backends without
shared locked reads, such as TiKV. The server reads it at startup; it defaults
to false.

Enable it only after every node writing the store runs a release that supports
this usage mode and participates in the write barrier. All nodes that serve
quota reads, business writes, or quota maintenance must use the same setting.
Never mix this mode with a node that uses only the legacy counters or that
changes quota policies without a drain. On a shared store, writer nodes must
register and run the node heartbeat and write-barrier responder before serving
writes.

On these backends, run `DEFINE QUOTA`, `ALTER QUOTA`, `REMOVE QUOTA`, and
`REBUILD QUOTA` as standalone statements with inert database operands. Each
commits a fence on the target database and drains older writers across the
store. A policy change folds the previous generation's record deltas into
exact base counters in the drained snapshot and releases the fence atomically
with the new policy generation. A rebuild derives new base counters from the
fenced physical scan, validates them, and activates a new usage epoch; the
retired epoch's counters and deltas are not included. If
the drain fails, writes to the target database stay refused until a rebuild
succeeds.

For a table without an effective finite record rule, a write transaction
appends signed record-count deltas to unique keys scoped by table, usage
epoch, and policy generation. A quota read sums the base and remaining deltas
in one transaction snapshot and includes its own unflushed changes. The
maintenance worker compacts a page of committed deltas per table, atomically
updating the base and deleting the corresponding delta keys. An older
snapshot sees the old base and its deltas; a newer snapshot sees the
compacted base and only the remaining deltas. Usage reads scan delta keys,
not record keys. When maintenance is disabled or trails the write rate, its
backlog increases the cost of reads but does not make them stale. A finite record rule still
uses a compare-written per-table counter to enforce exact admission, so writes
changing usage for the same capped table can conflict even if the records differ.
Field counters and table-rule buckets still serialize writes that change the
same bucket. Deleting an unmapped record guards its own doc-ID mapping against
a concurrent graph fold rather than locking the table definition.

To disable this mode or roll back to a release that does not support it, first
stop business writes throughout the store. With the mode still enabled, rebuild
quota for each affected database (not `IF NEEDED`) to materialize its current
record counts. Then switch all nodes and resume traffic.

### Enabling the write drain on a single-node production server

This procedure is for a production deployment with one SurrealDB server
process writing the store (for example one container in front of a TiKV
cluster). Every step uses the exact release image and CLI named by
`compatibility/native-quota-v1.json`; releases from `4.0.1-native-quota.4`
support this usage mode.

Enable:

1. Roll the server to the `4.0.1-native-quota.4` image, pinned by digest,
   with `SURREAL_QUOTA_WRITE_FENCE_DRAIN` unset or `false`, and restart it.
   Confirm the running build (`surreal version` inside the container) and the
   `/capabilities` fork release both report `4.0.1-native-quota.4`, and that
   normal reads and writes work.
2. Confirm no node of an older release still writes the store. The upgraded
   server must be the only SurrealDB process connected to the store: no
   second container, rehearsal or trial server, older-release CLI import,
   export or `sql` session, or other client opening the storage engine
   directly. A node that shut down cleanly is not waited for; a node that
   stopped otherwise is excluded from the drain only once its last heartbeat
   is older than the barrier's exclusion window (on TiKV, 120 seconds: 30s
   fence staleness, 50s commit bound, 30s abandoned-commit settle and 10s
   clock margin), so after stopping any other writer wait longer than that
   before continuing. A live node whose heartbeat carries no write-barrier
   mark makes every drain fail.
3. Set `SURREAL_QUOTA_WRITE_FENCE_DRAIN=true` in the server's environment
   (for example its systemd environment file) and restart the server. The
   value is read only at startup.
4. Verify: the variable is present in the running process's environment;
   a create and a delete in a test database succeed; and
   `REBUILD QUOTA ON DATABASE <db>`, run as a standalone statement as the
   namespace owner on a test database with a quota policy, succeeds and
   leaves its reported usage equal to the physical record count. Then run
   the product acceptance checks.

Disable, or roll back to any release or configuration without the mode
(including `4.0.1-native-quota.1` to `.3`, which open the same datastore
format but do not read record-count delta keys):

1. Stop business writes throughout the store, keeping the server running
   with the mode still enabled.
2. For each database with a quota policy, run
   `REBUILD QUOTA ON DATABASE <db>` (not `IF NEEDED`) as a standalone
   statement and confirm each one succeeds. This materializes current record
   counts into base counters that a node without the mode reads correctly.
3. Set `SURREAL_QUOTA_WRITE_FENCE_DRAIN=false` (or switch the image), restart
   the server, confirm the running build and setting, and resume traffic.

Never disable the mode by changing the variable and restarting alone: pending
record-count deltas are then not counted, so usage is reported low and quota
admission is no longer exact. Never run `REBUILD QUOTA` from a node with the
mode disabled, or from an older release, while any writer has it enabled.

## Reading the drain status before stopping a node

`POST /_internal/drain` makes a node refuse new work, `GET` reports what it
still has under way and `DELETE` cancels the drain. All three need explicit
root owner credentials. A node is idle only while `draining` is `true` and
every count below has read the number `0` for long enough to rule out a gap
between two pieces of work.

| Field | Counts |
| --- | --- |
| `websockets` | open WebSocket connections |
| `pending_live` | LIVE notifications still to deliver |
| `http_in_flight` | HTTP requests whose response is not yet written out. An idle kept-alive connection counts nothing |
| `write_transactions_open` | write transactions neither committed nor cancelled |
| `write_transactions_committing` | of those, the ones inside their commit, or `null` |
| `maintenance_tasks_in_flight` | background work already started |

`write_transactions_committing: null` means **unknown, not zero**. The outcome
of at least one commit was lost, because the store's answer never came or its
caller went away, so its writes may or may not have applied. The value does not
recover by waiting or by restarting the drain. It lasts for the life of the
process; a restarted process counts from `0`. Automation must not treat `null`,
or a missing field, as `0`. An operator who finds `null` confirms the
affected writes with their callers, checks that every other count is `0` and
then decides whether to stop the node.

The status request itself reads the store to authenticate. While the store does
not answer, neither does the endpoint; that is not a drained node either.

A response counts as written once the operating system has all of it, which
goes on delivering it after the process exits. On `SIGTERM` the server also
waits for its open connections to finish, for as long as the service manager
allows before it kills the process.
