# vendor/

Vendored dependency sources patched into the build through
`[patch.crates-io]` in the workspace `Cargo.toml`. Dependencies are
vendored rather than forked into another repository so the patch, the
reason for it, and the commit carrying it live in one place.

## surrealdb-tikv-client

Source: crates.io `surrealdb-tikv-client` 0.5.0, verbatim except for the
changes below. The upstream repository is
https://github.com/surrealdb/tikv-client (Apache-2.0, `LICENSE` included).

### Patches applied

Items 1 to 3 are in `src/transaction/transaction.rs` and
`tests/failpoint_tests.rs`, item 4 in `src/transaction/lock.rs`,
`src/transaction/requests.rs` and `src/common/errors.rs`:

1. **The heartbeat loop survives a failed send.** Upstream, the loop
   propagates the first error out of the heartbeat task, ending TTL
   renewal for the rest of the transaction's life — the locks of exactly
   those commits slow enough to need renewal are left to expire. The
   loop now exits only when the transaction reaches a terminal status.
   Before the prewrite has written the primary lock, TiKV answers the
   heartbeat `txn_not_found` for a transaction that does not exist yet;
   that answer logs at debug (it produced the production noise
   `While sending heartbeat … txn_not_found` as an error). Other
   failures log at warn — if the locks genuinely expire the commit
   itself fails loudly, which is where the failure belongs.
2. **A `in-prewrite` failpoint** alongside the existing `after-prewrite`
   one, so tests can hold a transaction in the pre-primary window.
3. **Two heartbeat tests** in `tests/failpoint_tests.rs`, the renewal
   evidence below.
4. **Lock resolution of upstream tikv/client-rust#561** (`3408d95`),
   with the transaction-file and shared-lock parts left out, as this
   copy's protocol has neither. An encountered lock is settled by
   `CheckTxnStatus` on the primary, and an expired async-commit primary
   by all of its secondaries. `resolve_locks` takes no caller timestamp
   here and passes zero, and a lock whose primary is not written yet is
   reported as live rather than waited for inside the resolver. Unit tests are in `src/transaction/lock.rs`.
5. **A lock scan keeps the end of its shard** (`src/transaction/requests.rs`).
   Upstream, `ScanLockRequest` takes only the start of the shard it is
   given, so a shard that is retried is split over every region up to the
   end of the whole range, and each of those does the same on its own
   retry. While a store restarts, one cleanup pass grew into millions of
   requests.

### Verifying tests

`txn_heartbeat_survives_the_pre_prewrite_window` and
`txn_heartbeat_renews_locks_beyond_max_ttl` in the vendored
`tests/failpoint_tests.rs` (they need a live TiKV cluster, so they are
not part of the workspace test run): a commit held ten seconds before its prewrite and twenty-five
seconds after it — past MAX_TTL's twenty seconds — commits, while a
competing write to the same key is refused mid-pause.

### Removing this patch

When an upstream release carries an equivalent fix, drop the
`[patch.crates-io]` entry in the workspace `Cargo.toml`, delete this
directory, and re-lock (`cargo update -p surrealdb-tikv-client`).
Compare upstream's `start_auto_heartbeat` loop first: if a send failure
still ends the loop, the patch is still needed. For item 4, check that
its `resolve_locks` calls `CheckSecondaryLocks`.

### Optimistic prewrite ordering

On a confirmed live lock held by an older transaction, an optimistic
prewrite with async commit disabled returns the existing lock conflict
instead of sleeping through its lock backoff. An older requester still
uses bounded backoff. Reads, status probes, primary commits and secondary
commits keep their original retry rules. No owner is rolled back by this
ordering check. Test: `only_a_younger_prewrite_yields`.
