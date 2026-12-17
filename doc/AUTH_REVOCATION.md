# Auth revocation: immediate session termination (修订设计)

When a member is removed, demoted or disabled, their existing sessions, LIVE
queries and undelivered notifications must end within seconds, on every node,
without any polling loop and without any extra KV read on ordinary read/write
paths.

## Principal model

Revocation targets one principal within one database (`ns`, `db` isolation:
revoking a person in one workspace never matches their sessions in another):

- `r:<record-sql>` — a record identity (participant row), matched against the
  session's record id.
- `s:<access>:<subject>` — a JWT subject within one access method (admin JWT
  `sub`, employee credentials), matched against access name + `sub` claim.

## Mechanism

1. **Same-transaction fact**: the control plane calls `auth::revoke(ns, db,
   principal)` inside the transaction that carries the business change
   (member removal, demotion, disable). It writes three things atomically:
   - per-database state key `!ar<principal>` with a fresh random generation
     uuid and the revocation timestamp;
   - cluster-wide outbox entry `!ro<time-ordered-uuid>` holding the fact;
   - frontier key `!rv` rewritten to a fresh uuid (dirty flag).
   Authority: database Owner or root only.

2. **Stamping at authentication**: signin/signup/token-verify read the
   principal's `!ar` generation once and stamp it into the in-memory Session.
   Ordinary read/write transactions never touch these keys. Cost: one small
   point read on the (infrequent) authentication path.

3. **iat rejection (old-token fix)**: the state carries the revocation
   timestamp. Token verify refuses any JWT whose `iat` is not after the
   revocation time, and any JWT with no `iat` at all. A token issued before
   the revocation therefore cannot mint a fresh-generation session after it.
   A token issued after the revocation (post-reinstatement signin) has `iat`
   strictly greater and passes.
   Clock skew: the comparison is `<` with a small inclusive margin — the
   revocation timestamp is written by the datastore node, the `iat` by the
   IdP; the design assumes both are within seconds of true time (both are
   public-cloud hosts synced by NTP). A token minted in the same second as
   the revocation is refused; after re-enablement the user signs in again,
   producing a strictly later `iat`, so no false rejection.

4. **Registration recheck (concurrency fix)**: websocket connections register
   into the node's connection table before their first session use, and the
   revocation scan re-checks the session generation at close time rather than
   relying on the scan order. The deterministic test
   `registration_recheck_catches_a_revocation_the_scan_missed` drives the
   interleaving directly: revoke, then register a connection stamped with the
   old generation after the scan snapshot — the recheck still closes it.

5. **Fast path — peer push**: after the revocation transaction commits, the
   committing node reads the node catalog once and POSTs the fact to every
   live peer's `/_internal/auth-revoke/v1` endpoint (shared 64-hex key
   `SURREAL_AUTH_REVOCATION_PEER_KEY`; endpoint publishes through the same
   node-catalog http endpoint as LIVE peer forwarding). Peers dedupe by fact
   id, then close matching connections: close frame + connection-level cancel,
   which stops executing/streaming queries, tears down LIVE registrations via
   the existing disconnect path, and drops undelivered notifications with the
   connection.

6. **Fallback — heartbeat side read**: each node's membership heartbeat (the
   write it performs anyway) point-reads `!rv`. A changed value triggers one
   outbox scan for facts after the node's cursor; matching connections close.
   No polling loop is added: the cost is one point read per heartbeat, and
   the scan only happens when something actually changed.

7. **Failsafe**: when no heartbeat has committed for
   `SURREAL_AUTH_REVOCATION_FAILSAFE` (default 9s — three refresh intervals),
   the node concludes it cannot vouch for revocation freshness and closes all
   user connections itself. Worst-case close time for a revoked principal on a
   partitioned-but-alive node: push timeout (2s) is bypassed, so the bound is
   one heartbeat interval (~3s) plus scan and close — under 10s in the worst
   interleaving, satisfying the 10s target with margin.

## Rollback to d60e4e45

All keys are pure additions (`!ar`, `!ro`, `!rv`); d60e4e45 does not know
them and never conflicts: it neither reads nor writes those families, and
they are outside every table band, so export never includes them. Rolling
back loses enforcement (old binary) but loses no data. Re-upgrading: state
keys written before the rollback are still present; generations are random
uuids, so sessions stamped pre-rollback still mismatch and close correctly;
outbox entries past the retention window are pruned by writers, and a
restarted node holds no connections older than its boot, so nothing stale
can fire.

## Scope limits

- gRPC sessions are not closed in this version (the product surface is
  websocket + HTTP; gRPC is not exposed).
- Durable sessions carry no generation stamp in this version; they are
  refused at resumption if the token fails the iat check, which covers the
  product's usage.
- The failsafe also fires during a pure storage outage (no revocation at
  all): connections close rather than run unauthenticated-adjacent. This is
  deliberate fail-closed behavior.
