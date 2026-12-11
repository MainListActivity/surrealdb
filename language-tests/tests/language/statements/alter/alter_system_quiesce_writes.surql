/**
[env]
namespace = true
database = true
auth = { level = "owner" }
remote-exclusive = true

[test]
reason = "ALTER SYSTEM QUIESCE WRITES refuses write commits while armed, reads still answer, UNQUIESCE releases writes, and a repeated release is a no-op"

[[test.results]]
value = "[{ id: warmup:0 }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "true"

# The refusal's text differs by transport — in-process the bare storage error,
# remote the key-value-store wrapper — so presence is pinned here and the text
# contract is pinned by the quiesce_writes integration test on both backends.
[[test.results]]
error = true

[[test.results]]
value = "[{ id: warmup:0 }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ id: quiesce_probe:1 }]"

[[test.results]]
value = "[{ id: quiesce_probe:1 }]"

*/
// The database is written once before the barrier: the test covers the refusal
// of write commits, not the first write in a database, whose quota bootstrap
// does not answer inside the lease. The activation answers its token — the
// epoch its drain waited through — which certifies one uninterrupted barrier
// to a reader that finds it unchanged. The token carries a random process
// generation, so the script asserts its shape rather than answering it: the
// raw token's equality across a barrier's lifetime is the contract the
// quiesce_writes integration test pins on both backends.
CREATE warmup:0;
LET $barrier = (ALTER SYSTEM QUIESCE WRITES TIMEOUT 10s LEASE 60s);
RETURN type::is_int($barrier);
CREATE quiesce_probe:1;
SELECT * FROM warmup;
ALTER SYSTEM UNQUIESCE;
ALTER SYSTEM UNQUIESCE;
CREATE quiesce_probe:1;
SELECT * FROM quiesce_probe;
