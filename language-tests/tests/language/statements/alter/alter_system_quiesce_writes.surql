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
error = "There was a problem with the key-value store: writes are quiesced for maintenance; retry after the quiescence is released"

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
// does not answer inside the lease.
CREATE warmup:0;
ALTER SYSTEM QUIESCE WRITES TIMEOUT 10s LEASE 60s;
CREATE quiesce_probe:1;
SELECT * FROM warmup;
ALTER SYSTEM UNQUIESCE;
ALTER SYSTEM UNQUIESCE;
CREATE quiesce_probe:1;
SELECT * FROM quiesce_probe;
