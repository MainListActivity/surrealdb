/**
[env]
namespace = true
database = true
auth = { level = "owner" }
remote-exclusive = true

[test]
reason = "ALTER SYSTEM QUIESCE WRITES refuses write commits while armed, reads still answer, UNQUIESCE releases writes, and a repeated release is a no-op"

[[test.results]]
value = "NONE"

[[test.results]]
error = "There was a problem with the key-value store: Transaction conflict: writes are quiesced for maintenance; retry after the quiescence is released. This transaction can be retried"

[[test.results]]
value = "[]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ id: quiesce_probe:1 }]"

[[test.results]]
value = "[{ id: quiesce_probe:1 }]"

*/
ALTER SYSTEM QUIESCE WRITES TIMEOUT 10s LEASE 60s;
CREATE quiesce_probe:1;
SELECT * FROM quiesce_probe;
ALTER SYSTEM UNQUIESCE;
ALTER SYSTEM UNQUIESCE;
CREATE quiesce_probe:1;
SELECT * FROM quiesce_probe;
