/**
[env]
namespace = true
database = true
auth = { level = "owner" }
remote-exclusive = true

[test]
reason = "A quiescence lease shorter than the drain timeout is refused before the barrier arms, so writes flow"

[[test.results]]
error = "a quiescence lease 2s shorter than its drain timeout 10s would release writes while the drain is still waiting"

[[test.results]]
value = "[{ id: quiesce_probe:1 }]"

*/
ALTER SYSTEM QUIESCE WRITES TIMEOUT 10s LEASE 2s;
CREATE quiesce_probe:1;
