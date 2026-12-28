import os, secrets, subprocess, sys, tempfile, time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from audit import check, weekly, t, u, v8

assert os.environ["RUNNER_ENVIRONMENT"] == "github-hosted" and __debug__
os.umask(0o077)
v7 = "ed008867b490ddb03246bc8301bf582e065875d6"
auth = ("trial", secrets.token_hex(20))
dbs = ["alpha", "beta"]


@contextmanager
def start(sha, port=19301, pd=2379):
    ep = f"http://127.0.0.1:{port}"
    p = subprocess.Popen(["v8/surreal" if sha == v8 else "v7/surreal", "start",
        f"tikv://127.0.0.1:{pd}", "--bind", ep[7:], "--user", auth[0],
        "--pass", auth[1], "--no-defaults", "--no-banner", "--log", "warn"])
    try:
        assert weekly.wait_health(ep, timeout=55)
        t.check_server(ep, "tikv", sha)
        print("verified tikv", sha, pd)
        yield ep
    finally:
        if p.poll() is None:
            p.terminate()
        print("stop", p.wait(timeout=60))


def query(ep, db, sql):
    return u.sql(ep, auth, sql, "fixture", db)


def fill(ep):
    for db in dbs:
        query(ep, db, "CREATE item:c SET code='c'")
        rejected = weekly.sql_query(ep, *auth, "CREATE item:dup SET code='c'", ns="fixture", db=db)[0]
        assert rejected["status"] == "ERR" and "by_code" in str(rejected["result"]), rejected["status"]
        print(db, "rejection verified", "by_code")
        query(ep, db, "CREATE item:d SET code='d'")
        rejected = weekly.sql_query(ep, *auth, "CREATE item:e SET code='e'", ns="fixture", db=db)[0]
        assert rejected["status"] == "ERR" and "max_items" in str(rejected["result"]), rejected["status"]
        print(db, "rejection verified", "max_items")
        read(ep, db)


def read(ep, db):
    assert query(ep, db, "SELECT VALUE code FROM item ORDER BY code") == list("abcd")
    assert t.quota_state(ep, auth, "fixture", db)
    print(db, "read a,b,c,d ledger trusted")


with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)/"bundle"
    with start(v8) as src:
        u.sql(src, auth, "DEFINE NAMESPACE fixture")
        for db in dbs:
            u.sql(src, auth, "DEFINE DATABASE "+db, "fixture")
            for q in Path("drill/seed.surql").read_text().splitlines():
                print(db, q.split()[0:2])
                query(src, db, q.replace("DBNAME", db))
        query(src, "beta", "DEFINE TABLE payload SCHEMALESS")
        large = sys.argv[1] == "large"
        n = 4 if large else 42
        size = 5242880 if large else 524288
        expr = "string::repeat('ab', 262144)"
        if large:
            expr = "[" + ",".join([expr]*10) + "]"
        for i in range(n):
            q = f"CREATE payload:r{i} SET body={expr} RETURN NONE;"
            status = weekly.sql_query(src, *auth, q, ns="fixture", db="beta")[0]
            if status["status"] != "OK":
                raise RuntimeError(str(status["result"])[:360])
        print("seeded", n, size)
        print(t.export_bundle(src, auth, path))
        expected = check(src, auth, path)
        print("origin", expected)
        assert expected == dict(namespaces=1, databases=2, tables=3, rows=4+n, indexes=2, accesses=2, quotas=2)
        if sys.argv[1] != "rollback":
            with start(v8, 19302, 3379) as dst:
                args = SimpleNamespace(endpoint=src, user=auth[0], password=auth[1], scratch=Path(tmp),
                    inst_password=auth[1], trial_port=19302, prod_ports=[19301], tikv_tmpfs_mb=512)
                for ns, db, meta in t.databases(t.read_bundle(path)["catalog"]["namespaces"]):
                    with tempfile.TemporaryDirectory() as work:
                        result = weekly.trial_db(args, ns, db, meta["definition"], Path(work))
                        print("weekly", result)
                        if db == "beta":
                            assert result["bytes"] > 20*1024*1024
                        assert result["status"] == "ok" and result["content_verified"]
                t.restore_bundle(dst, auth, path, allow_key_rotation=False)
                actual = check(dst, auth, path)
                print("restored", actual)
                assert actual == expected
                fill(dst)
    if sys.argv[1] == "rollback":
        with start(v7) as old:
            actual = check(old, auth, path)
            print("reopened", actual)
            assert actual == expected
            fill(old)
        with start(v8) as new:
            for db in dbs:
                read(new, db)
