import importlib.util
import os
import tempfile
from pathlib import Path

deploy = Path(os.environ.get("DEPLOY_DIR", "app/scripts/deploy"))
spec = importlib.util.spec_from_file_location("weekly", deploy / "host-rebuild/sck-trial-import.py")
weekly = importlib.util.module_from_spec(spec)
spec.loader.exec_module(weekly)
t = weekly.transfer
u = t.upgrade
v8 = "aa0353d1438c4fc5c6d10b70e4a7282c26657618"


def check(ep, auth, path):
    data = t.read_bundle(path)
    entries = list(t.databases(data["catalog"]["namespaces"]))
    if not entries or len(entries) != len(data["artifacts"]) or data.get("skipped"):
        raise ValueError("incomplete")
    totals = t.verify_bundle(ep, auth, path)
    rows = indexes = quotas = access = tables = 0
    for i, ((ns, db, meta), artifact) in enumerate(zip(entries, data["artifacts"], strict=True)):
        source = path / f"{artifact.get('file_index', i)}.import.surql"
        t.private_artifact(source)
        if u.digest(source) != artifact["sha256"]:
            raise ValueError("digest")
        with tempfile.TemporaryDirectory() as folder:
            raw, restored = Path(folder)/"raw", Path(folder)/"restored"
            t.export_db_stable(ep, auth, ns, db, meta["definition"], raw, restored)
            if weekly.export_row_hashes(source) != weekly.export_row_hashes(restored):
                raise ValueError("content")
        rows += sum(meta["counts"].values())
        tables += len(meta["tables"])
        indexes += sum(len(info["indexes"]) for info in meta["tables"].values())
        access += len(meta["catalog"]["accesses"])
        quotas += int(meta["quota"] is not None)
    return dict(totals, rows=rows, tables=tables, indexes=indexes, accesses=access, quotas=quotas)


if __name__ == "__main__":
    import getpass
    import sys
    os.umask(0o077)
    try:
        endpoint, user, folder = sys.argv[1:]
        t.check_server(endpoint, "tikv", v8)
        print(check(endpoint, (user, getpass.getpass()), Path(folder)))
    except Exception as exc:
        raise SystemExit("FAIL " + type(exc).__name__) from None
