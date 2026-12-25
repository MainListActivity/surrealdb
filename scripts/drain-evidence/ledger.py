"""ledger.py : compare the file written before and after every write with the database, read independently"""
import base64, collections, json, sys, urllib.request
def q(t):
    r = urllib.request.Request("http://127.0.0.1:8000/sql", t.encode(), {"Authorization": "Basic " + base64.b64encode(b"root:root").decode(), "Accept": "application/json", "surreal-ns": "app", "surreal-db": "app"}); return json.load(urllib.request.urlopen(r, timeout=120))
rows = [l.rstrip().split("|") for l in open("/tmp/ledger.txt")]
db = collections.Counter(x["op"] for x in q("SELECT op FROM receipt;")[0]["result"]); print("tally", json.dumps(q("SELECT * FROM tally;")[0]["result"], ensure_ascii=False))
bad = 0
for i in sorted({r[1] for r in rows}):
    g = lambda k: [r[4] for r in rows if r[0] == k and r[1] == i]
    s, ok, f = g("start"), g("ok"), g("fail"); rounds = collections.Counter(int(r[2]) for r in rows if r[0] == "start" and r[1] == i)
    v = dict(form=i, started=len(s), distinct=len(set(s)), ok=len(ok), fail=len(f), rounds=len(rounds), first=min(rounds), last=max(rounds), in_db=sum(o in db for o in s), ok_missing=[o for o in ok if o not in db], failed_present=sum(o in db for o in f), twice=sum(db[o] > 1 for o in s))
    bad += bool(v["ok_missing"] or v["failed_present"] or v["twice"]) or len(s) != len(set(s)); print(json.dumps(v))
print("in database but never started", len(set(db) - {r[4] for r in rows if r[0] == "start"})); raise SystemExit(9 if bad else 0)
