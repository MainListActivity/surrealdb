"""clash.py BINARY LABEL ROUNDS: four writers send the same transaction at the same time while the tables keep splitting"""
import sys, json, time, uuid, threading, urllib.request
sys.path.insert(0, "scripts/drain-evidence")
import blackbox as b
from blackbox import out
db = b.Server(sys.argv[2]); T = ("a", "b", "c"); ROUNDS = int(sys.argv[3])
db.sql("".join(f"DEFINE TABLE {t}; DEFINE INDEX k ON {t} FIELDS k UNIQUE; DEFINE INDEX w ON {t} FIELDS w;" for t in T) + "DEFINE TABLE ctr; DEFINE TABLE inc; CREATE ctr:0 SET n = 0;")
fill = lambda: [db.sql(f"INSERT INTO {t} {json.dumps([{'id': 'f' + uuid.uuid4().hex, 'g': 'fill', 'k': uuid.uuid4().hex, 'w': 0, 'p': 'p' * 8000} for _ in range(60)])} RETURN NONE;") for t in T]
regions = lambda: json.load(urllib.request.urlopen("http://127.0.0.1:2379/pd/api/v1/stats/region"))["count"]
for _ in range(12): fill()
time.sleep(10); out("start", label=sys.argv[2], regions=regions())
kinds, odd, allfail, acked = {}, 0, 0, 0


def write(g, got):
    s = time.monotonic()
    r = db.sql("BEGIN;" + "".join(f"CREATE {t}:⟨{g}⟩ SET g = '{g}', k = '{g}', w = 1, p = 'x' RETURN NONE;" for t in T) + f"CREATE inc:⟨{g}⟩ RETURN NONE; UPDATE ctr:0 SET n += 1 RETURN NONE; COMMIT;", check=False)
    why = next((str(x["result"]) for x in r if x["status"] != "OK" and "not executed" not in str(x["result"])), "OK")
    k = "OK" if why == "OK" else ("lock" if "resolve lock" in why else "conflict" if "conflict" in why else why[:90]) + (" retryable" if "can be retried" in why else "")
    got.append((k, round(time.monotonic() - s, 3)))


for n in range(ROUNDS):
    g = uuid.uuid4().hex; got = []
    pair = [threading.Thread(target=write, args=(g, got)) for _ in range(4)]; [x.start() for x in pair]; [x.join() for x in pair]
    for k, s in got: kinds.setdefault(k, []).append(s)
    ok = sum(k == "OK" for k, _ in got); acked += ok; allfail += ok == 0; odd += ok > 1
    if ok == 0: out("nobody", round=n, got=got, regions=regions())
    if n % 100 == 99: fill()
r = [db.sql(f"SELECT VALUE count FROM ONLY (SELECT count() FROM {t} WHERE w = 1 GROUP ALL);")[0]["result"] for t in T] + [db.sql("RETURN array::len((SELECT VALUE id FROM inc));")[0]["result"], db.sql("SELECT VALUE n FROM ONLY ctr:0;")[0]["result"]]
out("clash", label=sys.argv[2], rounds=ROUNDS, nobody_succeeded=allfail, more_than_one=odd, acknowledged=acked, rows_and_counters=r, equal=len(set(r)) == 1 and r[0] == acked,
    seconds={k: {"n": len(v), "median": sorted(v)[len(v) // 2], "p99": sorted(v)[int(len(v) * .99)], "max": max(v)} for k, v in kinds.items()}, regions=regions())
db.stop(); raise SystemExit(0 if len(set(r)) == 1 and r[0] == acked else 9)
