"""reply.py BINARY LABEL ROUNDS: a proxy between the database and each store loses chosen answers; every row is then counted."""
import sys, os, json, time, uuid, random, threading, http.client
from concurrent import futures
import grpc
sys.path.insert(0, "scripts/drain-evidence")
import blackbox as b
from blackbox import out
LABEL, ROUNDS = sys.argv[2], int(sys.argv[3])
BIG = [("grpc.max_receive_message_length", -1), ("grpc.max_send_message_length", -1)]
lock = threading.Lock()
plan = {"mode": None, "ver": None, "until": 0, "store": None, "mark": b"-"}
seen = {"answers lost": 0, "rollbacks": 0, "rollback answers": {}}


def fields(buf):
    i, r = 0, {}
    def varint(i):
        v = s = 0
        while True:
            x = buf[i]; i += 1; v |= (x & 127) << s; s += 7
            if x < 128: return v, i
    while i < len(buf):
        k, i = varint(i)
        if k & 7 == 0: v, i = varint(i)
        elif k & 7 == 2: n, i = varint(i); v = buf[i:i + n]; i += n
        elif k & 7 == 1: v = buf[i:i + 8]; i += 8
        elif k & 7 == 5: v = buf[i:i + 4]; i += 4
        else: raise ValueError(k)
        r.setdefault(k >> 3, []).append(v)
    return r


class Through(grpc.GenericRpcHandler):
    def __init__(self, n):
        self.n = n; self.ch = grpc.insecure_channel(f"127.0.0.1:{30160 + n}", options=BIG)

    def service(self, details):
        name = details.method.rsplit("/", 1)[1]; call = self.ch.unary_unary(details.method)

        def run(req, ctx):
            lose = False
            with lock:
                if name == "KvPrewrite" and plan["mode"] and plan["ver"] is None and plan["mark"] in req: plan["ver"] = fields(req)[4][0]
                if name == "KvCommit" and plan["mode"]:
                    if plan["ver"] == fields(req)[2][0]:
                        if plan["store"] is None: plan.update(store=self.n, until=time.time() + 3.5)
                        lose = True
                        if plan["mode"] == "never arrives": ctx.abort(grpc.StatusCode.UNAVAILABLE, "lost before the store")
                if plan["mode"] == "store silent" and plan["store"] == self.n and time.time() < plan["until"]: lose = True
                if name == "KvBatchRollback" and plan["ver"] is not None and fields(req)[2][0] == plan["ver"]: seen["rollbacks"] += 1; mine = True
                else: mine = False
            if lose and name not in ("KvCommit",): ctx.abort(grpc.StatusCode.UNAVAILABLE, "store unreachable")
            try:
                got = call(req, timeout=60)
            except grpc.RpcError as e:
                ctx.abort(e.code(), e.details())
            if mine:
                with lock:
                    k = ",".join(str(x) for x in sorted(fields(got))) or "ok"; seen["rollback answers"][k] = seen["rollback answers"].get(k, 0) + 1
            if lose:
                with lock: seen["answers lost"] += 1
                ctx.abort(grpc.StatusCode.UNAVAILABLE, "answer lost")
            return got
        return grpc.unary_unary_rpc_method_handler(run)


keep = []
for n in range(3):
    s = grpc.server(futures.ThreadPoolExecutor(64), handlers=[Through(n)], options=BIG); assert s.add_insecure_port(f"127.0.0.1:{20160 + n}"); s.start(); keep.append(s)
db = b.Server(LABEL)
T = ("a", "b", "c")
db.sql("".join(f"DEFINE TABLE {t}; DEFINE INDEX k ON {t} FIELDS k UNIQUE; DEFINE INDEX w ON {t} FIELDS w;" for t in T) + "DEFINE TABLE ctr; DEFINE TABLE inc; CREATE ctr:0 SET n = 0;")
for t in T:
    for _ in range(12):
        db.sql(f"INSERT INTO {t} {json.dumps([{'id': 'f' + uuid.uuid4().hex, 'g': 'fill', 'k': uuid.uuid4().hex, 'w': 0, 'p': 'p' * 8000} for _ in range(60)])} RETURN NONE;")
import urllib.request
regions = lambda: json.load(urllib.request.urlopen("http://127.0.0.1:2379/pd/api/v1/stats/region"))["count"]
time.sleep(15); out("start", label=LABEL, regions=regions())
told = {}


def write(g):
    return db.sql("BEGIN;" + "".join(f"CREATE {t}:⟨{g}⟩ SET g = '{g}', k = '{g}', w = 1, p = 'x' RETURN NONE;" for t in T) + f"CREATE inc:⟨{g}⟩ RETURN NONE; UPDATE ctr:0 SET n += 1 RETURN NONE; COMMIT;", check=False)


def look(g):
    text = "BEGIN;" + "".join(f"RETURN array::len((SELECT VALUE id FROM {t}:⟨{g}⟩)); RETURN array::len((SELECT VALUE id FROM {t} WITH INDEX k WHERE k = '{g}'));" for t in T) + f"RETURN array::len((SELECT VALUE id FROM inc:⟨{g}⟩)); RETURN (SELECT VALUE n FROM ONLY ctr:0); RETURN array::len((SELECT VALUE id FROM inc)); COMMIT;"
    for _ in range(40):
        r = db.sql(text, check=False)
        if all(x["status"] == "OK" for x in r): return [x["result"] for x in r if x["result"] is not None]
        time.sleep(1)
    raise SystemExit("unreadable " + str(r)[:400])


bad = 0; sums = {}; waits = {}; reads = {}
for mode in ("answer lost", "store silent", "never arrives"):
    for n in range(ROUNDS):
        g = uuid.uuid4().hex
        with lock: plan.update(mode=mode, ver=None, until=0, store=None, mark=g.encode()); seen.update({"answers lost": 0, "rollbacks": 0, "rollback answers": {}})
        t = time.monotonic(); r = write(g); took = round(time.monotonic() - t, 1)
        with lock: plan.update(mode=None); info = json.loads(json.dumps(seen))
        err = next((str(x["result"]) for x in r if x["status"] != "OK" and "not executed" not in str(x["result"])), "OK")
        t = time.monotonic(); tries = 0
        while any(x["status"] != "OK" for x in db.sql("UPDATE ctr:0 SET n += 0 RETURN NONE;", check=False)): tries += 1; time.sleep(.05)
        others = round(time.monotonic() - t, 2); waits.setdefault(mode, []).append(others)
        t = time.monotonic(); now = look(g); reads.setdefault(mode, []).append(round(time.monotonic() - t, 2)); rows = now[:7]; torn = len(set(rows)) > 1 or now[7] != now[8]
        told[g] = (mode, rows)
        kind = "只生效一部分" if len(set(rows)) > 1 or torn else "全部生效" if rows[0] else "全部没有"
        sums.setdefault(mode, {}); sums[mode][kind] = sums[mode].get(kind, 0) + 1; bad += torn
        if n < 4 or torn and n < 8: out("round", mode=mode, n=n, told=err[:200], seconds=took, a_b_c_rows_and_index_inc=rows, counter=now[7], ledger=now[8], what=kind, **info)
        if torn: db.sql("UPDATE ctr:0 SET n = array::len((SELECT VALUE id FROM inc)) RETURN NONE;")
with lock: plan.update(mode=None)
clash = []
for n in range(60):
    g = uuid.uuid4().hex; got = []
    def one(): s = time.monotonic(); r = write(g); got.append((round(time.monotonic() - s, 3), next((str(x["result"])[:60] for x in r if x["status"] != "OK" and "not executed" not in str(x["result"])), "OK")))
    pair = [threading.Thread(target=one) for _ in range(4)]; [x.start() for x in pair]; [x.join() for x in pair]
    clash += got; rows = look(g)[:7]
    if len(set(rows)) > 1: bad += 1; out("clash torn", rows=rows)
kinds = {}
for s, k in clash: kinds.setdefault(k, []).append(s)
out("clash", n=60, seconds={k: {"n": len(v), "median": sorted(v)[len(v) // 2], "max": max(v)} for k, v in kinds.items()})
time.sleep(100)
later = {}
for g, (mode, rows) in told.items():
    r = look(g)[:7]; k = f"{mode}: " + ("仍只有一部分" if len(set(r)) > 1 else "一致") + ("" if r == rows else "（与当时不同）"); later[k] = later.get(k, 0) + 1
out("total", label=LABEL, rounds_each=ROUNDS, result=sums, next_writer_seconds={k: [sorted(v)[len(v) // 2], max(v)] for k, v in waits.items()}, next_reader_seconds={k: [sorted(v)[len(v) // 2], max(v)] for k, v in reads.items()}, after_100_seconds=later, regions=regions())
import subprocess, datetime
open("/tmp/n.netrc", "w").write("machine 127.0.0.1 login root password fixture\n"); os.chmod("/tmp/n.netrc", 0o600)
broken_index = sum(len(set(r[2 * i:2 * i + 2])) > 1 for g, (m, _) in told.items() for r in [look(g)] for i in range(3))
out("expected", rows_whose_index_differs=broken_index)
db.sql("""DEFINE FIELD noted_at ON c TYPE option<datetime>; DEFINE FIELD source ON c TYPE option<record<a>>; LET $i = (SELECT VALUE id FROM c WHERE g = 'fill' LIMIT 1); UPDATE $i SET noted_at = time::now(), source = a:gone;""")
now = datetime.datetime.now(datetime.timezone.utc)
r = subprocess.run([sys.executable, "scripts/drain-evidence/check.py", str(db.port), "--list", "60", "--window", (now - datetime.timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ") + "/" + (now + datetime.timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ")], capture_output=True, text=True, env={**os.environ, "NETRC": "/tmp/n.netrc"})
print(r.stdout, r.stderr[-1500:], "exit", r.returncode, flush=True)
db.stop(); os._exit(0 if not bad else 9)
