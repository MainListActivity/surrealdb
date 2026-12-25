#!/usr/bin/env python3
"""Usage: contend.py <binary> <label> <rounds> : healthy cluster, writers that meet on the same records"""
import collections, http.client, json, random, sys, threading, time, uuid
import blackbox as b
BIN, LABEL, N = sys.argv[1], sys.argv[2], int(sys.argv[3]); b.BINARY = BIN
HEAD = {"Authorization": b.AUTH, "Accept": "application/json", **b.SCOPE}; srv = b.Server(LABEL)
def q(t):
    c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=180); c.request("POST", "/sql", t.encode(), HEAD); r = json.loads(c.getresponse().read()); c.close(); assert isinstance(r, list), r; return r
assert all(x["status"] == "OK" for x in q("DEFINE TABLE ent; DEFINE INDEX u ON ent FIELDS code UNIQUE; DEFINE INDEX n ON ent FIELDS name; DEFINE TABLE hist; DEFINE TABLE ballot; DEFINE TABLE tally; DEFINE TABLE part; DEFINE INDEX m ON part FIELDS m; DEFINE TABLE basis; DEFINE TABLE bpart; DEFINE INDEX b ON bpart FIELDS basis; CREATE tally:1 SET n = 0;"))
for i in range(64): q(f"CREATE part:p{i} SET m = 1, content = '{uuid.uuid4().hex * 900}' RETURN NONE;")
q("INSERT INTO ent " + json.dumps([{"id": f"r{i}", "code": f"c{i}", "name": f"n{i}", "v": 0, "n": 0} for i in range(1000)]) + " RETURN NONE;")
time.sleep(5)
def sql(shape, n, i, w):
    if shape == "same_cell": return f"BEGIN; UPDATE ent:r1 SET v = {n}, n += 1 RETURN NONE; CREATE hist SET row = ent:r1, v = {n} RETURN NONE; COMMIT;"
    if shape == "other_rows": return f"BEGIN; UPDATE ent:r{100 + i} SET name = 'x{n}', n += 1 RETURN NONE; CREATE hist SET row = ent:r{100 + i}, v = {n} RETURN NONE; COMMIT;"
    if shape == "vote": return f"BEGIN; UPSERT ballot:v{i} SET n += 1 RETURN NONE; UPDATE tally:1 SET n += 1 RETURN NONE; COMMIT;"
    if shape == "paste20": return "BEGIN; " + "".join(f"UPDATE ent:r{200 + (k if i % 2 else 19 - k)} SET name = '{n}-{i}-{k}', n += 1 RETURN NONE; CREATE hist SET row = ent:r{200 + k}, v = {n} RETURN NONE;" for k in range(20)) + " COMMIT;"
    if shape == "paste200": return f"BEGIN; UPDATE ent SET name = string::concat('{n}-{i}-', code), n += 1 WHERE record::id(id) IN {json.dumps([f'r{300 + k}' for k in range(200)])} RETURN NONE; COMMIT;"
    return f"BEGIN; IF !record::exists(basis:b{n}) {{ CREATE basis:b{n} SET content = 'h' RETURN NONE; LET $c = SELECT type::record('bpart', string::concat('b{n}_', record::id(id))) AS id, basis:b{n} AS basis, content FROM part WHERE m = 1; INSERT INTO bpart $c RETURN NONE; }}; COMMIT;"
bad = 0
PLAN = (("same_cell", 2, N), ("other_rows", 2, N), ("vote", 5, N), ("paste20", 2, N), ("paste200", 2, N // 2), ("same_large_batch", 2, N // 2))
for shape, writers, rounds in [p for p in PLAN if len(sys.argv) < 5 or p[0] in sys.argv[4].split(",")]:
    seen, took, final = collections.Counter(), collections.defaultdict(list), collections.Counter()
    for n in range(rounds):
        gate, ends = threading.Barrier(writers), [None] * writers
        def go(i):
            gate.wait(); time.sleep(random.random() * .01); began = time.time(); first = None; text = sql(shape, n, i, writers)
            for attempt in range(40):
                r = q(text); wrong = [str(x["result"]) for x in r if x["status"] != "OK"]; m = " | ".join(sorted(set(wrong)))
                kind = "ok" if not wrong else "unknown" if "outcome is unknown" in m else "lock_retryable" if "resolve lock" in m and "can be retried" in m else "lock_not_retryable" if "resolve lock" in m else "conflict" if "can be retried" in m else "OTHER " + m[:200]
                if first is None: first = (kind, time.time() - began)
                seen_all[kind] += 1
                if kind in ("ok", "unknown"): break
                time.sleep(random.random() * .02)
            ends[i] = (first, kind, time.time() - began)
        seen_all = seen
        th = [threading.Thread(target=go, args=(i,)) for i in range(writers)]; [x.start() for x in th]; [x.join() for x in th]
        for first, last, total in ends: final[last] += 1; took[first[0]].append(first[1]); took["total"].append(total); 
    pct = lambda v: {"n": len(v), "p50": round(sorted(v)[len(v) // 2], 3), "p99": round(sorted(v)[int(len(v) * .99)], 3), "max": round(max(v), 2)}
    print(json.dumps({"label": LABEL, "shape": shape, "writers": writers, "writes": rounds * writers, "first_try": {k: pct(v) for k, v in took.items() if k != "total"}, "all_tries": seen, "after_retries": final, "until_done": pct(took["total"])}), flush=True)
    bad += sum(v for k, v in final.items() if k not in ("ok", "unknown"))
n = {k: q(t)[0]["result"] for k, t in {"cell": "SELECT VALUE n FROM ONLY ent:r1;", "tally": "SELECT VALUE n FROM ONLY tally:1;", "paste20": "SELECT VALUE n FROM ent WHERE record::id(id) IN ['r200','r210','r219'];"}.items()}
print(json.dumps({"label": LABEL, "counts": n, "expected": {"cell": N * 2, "tally": N * 5, "paste20": N * 2}, "gave_up": bad}))
