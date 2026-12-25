"""one.py <kill|stop> <rounds> <prefill MB> : one store, one capped server"""
import os, base64, http.client, json, random, subprocess, sys, threading, time, uuid, os, collections, urllib.request
DOWN = [int(x) for x in os.environ.get('DOWN', '0,1,4,10').split(',')]
LIGHT = os.environ.get('LIGHT')
MODE, ROUNDS, FILL = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
S = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
H = {"Authorization": "Basic " + base64.b64encode(b"root:root").decode(), "Accept": "application/json", "surreal-ns": "o", "surreal-db": "o"}
def vm(c): return subprocess.run(["sudo", "bash", "-c", c], capture_output=True, text=True, stdin=subprocess.DEVNULL).stdout.strip()
def q(t, timeout=60, h=H):
    c = http.client.HTTPConnection("127.0.0.1", 28099, timeout=timeout)
    try:
        c.request("POST", "/sql", t.encode(), h); r = json.loads(c.getresponse().read()); assert isinstance(r, list), r; return r
    finally: c.close()
def regions(): return json.loads(urllib.request.urlopen("http://127.0.0.1:3379/pd/api/v1/regions", timeout=10).read())["count"]
def out(k, **v): print(json.dumps({"case": k, **v}), flush=True)
q("DEFINE NAMESPACE IF NOT EXISTS o; USE NS o; REMOVE DATABASE IF EXISTS o; DEFINE DATABASE o;", h={k: v for k, v in H.items() if not k.startswith("surreal")})
T = {"three": ("a", "b", "c"), "big": ("d", "e")}
r = q("".join(f"DEFINE TABLE {t}; DEFINE INDEX k ON {t} FIELDS k UNIQUE; DEFINE INDEX w ON {t} FIELDS w;" for s in T.values() for t in s) + "DEFINE TABLE ctr; DEFINE TABLE inc; CREATE ctr:0 SET n=0; CREATE ctr:1 SET n=0; DEFINE TABLE fill;")
assert all(x["status"] == "OK" for x in r), r
for i in range(FILL * 2):
    x = q("INSERT INTO fill " + json.dumps([{"id": f"{uuid.uuid4()}", "p": "x" * 5000} for _ in range(100)]) + " RETURN NONE;"); assert x[0]["status"] == "OK", x
time.sleep(5)
state, lock, halt, infl, why = {}, threading.Lock(), threading.Event(), {}, collections.Counter()
def body(shape, i, slot):
    if shape == "count": return f"BEGIN;CREATE inc:⟨{i}⟩ SET c={slot%2} RETURN NONE;UPDATE ctr:{slot%2} SET n+=1 RETURN NONE;COMMIT;"
    n, pad = (1, 200) if shape == "three" else (30, 4000)
    return "BEGIN;" + "".join(f"INSERT INTO {t} {json.dumps([{'id': f'{i}-{j}', 'g': i, 'k': f'{j}-{i[::-1]}', 'w': slot, 'p': 'p' * pad} for j in range(n)])} RETURN NONE;" for t in T[shape]) + "COMMIT;"
longest = [0]
def work(slot, shape):
    while not halt.is_set():
        i = str(uuid.uuid4()); t = body(shape, i, slot); state[i] = [shape, "open"]
        for _ in range(100):
            infl[slot] = time.time()
            try: got = q(t, 900)
            except Exception as e: why[type(e).__name__] += 1; time.sleep(.3); break
            finally: longest[0] = max(longest[0], time.time() - infl.pop(slot))
            bad = [str(x["result"]) for x in got if x["status"] != "OK"]
            if not bad: state[i][1] = "ok"; break
            m = next((x for x in bad if "not executed" not in x), bad[0])
            if "can be retried" in m: why["retry"] += 1; time.sleep(.03); continue
            why[m[-60:]] += 1; state[i][1] = "open" if "unknown" in m or "may or may not" in m else "refused"; break
        time.sleep(float(LIGHT) if LIGHT else .02)
def mem():
    x = vm("systemctl show sone -p MemoryCurrent -p MemoryPeak -p NRestarts | xargs"); d = dict(y.split("=") for y in x.split()); return {"now_mb": int(d["MemoryCurrent"]) >> 20 if d["MemoryCurrent"].isdigit() else -1, "peak_mb": int(d["MemoryPeak"]) >> 20 if d.get("MemoryPeak", "").isdigit() else -1, "restarts": int(d["NRestarts"])}
th = [threading.Thread(target=work, args=(s, "three" if s < 9 else "count" if s < 13 else "big"), daemon=True) for s in range(18)]
[x.start() for x in th]; time.sleep(8); out("start", regions=regions(), mem=mem(), ok=sum(v[1] == "ok" for v in list(state.values())))
for lap in range(ROUNDS):
    down = random.choice(DOWN)
    vm(f"kill -{'9' if MODE=='kill' else '15'} $(cat /var/tmp/one/tikv.pid); while kill -0 $(cat /var/tmp/one/tikv.pid) 2>/dev/null; do sleep .1; done; sleep {down}; bash {S}/one/tikv.sh {S}")
    t0 = time.time(); base = sum(v[1] == "ok" for v in list(state.values())); back = None
    while time.time() - t0 < 25:
        time.sleep(1)
        if back is None and sum(v[1] == "ok" for v in list(state.values())) > base + 15: back = round(time.time() - t0)
    old = [round(time.time() - x) for x in infl.values() if time.time() - x > 15]
    out("lap", lap=lap, down=down, writes_back_after=back, stuck_over_15s=len(old), oldest=max(old, default=0), mem_restarts=mem(), regions=regions(), ok=sum(v[1] == "ok" for v in list(state.values())))
t0 = time.time(); halt.set(); [x.join(max(0.1, 60 - (time.time() - t0))) for x in th]
out("drained", still_waiting=len(infl), mem=mem(), longest=round(longest[0]))
def read(t):
    a = time.time()
    while time.time() - a < 1800:
        try:
            r = q(t, 900)[0]
            if r["status"] == "OK": return r["result"]
        except Exception as e: r = repr(e)
        out("read-again", why=str(r)[:200], mem=mem()); time.sleep(3)
    raise SystemExit("UNREADABLE")
have = {t: collections.Counter(read(f"SELECT VALUE g FROM {t} WITH NOINDEX;")) for s in T.values() for t in s}
inc = read("SELECT VALUE [<string>record::id(id), c] FROM inc;"); ap = {x[0] for x in inc}
for s in ("three", "big", "count"):
    size = 30 if s == "big" else 1
    full = (lambda i: i in ap) if s == "count" else (lambda i: all(have[t][i] == size for t in T[s]))
    any_ = (lambda i: i in ap) if s == "count" else (lambda i: any(have[t][i] for t in T[s]))
    g = collections.defaultdict(list); [g[v[1]].append(i) for i, v in list(state.items()) if v[0] == s]
    out("total", shape=s, acknowledged=len(g["ok"]), missing=sum(not full(i) for i in g["ok"]), refused=len(g["refused"]), refused_present=sum(any_(i) for i in g["refused"]), open=len(g["open"]), open_partial=sum(any_(i) and not full(i) for i in g["open"]))
out("counters", pairs=[[n, sum(x[1] == int(k) for x in inc)] for k, n in read("SELECT VALUE [<string>record::id(id), n] FROM ctr;")], mem=mem(), why=dict(why.most_common(8)))

warn = vm("sed -E 's/^[^ ]+ +//; s/[0-9]+/N/g' /var/tmp/one/fork.log | cut -c1-110 | sort | uniq -c | sort -rn | head -12"); print(warn, flush=True)
m = subprocess.run("curl -s -u root:root http://127.0.0.1:28099/metrics | grep -E 'pass_total.*tikv_lock_cleanup|resident|process_' | head", shell=True, capture_output=True, text=True).stdout; print(m, flush=True)
