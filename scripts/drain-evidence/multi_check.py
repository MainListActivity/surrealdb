#!/usr/bin/env python3
"""Usage: multi_check.py <binary> <label> <rounds> <server|store|both>

Three servers write to one cluster while a server, a store, or both are killed and restarted."""
import http.client
import json
import random
import subprocess
import sys
import threading
import time
import uuid

import blackbox as b

BIN, LABEL, ROUNDS, FAULT = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
b.BINARY = BIN
HEAD = {"Authorization": b.AUTH, "Accept": "application/json", **b.SCOPE}
SHAPES = {"three": ("a", "b", "c"), "big": ("d", "e")}
COUNTERS = 4
servers, gate = [b.Server(f"{LABEL}-{i}") for i in range(3)], threading.Lock()
halt = threading.Event()
state = {}          # ident -> [shape, outcome]
lock = threading.Lock()
why, tries, slowest, samples = {}, {}, [0.0], {}


def stores():
    try:
        with __import__("urllib.request").request.urlopen("http://127.0.0.1:2379/pd/api/v1/stores", timeout=10) as r:
            return [(x["store"]["address"][-5:], x["store"]["state_name"], x["status"].get("leader_count"), x["status"].get("region_count")) for x in json.loads(r.read())["stores"]]
    except OSError as e:
        return str(e)


def machine():
    sh = lambda c: subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
    return {"free_mb": sh("free -m | awk '/Mem/{print $7}'"), "disk": sh("df -h / | tail -1 | awk '{print $4}'"), "containers": sh("docker ps -q | wc -l"), "load": sh("cut -c1-15 /proc/loadavg"), "stores": stores(),
            "rss_mb": sh("ps -eo rss,comm --sort=-rss | head -7 | awk '{print int($1/1024) \":\" $2}' | xargs")}


servers[0].sql("".join(f"DEFINE TABLE {t}; DEFINE INDEX k ON {t} FIELDS k UNIQUE; DEFINE INDEX w ON {t} FIELDS w;" for s in SHAPES.values() for t in s)
               + "DEFINE TABLE ctr; DEFINE TABLE inc;" + "".join(f"CREATE ctr:{i} SET n = 0;" for i in range(COUNTERS)))


def body(shape, ident, slot):
    if shape == "count":
        c = slot % COUNTERS
        return f"BEGIN;CREATE inc:⟨{ident}⟩ SET c = {c} RETURN NONE;UPDATE ctr:{c} SET n += 1 RETURN NONE;COMMIT;".encode()
    text = "BEGIN;"
    for t in SHAPES[shape]:
        n, pad = (1, 200) if shape == "three" else (30, 4000)
        text += f"INSERT INTO {t} {json.dumps([{'id': f'{ident}-{i}', 'g': ident, 'k': f'{i}-{ident[::-1]}', 'w': slot, 'p': 'p' * pad} for i in range(n)])} RETURN NONE;"
    return (text + "COMMIT;").encode()


def work(slot, shape):
    while not halt.is_set():
        ident = str(uuid.uuid4())
        with lock:
            state[ident] = [shape, "open"]
        payload, earlier = body(shape, ident, slot), False
        for attempt in range(1, 200):
            with gate:
                port = servers[slot % 3].port
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
            began = time.monotonic()
            inflight[slot] = (began, shape, port)
            try:
                c.request("POST", "/sql", payload, HEAD)
                got = json.loads(c.getresponse().read())
                assert isinstance(got, list)
            except (OSError, http.client.HTTPException, ValueError, AssertionError):
                time.sleep(.3)      # answer never arrived: outcome stays open
                break
            finally:
                c.close(); inflight.pop(slot, None)
                slowest[0] = max(slowest[0], time.monotonic() - began)
            bad = [str(x["result"]) for x in got if x["status"] != "OK"]
            if not bad:
                with lock:
                    state[ident][1] = "ok"; tries[attempt] = tries.get(attempt, 0) + 1
                break
            text = next((x for x in bad if "not executed" not in x), bad[0])
            kind = ("lock " if "resolve lock" in text else "") + ("retry" if "can be retried" in text else "unknown" if "may or may not" in text or "unknown" in text.lower()
                    else "exists" if "already exists" in text or "already contains" in text else "other:" + text[-90:])
            with lock:
                why[kind] = why.get(kind, 0) + 1
                short = shape + "|" + __import__("re").sub(r"[0-9a-f]{8}-[0-9a-f-]{20,}|\\x[0-9a-f]{2}|\d+", "#", text)[:110]
                samples[short] = samples.get(short, [0, text[:500]]); samples[short][0] += 1
            if kind.endswith("retry"):
                earlier = True
                time.sleep(random.uniform(.01, .1))
                continue
            with lock:
                # A retry told the row exists was refused earlier although it had been applied.
                state[ident][1] = "replayed" if kind == "exists" and earlier else "open" if kind == "unknown" else "refused"
            break
        else:
            with lock:
                state[ident][1] = "refused"
        time.sleep(.04)


inflight = {}


def rss(pid):
    try:
        return int(open(f"/proc/{pid}/statm").read().split()[1]) // 256
    except OSError:
        return 0


def watch():
    peak = 0
    while not over.is_set():
        for x in list(servers):
            m = rss(x.process.pid); peak = max(peak, m); top[0] = peak
            if m > 2500:
                b.out("runaway", rss_mb=m, port=x.port, elapsed=round(time.monotonic() - t0), others=[rss(y.process.pid) for y in servers],
                      halted=halt.is_set(), inflight=[(k, round(time.monotonic() - v[0], 1), v[1]) for k, v in list(inflight.items()) if v[2] == x.port], stores=stores())
                sh = lambda c: print(subprocess.run(c, shell=True, capture_output=True, text=True).stdout[-60000:], flush=True)
                subprocess.run(["sudo", "python3", "scripts/drain-evidence/heap.py", str(x.process.pid)])
                before = __import__("os").path.getsize(x.log.name); time.sleep(5)
                print("log bytes in 5 s", __import__("os").path.getsize(x.log.name) - before, flush=True)
                sh(f"tail -c 60000000 {x.log.name} | cut -c1-28 | cut -d. -f1 | uniq -c | tail -25")
                sh(f"tail -c 60000000 {x.log.name} | cut -c30-330 | sed -E 's/[0-9A-F]{{16,}}/HEX/g; s/[0-9]+/#/g' | cut -c1-230 | sort | uniq -c | sort -rn | head -45")
                sh(f"tail -c 200000 {x.log.name} | cut -c1-700 | tail -60")
                b.out("runaway-later", rss_mb=rss(x.process.pid))
                print("RUNAWAY", flush=True)
                __import__("os")._exit(7)
        time.sleep(1)


top, over, t0 = [0], threading.Event(), time.monotonic()
threading.Thread(target=watch, daemon=True).start()


def kill_server():
    i = random.randrange(3)
    with gate:
        servers[i].process.kill(); servers[i].process.wait()
    time.sleep(random.uniform(.5, 3))
    for again in range(4):
        try:
            fresh = b.Server(f"{LABEL}-{i}"); break
        except (AssertionError, OSError) as e:
            b.out("restart-failed", again=again, error=str(e)[:300])
    else:
        return
    with gate:
        servers[i] = fresh


def kill_store():
    store = random.choice(b.STORES)
    subprocess.run(["docker", "kill", "-s", "KILL", store], check=True, stdout=subprocess.DEVNULL)
    time.sleep(random.uniform(3, 12))
    subprocess.run(["docker", "start", store], check=True, stdout=subprocess.DEVNULL)


threads = [threading.Thread(target=work, args=(i, "three" if i < 12 else "count" if i < 21 else "big")) for i in range(27)]
[x.start() for x in threads]
time.sleep(30)
with lock:
    b.out("before-faults", ok={s: sum(x == [s, "ok"] for x in state.values()) for s in ("three", "big", "count")}, kinds=dict(why), **machine())
for lap in range(ROUNDS):
    time.sleep(random.uniform(3, 6))
    jobs = [threading.Thread(target=f) for f in {"server": [kill_server], "store": [kill_store], "both": [kill_store, kill_server], "none": []}[FAULT]]
    [j.start() for j in jobs]; [j.join() for j in jobs]
    time.sleep(6)
    if lap % 5 == 4:
        with lock:
            b.out("so-far", lap=lap + 1, ok=sum(o == "ok" for _, o in state.values()), kinds=dict(why), **machine())
time.sleep(15); halt.set(); [x.join(180) for x in threads]; time.sleep(25)


longest = [0.0]


def read(srv, text):
    began = time.monotonic()
    while True:
        try:
            r = srv.sql(text, check=False, timeout=60)[0]
        except (OSError, http.client.HTTPException) as e:
            r = {"status": "ERR", "result": f"{type(e).__name__}: {e}"}
        longest[0] = max(longest[0], time.monotonic() - began)
        if r["status"] == "OK":
            return r["result"]
        b.out("read-again", port=srv.port, after=round(time.monotonic() - began), text=text[:60], why=str(r["result"])[:300], stores=stores())
        if time.monotonic() - began > 420:
            for store in b.STORES:
                print(store, subprocess.run(["docker", "logs", "--tail", "12", store], capture_output=True, text=True).stderr[-3000:], flush=True)
            raise SystemExit("still unreadable")
        time.sleep(3)


b.out("after-faults", **machine())
have = {}
for s, tables in SHAPES.items():
    for t in tables:
        got = {}
        for g in read(servers[0], f"SELECT VALUE g FROM {t} WITH NOINDEX;"):
            got[g] = got.get(g, 0) + 1
        have[t] = got
ledger = read(servers[1], "SELECT VALUE [<string>record::id(id), c] FROM inc;")
applied = {x[0] for x in ledger}
index_gap = sum(read(srv, f"SELECT VALUE count FROM ONLY (SELECT count() FROM {t} WITH INDEX w WHERE w >= 0 GROUP ALL);") != sum(have[t].values()) for srv in servers for t in have)
for shape in ("three", "big", "count"):
    size = {"three": 1, "big": 30, "count": 1}[shape]
    tables = SHAPES.get(shape, ("inc",))
    part = lambda g: [g in applied] if shape == "count" else [have[t].get(g, 0) == size for t in tables]
    some = lambda g: any(part(g)) or (shape != "count" and any(have[t].get(g) for t in tables))
    group = {k: [g for g, (s, o) in state.items() if s == shape and o == k] for k in ("ok", "open", "refused", "replayed")}
    b.out("total", label=LABEL, fault=FAULT, shape=shape, rounds=ROUNDS, acknowledged=len(group["ok"]),
          acknowledged_missing=sum(not all(part(g)) for g in group["ok"]), refused=len(group["refused"]), refused_but_present=sum(some(g) for g in group["refused"]),
          retried_after_applied=len(group["replayed"]), open=len(group["open"]), open_partial=sum(some(g) and not all(part(g)) for g in group["open"]))
drift = {c: [n, sum(x[1] == c for x in ledger)] for c, n in ((int(str(r[0])), r[1]) for r in read(servers[2], "SELECT VALUE [record::id(id), n] FROM ctr;"))}
b.out("counters", equal=all(x == y for x, y in drift.values()), pairs=drift, index_gap=index_gap, longest_read_seconds=round(longest[0], 1))
b.out("answers", peak_rss_mb=top[0], kinds=why, attempts={str(k): v for k, v in sorted(tries.items())}, slowest_seconds=round(slowest[0], 1))
for k, v in sorted(samples.items(), key=lambda x: -x[1][0])[:14]:
    b.out("sample", kind=k[:60], n=v[0], text=v[1])
[s.stop() for s in servers]
