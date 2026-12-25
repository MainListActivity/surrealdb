#!/usr/bin/env python3
"""Usage: restart_check.py run|time|slow <binary> <label> <rounds>"""
import http.client
import json
import os
import random
import sys
import threading
import time
import urllib.request
import uuid

import blackbox as b

MODE, BIN, LABEL, ROUNDS = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
b.BINARY = BIN
HEAD = {"Authorization": b.AUTH, "Accept": "application/json", **b.SCOPE}
WIDE = ("a", "b", "c")
SHAPES = {  # table -> rows per unit, row padding, workers, acknowledgements before the stop
    "s1": ({"tiny": 1}, 100, 16, (30, 200)),
    "s2": ({"a": 1, "b": 1, "c": 1}, 200, 16, (30, 150)),
    "s3": ({"a": 40, "b": 40, "c": 40}, 5000, 6, (4, 14)),
    "s4": ({"ent_q": 1, "a": 1}, 200, 16, (30, 150)),
}


def pd(path, body=None):
    req = urllib.request.Request("http://127.0.0.1:2379/pd/api/v1/" + path, data=body and json.dumps(body).encode())
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read()


def unit(shape, ident, turn):
    plan, pad, _, _ = SHAPES[shape]
    text = "BEGIN;"
    for t, n in plan.items():
        rows = [{"id": f"{ident}-{i}", "g": ident, "r": turn, "k": f"{i}-{ident[::-1]}", "p": "p" * pad} for i in range(n)]
        text += f"INSERT INTO {t} {json.dumps(rows)} RETURN NONE;"
    return (text + "COMMIT;").encode()


def prepare(srv):
    pd("config", {"max-merge-region-size": 0, "max-merge-region-keys": 0})
    for t in WIDE + ("tiny", "ent_q", "calm"):
        srv.sql(f"DEFINE TABLE {t}; DEFINE INDEX r ON {t} FIELDS r; DEFINE INDEX k ON {t} FIELDS k UNIQUE;")
    if os.environ.get("RULES") == "1":
        print("quota", json.dumps(srv.sql("DEFINE QUOTA ON DATABASE t RULE records FOR RECORD MATCH REGEX /^ent/ LIMIT 1000000;", check=False))[:300], flush=True)
    for t in WIDE + ("calm",):
        for _ in range(40):
            rows = [{"id": (i := str(uuid.uuid4())), "r": -1, "g": i, "k": i[::-1], "p": "p" * 200} for _ in range(200)]
            while srv.sql(f"INSERT INTO {t} {json.dumps(rows)} RETURN NONE;", check=False)[0]["status"] != "OK":
                time.sleep(.2)
    time.sleep(20)
    b.out("ready", label=LABEL, regions=json.loads(pd("regions"))["count"])


def one(srv, shape, turn):
    plan, _, workers, goals = SHAPES[shape]
    acked, tried, lock, dead, at = set(), set(), threading.Lock(), threading.Event(), [None]
    goal = random.randint(*goals)

    def work():
        c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=60)
        while not dead.is_set():
            ident = str(uuid.uuid4())
            body = unit(shape, ident, turn)
            with lock:
                tried.add(ident)
            try:
                c.request("POST", "/sql", body, HEAD)
                raw = c.getresponse().read()
                if all(x["status"] == "OK" for x in json.loads(raw)):
                    with lock:
                        acked.add(ident)
                        now = len(acked) == goal
                    if now:
                        srv.process.kill()
                        at[0] = time.monotonic()
                        dead.set()
                else:
                    with lock:
                        refused.add(ident)
            except (OSError, http.client.HTTPException, ValueError):
                return
            except TypeError:
                print("answer", raw[:200], flush=True)
                return
    refused = set()
    threads = [threading.Thread(target=work) for _ in range(workers)]
    [x.start() for x in threads]
    [x.join(120) for x in threads]
    assert at[0], "never reached the goal"
    srv.process.wait()
    srv = b.Server(LABEL)
    up = time.monotonic() - at[0]
    errors, calm, last = {}, 0, up

    def read(text):
        nonlocal last
        while True:
            r = srv.sql(text, check=False)[0]
            if r["status"] == "OK":
                return r["result"]
            key = str(r["result"]).split(":")[-1].strip()[-70:]
            errors[key] = errors.get(key, 0) + 1
            last = time.monotonic() - at[0]
            assert last < 180, "still unreadable"
            time.sleep(.1)
    calm += srv.sql("SELECT count() FROM calm WHERE r = -1 GROUP ALL;", check=False)[0]["status"] != "OK"
    base, idx = {}, {}
    for t in plan:
        for where, sink in (("WITH NOINDEX", base), ("WITH INDEX r", idx)):
            got = {}
            for g in read(f"SELECT VALUE g FROM {t} {where} WHERE r = {turn};"):
                got[g] = got.get(g, 0) + 1
            sink[t] = got
    full = {g for g in tried if all(base[t].get(g, 0) == n for t, n in plan.items())}
    none = {g for g in tried if not any(base[t].get(g) for t in plan)}
    part = tried - full - none
    unknown = tried - acked - refused
    mism = sum(base[t] != idx[t] for t in plan)
    return srv, {"n_ack": len(acked), "A": len(acked & none), "B1": len(acked & part), "B2": len(part - acked), "C1": len(unknown & full),
                 "C2": len(unknown & none), "D": len(refused & (full | part)), "refused": len(refused), "I": mism}, round(up, 1), round(last, 1), errors, calm


def run():
    srv = b.Server(LABEL)
    prepare(srv)
    totals, waits, errs, calms = {s: {} for s in SHAPES}, {s: [] for s in SHAPES}, {}, 0
    for turn in range(ROUNDS):
        for shape in SHAPES:
            srv, got, up, last, errors, calm = one(srv, shape, turn * 10 + int(shape[1]))
            calms += calm
            for k, v in got.items():
                totals[shape][k] = totals[shape].get(k, 0) + v
            waits[shape].append(last if errors else 0)
            for k, v in errors.items():
                errs[k] = errs.get(k, 0) + v
            if got["A"] or got["B1"] or got["B2"] or got["I"] or got["D"]:
                b.out("hit", shape=shape, turn=turn, up=up, **got)
        if turn % 10 == 9:
            b.out("so-far", turn=turn + 1, totals=totals)
    for shape in SHAPES:
        w = [x for x in waits[shape] if x]
        b.out("total", label=LABEL, shape=shape, stops=ROUNDS, **totals[shape], rounds_with_read_errors=len(w), longest_seconds=max(w, default=0))
    b.out("errors", kinds=errs, unrelated=calms)
    b.out("quota-end", info=str(srv.sql("INFO FOR QUOTA ON DATABASE t;", check=False))[:900],
          actual=srv.sql("SELECT count() FROM ent_q WITH NOINDEX GROUP ALL;")[0]["result"])
    srv.stop()


def measure():
    srv = b.Server("prep"); prepare(srv); srv.stop()
    for lap in range(ROUNDS):
        for setting in ("old", "new", "new-off") if lap % 2 == 0 else ("new-off", "new", "old"):
            os.environ["SURREAL_TIKV_ASYNC_COMMIT"] = "false" if setting.endswith("off") else "true"
            b.BINARY = os.environ["OLD"] if setting == "old" else BIN
            srv = b.Server(LABEL)
            res = {}
            for name, workers, each, plan in (("one-row", 1, 150, "s4"), ("import-200-rows", 1, 15, None), ("vote-16-people", 16, 25, "s2")):
                took, lock = [], threading.Lock()

                def work():
                    c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=60)
                    for _ in range(each):
                        ident = str(uuid.uuid4())
                        if plan:
                            body = unit(plan, ident, 999)
                        else:
                            body = f"INSERT INTO a {json.dumps([{'id': f'{ident}-{i}', 'g': ident, 'r': 999, 'k': f'{i}-{ident[::-1]}', 'p': 'p' * 300} for i in range(200)])} RETURN NONE;".encode()
                        t = time.monotonic()
                        c.request("POST", "/sql", body, HEAD)
                        raw = json.loads(c.getresponse().read())
                        if all(x["status"] == "OK" for x in raw):
                            with lock:
                                took.append((time.monotonic() - t) * 1000)
                work_threads = [threading.Thread(target=work) for _ in range(workers)]
                [x.start() for x in work_threads]
                [x.join() for x in work_threads]
                took.sort()
                res[name] = {"n": len(took), "median_ms": round(took[len(took) // 2], 1), "p95_ms": round(took[int(len(took) * .95)], 1), "over_1s": sum(x > 1000 for x in took), "max_ms": round(took[-1])}
            b.out("time", setting=setting, lap=lap, **res)
            srv.stop()


def slow():
    """One store stops answering for a few seconds, again and again; the server itself is never stopped."""
    import subprocess
    srv = b.Server(LABEL)
    prepare(srv)
    acked, waiting, refused, lock, halt = {}, {}, {}, threading.Lock(), threading.Event()
    reads = {}
    why = {}

    def write(shape):
        c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=120)
        while not halt.is_set():
            ident = str(uuid.uuid4())
            with lock:
                waiting[ident] = shape
            try:
                c.request("POST", "/sql", unit(shape, ident, 5), HEAD)
                got = json.loads(c.getresponse().read())
            except (OSError, http.client.HTTPException, ValueError):
                c.close(); c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=120)
                continue
            with lock:
                waiting.pop(ident)
                if all(x["status"] == "OK" for x in got):
                    acked[ident] = shape
                else:
                    refused[ident] = shape
                    text = next((str(x["result"]) for x in got if x["status"] != "OK" and "not executed" not in str(x["result"])), "?").split(":")[-1].strip()[-70:]
                    why[text] = why.get(text, 0) + 1
            time.sleep(.02)

    def look():
        c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=120)
        while not halt.is_set():
            with lock:
                now = random.sample(list(waiting.items()), min(1, len(waiting)))
            for ident, shape in now:
                t = random.choice(list(SHAPES[shape][0]))
                try:
                    c.request("POST", "/sql", f"SELECT VALUE id FROM {t}:⟨{ident}-0⟩;".encode(), HEAD)
                    st = json.loads(c.getresponse().read())[0]["status"]
                except (OSError, http.client.HTTPException, ValueError):
                    c.close(); c = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=120); st = "lost"
                with lock:
                    reads[st] = reads.get(st, 0) + 1
            time.sleep(.03)
    threads = [threading.Thread(target=write, args=(s,)) for s in ("s2",) * 10 + ("s4",) * 6] + [threading.Thread(target=look) for _ in range(12)]
    [x.start() for x in threads]
    for lap in range(ROUNDS):
        time.sleep(4)
        store = random.choice(b.STORES)
        subprocess.run(["docker", "pause", store], check=True, stdout=subprocess.DEVNULL)
        time.sleep(random.uniform(4, 8))
        subprocess.run(["docker", "unpause", store], check=True, stdout=subprocess.DEVNULL)
    time.sleep(10)
    halt.set()
    [x.join(150) for x in threads]
    time.sleep(25)
    have = {}
    for t in WIDE + ("ent_q",):
        while True:
            r = srv.sql(f"SELECT VALUE g FROM {t} WITH NOINDEX WHERE r = 5;", check=False)[0]
            if r["status"] == "OK":
                have[t] = set(r["result"]); break
            time.sleep(1)
    for shape in ("s2", "s4"):
        need = SHAPES[shape][0]
        ok = [g for g, s in acked.items() if s == shape]
        no = [g for g, s in refused.items() if s == shape]
        open_ = [g for g, s in waiting.items() if s == shape]
        n = lambda g: sum(g in have[t] for t in need)
        b.out("total", label=LABEL, shape=shape, pauses=ROUNDS, n_ack=len(ok), A=sum(n(g) == 0 for g in ok), B1=sum(0 < n(g) < len(need) for g in ok),
              refused=len(no), D_full=sum(n(g) == len(need) for g in no), D_part=sum(0 < n(g) < len(need) for g in no),
              open=len(open_), C1=sum(n(g) == len(need) for g in open_), B2=sum(0 < n(g) < len(need) for g in open_))
    b.out("kinds", reads=reads, refusals=why)
    b.out("missing", ids=[g for g, s in acked.items() if sum(g in have[t] for t in SHAPES[s][0]) < len(SHAPES[s][0])][:20])
    srv.stop()
    b.out("log", sample=[x[:900] for x in open(srv.log.name, errors="replace") if "secondary keys" in x][:12],
          secondary=sum("secondary keys" in x for x in open(srv.log.name, errors="replace")))


def quiet():
    for name, binary in (("old", os.environ["OLD"]), ("new", BIN)):
        b.BINARY = binary
        srv = b.Server(name)
        time.sleep(15)
        srv.drain("POST")
        time.sleep(60)
        text = open(srv.log.name, errors="replace").read()
        b.out("quiet", who=name, drain=srv.drain(), fired=text.count("failsafe fired"))
        srv.stop()


{"run": run, "time": measure, "slow": slow, "quiet": quiet}[MODE]()
