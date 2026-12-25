"""clean.py <server under test> <rounds> <holder>"""
import base64, bisect, collections, glob, http.client, json, os, random, socket, subprocess, sys, tempfile, threading, time, urllib.request, uuid
R = os.environ["RUNNER_TEMP"]
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True, errors="replace").stdout.strip()
STORES = sh("docker ps --format '{{.Names}}' | grep tikv-[0-9] | sort").split()
def out(k, **v): print(json.dumps({"case": k, **v}, ensure_ascii=False), flush=True)
class Srv:
    def __init__(self, binary, ns, **env):
        with socket.socket() as s: s.bind(("127.0.0.1", 0)); self.port = s.getsockname()[1]
        self.log = tempfile.NamedTemporaryFile("wb", delete=False); self.ns = ns
        self.p = subprocess.Popen([binary, "start", "--no-banner", "--log", "warn", "--user", "root", "--pass", "root", "--bind", f"127.0.0.1:{self.port}", "--allow-all", "tikv://127.0.0.1:2379"], stdout=self.log, stderr=subprocess.STDOUT, env={**os.environ, **env})
        for _ in range(200):
            try:
                if urllib.request.urlopen(f"http://127.0.0.1:{self.port}/ready", timeout=3).status == 200: return
            except OSError: time.sleep(.3)
        raise SystemExit("not ready: " + open(self.log.name).read()[-2000:])
    def q(self, t, timeout=90, scope=True):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        h = {"Authorization": "Basic " + base64.b64encode(b"root:root").decode(), "Accept": "application/json", **({"surreal-ns": self.ns, "surreal-db": self.ns} if scope else {})}
        try:
            c.request("POST", "/sql", t.encode(), h); r = json.loads(c.getresponse().read()); assert isinstance(r, list), r; return r
        finally: c.close()
    def kill(self): self.p.kill(); self.p.wait()
    def stop(self):
        self.p.terminate()
        try: self.p.wait(60)
        except subprocess.TimeoutExpired: self.kill()
def unescape(s):
    b = bytearray(); i = 0; e = {"n": 10, "r": 13, "t": 9, "\\": 92, '"': 34, "'": 39}
    while i < len(s):
        if s[i] == "\\":
            if s[i+1].isdigit(): b.append(int(s[i+1:i+4], 8)); i += 4
            else: b.append(e[s[i+1]]); i += 2
        else: b += s[i].encode(); i += 1
    return bytes(b)
def locks():
    t = sh(f"docker exec {STORES[0]} /tikv-ctl --host 127.0.0.1:20160 scan --from z --to zz --limit 20000000 --show-cf lock 2>/tmp/ctl.err")
    keys, key = [], None  # 每个键都会列出，只有带 lock cf value 的才真有锁
    for l in t.splitlines():
        if l.startswith("key: "): key = l[5:].strip()
        elif "lock cf value" in l: keys.append(unescape(key))
    starts = sorted(bytes.fromhex(r.get("start_key") or "") for r in json.loads(urllib.request.urlopen("http://127.0.0.1:2379/pd/api/v1/regions", timeout=20).read())["regions"])
    if not keys and "ilure" in open("/tmp/ctl.err").read(): return {"锁": -1, "错误": open("/tmp/ctl.err").read()[-200:]}
    return {"锁": len(keys), "涉及分区": len({bisect.bisect_right(starts, k[1:]) for k in keys}), "总分区": len(starts)}

WHO, ROUNDS, HOLD = sys.argv[1], int(sys.argv[2]), sys.argv[3]
OFF = {"SURREAL_TIKV_LOCK_CLEANUP_INTERVAL": "0s", "SURREAL_TIKV_GC_ENABLED": "false"}
ON = {"SURREAL_TIKV_LOCK_CLEANUP_INTERVAL": "5s", "SURREAL_TIKV_GC_LIFETIME": "5s", "SURREAL_TIKV_GC_INTERVAL": "1h"}
h = Srv(HOLD, "lk", **OFF); h.q("DEFINE NAMESPACE lk; USE NS lk; DEFINE DATABASE lk;", scope=False); h.q("DEFINE TABLE big;")
rows = lambda n, pad: "INSERT INTO big " + json.dumps([{"id": f"{random.randrange(16**12):012x}", "p": "p" * pad} for _ in range(n)]) + " RETURN NONE;"
for _ in range(80): r = h.q(rows(600, 1500)); assert r[0]["status"] == "OK", r
time.sleep(10)
def count(s):
    for _ in range(40):
        try: return (s.q("SELECT count() FROM big GROUP ALL;")[0]["result"] or [{"count": 0}])[0]["count"]
        except Exception as e: out("计数重试", 原因=repr(e)[:160]); time.sleep(2)  # 存储刚恢复时可能暂时不可用
    raise SystemExit("计数不可读")
hits = bad = total = 0; delay = 400; longest = 0
def begin():
    ids = "FOR $i IN 0..6000 { CREATE type::record('big', string::slice(crypto::md5(string::concat($seed, <string>$i)), 0, 12)) SET p = $pad RETURN NONE; };"
    try: h.q(f"LET $seed = '{uuid.uuid4()}'; LET $pad = string::repeat('q', 600); BEGIN; {ids} COMMIT;", 120)
    except Exception: pass
t0 = time.time(); probe = count(h); begin(); whole = time.time() - t0; time.sleep(2); size = count(h) - probe; out("一笔事务", 行数=size, 秒=round(whole, 1)); base = count(h)
for n in range(ROUNDS * 8):
    if hits >= ROUNDS: break
    th = threading.Thread(target=begin); th.start(); time.sleep(whole * random.uniform(.55, 1.02)); h.kill(); th.join(); time.sleep(4); before = locks()
    if before["锁"] < 200: h = Srv(HOLD, "lk", **OFF); base = count(h); continue
    hits += 1; still = None
    if hits <= 2: s = Srv(WHO, "lk", **OFF); time.sleep(25); still = locks(); s.stop()  # 对照：清理关掉时锁不会自己消失
    s = Srv(WHO, "lk", **ON); at = time.time(); crash = hits % 3 == 0
    if crash:
        time.sleep(random.uniform(0, 5)); victims = random.sample(STORES[1:], 1) + ([] if hits % 2 else [STORES[0]])
        [sh(f"docker kill -s KILL {v}") for v in victims]; time.sleep(4); [sh(f"docker start {v}") for v in victims]; time.sleep(8)
    while time.time() - at < 240:
        left = locks()
        if left["锁"] == 0: break
        time.sleep(2)
    took = round(time.time() - at); longest = max(longest, took); now = count(s); ok = left["锁"] == 0 and now - base in (0, size); bad += not ok; total += before["锁"]
    out("轮", n=hits, 留下=before, 清理关闭25秒后=still, 清理途中强杀存储=victims if crash else None, 清完后=left, 用时秒=took, 事务新增行数=now - base, 通过=ok); base = now; s.stop(); h = Srv(HOLD, "lk", **OFF)
out("总计", 轮数=hits, 不通过=bad, 共清掉锁=total, 最长秒=longest); sys.exit(bool(bad) or hits < ROUNDS)
