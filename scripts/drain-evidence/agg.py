"""agg.py <binary> <rows> <row bytes> <memory threshold or -> : dashboard-style queries over one big table; peak memory, latency, and what other users see"""
import base64, http.client, json, os, socket, subprocess, sys, tempfile, threading, time, urllib.request
BIN, ROWS, SIZE, TH = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
H = {"Authorization": "Basic " + base64.b64encode(b"root:root").decode(), "Accept": "application/json", "surreal-ns": "a", "surreal-db": "a"}
def out(k, **v): print(json.dumps({"case": k, **v}, ensure_ascii=False), flush=True)
class S:
    def __init__(self):
        with socket.socket() as s: s.bind(("127.0.0.1", 0)); self.port = s.getsockname()[1]
        env = {**os.environ, "SURREAL_QUERY_TIMEOUT": "30s", "SURREAL_TRANSACTION_TIMEOUT": "30s"}
        if TH != "-": env["SURREAL_MEMORY_THRESHOLD"] = TH
        self.log = tempfile.NamedTemporaryFile("wb", delete=False)
        self.p = subprocess.Popen([BIN, "start", "--no-banner", "--log", "warn", "--user", "root", "--pass", "root", "--bind", f"127.0.0.1:{self.port}", "--allow-all", "tikv://127.0.0.1:2379"], stdout=self.log, stderr=subprocess.STDOUT, env=env)
        for _ in range(200):
            try: urllib.request.urlopen(f"http://127.0.0.1:{self.port}/ready", timeout=3); return
            except OSError: time.sleep(.3)
        raise SystemExit("not ready")
    def q(self, t, timeout=120, scope=True):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try: c.request("POST", "/sql", t.encode(), H if scope else {k: v for k, v in H.items() if not k.startswith("surreal-")})
        except Exception:
            c.close()
            raise
        try:
            r = c.getresponse()
            if t != "SELECT * FROM ent_t;": return json.loads(r.read())
            if ROWS*SIZE>128*1024**2:
                error=r.read(4096)
                assert len(error)<4096 and r.status==200
                item,=json.loads(error)
                assert item["status"]=="ERR" and "memory" in str(item["result"]).lower(),item["status"]
                return [item]
            buf = b""
            count = 0
            start = b""
            import re
            ok = False
            while chunk := r.read(1024*1024):
                if not start: start = chunk[:200]
                buf += chunk
                prefix, _, buf = buf.rpartition(b",")
                if not prefix:
                    buf = chunk if not buf else buf
                count += len(re.findall(rb'"id"\s*:', prefix))
                ok |= b'"OK"' in prefix
            count += buf.count(b'"id":')
            out("HTTP", status=r.status, rows=count, start=str(start[:70]), end=str(buf[-90:]))
            assert r.status == 200 and count == ROWS and (ok or b'"OK"' in buf) and buf.rstrip().endswith(b'}]')
            return [{"status": "OK"}]
        finally: c.close()
    def rss(self):
        try: return int(next(l for l in open(f"/proc/{self.p.pid}/status") if l.startswith("VmRSS")).split()[1]) // 1024
        except Exception: return None
    def stop(self): self.p.terminate(); self.p.wait(60)
s = S(); s.q("DEFINE NAMESPACE a; USE NS a; DEFINE DATABASE a; USE DB a; DEFINE TABLE ent_t; DEFINE TABLE other;", scope=False); s.q("CREATE other:1 SET v = 1;")
step = max(1, min(500, 700_000 // SIZE)); todo = iter(range(0, ROWS, step)); lock = threading.Lock()
def load():
    while True:
        with lock: a = next(todo, None)
        if a is None: return
        rows = json.dumps([{"id": i, "kind": f"k{i % 12}", "amount": i % 1000, "name": f"n{i}", "body": os.urandom(SIZE // 2).hex()} for i in range(a, min(a + step, ROWS))])
        for _ in range(30):
            try:
                if s.q(f"INSERT INTO ent_t {rows} RETURN NONE;")[-1]["status"] == "OK": break
            except Exception: pass
            time.sleep(.3)
ts = [threading.Thread(target=load) for _ in range(6)]; t0 = time.time(); [t.start() for t in ts]; [t.join() for t in ts]
assert s.q("SELECT count() AS n FROM ent_t GROUP ALL;")[0]["result"][0]["n"]==ROWS
regions = json.loads(urllib.request.urlopen("http://127.0.0.1:2379/pd/api/v1/regions", timeout=20).read())["count"]
out("装载", 行=ROWS, 每行字节=SIZE, 总MB=ROWS * SIZE // 10**6, 秒=round(time.time() - t0), 分区=regions, 内存保护=TH); s.stop()
Q = {"总数": "SELECT count() AS value FROM ent_t GROUP ALL LIMIT 1;",
     "求和": "SELECT math::sum(amount) AS value FROM ent_t GROUP ALL LIMIT 1;",
     "按类别分组求和": "SELECT kind AS key, string::concat(kind ?? '') AS label, math::sum(amount) AS value FROM ent_t GROUP BY kind ORDER BY value DESC LIMIT 50;",
     "去重计数": "SELECT count() AS value FROM (SELECT name FROM ent_t GROUP BY name) GROUP ALL LIMIT 1;",
     "筛选取前200": "SELECT * FROM ent_t WHERE amount = 7 LIMIT 200;",
     "按非索引列排序取前200": "SELECT * FROM ent_t ORDER BY amount DESC, name LIMIT 200;",
     "整表取回": "SELECT * FROM ent_t;"}
def run(name, sql, n):
    s = S(); time.sleep(2); base = s.rss(); peak = [base]; halt = threading.Event(); other = [0, 0, 0.0]; res = []
    def watch():
        while not halt.is_set(): peak[0] = max(peak[0], s.rss() or 0); time.sleep(.05)
    def neighbour():
        while not halt.is_set():
            t = time.time()
            try: ok = s.q("SELECT * FROM other:1; UPDATE other:1 SET v += 1;", 40); bad = any(x["status"] != "OK" for x in ok); other[1] += bad
            except Exception: other[1] += 1
            other[0] += 1; other[2] = max(other[2], time.time() - t); time.sleep(.2)
    def one():
        t = time.time()
        try: r = s.q(sql, 120); r = r[0] if isinstance(r, list) else {"status": "ERR", "result": r.get("information") or r.get("description") or r}; ans = "OK" if r["status"] == "OK" else str(r["result"])[:260]
        except Exception as e: ans = type(e).__name__
        res.append([ans, round(time.time() - t, 1)])
    w = [threading.Thread(target=watch), threading.Thread(target=neighbour)]; [x.start() for x in w]
    th = [threading.Thread(target=one) for _ in range(n)]; [x.start() for x in th]; [x.join() for x in th]
    time.sleep(10); after = s.rss(); halt.set(); [x.join() for x in w]; alive = s.p.poll() is None
    out("查询", 名称=name, 同时=n, 结果=res, 起始MB=base, 峰值MB=peak[0], 结束10秒后MB=after, 进程还在=alive, 旁人请求=other[0], 旁人失败=other[1], 旁人最长秒=round(other[2], 1))
    if alive: s.stop()
    assert alive and other[1] == 0 and len(res) == n and all(("memory" in x[0].lower()) if ROWS*SIZE>128*1024**2 else x[0]=="OK" for x in res) and other[0]>0
for n in (1, 2, 4):
    run("整表取回", Q["整表取回"], n)
