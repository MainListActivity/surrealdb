"""guard.py <binary> <threshold or -> <container memory> <rounds> : heavy reads against a memory ceiling, next to ordinary saves and a running export"""
import base64, collections, http.client, json, os, subprocess, sys, threading, time, urllib.request
BIN, TH, CAP, ROUNDS = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]); PORT = 18555; NAME = "guarded"
A = {"Authorization": "Basic " + base64.b64encode(b"root:root").decode(), "Accept": "application/json"}
def out(k, **v): print(json.dumps({"case": k, **v}, ensure_ascii=False), flush=True)
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
def call(path, body=None, db=None, timeout=150, method="POST"):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=timeout)
    try:
        c.request(method, path, body, {**A, **({"surreal-ns": "g", "surreal-db": db} if db else {})}); r = c.getresponse(); return r.status, r.read()
    finally: c.close()
def q(t, db="a", timeout=150, scope=True): return json.loads(call("/sql", t.encode(), db if scope else None, timeout)[1])
def up():
    end = time.time() + 120
    while time.time() < end:
        try:
            if urllib.request.urlopen(f"http://127.0.0.1:{PORT}/ready", timeout=3).status == 200: return
        except Exception: time.sleep(.5)
    raise SystemExit("not ready " + sh(f"docker logs --tail 20 {NAME} 2>&1"))
E = {"SURREAL_QUERY_TIMEOUT": "30s", "SURREAL_TRANSACTION_TIMEOUT": "30s", "SURREAL_TIKV_GRPC_MAX_DECODING_MESSAGE_SIZE": "167772160", "SURREAL_EXPORT_BATCH_SIZE": "8", **({} if TH == "-" else {"SURREAL_MEMORY_THRESHOLD": TH})}
for k in ("SURREAL_TIKV_GRPC_MAX_ENCODING_MESSAGE_SIZE", "SURREAL_TIKV_MUTATION_SIZE_LIMIT", "SURREAL_TIKV_ASYNC_COMMIT", "SURREAL_QUOTA_WRITE_FENCE_DRAIN"): E[k] = os.environ[k]
def boot():
    sh(f"docker rm -f {NAME}")
    print(sh(f"docker run -d --name {NAME} --network host --memory={CAP} --memory-swap={CAP} --restart=on-failure " + " ".join(f"-e {k}={v}" for k, v in E.items()) + f" -v {BIN}:/surreal:ro ubuntu:24.04 /surreal start --no-banner --log warn --user root --pass root --bind 127.0.0.1:{PORT} --allow-all tikv://127.0.0.1:2379 2>&1")[-200:]); up()
def rss():
    try: return int(next(l for l in open(f"/proc/{sh('docker inspect -f {{.State.Pid}} ' + NAME)}/status") if l.startswith("VmRSS")).split()[1]) // 1024
    except Exception: return 0
def state(): return dict(zip(("重启次数", "内存不足被杀"), sh(f"docker inspect -f '{{{{.RestartCount}}}} {{{{.State.OOMKilled}}}}' {NAME}").split())) | {"内核杀进程次数": sh("sudo dmesg | grep -c 'Killed process.*surreal'")}
boot()
q("DEFINE NAMESPACE g; USE NS g; DEFINE DATABASE a; DEFINE DATABASE bk; DEFINE DATABASE o; USE DB a; DEFINE TABLE ent_t; USE DB bk; DEFINE TABLE t; USE DB o; DEFINE TABLE n;", scope=False)
todo = iter(range(0, 77000, 24)); lock = threading.Lock()
def load():
    while True:
        with lock: a = next(todo, None)
        if a is None: return
        rows = json.dumps([{"id": i, "kind": f"k{i % 12}", "amount": i % 1000, "body": os.urandom(14500).hex()} for i in range(a, min(a + 24, 77000))])
        for _ in range(30):
            try:
                if q(f"INSERT INTO ent_t {rows} RETURN NONE;")[-1]["status"] == "OK": break
            except Exception: pass
            time.sleep(.3)
ts = [threading.Thread(target=load) for _ in range(6)]; [t.start() for t in ts]; [t.join() for t in ts]
V = 16777216 - 1000
for i in range(24):
    c = base64.b64encode(os.urandom(48)).decode(); call("/import", ("OPTION IMPORT;\nINSERT [{ id: t:%d, v: '%s' }];\n" % (i, (c * (V // 64 + 1))[:V])).encode(), "bk")
for i in range(8): q(f"CREATE n:{i} SET v = 0;", "o")
out("装载完成", 行=q("SELECT count() FROM ent_t GROUP ALL;")[0]["result"], 内存MB=rss(), 保护线=TH, 容器上限=CAP)
want = len(call("/export", None, "bk", 300, "GET")[1]); boot(); time.sleep(3)
def round_(n, heavy, sql, exports):
    halt = threading.Event(); peak = [0]; saves = collections.Counter(); why = collections.Counter(); slow = [0.0]; good = [0] * 8; exp = []; res = []
    start = [q(f"SELECT VALUE v FROM ONLY n:{i};", "o")[0]["result"] for i in range(8)]; before = state(); base = rss()
    def watch():
        while not halt.is_set(): peak[0] = max(peak[0], rss()); time.sleep(.1)
    def saver(i):
        while not halt.is_set():
            t = time.time()
            try:
                r = q(f"SELECT * FROM n:{i}; UPDATE n:{i} SET v += 1;", "o", 40); bad = [str(x["result"])[:130] for x in r if x["status"] != "OK"]
                good[i] += r[-1]["status"] == "OK"
            except Exception as e: bad = [type(e).__name__]
            saves["失败" if bad else "成功"] += 1; [why.update([b]) for b in bad]; slow[0] = max(slow[0], time.time() - t); time.sleep(.1)
    def exporter():
        while not halt.is_set():
            t = time.time()
            try: s, b = call("/export", None, "bk", 200, "GET"); exp.append(["完整" if s == 200 and len(b) == want else f"不完整 {s} {len(b)} {b[:0 if s == 200 else 160]!r} {b[-160:]!r}" if len(b) != want else str(s), round(time.time() - t, 1)])
            except Exception as e: exp.append([type(e).__name__, round(time.time() - t, 1)])
    def big():
        t = time.time()
        try: r = q(sql, "a", 150)[0]; res.append(["成功" if r["status"] == "OK" else str(r["result"])[:170], round(time.time() - t, 1)])
        except Exception as e: res.append([type(e).__name__, round(time.time() - t, 1)])
    bg = [threading.Thread(target=watch)] + [threading.Thread(target=saver, args=(i,)) for i in range(8)] + [threading.Thread(target=exporter) for _ in range(exports)]
    [x.start() for x in bg]; time.sleep(3); hs = [threading.Thread(target=big) for _ in range(heavy)]; [x.start() for x in hs]; [x.join() for x in hs]
    quiet = rss(); time.sleep(8); halt.set(); [x.join() for x in bg]; fall = {}
    for w in (5, 25, 30, 60): time.sleep(w); fall[f"+{w}s"] = rss()
    up(); end = [q(f"SELECT VALUE v FROM ONLY n:{i};", "o")[0]["result"] for i in range(8)]
    out("轮", n=n, 大查询=heavy, 语句=sql[:60], 导出并发=exports, 大查询结果=res, 起始MB=base, 峰值MB=peak[0], 大查询结束时MB=quiet, 之后回落=fall, 保存=dict(saves), 保存失败原因=dict(why), 保存最长秒=round(slow[0], 1), 已确认保存丢失=sum(max(0, s + g - e) for s, g, e in zip(start, good, end)), 导出=exp[:12], 前=before, 后=state())
G = "SELECT kind, math::sum(amount) AS v FROM ent_t GROUP BY kind;"; F = "SELECT * FROM ent_t;"
round_(0, 0, F, 1); round_(0, 0, F, 4)
for n in range(1, ROUNDS + 1):
    round_(n, 1, G, 1); round_(n, 4, G, 1); round_(n, 1, F, 1); round_(n, 4, F, 1); round_(n, 6, F, 0)
print(sh(f"docker logs {NAME} 2>&1 | sed -E 's/^[^ ]+ +//; s/[0-9]+/N/g' | cut -c1-160 | sort | uniq -c | sort -rn | head -15"))
print(sh(f"curl -s -u root:root http://127.0.0.1:{PORT}/metrics | grep -iE 'refus|threshold|tracked' | head"))
