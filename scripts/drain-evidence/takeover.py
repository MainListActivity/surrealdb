"""takeover.py <first binary> <second binary> <rounds> : first is SIGKILLed mid-write, second takes over"""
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

BIN = {"first": sys.argv[1], "second": sys.argv[2]}; ROUNDS = int(sys.argv[3]); FIRST, SECOND = "first", "second"; live = {}
def start(who): live[who] = Srv(BIN[who], "tk")
def q(who, t, timeout=60): return live[who].q(t, timeout)
LOCKS = locks
start(FIRST); live[FIRST].q("DEFINE NAMESPACE tk; USE NS tk; DEFINE DATABASE tk;", scope=False)
T = {"three": ("a", "b", "c"), "big": ("d", "e")}
r = q(FIRST, "".join(f"DEFINE TABLE {t}; DEFINE INDEX k ON {t} FIELDS k UNIQUE; DEFINE INDEX w ON {t} FIELDS w;" for s in T.values() for t in s) + "DEFINE TABLE ctr; DEFINE TABLE inc; CREATE ctr:0 SET n=0; CREATE ctr:1 SET n=0;")
assert all(x["status"] == "OK" for x in r), r
state, bad_total = {}, 0
def body(shape, i, slot):
    if shape == "count": return f"BEGIN;CREATE inc:⟨{i}⟩ SET c={slot%2} RETURN NONE;UPDATE ctr:{slot%2} SET n+=1 RETURN NONE;COMMIT;"
    n, pad = (1, 200) if shape == "three" else (30, 4000)
    return "BEGIN;" + "".join(f"INSERT INTO {t} {json.dumps([{'id': f'{i}-{j}', 'g': i, 'k': f'{j}-{i[::-1]}', 'w': slot, 'p': 'p' * pad} for j in range(n)])} RETURN NONE;" for t in T[shape]) + "COMMIT;"
def load(who, stop, why):
    def work(slot, shape):
        while not stop.is_set():
            i = str(uuid.uuid4()); t = body(shape, i, slot); state[i] = [shape, "open", who]
            first=None
            for attempt in range(100):
                began=time.monotonic()
                try: got = q(who, t)
                except Exception: why["连接中断"] += 1; time.sleep(.2); break
                bad = [str(x["result"]) for x in got if x["status"] != "OK"]
                if not bad:
                    if first is not None: out("recovered",lap=n,id=i,elapsed=time.monotonic()-first,retries=attempt)
                    state[i][1]="ok"; break
                m = next((x for x in bad if "not executed" not in x), bad[0])
                if "Failed to resolve lock" in m:
                    if who==SECOND and first is None: first=began
                    if who==SECOND: out("waited",lap=n,id=i,elapsed=time.monotonic()-began,after=time.time()-at,shape=shape,retry="can be retried" in m)
                    why["等锁失败"] += 1
                if "can be retried" in m: why["可重试"] += 1; time.sleep(.03); continue
                why[m[-80:]] += 1; state[i][1] = "open" if "unknown" in m else "refused"; break
    th = [threading.Thread(target=work, args=(s, "three" if s < 9 else "count" if s < 13 else "big"), daemon=True) for s in range(18)]
    [x.start() for x in th]; return th
def read(who, t):
    for _ in range(60):
        try:
            r = q(who, t)[0]
            if r["status"] == "OK": return r["result"]
        except Exception as e: r = repr(e)
        out("读重试", why=str(r)[:200]); time.sleep(1)
    raise SystemExit("UNREADABLE")
def check(who):
    miss = part = idx = 0; have = {}
    for t in (t for s in T.values() for t in s):
        have[t] = collections.Counter(read(who, f"SELECT VALUE g FROM {t} WITH NOINDEX;"))
        full = sorted(read(who, f"SELECT VALUE k FROM {t} WITH NOINDEX;"))
        by = sorted(sum((read(who, f"SELECT VALUE k FROM {t} WITH INDEX w WHERE w = {s};") for s in range(18)), []))
        idx += by != full
        if full:
            for k in random.sample(full, min(20, len(full))): idx += read(who, f"SELECT VALUE k FROM {t} WITH INDEX k WHERE k = {json.dumps(k)};") != [k]
    inc = read(who, "SELECT VALUE [<string>record::id(id), c] FROM inc;"); ap = {x[0] for x in inc}
    for i, (s, st, w) in state.items():
        size = 30 if s == "big" else 1
        full = i in ap if s == "count" else all(have[t][i] == size for t in T[s]); some = i in ap if s == "count" else any(have[t][i] for t in T[s])
        miss += st == "ok" and not full; part += some and not full
    ctr = [n - sum(x[1] == int(k) for x in inc) for k, n in read(who, "SELECT VALUE [<string>record::id(id), n] FROM ctr;")]
    return dict(已确认=sum(v[1] == "ok" for v in state.values()), 丢失=miss, 半截=part, 索引不符=idx, 计数差=ctr)
fails = 0; held_total = 0
for n in range(ROUNDS):
    cold = sys.argv[4]!="graceful" and n % 2 == 0  # 偶数轮：先者死后才启动后者；奇数轮：两者同时在线（蓝绿切换的样子）
    if n: start(FIRST)
    alive = SECOND in live and live[SECOND].p.poll() is None
    if cold and alive: live[SECOND].stop()
    if not cold and not alive: start(SECOND)
    halt, why = threading.Event(), collections.Counter(); th = load(FIRST, halt, why); time.sleep(random.uniform(4, 8))
    if sys.argv[4]=="graceful":
        halt.set(); [x.join(70) for x in th]
        assert not any(x.is_alive() for x in th)
        at=time.time(); held=LOCKS()
    else:
        live[FIRST].kill(); halt.set(); at = time.time(); held = LOCKS(); [x.join(70) for x in th]
    if cold: start(SECOND)
    halt2, why2 = threading.Event(), collections.Counter(); th2 = load(SECOND, halt2, why2); time.sleep(8); halt2.set(); [x.join(70) for x in th2]
    if sys.argv[4]=="graceful": live[FIRST].stop()
    got = check(SECOND); time.sleep(2); left = LOCKS()
    held_total += held.get("锁", 0); ok = not (got["丢失"] or got["半截"] or got["索引不符"] or any(got["计数差"])); fails += not ok
    out("轮", n=n, 方式="后者停机状态启动" if cold else "两者同时在线", 强杀时留下的锁=held, 核对=got, 接手后的写入={k: v for k, v in why2.items()}, 接手并核对后剩余的锁=left, 通过=ok)
time.sleep(70); out("总计", 先写=sys.argv[1][-12:], 接手=sys.argv[2][-12:], 轮数=ROUNDS, 不通过=fails, 累计留下的锁=held_total, 清理一轮后剩余=LOCKS(), 最终核对=check(SECOND))

sys.exit(bool(fails))
