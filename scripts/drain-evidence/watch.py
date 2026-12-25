"""every 5 s: database memory, partitions, lock-scan requests seen by storage; at 1 GB dump what fills the memory, then stop the database"""
import json, re, subprocess, sys, time, urllib.request
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True, errors="replace").stdout.strip()
def get(u):
    try: return urllib.request.urlopen(u, timeout=10).read().decode()
    except Exception: return ""
pd = sh("docker ps --format '{{.Names}}' | grep -- '-pd$'"); ip = sh("docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' " + pd)
def scans():
    n = 0
    for i in range(3):
        for l in get(f"http://{ip}:{20260+i}/metrics").splitlines():
            if l.startswith("tikv_grpc_msg_duration_seconds_count") and "kv_scan_lock" in l: n += float(l.split()[-1])
    return int(n)
top = 0; last = None
while True:
    pid = sh("pgrep -x surreal | head -1")
    if not pid: time.sleep(2); continue
    m = re.search(r"VmRSS:\s+(\d+)", sh(f"cat /proc/{pid}/status")); rss = int(m[1]) // 1024 if m else 0; top = max(top, rss)
    try: regions = json.loads(get("http://127.0.0.1:2379/pd/api/v1/regions"))["count"]
    except Exception: regions = None
    s = scans(); print("内存监测", json.dumps({"MB": rss, "最高MB": top, "分区": regions, "扫锁请求累计": s, "本次增加": None if last is None else s - last}, ensure_ascii=False), flush=True); last = s
    if rss > 1000:
        print(sh(f"sudo python3 scripts/drain-evidence/heap.py {pid}")[:6000], flush=True)
        print("超过 1GB，停止数据库", sh(f"kill -9 {pid}"), flush=True); break
    time.sleep(5)
