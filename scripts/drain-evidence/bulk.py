"""bulk.py <GB> <seconds>: four clients import plain rows as fast as they can, no contention"""
import base64, http.client, json, os, sys, threading, time, uuid
GB, SECS = float(sys.argv[1]), int(sys.argv[2]); H = {"Authorization": "Basic " + base64.b64encode(b"root:root").decode(), "Accept": "application/json"}
def q(t, scope=True):
    c = http.client.HTTPConnection("127.0.0.1", 8000, timeout=120)
    try: c.request("POST", "/sql", t.encode(), {**H, **({"surreal-ns": "b", "surreal-db": "b"} if scope else {})}); return json.loads(c.getresponse().read())
    finally: c.close()
q("DEFINE NAMESPACE b; USE NS b; DEFINE DATABASE b; USE DB b; DEFINE TABLE r; DEFINE INDEX n ON r FIELDS name;", False)
sent = [0] * 4; errs = {}; end = time.time() + SECS
def run(i):
    while time.time() < end and sum(sent) < GB * 1e9:
        rows = json.dumps([{"name": uuid.uuid4().hex, "v": os.urandom(750).hex()} for _ in range(500)])
        try:
            r = q(f"INSERT INTO r {rows} RETURN NONE;")
            if r[-1]["status"] == "OK": sent[i] += len(rows)
            else: k = str(r[-1]["result"])[:120]; errs[k] = errs.get(k, 0) + 1
        except Exception as e: k = type(e).__name__; errs[k] = errs.get(k, 0) + 1; time.sleep(1)
ts = [threading.Thread(target=run, args=(i,)) for i in range(4)]; t0 = time.time(); [t.start() for t in ts]; [t.join() for t in ts]
print("写入", json.dumps({"GB": round(sum(sent) / 1e9, 2), "行": sum(sent) // 1545, "秒": round(time.time() - t0), "错误": errs}, ensure_ascii=False), flush=True); time.sleep(130)
