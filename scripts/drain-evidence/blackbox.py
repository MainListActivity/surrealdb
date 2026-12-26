#!/usr/bin/env python3
"""Black-box drain evidence against an unmodified release binary and a disposable TiKV cluster.

Needs scripts/native-quota/disposable_tikv_ci.sh started. Faults are external only: slow or
vanishing loopback clients, `docker pause` of the owned TiKV containers. Prints observations, one
JSON object per line; it classifies nothing as passed by itself.
"""
import base64
import http.client
import json
import os
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time

assert os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted"
BINARY = sys.argv[1]
NAME = f"native-quota-{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}"
STORES = [f"{NAME}-tikv-{i}" for i in range(3)]
AUTH = "Basic " + base64.b64encode(b"root:fixture").decode()
SCOPE = {"surreal-ns": "t", "surreal-db": "t"}
KEYS = ("websockets", "pending_live", "http_in_flight", "write_transactions_open",
        "write_transactions_committing", "maintenance_tasks_in_flight")


def out(case, **values):
    print(json.dumps({"case": case, **values}), flush=True)


class Server:
    def __init__(self, case, tls=None):
        self.case = case
        self.tls = tls
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.log = tempfile.NamedTemporaryFile("wb", delete=False)
        self.process = subprocess.Popen([BINARY, "start", "--no-banner", "--log", os.environ.get("LOGS", "warn"), "--user", "root",
            "--pass", "fixture", "--bind", f"127.0.0.1:{self.port}", "--allow-all",
            *(["--web-crt", tls[0], "--web-key", tls[1]] if tls else []), "tikv://127.0.0.1:2379"],
            stdout=self.log, stderr=subprocess.STDOUT)
        end = time.monotonic() + 90
        while True:
            try:
                if self.call("GET", "/ready", timeout=3)[0] == 200:
                    break
            except OSError:
                pass
            assert time.monotonic() < end and self.process.poll() is None, "server did not start"
            time.sleep(.3)
        self.sql("DEFINE NAMESPACE IF NOT EXISTS t; USE NS t; DEFINE DATABASE IF NOT EXISTS t;", scope={})

    def call(self, method, path, body=None, headers=None, timeout=60):
        c = (http.client.HTTPSConnection("127.0.0.1", self.port, timeout=timeout, context=ssl._create_unverified_context())
             if self.tls else http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout))
        try:
            c.request(method, path, body=body, headers={"Authorization": AUTH, "Accept": "application/json", **(headers or {})})
            r = c.getresponse()
            return r.status, r.read()
        finally:
            c.close()

    def sql(self, text, scope=SCOPE, check=True, timeout=120):
        status, raw = self.call("POST", "/sql", text.encode(), scope, timeout)
        assert status == 200, (status, raw[:200])
        rows = json.loads(raw)
        if check:
            assert all(r["status"] == "OK" for r in rows), str(rows)[:400]
        return rows

    def drain(self, method="GET", timeout=10):
        status, raw = self.call(method, "/_internal/drain", timeout=timeout)
        assert status == 200, status
        d = json.loads(raw)
        return {k: d[k] for k in KEYS}

    def drain_raw(self, method):
        # v5 answers without the newer counts.
        status, raw = self.call(method, "/_internal/drain", timeout=10)
        assert status == 200, status
        return json.loads(raw)

    def watch(self, seconds):
        """Distinct consecutive drain states, with the time each was first seen."""
        began = time.monotonic(); seen = []
        while time.monotonic() - began < seconds:
            try:
                now = list(self.drain(timeout=2).values())
            except (OSError, http.client.HTTPException) as e:
                # Its root authentication reads TiKV: with TiKV frozen the endpoint cannot answer.
                now = "unreachable:" + type(e).__name__
            if not seen or seen[-1][1] != now:
                seen.append([round(time.monotonic() - began, 2), now])
            time.sleep(.05)
        return seen

    def raw_request(self, method, path, body=b"", extra=(), connection="close"):
        s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096); s.settimeout(60)
        s.connect(("127.0.0.1", self.port))
        if self.tls:
            s = ssl._create_unverified_context().wrap_socket(s)
        head = [f"{method} {path} HTTP/1.1", "Host: x", "Authorization: " + AUTH, "Accept: application/json",
                "surreal-ns: t", "surreal-db: t", f"Content-Length: {len(body)}", "Connection: " + connection, *extra, "", ""]
        s.sendall("\r\n".join(head).encode() + body)
        return s

    def stop(self):
        self.process.send_signal(signal.SIGTERM)
        began = time.monotonic()
        for mark in (5, 15, 30, 60, 120, 240):
            try:
                code = self.process.wait(max(0.1, mark - (time.monotonic() - began)))
                took = time.monotonic() - began
                return code if took < 5 else f"{code} after {took:.0f}s"
            except subprocess.TimeoutExpired:
                links = subprocess.run(["ss", "-tnH", "state", "all", f"( sport = :{self.port} )"], capture_output=True, text=True).stdout.split("\n")
                kinds = {}
                for x in links:
                    if x: kinds[x.split()[0]] = kinds.get(x.split()[0], 0) + 1
                cpu = open(f"/proc/{self.process.pid}/stat").read().split(") ")[1].split()[11:13]
                tail = open(self.log.name, errors="replace").read().split("\n")[-9:]
                out("still-stopping", server=self.case, seconds=mark, links=kinds, cpu=cpu, log=[x[:230] for x in tail])
        self.process.kill(); self.process.wait()
        return "killed-after-240s"


def pause(on):
    subprocess.run(["docker", "pause" if on else "unpause", *STORES], check=True, stdout=subprocess.DEVNULL)


def read_all(s):
    data = bytearray()
    while True:
        try:
            chunk = s.recv(1 << 20)
        except OSError as e:
            return bytes(data), type(e).__name__
        if not chunk:
            return bytes(data), "eof"
        data += chunk


def body_state(data, end):
    head, _, body = data.partition(b"\r\n\r\n")
    length = [int(h.split(b":")[1]) for h in head.split(b"\r\n") if h.lower().startswith(b"content-length")]
    if length:
        return {"end": end, "received": len(body), "declared": length[0], "complete": len(body) == length[0]}
    return {"end": end, "received": len(body), "declared": "chunked", "complete": body.endswith(b"0\r\n\r\n")}


def slow_response(name, method, path, body=b"", extra=(), term=False):
    srv = Server(name)
    s = srv.raw_request(method, path, body, extra)
    first = s.recv(1000)
    before = srv.drain()
    srv.drain("POST")
    states = srv.watch(10)  # client reads nothing
    result = dict(first_bytes=len(first), before_drain=before, blocked_states=states)
    if term:
        srv.process.send_signal(signal.SIGTERM); time.sleep(12)
        result["alive_12s_after_term"] = srv.process.poll() is None
        data, end = read_all(s)
        result["client_after_term"] = body_state(first + data, end)
        try:
            result["exit"] = srv.process.wait(60)
        except subprocess.TimeoutExpired:
            result["exit"] = "still-running-60s"; srv.process.kill()
    else:
        data, end = read_all(s)
        result["client"] = body_state(first + data, end)
        result["after_finished"] = srv.watch(2)
        result["exit"] = srv.stop()
    out(name, **result)


def client_gone():
    srv = Server("slow/client-disconnects")
    s = srv.raw_request("GET", "/export"); s.recv(1000)
    held = srv.watch(3); s.close()
    out("slow/client-disconnects", held=held, after=srv.watch(4), exit=srv.stop())


def commit_case(name, hold, abandon=False, conflict=False):
    srv = Server(name)
    srv.sql("UPSERT held:c SET n=0; DELETE held:x;")
    # Dedicated client thread; the transaction reaches COMMIT while TiKV is frozen.
    answer = {}
    text = "BEGIN; UPDATE held:c SET n+=1; CREATE held:x SET v=1; SLEEP 3s; COMMIT;"
    s = srv.raw_request("POST", "/sql", text.encode())
    def reader():
        data, end = read_all(s)
        answer.update(end=end, body=data.partition(b"\r\n\r\n")[2].decode("utf8", "replace")[-600:], at=round(time.monotonic() - began, 2))
    began = time.monotonic()
    if not abandon:
        threading.Thread(target=reader, daemon=True).start()
    time.sleep(1)
    if conflict:
        srv.sql("UPDATE held:c SET n+=10;")
    srv.drain("POST")
    time.sleep(1); pause(True); paused = round(time.monotonic() - began, 2)
    if abandon:
        held = srv.watch(3); s.close(); held += [["client-closed", None]] + srv.watch(max(0, hold - 3))
    else:
        held = srv.watch(hold)
    pause(False)
    after = srv.watch(15)
    srv.drain("DELETE")
    rows = srv.sql("SELECT * FROM held:x; SELECT VALUE n FROM ONLY held:c;", check=False)
    srv.drain("POST")
    out(name, paused_at=paused, hold_s=hold, frozen_states=held, after_states=after, client=answer,
        stored=[r["result"] for r in rows], after_drain_restart=srv.watch(2), exit=srv.stop())


def idle_stall(hold):
    name = f"commit/idle-node-tikv-stall-{hold}s"
    srv = Server(name)
    before = srv.drain(); pause(True); frozen = srv.watch(hold); pause(False)
    out(name, before=before, frozen_states=frozen[-6:], after_states=srv.watch(20)[-6:], exit=srv.stop())


def index_build():
    srv = Server("maintenance/index-build")
    srv.sql("DEFINE TABLE ix; " + "CREATE |ix:3000| SET v = rand::string(40) RETURN NONE;" * 4)
    srv.sql("DEFINE INDEX v ON ix FIELDS v CONCURRENTLY;")
    first = srv.drain("POST"); states = srv.watch(60); srv.drain("DELETE")
    status = srv.sql("INFO FOR INDEX v ON ix;")[-1]["result"]
    out("maintenance/index-build", at_drain=first, states=states, status=str(status)[:300], exit=srv.stop())


def main():
    srv = Server("setup")
    srv.sql("REMOVE TABLE IF EXISTS big; DEFINE TABLE big;")
    for i in range(40):
        srv.sql(f"CREATE |big:300| SET v = string::repeat('{chr(97 + i % 26)}', 2000) RETURN NONE;")
    size = len(srv.call("POST", "/sql", b"SELECT * FROM big;", SCOPE)[1])
    assert size > 20_000_000, size
    out("setup", exit=srv.stop())
    query = b"SELECT * FROM big;"
    cases = [
        lambda: slow_response("slow/sql-one-frame", "POST", "/sql", query),
        lambda: slow_response("slow/sql-one-frame-then-TERM", "POST", "/sql", query, term=True),
        lambda: slow_response("slow/export-stream", "GET", "/export"),
        lambda: slow_response("slow/export-stream-then-TERM", "GET", "/export", term=True),
        client_gone,
        lambda: commit_case("commit/success", 6),
        lambda: commit_case("commit/conflict", 6, conflict=True),
        lambda: commit_case("commit/client-gone", 6, abandon=True),
        lambda: commit_case("commit/outcome-unknown", 45),
        lambda: idle_stall(6),
        lambda: idle_stall(45),
        index_build,
    ]
    failed = 0
    for case in cases:
        try:
            case()
        except Exception as e:
            failed += 1
            out("harness-error", error=repr(e)[:500])
            subprocess.run(["docker", "unpause", *STORES], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
