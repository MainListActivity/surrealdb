#!/usr/bin/env python3
"""provisioning_bench.py — 单库开通模板阶段耗时最小回归（D68 修正案 1）。

用法: provisioning_bench.py <surreal-binary> <template-dir> <out.json>

对给定 surreal 二进制（x86）起一个 tikv 后端实例，按文件名序应用 workspace
模板 *.surql，记录总耗时与逐文件耗时到 out.json。调用方负责先起 tikv
（disposable_tikv_ci.sh）并对比两个版本的输出；本脚本不做门禁判定，只产出证据。
"""
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

def main() -> int:
    binary, template_dir, out_path = sys.argv[1], Path(sys.argv[2]), sys.argv[3]
    port = 18213
    proc = subprocess.Popen(
        [binary, "start", "--bind", f"127.0.0.1:{port}", "--log", "warn",
         "--user", "root", "--pass", "root", "tikv://127.0.0.1:2379"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.time() + 90
        ready = False
        while time.time() < deadline:
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2)
                ready = True
                break
            except Exception:
                time.sleep(1)
        if not ready:
            print("server 未就绪", file=sys.stderr)
            return 1

        def sql(ns: str, db: str, stmt: str) -> None:
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/sql",
                data=stmt.encode(),
                headers={"Accept": "application/json", "surreal-ns": ns, "surreal-db": db},
                method="POST",
            )
            req.add_header("Authorization", "Basic cm9vdDpyb290")
            with urllib.request.urlopen(req, timeout=300) as resp:
                body = resp.read().decode()
            if '"status":"ERR"' in body.replace(" ", ""):
                raise RuntimeError(f"sql error: {body[:400]}")

        sql("", "", "DEFINE NAMESPACE bench; DEFINE DATABASE bench;")
        files = sorted(Path(template_dir).glob("*.surql"))
        if not files:
            print("模板目录无 .surql", file=sys.stderr)
            return 1
        per_file = {}
        t0 = time.monotonic()
        for f in files:
            ft = time.monotonic()
            sql("bench", "bench", f.read_text())
            per_file[f.name] = round(time.monotonic() - ft, 3)
        total = round(time.monotonic() - t0, 3)
        result = {
            "binary_version": subprocess.run(
                [binary, "version"], capture_output=True, text=True
            ).stdout.strip()[:200],
            "template_files": len(files),
            "total_seconds": total,
            "per_file_seconds": per_file,
        }
        Path(out_path).write_text(json.dumps(result, indent=2))
        print(f"total={total}s files={len(files)}")
        return 0
    finally:
        proc.kill()
        proc.wait()

if __name__ == "__main__":
    sys.exit(main())
