import re, sys
p = "server/scripts/bench-startup-memory.ts"; s = open(p).read()
s = s.replace('"--pass", surrealPass, "memory",', '"--pass", surrealPass, `rocksdb:///tmp/cost-${Date.now()}`,')
i = s.index("  while (Date.now() - listeningAt.getTime() < input.durationMs"); j = s.index('  if (child.exitCode === null) child.kill("SIGTERM");')
s = s[:i] + '''  const cpu = async () => { const f = (await readFile(`/proc/${child.pid}/stat`, "utf8")).split(") ")[1]!.split(" "); return (Number(f[11]) + Number(f[12])) / 100; };
  const c0 = await cpu(); await Bun.sleep(15_000); const c1 = await cpu();
  const load = async (name: string, path: string, total: number, init?: RequestInit) => {
    const a = await cpu(), t = performance.now(), took: number[] = []; let left = total; const status: Record<string, number> = {};
    await Promise.all(Array.from({ length: 20 }, async () => { while (left-- > 0) { const x = performance.now(); const r = await fetch(`http://127.0.0.1:${port}${path}`, init); await r.arrayBuffer(); status[r.status] = (status[r.status] ?? 0) + 1; took.push(performance.now() - x); } }));
    took.sort((x, y) => x - y); console.log(JSON.stringify({ case: name, 次数: total, 状态: status, 秒: +((performance.now() - t) / 1000).toFixed(2), 中位毫秒: +took[total >> 1]!.toFixed(2), p99毫秒: +took[Math.floor(total * .99)]!.toFixed(2), CPU秒: +((await cpu()) - a).toFixed(2) }));
  };
  console.log(JSON.stringify({ case: "启动到可用（含迁移）", 工作区: input.workspaces, 秒: (listeningAt.getTime() - startedAt.getTime()) / 1000, CPU秒: c0, 之后15秒CPU: +(c1 - c0).toFixed(2) }));
  await load("健康检查", "/health", 6000);
  const pad = (o: unknown) => Buffer.from(JSON.stringify(o)).toString("base64url");
  await load("带令牌请求（验签失败）", "/api/workspaces", 6000, { headers: { authorization: `Bearer ${pad({ alg: "RS256", kid: "x" })}.${pad({ sub: "a", iss: "b" })}.${"a".repeat(342)}` } });
  await load("JSON 请求 100KB", "/api/feedback", 3000, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ rows: Array.from({ length: 1000 }, (_, i) => ({ i, text: "内容".repeat(12) })) }) });
''' + s[j:]
s = s.replace("await db.query(fixtureSql).collect();", 'if (process.env.FIXTURE === "old") await db.query(fixtureSql).collect();')
assert "    MASTRA_TELEMETRY_DISABLED" in s
s = s.replace('    MASTRA_TELEMETRY_DISABLED: "1",', '    MASTRA_TELEMETRY_DISABLED: "1", BUN_JSC_useDFGJIT: process.env.BUN_JSC_useDFGJIT ?? "1",')
s = s.replace("input.durationMs + 30_000", "input.durationMs + 600_000")
s = s.replace('  console.log(JSON.stringify({ case: "启动到可用', '  console.log((await readFile(`/proc/${child.pid}/environ`, "utf8")).split("\\0").filter((x) => x.startsWith("BUN_JSC")).join());\n  console.log(JSON.stringify({ case: "启动到可用')
open(p, "w").write(s)
