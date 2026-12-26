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
  const good = await new SignJWT({ email: "bench@example.com", email_verified: true }).setProtectedHeader({ alg: "RS256", kid: "k" }).setSubject("startup-memory-bench").setIssuer("http://127.0.0.1:9/t/ck").setAudience("startup-memory-bench").setIssuedAt().setExpirationTime("1h").sign(pair.privateKey);
  const auth = { headers: { authorization: `Bearer ${good}` } }; const seen = await fetch(`http://127.0.0.1:${port}/api/session/workspaces`, auth); console.log(JSON.stringify({ case: "核对登录", 状态: seen.status, 工作区数: ((await seen.json()) as { workspaces?: unknown[] }).workspaces?.length }));
  await load("预热", "/api/session/workspaces", 500, auth);
  await load("带登录：工作区列表", "/api/session/workspaces", 4000, auth);
  await load("登录无效", "/api/session/workspaces", 4000, { headers: { authorization: `Bearer ${good.slice(0, -8)}AAAAAAAA` } });
''' + s[j:]
s = s.replace("await db.query(fixtureSql).collect();", 'if (process.env.FIXTURE === "old") await db.query(fixtureSql).collect();')
assert "    MASTRA_TELEMETRY_DISABLED" in s
s = s.replace('    MASTRA_TELEMETRY_DISABLED: "1",', '    MASTRA_TELEMETRY_DISABLED: "1", BUN_JSC_useDFGJIT: process.env.BUN_JSC_useDFGJIT ?? "1",')
s = s.replace("input.durationMs + 30_000", "input.durationMs + 600_000")
s = s.replace('  console.log(JSON.stringify({ case: "启动到可用', '  console.log((await readFile(`/proc/${child.pid}/environ`, "utf8")).split("\\0").filter((x) => x.startsWith("BUN_JSC")).join());\n  console.log(JSON.stringify({ case: "启动到可用')
s = s.replace('OIDC_JWKS_URL: "http://127.0.0.1:9/jwks"', "OIDC_JWKS_URL: `http://127.0.0.1:${idp.port}/jwks`")
s = s.replace("async function runScenario(", 'const pair = await generateKeyPair("RS256", { extractable: true }); const jwk = { ...(await exportJWK(pair.publicKey)), kid: "k", alg: "RS256", use: "sig" };\nconst idp = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => Response.json({ keys: [jwk] }) });\nasync function runScenario(', 1)
s = 'import { exportJWK, generateKeyPair, SignJWT } from "../node_modules/jose";\n' + s
open(p, "w").write(s)
