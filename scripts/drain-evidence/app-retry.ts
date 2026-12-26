import { appendFileSync } from "node:fs";
// bun app-retry.ts <label> <rounds> : run inside the application checkout; two backends / two browsers write the same records through the real application code
import { Surreal, RecordId } from "surrealdb";
import { createServerSurreal } from "./server/src/db/surreal-close";
import { retryAtomicConflict } from "./server/src/db/atomic-conflict-retry";
import { writeVotingTransaction } from "./server/src/meeting/roster-votes";
import { createBrowserConn } from "./web/src/lib/surreal";
const [label, rounds] = [process.argv[2]!, Number(process.argv[3])]; const URL = "ws://127.0.0.1:8000/rpc";
const warn = console.warn; const noted: Record<string, number> = {};
console.warn = (...a: unknown[]) => { const k = JSON.stringify(a).replace(/,"attempt":\d/, "").slice(0, 160); noted[k] = (noted[k] ?? 0) + 1; };
const login = async (s: Surreal) => { await s.connect(URL, { reconnect: false }); await s.signin({ username: "root", password: "root" }); await s.query("DEFINE NAMESPACE IF NOT EXISTS app; USE NS app; DEFINE DATABASE IF NOT EXISTS app;").collect(); await s.use({ namespace: "app", database: "app" }); return s; };
const servers = [await login(createServerSurreal()), await login(createServerSurreal())];
const raws = [await login(new Surreal()), await login(new Surreal())]; const browsers = raws.map((r) => createBrowserConn(r as never));
const db = servers[0]!;
await db.query("DEFINE TABLE part; DEFINE TABLE copy; DEFINE INDEX b ON copy FIELDS batch; DEFINE TABLE tally; DEFINE TABLE receipt; DEFINE TABLE ballot; DEFINE TABLE ent;").collect();
for (let i = 0; i < 64; i++) await db.query("CREATE type::record('part', $i) SET content = $c RETURN NONE;", { i, c: crypto.randomUUID().repeat(800) }).collect();
const blob = crypto.randomUUID().repeat(20);
await db.query("INSERT INTO ent $rows RETURN NONE;", { rows: Array.from({ length: 200 }, (_, i) => ({ id: new RecordId("ent", i), n: 0, blob })) }).collect();
await new Promise((r) => setTimeout(r, 4000));
// 每笔写入都带一个累加和一张回执：重做若重复生效，累加数会大于回执数或成功数
const shapes: Record<string, { body: string; begin: string; commit: string; writers: number }> = {
  "后端 整批写同一批记录+累加": { writers: 2, begin: "BEGIN;", commit: "COMMIT;", body: `IF !record::exists(type::record('copy', [$n, 0])) { INSERT INTO copy (SELECT type::record('copy', [$n, record::id(id)]) AS id, $n AS batch, content FROM part) RETURN NONE; }; UPDATE type::record('tally', $shape) SET n += 1 RETURN NONE; CREATE receipt SET shape = $shape, op = $op RETURN NONE;` },
  "后端 5 人同时投票+计票": { writers: 5, begin: "BEGIN;", commit: "COMMIT;", body: "UPSERT type::record('ballot', [$n, $who]) SET choice = $op RETURN NONE; UPDATE type::record('tally', $shape) SET n += 1 RETURN NONE; CREATE receipt SET shape = $shape, op = $op RETURN NONE;" },
  "后端 扣同一份额度": { writers: 2, begin: "BEGIN;", commit: "COMMIT;", body: "UPDATE type::record('tally', $shape) SET n += 1 RETURN NONE; CREATE receipt SET shape = $shape, op = $op RETURN NONE;" },
  "网页 两人粘贴同样 200 行+累加": { writers: 2, begin: "BEGIN TRANSACTION;", commit: "COMMIT TRANSACTION;", body: "FOR $i IN IF $who = 0 { 0..200 } ELSE { array::reverse(array::range(0, 200)) } { UPDATE type::record('ent', $i) SET n += 1, blob = $blob RETURN NONE; }; UPDATE type::record('tally', $shape) SET n += 1 RETURN NONE; CREATE receipt SET shape = $shape, op = $op RETURN NONE;" },
  "网页 整批写同一批记录+累加": { writers: 2, begin: "BEGIN TRANSACTION;", commit: "COMMIT TRANSACTION;", body: `IF !record::exists(type::record('copy', [$n, 0])) { INSERT INTO copy (SELECT type::record('copy', [$n, record::id(id)]) AS id, $n AS batch, content FROM part) RETURN NONE; }; UPDATE type::record('tally', $shape) SET n += 1 RETURN NONE; CREATE receipt SET shape = $shape, op = $op RETURN NONE;` },
};
let batch = 0; const only = process.argv[4]?.split(",").map(Number);
for (const [i, [shape, { body, writers, begin, commit }]] of Object.entries(shapes).entries()) {
  if (only && !only.includes(i)) continue;
  await exercise(shape,body,writers,begin,commit);
}
async function exercise(shape: string, body: string, writers: number, begin: string, commit: string): Promise<void> {
  await db.query("UPSERT type::record('tally', $shape) SET n = 0;", { shape }).collect();
  const took: number[] = [], done: string[] = [], failed: Record<string, number> = {}, lost: string[] = [];
  for (let r = 0; r < rounds; r++) {
    batch++;
    await Promise.all(Array.from({ length: writers }, async (_, who) => {
      const op = crypto.randomUUID(), params = { n: batch, who, op, shape, blob }, sql = `${begin} ${body} ${commit}`; const at = performance.now();
      let ok = false;
      try {
        if (shape.includes("投票")) await writeVotingTransaction({ query: (q: string, p: Record<string, unknown>) => servers[who % 2]!.query(q, p).collect() } as never, sql, params);
        else if (shape.startsWith("后端")) await retryAtomicConflict(() => servers[who]!.query(sql, params).collect());
        else await browsers[who]!.query(sql, params);
        ok = true; done.push(op);
      } catch (e) { const m = String((e as Error).message).replace(/[^\x20-\x7e\u4e00-\u9fff]/g, ".").replace(/conflict: .*? This/, "conflict: … This").slice(0, 170); failed[m] = (failed[m] ?? 0) + 1; lost.push(op); }
      appendFileSync("/tmp/results.jsonl", JSON.stringify({ shape, op, ok }) + "\n");
      took.push(performance.now() - at);
    }));
  }
  const [n, ops] = await db.query<[number, string[]]>("SELECT VALUE n FROM ONLY type::record('tally', $shape); SELECT VALUE op FROM receipt WHERE shape = $shape;", { shape }).collect(); const set = new Set(ops); took.sort((a, b) => a - b);
  if (took.length !== writers * rounds || done.length + lost.length !== took.length ||
      n !== ops.length || set.size !== done.length || ops.length !== set.size ||
      done.some(id => !set.has(id)) || lost.some(id => set.has(id))) {
    console.error(JSON.stringify({shape, expected: rounds * writers, attempts: took.length, done: done.length, tally: n, receipts: ops.length, distinct: set.size}));
  }
  console.log(JSON.stringify({ label, shape, 写入: took.length, 成功: done.length, 用户看到失败: failed, 核对: { 累加数: n, 回执数: ops.length, 重复回执: ops.length - set.size, 成功却没有回执: done.filter((o) => !set.has(o)).length, 报失败却已生效: lost.filter((o) => set.has(o)).length }, 毫秒: { p50: Math.round(took[took.length >> 1]!), p99: Math.round(took[Math.floor(took.length * .99)]!), 最长: Math.round(took.at(-1)!) } }));
}
const [dup] = await db.query<[unknown[]]>("SELECT batch, count() AS c FROM copy GROUP BY batch;").collect() as [Array<{ c: number }>];
if (dup.some(row => row.c !== 64)) throw new Error("batch count mismatch");
console.log(JSON.stringify({ label, 批次数: dup.length, 不是64条的批次: dup.filter((x) => x.c !== 64).length, 后端重做记录: noted })); void warn; process.exit(0);
