// node|bun mini.mjs [rounds] : every outer pass makes fresh variables; closures made in that pass must only see those
const rounds = Number(process.argv[2] ?? 400); const shapes = { alpha: { writers: 2 }, beta: { writers: 5 }, gamma: { writers: 2 }, delta: { writers: 2 }, epsilon: { writers: 5 }, zeta: { writers: 2 } };
const send = (v) => new Promise((r) => setTimeout(() => r([{ v, text: "x".repeat(200) }]), Math.random() * 4)); let calls = 0;
const redo = async (run) => { for (let n = 1; ; n += 1) { try { const o = run(); return await o; } catch (e) { if (n > 5) throw e; await new Promise((r) => setTimeout(r, 1)); } } };
const wrong = [];
for (const [i, [shape, { writers }]] of Object.entries(shapes).entries()) {
  const took = [], done = [], failed = {}, lost = [], stale = [];
  globalThis.current = { shape, took, done };
  for (let r = 0; r < rounds; r++) {
    await Promise.all(Array.from({ length: writers }, async (_, who) => {
      const op = crypto.randomUUID(), params = { who, op, shape, i, r }; const at = performance.now();
      if (shape !== globalThis.current.shape || took !== globalThis.current.took) globalThis.bad = (globalThis.bad ?? 0) + 1;
      try {
        if (shape.includes("beta")) await redo(() => { if (++calls % 9 === 0) throw new Error("again"); return send(params); });
        else if (shape.startsWith("g")) await redo(() => { if (++calls % 7 === 0) throw new Error("again"); return send(params); });
        else await send(params);
        done.push(op);
      } catch (e) { const m = String(e.message).slice(0, 170); failed[m] = (failed[m] ?? 0) + 1; lost.push(op); }
      took.push(performance.now() - at);
    }));
  }
  if (took.length !== rounds * writers || done.length !== rounds * writers || globalThis.bad) wrong.push(`${shape} took=${took.length} done=${done.length} want=${rounds * writers} stale=${globalThis.bad ?? 0}`); globalThis.bad = 0;
}
console.log(wrong.length ? "MINI WRONG " + wrong.join("; ") : "MINI right");
