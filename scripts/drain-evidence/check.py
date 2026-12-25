#!/usr/bin/env python3
"""只读：查一笔写入是否只生效了一部分。逐库核对四件事，不修改任何数据。

1. 索引：每行按它的索引字段去查索引，必须恰好查到自己；索引里也不能有多出来的行。
2. 关联：每个指向别的记录的字段，指向的记录是否存在。历史上正常删除也会留下空指向，所以只算线索。
3. 累加数：AI 额度桶（预留、已结算、可用）与明细的合计。
4. 时间窗口：列出存储重启前后创建或修改过的行，以及这些行缺失的关联。

用法: half-write-check.py <数据库端口> [--db 库名] [--window 开始/结束]... [--list 每表最多列几行] [--pause 秒]
窗口时间用 UTC，例如 2026-12-18T11:04:00Z/2026-12-18T11:18:00Z；不写就用 12-18 的三次存储重启。
只执行 INFO、SELECT 和 RETURN，逐库逐表串行。凭据用 /etc/surrealdb/drain.netrc（环境变量 NETRC 可覆盖），不回显。
只输出库名、表名、字段名、记录编号、时间和条数，不输出其他内容。
有人正在写入也可以跑：对不上的行会在同一个事务里重新核对，隔 3 秒再核对一次，两次都对不上才报。
退出码：0 没有发现问题；1 索引或累加数对不上；2 有库或表没能核对。
"""
import argparse, base64, json, netrc, os, sys, time, urllib.request

ap = argparse.ArgumentParser(add_help=False)
ap.add_argument("port", type=int); ap.add_argument("--db"); ap.add_argument("--window", action="append")
ap.add_argument("--list", type=int, default=30); ap.add_argument("--pause", type=float, default=.02)
A = ap.parse_args()
WINDOWS = [w.split("/") for w in A.window or ["2026-12-18T11:04:00Z/2026-12-18T11:18:00Z", "2026-12-18T12:27:00Z/2026-12-18T12:42:00Z"]]
user, _, password = netrc.netrc(os.environ.get("NETRC", "/etc/surrealdb/drain.netrc")).authenticators("127.0.0.1")
AUTH = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
LOOKUPS = 250


def sql(text, ns=None, db=None):
    head = {"Authorization": AUTH, "Accept": "application/json"}
    use = f"USE NS {q(ns)}" + (f" DB {q(db)}" if db else "") + "; " if ns else ""
    with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{A.port}/sql", (use + text).encode(), head), timeout=120) as answer:
        parts = json.load(answer)
    if not isinstance(parts, list):
        raise RuntimeError(str(parts)[:160])
    bad = [str(p["result"]) for p in parts if p["status"] != "OK"]
    if bad:
        raise RuntimeError(next((b for b in bad if "not executed" not in b), bad[0])[:160])
    time.sleep(A.pause)
    return [p["result"] for p in parts][1 if ns else 0:]


def q(name):
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


def lit(rid):
    return 'r"' + rid.replace("\\", "\\\\").replace('"', '\\"') + '"'


def plain(col):
    return all(part.replace("_", "a").isalnum() for part in col.replace("`", "").split("."))


def path(col):
    return ".".join(q(part) for part in col.replace("`", "").split("."))  # 关键字作字段名时，结构信息里自带反引号


def recheck(run, table, index, cols, rid):
    """同一个事务里重新比对一行所在的一组：返回 (索引里缺的行, 索引里多的行)"""
    same = " AND ".join(f"{path(c)} = $v.c{i}" for i, c in enumerate(cols))
    got = run(f"BEGIN; LET $v = (SELECT {', '.join(f'{path(c)} AS c{i}' for i, c in enumerate(cols))} FROM ONLY {lit(rid)});"
              f"LET $s = (SELECT VALUE id FROM {q(table)} WITH NOINDEX WHERE {same}); LET $x = (SELECT VALUE id FROM {q(table)} WITH INDEX {q(index)} WHERE {same});"
              f"RETURN {{ missing: IF $v = NONE {{ [] }} ELSE {{ array::complement($s, $x) }}, extra: IF $v = NONE {{ [] }} ELSE {{ array::complement($x, $s) }} }}; COMMIT;")
    got = next(r for r in got if isinstance(r, dict) and "missing" in r)
    return set(got["missing"]), set(got["extra"])


def index_check(run, table, index, cols, unique):
    """返回 (核对的行数, 跳过的行数, 缺的行, 多的行)"""
    pick = ", ".join(f"{path(c)} AS c{i}" for i, c in enumerate(cols))
    rows = run(f"SELECT id, {pick} FROM {q(table)} WITH NOINDEX;")[0]
    groups, skipped = {}, 0
    for r in rows:
        key = [r.get(f"c{i}") for i in range(len(cols))]
        if any(isinstance(k, list) for k in key):
            skipped += 1
        else:
            groups.setdefault(json.dumps(key, sort_keys=True), []).append(r["id"])
    suspects, keys = [], list(groups.values())
    same = " AND ".join(f"{path(c)} = $v.c{i}" for i, c in enumerate(cols))
    for at in range(0, len(keys), LOOKUPS):
        part = keys[at:at + LOOKUPS]
        got = [r for r in run("BEGIN; " + "".join(f"LET $v = (SELECT {pick} FROM ONLY {lit(ids[0])}); SELECT VALUE id FROM {q(table)} WITH INDEX {q(index)} WHERE {same};" for ids in part) + " COMMIT;") if isinstance(r, list)]
        if len(got) != len(part): raise RuntimeError("索引查询的结果条数不对")
        suspects += [ids[0] for ids, found in zip(part, got) if sorted(found) != sorted(ids)]
    # 整个索引从头读一遍，能发现「索引里有、表里没有」的行；数据库不肯用索引读的就没有这一步。
    first = path(cols[0])
    whole = f"SELECT VALUE id FROM {q(table)} WITH INDEX {q(index)} WHERE {first} >= NONE"
    ghosts, full = set(), '"IndexScan"' in json.dumps(run(whole + " EXPLAIN;")[0])
    if full and not skipped:
        ghosts = set(run(whole + ";")[0]) - {r["id"] for r in rows}
    missing, extra = set(), set()
    if suspects or ghosts:
        for turn in range(2):
            now_m, now_x = set(), set()
            for rid in suspects:
                m, x = recheck(run, table, index, cols, rid); now_m |= m; now_x |= x
            if ghosts:
                now_x |= {g for g in ghosts if run(f"RETURN record::exists({lit(g)});")[0] is False} & set(run(whole + ";")[0])
            missing, extra = (now_m, now_x) if turn == 0 else (missing & now_m, extra & now_x)
            if not missing and not extra: break
            if turn == 0: time.sleep(3)
    return len(rows), skipped, missing, extra, full


def links(fields):
    """[(字段, 是否列表)]：只看顶层或对象里的字段，不进列表里的对象"""
    out = []
    for f in fields:
        kind = f.get("kind") or ""
        if "record<" in kind.replace(" ", "") or kind.strip() in ("record", "none | record"):
            if plain(f["name"]): out.append((f["name"], any(k in kind for k in ("array<", "set<"))))
    return out


def broken(col, many):
    p = path(col)
    return (f"(IF type::is_array({p}) {{ {p}.filter(|$x| type::is_record($x) AND !record::exists($x)) }} ELSE {{ [] }})" if many
            else f"(IF type::is_record({p}) AND !record::exists({p}) {{ [{p}] }} ELSE {{ [] }})")


def sums(run, tables):
    """AI 额度：桶上的数与明细合计"""
    if not {"ai_allowance_bucket", "ai_reservation"} <= tables:
        return 0, []
    got = run("BEGIN; RETURN (SELECT id, total, available, reserved, settled, terminated_at FROM ai_allowance_bucket); RETURN (SELECT id, bucket, status, max_amount, settled_amount FROM ai_reservation);"
              "RETURN (SELECT reservation, kind FROM ai_ledger_entry WHERE reservation != NONE); COMMIT;")
    buckets, holds, entries = [r for r in got if r is not None]
    noted, bad = {(e["reservation"], e["kind"]) for e in entries}, []
    for b in buckets:
        mine = [h for h in holds if h["bucket"] == b["id"]]
        held = sum(h["max_amount"] for h in mine if h["status"] == "reserved")
        paid = sum(h.get("settled_amount") or 0 for h in mine if h["status"] == "settled")
        if held != b["reserved"]: bad.append(f"{b['id']} 预留 {b['reserved']}，明细合计 {held}")
        if paid != b["settled"]: bad.append(f"{b['id']} 已结算 {b['settled']}，明细合计 {paid}")
        if b["available"] + b["reserved"] + b["settled"] > b["total"]: bad.append(f"{b['id']} 可用+预留+已结算 超过总数")
    bad += [f"{h['id']} 没有预留流水" for h in holds if (h["id"], "reserve") not in noted]
    return len(buckets) + len(holds), bad


def main():
    started, count = time.time(), dict(databases=0, empty=0, tables=0, indexes=0, rows=0, skipped=0, no_full=0, sums=0)
    wrong, failed, dangling, touched = 0, 0, {}, {}
    for ns in sql("INFO FOR ROOT STRUCTURE;")[0]["namespaces"]:
        for db in sql("INFO FOR NS STRUCTURE;", ns["name"])[0]["databases"]:
            if A.db and db["name"] != A.db: continue
            where = f"{ns['name']}/{db['name']}"; run = lambda text: sql(text, ns["name"], db["name"]); count["databases"] += 1
            try:
                tables = [t["name"] for t in run("INFO FOR DB STRUCTURE;")[0]["tables"]]
            except Exception as e:
                failed += 1; print(f"没能核对  {where}  {type(e).__name__} {str(e)[:140]}"); continue
            try:  # 空表不用查，生产上多数表是空的
                filled = []
                for at in range(0, len(tables), 40):
                    part = tables[at:at + 40]
                    got = run("".join(f"RETURN array::len((SELECT VALUE id FROM {q(t)} LIMIT 1));" for t in part))
                    filled += [t for t, n in zip(part, got) if n]
            except Exception as e:
                failed += 1; print(f"没能核对  {where}  {type(e).__name__} {str(e)[:140]}"); continue
            count["empty"] += len(tables) - len(filled)
            for table in filled:
                count["tables"] += 1
                try:
                    info = run(f"INFO FOR TABLE {q(table)} STRUCTURE;")[0]
                    for ix in info["indexes"]:
                        kind = ix["index"] if isinstance(ix["index"], str) else json.dumps(ix["index"])
                        if kind not in ("", "UNIQUE") or not ix["cols"] or not all(plain(c) for c in ix["cols"]):
                            count["no_full"] += 1; print(f"跳过索引  {where}  {table}.{ix['name']}（不是普通索引）"); continue
                        rows, skipped, missing, extra, full = index_check(run, table, ix["name"], ix["cols"], kind == "UNIQUE")
                        count["indexes"] += 1; count["rows"] += rows; count["skipped"] += skipped; count["no_full"] += not full
                        for label, ids in (("表里有、索引里没有", missing), ("索引里有、表里没有或已改", extra)):
                            if ids:
                                wrong += len(ids); print(f"对不上    {where}  {table}.{ix['name']}  {label} {len(ids)} 行：{', '.join(sorted(ids)[:A.list])}")
                    refs, dates = links(info["fields"]), [f["name"] for f in info["fields"] if "datetime" in (f.get("kind") or "") and "<" not in (f.get("kind") or "") and plain(f["name"])]
                    for col, many in refs:
                        n = run(f"SELECT VALUE count FROM ONLY (SELECT count() FROM {q(table)} WITH NOINDEX WHERE array::len({broken(col, many)}) > 0 GROUP ALL);")[0]
                        if n: dangling[f"{where}  {table}.{col}"] = n
                    for start, end in WINDOWS if dates else []:
                        hit = " OR ".join(f'({path(c)} >= d"{start}" AND {path(c)} <= d"{end}")' for c in dates)
                        lost = "array::concat([], " + ", ".join(broken(c, m) for c, m in refs) + ")" if refs else "[]"
                        for r in run(f"SELECT id, [{', '.join(path(c) for c in dates)}] AS times, {lost} AS lost FROM {q(table)} WITH NOINDEX WHERE {hit};")[0]:
                            touched.setdefault((start, end), {}).setdefault(where, {}).setdefault(table, []).append(
                                (r["id"], [f"{c}={t}" for c, t in zip(dates, r["times"]) if isinstance(t, str) and start[:19] <= t[:19] <= end[:19]], r["lost"]))
                except Exception as e:
                    failed += 1; print(f"没能核对  {where}  {table}  {type(e).__name__} {str(e)[:140]}")
            try:
                n, bad = sums(run, set(tables))
                if bad: time.sleep(3); again = sums(run, set(tables))[1]; bad = [b for b in bad if b in again]
                count["sums"] += n; wrong += len(bad); [print(f"对不上    {where}  额度  {b}") for b in bad]
            except Exception as e:
                failed += 1; print(f"没能核对  {where}  额度  {type(e).__name__} {str(e)[:140]}")
            sys.stdout.flush()
    print("\n空指向（指向的记录不存在，正常删除也会这样，只算线索）：" + ("" if dangling else "无"))
    for k, n in dangling.items(): print(f"  {k}  {n} 行")
    for (start, end) in WINDOWS and map(tuple, WINDOWS):
        found = touched.get((start, end), {}); total = sum(len(r) for t in found.values() for r in t.values())
        print(f"\n窗口 {start} 到 {end}：{total} 行")
        for where, by in found.items():
            for table, rows in by.items():
                lost = [r for r in rows if r[2]]
                print(f"  {where}  {table}  {len(rows)} 行，缺关联 {len(lost)} 行")
                for rid, times, gone in (lost + [r for r in rows if not r[2]])[:A.list]:
                    print(f"    {rid}  {' '.join(times)}{'  缺：' + ', '.join(map(str, gone)) if gone else ''}")
    print(f"\n核对 {count['databases']} 个库、{count['tables']} 张有数据的表（另有 {count['empty']} 张空表没查）、{count['indexes']} 个索引、{count['rows']} 行次；额度明细 {count['sums']} 项；"
          f"字段是列表而跳过 {count['skipped']} 行次；没能查「索引多出来的行」的索引 {count['no_full']} 个；用时 {round(time.time() - started)} 秒")
    print(f"结论：对不上 {wrong} 项，没能核对 {failed} 处")
    return 2 if failed else 1 if wrong else 0


sys.exit(main())
