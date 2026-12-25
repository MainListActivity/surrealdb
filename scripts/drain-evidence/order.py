"""order.py : in file order, which rounds of a later form were noted under an earlier form, and with how many writers"""
import collections
rows = [l.rstrip().split("|") for l in open("/tmp/ledger.txt")]; s = [r for r in rows if r[0] == "start"]
want = {"0": 2, "1": 5, "2": 2}; opened, closed, overlap = {}, set(), 0
for r in rows:
    if r[0] == "start": opened[r[4]] = r; 
    if r[0] in ("ok", "fail"): closed.add(r[4])
blocks = []
for r in s:
    k = (r[1], int(r[2]))
    if not blocks or blocks[-1][0] != k: blocks.append([k, 0])
    blocks[-1][1] += 1
odd = [(k, n) for k, n in blocks if n != want[k[0]]]
# a write that started before the previous round had finished would mean a leftover task
live, late = set(), 0; cur = None
for r in rows:
    if r[0] == "start":
        k = (r[2],); 
        if cur is not None and k != cur and live: late += 1
        cur = k; live.add(r[4])
    elif r[0] in ("ok", "fail"): live.discard(r[4])
print("blocks", len(blocks), "with unexpected writer count", len(odd), "first", odd[:2], "last", odd[-2:], "started while an earlier round was still running", late)
