import collections, random, re, sys
pid = sys.argv[1]
areas = []
for line in open(f"/proc/{pid}/smaps"):
    m = re.match(r"([0-9a-f]+)-([0-9a-f]+) (\S+) \S+ \S+ (\d+)", line)
    if m:
        now = [int(m[1], 16), int(m[2], 16), m[3], m[4]]
    elif line.startswith("Rss:"):
        k = int(line.split()[1])
        if k > 512 and now[2].startswith("rw") and now[3] == "0":
            areas.append((k, now[0], now[1]))
print("areas_mb", [round(a[0] / 1024) for a in sorted(areas, reverse=True)[:12]], "total", sum(a[0] for a in areas) // 1024)
mem = open(f"/proc/{pid}/mem", "rb", 0)
kinds, runs, zero, n = collections.Counter(), collections.Counter(), 0, 0
shown = []
for _ in range(6000):
    k, lo, hi = random.choices(areas, [a[0] for a in areas])[0]
    try:
        mem.seek(random.randrange(lo, hi, 4096)); page = mem.read(4096)
    except OSError:
        continue
    n += 1
    if not any(page):
        zero += 1; continue
    longest = max(re.findall(rb"[ -~]{6,}", page) or [b""], key=len)
    runs["text" if len(longest) > 1000 else "mixed" if len(longest) > 40 else "binary"] += 1
    kinds[re.sub(rb"[0-9a-f]{2,}|[0-9]+", b"#", longest)[:70]] += 1
    if len(shown) < 25 and len(longest) < 1000:
        shown.append(page[:192])
print("pages", n, "zero", zero, dict(runs))
for k, v in kinds.most_common(30):
    print(v, k)
for p in shown:
    print(p.hex(" ", 8), "|", re.sub(rb"[^ -~]", b".", p).decode())
