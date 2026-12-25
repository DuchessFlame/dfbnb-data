#!/usr/bin/env python3
r"""Route maps for the farming route pages (data/farming_routes/<set>.json).

  <item folder>\04 Page Maps\<set>-route-<n>-map.jpg            stop numbers + the walking line
  <item folder>\04 Page Maps\<set>-route-<n>-close-up-map.jpg   crowded part of a route, larger

House style: illustrated background with map markers, amber dots, white stop numbers,
faint green line with arrows (gap = fast travel), legend box, watermark.
Needs MAPPALACHIA_DB, MAPPALACHIA_DIR, GUIDES_ROOT.

  python src/render_farming_route_maps.py [set ...] [--only 1,2]
"""
import json, math, os, sys
from PIL import Image, ImageDraw

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import render_spawn_maps as R
import map_style, map_watermark
import build_farming_routes as F

LINE = (190, 255, 60)


def smooth(p, n=30):
    if len(p) < 3:
        return list(p)
    o, p = [], [(2 * p[0][0] - p[1][0], 2 * p[0][1] - p[1][1])] + p + \
        [(2 * p[-1][0] - p[-2][0], 2 * p[-1][1] - p[-2][1])]
    for a, b, c, d in zip(p, p[1:], p[2:], p[3:]):
        t1 = math.dist(a, b) ** .5 or 1e-3
        t2 = t1 + (math.dist(b, c) ** .5 or 1e-3)
        t3 = t2 + (math.dist(c, d) ** .5 or 1e-3)
        L = lambda u, v, s, e, t: tuple(((e - t) * i + (t - s) * j) / (e - s) for i, j in zip(u, v))
        for i in range(n):
            t = t1 + (t2 - t1) * i / n
            A, B, C = L(a, b, 0, t1, t), L(b, c, t1, t2, t), L(c, d, t2, t3, t)
            o.append(L(L(A, B, 0, t2, t), L(B, C, t1, t3, t), t1, t2, t))
    return o + [p[-2]]


def draw(base, stops, lines, title, unit, out, width, pad=(75, 150, 75, 110), size=58, start=True):
    """stops: [(n, (x, y) on the 4096 map, count)]"""
    xs = [s[1][0] for s in stops] + [p[0] for l in lines for p in l]
    ys = [s[1][1] for s in stops] + [p[1] for l in lines for p in l]
    x0, y0, x1, y1 = min(xs) - pad[0], min(ys) - pad[1], max(xs) + pad[2], max(ys) + pad[3]
    if x1 - x0 < 460:
        d = (460 - (x1 - x0)) / 2
        x0, x1 = x0 - d, x1 + d
    x0, y0, x1, y1 = int(max(0, x0)), int(max(0, y0)), int(min(4096, x1)), int(min(4096, y1))
    k = width / (x1 - x0)
    W, H = width, int((y1 - y0) * k)
    P = lambda p: ((p[0] - x0) * k, (p[1] - y0) * k)
    im = base.crop((x0, y0, x1, y1)).resize((W, H), Image.LANCZOS)
    im = map_watermark.apply(im, corner="bottom-left")
    dots = [P(s[1]) for s in stops]
    # the walking line, one stroke per stretch between fast travels
    lay = Image.new("L", (W * 2, H * 2), 0)
    d = ImageDraw.Draw(lay)
    path = []
    for l in lines:
        t = [(a * 2, b * 2) for a, b in map(P, smooth([tuple(p) for p in l]))]
        path += t
        if len(t) < 2:
            continue
        d.line(t, fill=150, width=22, joint="curve")
        for a in t:
            d.ellipse([a[0] - 11, a[1] - 11, a[0] + 11, a[1] + 11], fill=150)
        acc = 200
        for a, b in zip(t, t[1:]):
            acc += math.dist(a, b)
            if acc > 460 and math.dist(a, b) > .5 and all(math.dist((b[0] / 2, b[1] / 2), q) > 44 for q in dots):
                acc, an = 0, math.atan2(b[1] - a[1], b[0] - a[0])
                d.polygon([(b[0] + 44 * math.cos(an + o), b[1] + 44 * math.sin(an + o)) for o in (0, 2.4, -2.4)],
                          fill=235)
    im.paste(Image.new("RGB", (W, H), LINE), (0, 0), lay.resize((W, H), Image.LANCZOS))
    d = ImageDraw.Draw(im)
    r = 15
    for x, y in dots:
        d.ellipse([x - r, y - r, x + r, y + r], fill=R.DOT_FILL, outline=(0, 0, 0), width=3)
    # numbers: the spot round the dot that covers the least
    font, boxes = R._font(size), []
    line_pts = [(a / 2, b / 2) for a, b in path[::3]]
    for (n, _p, _c), (x, y) in zip(stops, dots):
        l, t, rr, b = d.textbbox((0, 0), str(n), font=font, stroke_width=6)
        w, h = rr - l, b - t
        best = None
        for gap in (8, 26, 48, 74):
            for a in range(0, 360, 30):
                cx = x + math.cos(math.radians(a)) * (r + gap + w / 2)
                cy = y - math.sin(math.radians(a)) * (r + gap + h / 2)
                q = (cx - w / 2, cy - h / 2, cx + w / 2, cy + h / 2)
                if q[0] < 6 or q[1] < 6 or q[2] > W - 6 or q[3] > H - 6:
                    continue
                hit = lambda o: max(0, min(q[2], o[2]) - max(q[0], o[0])) * max(0, min(q[3], o[3]) - max(q[1], o[1]))
                cost = gap * 14 + sum(hit(o) * 6 for o in boxes) \
                    + sum(hit((u - r - 3, v - r - 3, u + r + 3, v + r + 3)) * 5 for u, v in dots) \
                    + sum(9 for u, v in line_pts if q[0] < u < q[2] and q[1] < v < q[3])
                if best is None or cost < best[0]:
                    best = (cost, cx, cy, q, gap)
        _, cx, cy, q, gap = best
        boxes.append(q)
        if gap > 26:
            d.line([(x, y), (cx, cy)], fill=(0, 0, 0), width=5)
            d.line([(x, y), (cx, cy)], fill=(255, 255, 255), width=2)
            d.ellipse([x - r, y - r, x + r, y + r], fill=R.DOT_FILL, outline=(0, 0, 0), width=3)
        d.text((cx, cy), str(n), font=font, anchor="mm", fill=(255, 255, 255), stroke_width=6, stroke_fill=(0, 0, 0))
    total = sum(s[2] for s in stops)
    map_style.legend(im, title, [{
        "text": f"{len(stops)} stops, {total} {unit}",
        "swatch": lambda dd, cx, cy, s: dd.ellipse([cx - s * .45, cy - s * .45, cx + s * .45, cy + s * .45],
                                                   fill=R.DOT_FILL, outline=(0, 0, 0), width=2)}],
        avoid=dots + [((q[0] + q[2]) / 2, (q[1] + q[3]) / 2) for q in boxes])
    os.makedirs(os.path.dirname(out), exist_ok=True)
    im.save(out, "JPEG", quality=88, optimize=True)
    print(" ", os.path.basename(out), im.size, os.path.getsize(out) // 1024, "KB")


def main():
    only = None
    if "--only" in sys.argv:
        only = {int(x) for x in sys.argv[sys.argv.index("--only") + 1].split(",")}
    want = [a for a in sys.argv[1:] if a in F.sets()]
    conn = R._db()
    spaces = R.load_spaces(conn)
    to_px = R.projector(spaces[R.APPALACHIA_SPACE])
    at = lambda ref: to_px(*conn.execute("SELECT x, y FROM Position WHERE instanceFormID=?", (int(ref, 16),)).fetchone())
    base = None
    for key in F.sets():
        if want and key not in want:
            continue
        cfg = F.load(key)
        R._PAGE["slug"], R._PAGE["title"] = key, cfg["name"]
        if base is None:
            base = Image.open(R.icon_background(to_px)).convert("RGB")
            if base.size != (4096, 4096):
                base = base.resize((4096, 4096), Image.LANCZOS)
        root = os.path.join(os.environ["GUIDES_ROOT"], *cfg["guides_folder"].split("/"), "04 Page Maps")
        for r in cfg["routes"]:
            if only and r["n"] not in only:
                continue
            stops = []
            for i, s in enumerate(r["stops"], 1):
                p = [at(x) for x in s["refs"]]
                stops.append((i, (sum(a[0] for a in p) / len(p), sum(a[1] for a in p) / len(p)), len(s["refs"])))
            slug = f"{key}-route-{r['n']}"
            title = f"{cfg['name']} Route {r['n']}: {r['region']}"
            wide = r["region"] == "Toxic Valley"
            draw(base, stops, r["lines"], title, cfg["plural"], os.path.join(root, slug + "-map.jpg"),
                 2200 if wide else 1500, size=54 if wide else 62)
            c = r.get("closeup")
            if c:
                part = [s for s in stops if c["from_stop"] <= s[0] <= c["to_stop"]]
                keep = {tuple(round(v, 1) for v in s[1]) for s in part}
                lines = [l for l in r["lines"] if all(tuple(p) in keep for p in l)]
                draw(base, part, lines, f"{cfg['name']} Route {r['n']}: stops {c['from_stop']} to {c['to_stop']}",
                     cfg["plural"], os.path.join(root, slug + "-close-up-map.jpg"), 1800, pad=(40, 40, 40, 40), size=58)


if __name__ == "__main__":
    main()
