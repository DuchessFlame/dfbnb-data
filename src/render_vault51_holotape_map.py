#!/usr/bin/env python3
r"""
render_vault51_holotape_map.py - the Vault 51 holotape map and keycard map (26 Dec 2026).

Duchess: bigger markers and watermark, and a line from each holotape to its name,
with the names beside the vault so nothing covers the map.

Reads   tsv/NOTE2_Export_*.tsv (positions + names), Mappalachia img/cell/Vault51Dungeon.jpg
Writes  <page folder>\04 Page Maps\vault-51-holotape-map.jpg (--set keycards: vault-51-keycards-inside-map.jpg)
Numbers = data/secrets/vault-51-keycards/holotapes.json, shared with the lore checklist.

Usage:  python src/render_vault51_holotape_map.py [--set keycards] [--closeups] [--out FILE]
Env:    MAPPALACHIA_DIR, GUIDES_ROOT (as the other map scripts)
"""
import argparse, csv, glob, itertools, json, os, random, sys
from PIL import Image, ImageDraw

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import map_style as ms
import map_watermark as wm
import render_spawn_maps as rsm
import tsv_source

CELL = "Vault51Dungeon"
with open(os.path.join(REPO, "data", "secrets", "vault-51-keycards", "holotapes.json"), encoding="utf-8") as _fh:
    GROUPS = [(g["label"], tuple(g["colour"]), g["edids"]) for g in json.load(_fh)["groups"]]
S = 4096
CROP = (600, 3760)     # the part of the 4096 picture the vault fills (x)
SIDE = 1240            # name column each side
R = 42                 # marker radius (Mappalachia's own were about 10)


def rows():
    f = tsv_source.newest("NOTE2_Export_*.tsv") if hasattr(tsv_source, "newest") else sorted(glob.glob(os.path.join(REPO, "tsv", "NOTE2_Export_*.tsv")))[-1]
    with open(f, encoding="utf-8") as fh:
        by = {r["edid"]: r for r in csv.DictReader(fh, delimiter="\t") if r["cell"] == CELL}
    out = []
    for g, col, ids in GROUPS:
        for e in ids:
            r = by[e]
            out.append(dict(n=len(out) + 1, name=r["name"], group=g, col=col, x=float(r["x"]), y=float(r["y"])))
    return out


# Keycards (REFR ids checked in SeventySix.esm 28 Nov 2026) and the 7 card readers. Which card a
# reader takes: 4 Executive / 1 Security / 2 Overseer; matched to the readers by place (the two on the
# top level = Overseer, the one towards the reactor rooms = Security).
EXEC, SEC, OVER = (255, 193, 7), (0, 209, 255), (255, 120, 170)
CARDS = [(0x60D058, "E1", "Executive Keycard 1 - Laundry dryer", EXEC),
         (0x60D057, "E3", "Executive Keycard 3 - table above the stage", EXEC),
         (0x60D05A, "E2", "Executive Keycard 2 - bedside table", EXEC),
         (0x60D182, "S", "Security Keycard - desk", SEC),
         (0x60D059, "O", "Overseer Keycard - corner of the desk", OVER)]
READERS = {EXEC: [6345097, 6345098, 6345101, 6345104], SEC: [6345089], OVER: [6345109, 6345113]}


def card_rows(conn):
    pos = lambda i: conn.execute("SELECT x, y FROM Position WHERE instanceFormID=?", (i,)).fetchone()
    cards = [dict(n=n, name=t, group="", col=c, x=pos(i)[0], y=pos(i)[1]) for i, n, t, c in CARDS]
    return cards, [dict(col=c, x=pos(i)[0], y=pos(i)[1]) for c, ids in READERS.items() for i in ids]


def cross(a, b, c, d):
    o = lambda p, q, r: (q[0]-p[0])*(r[1]-p[1]) - (q[1]-p[1])*(r[0]-p[0])
    return o(a, b, c)*o(a, b, d) < 0 and o(c, d, a)*o(c, d, b) < 0


def near(p, a, b):
    L = (b[0]-a[0])**2 + (b[1]-a[1])**2
    t = max(0, min(1, ((p[0]-a[0])*(b[0]-a[0]) + (p[1]-a[1])*(b[1]-a[1])) / L))
    return ((a[0]+t*(b[0]-a[0])-p[0])**2 + (a[1]+t*(b[1]-a[1])-p[1])**2) ** .5


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--set", choices=["holotapes", "keycards"], default="holotapes")
    ap.add_argument("--out")
    ap.add_argument("--closeups", action="store_true", help="also write vault-51-holotape-NN-map.jpg to 03 Region Tiles")
    a = ap.parse_args()
    keys = a.set == "keycards"
    a.out = a.out or os.path.join(wm.GUIDES_ROOT, ".Quests", "Unmarked Quests", "Vault 51 Keycards", "04 Page Maps",
                                  "vault-51-keycards-inside-map.jpg" if keys else "vault-51-holotape-map.jpg")
    conn = rsm._db()
    pts, readers = card_rows(conn) if keys else (rows(), [])
    to_px = rsm.projector(next(s for s in rsm.load_spaces(conn).values() if s["edid"] == CELL))
    W = SIDE * 2 + CROP[1] - CROP[0]
    img = Image.new("RGB", (W, S), (0, 0, 0))
    img.paste(Image.open(os.path.join(ms.MAPPALACHIA, "img", "cell", CELL + ".jpg")).convert("RGB")
              .crop((CROP[0], 0, CROP[1], S)), (SIDE, 0))
    for p in pts + readers:
        x, y = to_px(p["x"], p["y"])
        p["p"] = (x * S / rsm.S - CROP[0] + SIDE, y * S / rsm.S)
        print(p.get("n", "reader"), p.get("name", ""), [round(v) for v in (p["p"][0] - SIDE + CROP[0], p["p"][1])])

    # watermark under the lines and names, 1.5x the usual tile
    t = wm._tile_layer((int(W / 1.5), int(S / 1.5)), 0.17).resize((W, S), Image.BICUBIC)
    img = Image.alpha_composite(img.convert("RGBA"), t).convert("RGB")
    if keys:
        leg = [("Executive Keycard", 3, EXEC), ("Security Keycard", 1, SEC), ("Overseer Keycard", 1, OVER),
               ("Executive card reader", 4, EXEC, "diamond"), ("Security card reader", 1, SEC, "diamond"),
               ("Overseer card reader", 2, OVER, "diamond")]
    else:
        leg = [(g, len(i), c) for g, c, i in GROUPS]
    box = ms.legend(img, "Vault 51 Keycards" if keys else "Vault 51 Holotapes", leg, scale=0.85)
    ms.BADGE_FACTOR = 0.95
    img = wm._badge(img.convert("RGBA")).convert("RGB")
    d = ImageDraw.Draw(img)

    # one close-up per holotape for the lore checklist (03 Region Tiles)
    if a.closeups:
        cd = os.path.join(os.path.dirname(os.path.dirname(a.out)), "03 Region Tiles")
        os.makedirs(cd, exist_ok=True)
        base = Image.open(os.path.join(ms.MAPPALACHIA, "img", "cell", CELL + ".jpg")).convert("RGB")
        for p in pts:
            x, y = p["p"][0] - SIDE + CROP[0], p["p"][1]
            w, h = 1280, 720
            x0, y0 = int(min(S - w, max(0, x - w / 2))), int(min(S - h, max(0, y - h / 2)))
            c = base.crop((x0, y0, x0 + w, y0 + h)).resize((1600, 900), Image.LANCZOS)
            c = wm.apply(c)
            k, dd = 1.25, ImageDraw.Draw(c)
            cx, cy = (x - x0) * k, (y - y0) * k
            dd.ellipse([cx-44, cy-44, cx+44, cy+44], fill=(255, 255, 255))
            dd.ellipse([cx-38, cy-38, cx+38, cy+38], fill=p["col"], outline=(15, 15, 15), width=5)
            dd.text((cx, cy), str(p["n"]), font=ms.font(50), fill=(15, 15, 15), anchor="mm")
            c.save(os.path.join(cd, f"vault-51-holotape-{p['n']:02d}-map.jpg"), "JPEG", quality=85, optimize=True)

    # sides: leftmost 7 left, the rest right; then swap / slide until no line crosses another or runs over a marker
    byx = sorted(pts, key=lambda p: p["p"][0])
    left, right = byx[:len(pts) // 2], byx[len(pts) // 2:]
    f = ms.font(62)
    bh = 104
    m = ms.margin(img)
    def slots(n, y0, y1):
        return [y0 + (y1 - y0) * i / (n - 1) for i in range(n)]
    def line(p, y, side):
        w = d.textlength(p["name"], font=f) + 150
        return (m + w if side == "L" else W - m - w), y
    def cost(order, ys, side):
        ls = [(p["p"], line(p, y, side)) for p, y in zip(order, ys)]
        c = sum(5000 for u, v in itertools.combinations(ls, 2) if cross(*u, *v))
        for p, (s, e) in zip(order, ls):
            c += abs(s[1] - e[1])
            for (_q, b) in ls:   # not over another name box
                if b is not e and min(s[0], e[0]) < b[0] < max(s[0], e[0]):
                    at = e[1] + (s[1] - e[1]) * (b[0] - e[0]) / (s[0] - e[0])
                    c += 3000 * (abs(at - b[1]) < bh / 2 + 22)
            c += sum(3000 for q in pts + readers if q is not p and near(q["p"], s, e) < R + 22)
        return c
    for grp, side, ys in ((left, "L", slots(len(left), box[3] + 230, 3350)), (right, "R", slots(len(right), 330, 3500))):
        order = sorted(grp, key=lambda p: p["p"][1])
        lo, hi, rnd = ys[0], ys[-1], random.Random(51)
        ys = list(ys)
        best = cost(order, ys, side)
        for _ in range(12000):   # swap two names or slide one; keep what is cleaner
            o, z = order[:], ys[:]
            if rnd.random() < .4:
                i, j = rnd.sample(range(len(o)), 2)
                o[i], o[j] = o[j], o[i]
            for _k in range(rnd.randint(0, 2)):
                i = rnd.randrange(len(z))
                z[i] = min(hi, max(lo, z[i] + rnd.uniform(-260, 260)))
            if any(q - r < bh + 50 for r, q in zip(z, z[1:])):
                continue
            c = cost(o, z, side)
            if c < best:
                order, ys, best = o, z, c
        print(side, "cost", round(best))
        for p, y in zip(order, ys):
            p["slot"], p["side"] = (line(p, y, side)), side

    for p in pts:
        d.line([p["p"], p["slot"]], fill=(15, 15, 15), width=17)
    for p in pts:
        d.line([p["p"], p["slot"]], fill=p["col"], width=8)
    fn = ms.font(58)
    def disc(x, y, p, r=R):
        d.ellipse([x-r-6, y-r-6, x+r+6, y+r+6], fill=(255, 255, 255))
        d.ellipse([x-r, y-r, x+r, y+r], fill=p["col"], outline=(15, 15, 15), width=5)
        d.text((x, y), str(p["n"]), font=fn, fill=(15, 15, 15), anchor="mm")
    for p in pts:
        ex, y = p["slot"]
        x0, x1 = (m, ex) if p["side"] == "L" else (ex, W - m)
        d.rectangle([x0, y-bh/2, x1, y+bh/2], fill=ms.BOX_BG, outline=p["col"], width=6)
        disc(x0 + 62, y, p, 36)
        d.text((x0 + 120, y), p["name"], font=f, fill=(255, 255, 255), anchor="lm")
    for p in pts:
        disc(*p["p"], p)
    for q in readers:
        ms.swatch(d, *q["p"], 78, (255, 255, 255), "diamond", ow=4)
        ms.swatch(d, *q["p"], 60, q["col"], "diamond", ow=5)
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    img.save(a.out, "JPEG", quality=88, optimize=True)
    print(img.size, a.out)


if __name__ == "__main__":
    main()
