#!/usr/bin/env python3
"""render_strange_encounter_maps.py - the "strange encounter" maps for the Mothman, the
Flatwoods Monster and The Drifter (Duchess, 29 Dec 2026). Run on the PC after a patch that
moves spots (needs Mappalachia): python src/render_strange_encounter_maps.py [--pts] [who ...]

  <slug>-all-spawns-map.jpg    every possible spot
  <slug>-fast-travel-map.jpg   the spots within NEAR_METRES of where a player lands, with the
                               place, distance and direction. Cyan dot = where you land.
Points, night hours and landing spots: src/strange_encounters.py (STRANGE_Export). Look:
map_style, map_watermark (badge bottom-left), names in dark boxes like the Locations maps.
Env: MAPPALACHIA_DIR, GUIDES_ROOT. Needs cairosvg.
"""
import io
import math
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import cairosvg
from PIL import Image, ImageDraw

import map_style
import map_watermark
import render_slasher_maps as rs
import strange_encounters as SE

Image.MAX_IMAGE_PIXELS = None
S = rs.S
GUIDES = os.environ.get("GUIDES_ROOT", os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff"))
AMBER, LIME, CYAN = (255, 193, 7), (166, 226, 46), (0, 229, 255)
CREAM, DARK, EDGE = (240, 232, 210), (20, 18, 14), (90, 84, 70)
WHO = {   # who: (title, file start, folder)
    "mothman": ("Mothman", "mothman-strange-encounter", os.path.join(".Cryptids", "Mothman", "05 Chance Maps")),
    "flatwoods-monster": ("Flatwoods Monster", "flatwoods-monster-strange-encounter", os.path.join(".Cryptids", "Flatwoods Monster", "05 Chance Maps")),
    "drifter": ("The Drifter", "drifter-random-encounter", os.path.join(".Hideouts", "The Drifter", "01 Full Maps (4096)")),
}
_ic = {}


def icon(name, size):
    if (name, size) not in _ic:
        p = os.path.join(map_style.MAPPALACHIA, "img", "mapmarker", f"{name}.svg")
        im = None
        if name and os.path.exists(p):
            im = Image.open(io.BytesIO(cairosvg.svg2png(url=p, output_height=size * 4))).convert("RGBA")
            im.thumbnail((size, size), Image.LANCZOS)
        _ic[name, size] = im
    return _ic[name, size]


def paste(img, at, name, size):
    i = icon(name, size)
    if i:
        img.paste(i, (int(at[0] - i.width / 2), int(at[1] - i.height / 2)), i)


def save(img, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    map_watermark.apply(img, corner="bottom-left").convert("RGB").save(path, "JPEG", quality=88, optimize=True)
    print("  ", path)


def draw(who, data, block, px, out_root):
    title, stem, folder = WHO[who]
    kinds = [k["kind"] for k in block["kinds"]]
    when = "Day or night" if block["kinds"][0]["day"][0] else f"Night only, {block['night'][0]} to {block['night'][1]} Pip-Boy time"
    colour = {"shared": AMBER, "cultist": LIME}
    label = {"shared": "Possible spawn", "cultist": "Cultist spot"}
    spots = [s for s in data["spots"] if s["kind"] in kinds]
    near = [s for s in spots if s["near"] and s["near"]["exact"] <= SE.NEAR_METRES]

    def rows(pts):
        return [{"label": label[k], "count": sum(s["kind"] == k for s in pts), "colour": colour[k], "sub": when} for k in kinds]

    img = map_style.background(S)
    for x, y, _n, _r, ic in SE.places():
        paste(img, px(x, y), ic, 30)
    d = ImageDraw.Draw(img)
    for s in spots:
        rs.draw_marker(d, *px(s["x"], s["y"]), colour[s["kind"]])
    map_style.legend(img, f"{title} - All Possible Spawns", rows(spots), scale=0.7)
    save(img, os.path.join(out_root, folder, f"{stem}-all-spawns-map.jpg"))

    img = map_style.background(S)
    d = ImageDraw.Draw(img)
    legend_rows = rows(near) + [{"label": "Where you land", "colour": CYAN, "sub": f"Distances are from here, {SE.NEAR_METRES} m or less"}]
    font = map_style.font(30)
    lw, lh = map_style.legend(Image.new("RGB", (S, S)), f"{title} - Spawns Near Fast Travel", legend_rows, scale=0.7)[2:]
    taken = [(0, 0, lw + 10, lh + 10), (0, 3500, 900, S)]
    groups = {}
    for s in near:
        groups.setdefault(s["near"]["at"], []).append(s)
    dot = lambda q: d.ellipse([q[0] - 9, q[1] - 9, q[0] + 9, q[1] + 9], fill=CYAN, outline=rs.DOT_OUTLINE, width=2)

    def points(at, group):
        paste(img, px(at[0], at[1]), at[4], 44)
        dot(px(*group[0]["near"]["land"]))
        for s in group:
            rs.draw_marker(d, *px(s["x"], s["y"]), colour[s["kind"]])
    for at, g in groups.items():
        points(at, g)
        for q, r in [(px(at[0], at[1]), 22), (px(*g[0]["near"]["land"]), 12)] + [(px(s["x"], s["y"]), 20) for s in g]:
            taken.append((q[0] - r, q[1] - r, q[0] + r, q[1] + r))

    def hits(b):
        return sum(1 for t in taken if not (b[2] < t[0] or b[0] > t[2] or b[3] < t[1] or b[1] > t[3]))

    def line(at, b):
        ex, ey = min(max(at[0], b[0]), b[2]), min(max(at[1], b[1]), b[3])
        return ex, ey, [(at[0] + (ex - at[0]) * k / 12, at[1] + (ey - at[1]) * k / 12) for k in range(13)]
    boxes = []
    for at, g in sorted(groups.items(), key=lambda kv: (-len(kv[1]), kv[0][2])):
        g.sort(key=lambda s: s["near"]["exact"])
        X, Y = px(at[0], at[1])
        text = at[2] + "  " + " / ".join(f"{s['near']['m']} m {s['near']['dir']}" for s in g)
        w, h = d.textlength(text, font=font) + 16, 42
        pts = [(X, Y), px(*g[0]["near"]["land"])] + [px(s["x"], s["y"]) for s in g]
        x0, x1 = min(p[0] for p in pts) - 26, max(p[0] for p in pts) + 26
        y0, y1 = min(p[1] for p in pts) - 26, max(p[1] for p in pts) + 26
        best = None
        for gap in (0, 45, 90, 140, 190, 250):
            k = gap * .7
            for bx, by in ((X - w / 2, y1 + gap), (X - w / 2, y0 - h - gap), (x1 + gap, Y - h / 2), (x0 - w - gap, Y - h / 2),
                           (x1 + k, y0 - h - k), (x0 - w - k, y0 - h - k), (x1 + k, y1 + k), (x0 - w - k, y1 + k)):
                b = (bx, by, bx + w, by + h)
                if b[0] < 8 or b[2] > S - 8 or b[1] < 8 or b[3] > S - 8:
                    continue
                crossed = sum(1 for q in line((X, Y), b)[2][1:12] if gap and math.dist(q, (X, Y)) > 34
                              and hits((q[0] - 3, q[1] - 3, q[0] + 3, q[1] + 3)))
                score = (hits(b), crossed * 30 + gap)
                if best is None or score < best[0]:
                    best = (score, b)
        if best[0][0]:
            print("   overlapping label:", text)
        b = best[1]
        ex, ey, along = line((X, Y), b)
        if math.dist((X, Y), (ex, ey)) > 95:
            taken += [(q[0] - 4, q[1] - 4, q[0] + 4, q[1] + 4) for q in along]
            d.line([(X, Y), (ex, ey)], fill=DARK, width=7)
            d.line([(X, Y), (ex, ey)], fill=CREAM, width=3)
            points(at, g)
        taken.append(b)
        boxes.append((b, text))
    for b, text in boxes:   # after every line, so no line crosses a name
        d.rounded_rectangle(b, radius=8, fill=DARK, outline=EDGE, width=1)
        d.text((b[0] + 8, b[1] + 3), text, font=font, fill=CREAM)
    map_style.legend(img, f"{title} - Spawns Near Fast Travel", legend_rows, scale=0.7)
    save(img, os.path.join(out_root, folder, f"{stem}-fast-travel-map.jpg"))


def main():
    ch = "pts" if "--pts" in sys.argv else "live"
    want = [a for a in sys.argv[1:] if not a.startswith("-")] or list(WHO)
    data = SE.load(ch)
    con = sqlite3.connect(f"file:{rs.MAPPALACHIA_DB}?mode=ro&immutable=1", uri=True)
    px = rs.projector(rs.load_space(con))
    for who in want:
        block = SE.for_creature(who, ch, data)
        if not block:
            print(f"{who}: not in the {ch} files, no maps")
            continue
        print(who, sum(k["spots"] for k in block["kinds"]), "spots,", len(block["near"]), "near fast travel")
        draw(who, data, block, px, os.environ.get("STRANGE_MAPS_OUT", GUIDES))


if __name__ == "__main__":
    main()
