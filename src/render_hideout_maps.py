#!/usr/bin/env python3
r"""
render_hideout_maps.py - maps for /df/hideouts/hideout-locations/.

Same labelling as the Fallout 76 Locations maps (render_all_locations_maps.py; Duchess,
27 Dec 2026): in-game map-marker icons, a lime ring round the Hideout's own icon, cream
names in dark boxes on the Hideout and the markers close to it. No dots.
The numbers below are that script's (it draws on import, so it can't be imported);
change them together.

Reads data/hideouts/locations_<channel>.tsv (esm_scan_placements.py --names) and the
channel's markers (dist[/pts]/locations/all_locations.json). Draws:
  01 Full Maps (4096)/hideout_locations.jpg   the whole map, every Hideout ringed + named
  03 Region Tiles/<hideout-slug>-map.jpg      1600x900 close-up per Hideout
Default --out: Guides and Stuff\.Hideouts\Hideout Locations
Upload to /wp-content/uploads/guide-images/hideouts/ (names match the JSON).
Needs cairosvg + MAPPALACHIA_DIR / MAPPALACHIA_DB / GUIDES_ROOT.
"""
import argparse, csv, os, re, sys
from PIL import Image, ImageDraw
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import map_style   # house map style (3 Dec 2026)
import render_spawn_maps as rsm
import render_event_swap_maps as esw   # in-game map-marker icons
import map_watermark

DEFAULT_OUT = os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff", ".Hideouts", "Hideout Locations")
OUT_W, OUT_H, SRC_W, ICON = 1600, 900, 900, 54
LABEL_RX, LABEL_RY = 460, 240          # only markers inside this oval are named
CREAM, DARK, EDGE, LIME = (240, 232, 210), (20, 18, 14), (90, 84, 70), (166, 226, 46)


def slug(t):
    return re.sub(r"[^a-z0-9]+", "-", t.lower()).strip("-")


def ring(d, x, y, R, w=7):
    e = 3 * w / 7
    d.ellipse([x - R - e, y - R - e, x + R + e, y + R + e], outline=(15, 15, 15), width=int(w * 13 / 7))
    d.ellipse([x - R, y - R, x + R, y + R], outline=LIME, width=w)


def label_box(d, b, pad, text, font, k=1):
    d.rounded_rectangle(b, radius=8 * k, fill=DARK, outline=EDGE, width=k)
    d.text((b[0] + pad, b[1] + 4 * k), text, font=font, fill=CREAM)


def tile(bg, marks, name, px, py):
    k = OUT_W / SRC_W; src_h = OUT_H / k
    x0 = int(min(max(px - SRC_W / 2, 0), rsm.S - SRC_W)); y0 = int(min(max(py - src_h / 2, 0), rsm.S - src_h))
    im = bg.crop((x0, y0, x0 + SRC_W, int(y0 + src_h))).resize((OUT_W, OUT_H), Image.LANCZOS)
    on = []
    for mx, my, lab, ic in sorted(marks, key=lambda m: m[2] == name):    # its own icon on top
        ox, oy = (mx - x0) * k, (my - y0) * k
        if -ICON < ox < OUT_W + ICON and -ICON < oy < OUT_H + ICON:
            i = ic.copy(); i.thumbnail((ICON, ICON), Image.LANCZOS)
            im.paste(i, (int(ox - i.width / 2), int(oy - i.height / 2)), i)
            on.append((ox, oy, lab))
    tx, ty = (px - x0) * k, (py - y0) * k
    d = ImageDraw.Draw(im); ring(d, tx, ty, ICON * .95)
    near = sorted((o for o in on if ((o[0] - tx) / LABEL_RX) ** 2 + ((o[1] - ty) / LABEL_RY) ** 2 <= 1),
                  key=lambda o: (o[2] != name, (o[0] - tx) ** 2 + (o[1] - ty) ** 2))
    f, fh, pad, h = rsm._font(24), 26, 6, ICON / 2
    taken = [(ox - h, oy - h, ox + h, oy + h) for ox, oy, _ in near]
    for ox, oy, lab in near:
        g = ICON if lab == name else h
        w = d.textlength(lab, font=f)
        for lx, ly in ((ox - w / 2, oy + g + 6), (ox - w / 2, oy - g - fh - 10), (ox + h + 8, oy - fh / 2), (ox - h - 8 - w, oy - fh / 2)):
            b = (lx - pad, ly - 4, lx + w + pad, ly + fh + 2)
            if b[0] > 4 and b[2] < OUT_W - 4 and b[1] > 4 and b[3] < OUT_H - 4 and \
               not any(b[0] <= t[2] and t[0] <= b[2] and b[1] <= t[3] and t[1] <= b[3] for t in taken):
                taken.append(b); label_box(d, b, pad, lab, f)
                break
        else:
            print("  no room for the name", lab)
    return map_watermark.apply(im, corner="bottom-left").convert("RGB")


def full_map(bg, marks, rows):
    im = bg.copy()
    names = {r["name"] for r in rows}
    for mx, my, lab, ic in sorted(marks, key=lambda m: m[2] in names):
        i = ic.copy(); i.thumbnail((esw.ROUTE_ICON_PX,) * 2, Image.LANCZOS)
        im.paste(i, (int(mx - i.width / 2), int(my - i.height / 2)), i)
    d = ImageDraw.Draw(im); f = rsm._font(60); R = esw.ROUTE_ICON_PX * .95
    for r in rows:
        ring(d, r["px"], r["py"], R, w=14)
        w = d.textlength(r["name"], font=f); lx, ly = r["px"] - w / 2, r["py"] + R + 24
        if ly + 80 > rsm.S - 30:
            ly = r["py"] - R - 100
        label_box(d, (lx - 16, ly - 8, lx + w + 16, ly + 82), 16, r["name"], f, k=2)
    map_style.legend(im, "Hideout Locations", [{"label": "Hideout", "count": len(rows),
                     "swatch": lambda dd, cx, cy, s: ring(dd, cx, cy, s * .5, w=max(4, int(s * .16)))}])
    return map_watermark.apply(im, corner="bottom-left").convert("RGB")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default="pts", choices=["pts", "live"])
    ap.add_argument("--out", default=DEFAULT_OUT)
    a = ap.parse_args()
    with open(os.path.join(REPO, "data", "hideouts", f"locations_{a.channel}.tsv"), encoding="utf-8") as fh:
        pts = [r for r in csv.DictReader(fh, delimiter="\t") if r.get("name") and r["name"] != "Vault 63"]
    to_px = rsm.projector(rsm.load_spaces(rsm._db())[rsm.APPALACHIA_SPACE])
    rows = [dict(zip(("px", "py"), to_px(float(r["X"]), float(r["Y"]))), name=r["name"]) for r in pts]
    bg = Image.open(map_style.BACKGROUND).convert("RGB")
    if bg.size != (rsm.S, rsm.S):
        bg = bg.resize((rsm.S, rsm.S), Image.LANCZOS)
    marks = [tuple(to_px(x, y)) + (n, ic) for x, y, n, ic in esw.channel_marker_icons(a.channel, size=128)]
    fdir, tdir = os.path.join(a.out, "01 Full Maps (4096)"), os.path.join(a.out, "03 Region Tiles")
    os.makedirs(fdir, exist_ok=True); os.makedirs(tdir, exist_ok=True)
    full_map(bg, marks, rows).save(os.path.join(fdir, "hideout_locations.jpg"), "JPEG", quality=88, optimize=True)
    for r in rows:
        tile(bg, marks, r["name"], r["px"], r["py"]).save(os.path.join(tdir, f"{slug(r['name'])}-map.jpg"), "JPEG", quality=90)
    print(f"{len(rows)} Hideouts -> {a.out}")


if __name__ == "__main__":
    main()
