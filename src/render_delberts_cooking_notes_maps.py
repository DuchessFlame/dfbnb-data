#!/usr/bin/env python3
r"""
render_delberts_cooking_notes_maps.py - maps for Plan Checklists > Delbert's Cooking Notes
(/df/plan-checklists/delberts-cooking-notes/)                 Duchess, 18 Dec 2026

House style is render_spawn_maps.py / map_style.py (imported, not copied): illustrated
background, in-game map-marker icons, amber dots, watermark on every map.

Reads   dist/delberts_cooking_notes.json   (build_delberts_cooking_notes_json.py): the
        spawns and their numbers, in the page's order. A note inside an interior is put
        on that place's map marker.
Writes  01 Full Maps (4096)\delberts-cooking-notes-map.jpg
        02 Numbered Maps (4096)\delberts-cooking-notes-map_numbered.jpg
        03 Region Tiles\delberts-cooking-notes-<region>-map.jpg      whole region, numbered
        04 Page Maps\<region>-<place>-cell-map.jpg                   inside map per interior

Usage: python src/render_delberts_cooking_notes_maps.py [--out DIR]
Env:   MAPPALACHIA_DIR (default D:\Mappalachia)
"""
import argparse, json, os, sys

from PIL import Image, ImageDraw

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import map_style
import render_spawn_maps as rsm
import render_event_swap_maps as esw
import map_watermark

ICON_PX = 64      # map-marker icon on a region tile
SLUG = "delberts-cooking-notes"
DEFAULT_OUT = os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff", ".Plan Checklist", "Delbert's Recipes")
# Used only when mappalachia.db can't be opened: Appalachia's centre and range, measured
# from a published map drawn with the database (under half a pixel out at 4096).
APPALACHIA_FALLBACK = {"cx": -419.833, "cy": 53.595, "range": 582489.042}


def space():
    try:
        return rsm.load_spaces(rsm._db())[rsm.APPALACHIA_SPACE]
    except Exception as e:  # noqa: BLE001
        print(f"[delberts-maps] no Mappalachia database ({e}); using the saved map position")
        return APPALACHIA_FALLBACK


def region_box(region, rows, to_px, pad=60):
    """The whole region in 4096 px (polygons from data/mappalachia_geo.json), grown to
    take in every note on it."""
    with open(os.path.join(REPO, "data", "mappalachia_geo.json"), encoding="utf-8") as fh:
        rings = json.load(fh)["rings"].get(region, [])
    pts = [to_px(x, y) for ring in rings for x, y in ring] + [(r["px"], r["py"]) for r in rows]
    xs, ys = [p[0] for p in pts], [p[1] for p in pts]
    return (max(0, int(min(xs) - pad)), max(0, int(min(ys) - pad)),
            min(rsm.S, int(max(xs) + pad)), min(rsm.S, int(max(ys) + pad)))


def region_tile(bg, marks, rows, box, title):
    """Cropped and scaled first, then drawn, so dots and numbers stay sharp."""
    x0, y0, x1, y1 = box
    k = rsm.TILE_WIDTH / (x1 - x0)
    img = bg.crop(box).resize((rsm.TILE_WIDTH, max(1, int((y1 - y0) * k))), Image.LANCZOS)
    for mx, my, icon in marks:
        cx, cy = (mx - x0) * k, (my - y0) * k
        if -ICON_PX < cx < img.width + ICON_PX and -ICON_PX < cy < img.height + ICON_PX:
            img.paste(icon, (int(cx - icon.width / 2), int(cy - icon.height / 2)), icon)
    d = ImageDraw.Draw(img)
    loc = [dict(r, px=(r["px"] - x0) * k, py=(r["py"] - y0) * k) for r in rows]
    rsm.spread_dots(loc, keep_direction=True)
    for r in loc:
        rsm.draw_dot(d, r["px"], r["py"], fill=rsm.type_colour(r["source_type"]), shape=rsm.type_shape(r["source_type"]))
    f = rsm._font(64)
    rsm.place_labels(d, loc, f, gap=rsm.DOT_D * 0.6 + 6)
    for r in loc:
        rsm.draw_outlined_text(d, r["label_xy"], str(r["n"]), f, w=3)
    rsm.draw_legend(img, title, rsm.legend_rows(loc))
    return map_watermark.apply(img, corner="bottom-left")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=DEFAULT_OUT)
    a = ap.parse_args()
    with open(os.path.join(REPO, "dist", "delberts_cooking_notes.json"), encoding="utf-8") as fh:
        doc = json.load(fh)
    with open(os.path.join(REPO, "dist", "locations", "all_locations.json"), encoding="utf-8") as fh:
        marker = {l["name"]: (l["x"], l["y"]) for r in json.load(fh)["regions"] for l in r["locations"]
                  if l.get("x") is not None and not l.get("cut")}
    to_px = rsm.projector(space())
    rsm._PAGE["slug"] = SLUG
    labels = {"delbert": ("Delbert's notes", (255, 193, 7), "circle"), "other": ("Other notes", (0, 209, 255), "diamond")}
    rsm.PAGE_TYPE_LABELS[SLUG] = {}
    rows, inside = [], []
    for g in doc["groups"]:
        key = "dcn-" + g["key"]
        lab, rsm.TYPE_COLOURS[key], rsm.TYPE_SHAPES[key] = labels[g["key"]]
        rsm.PAGE_TYPE_LABELS[SLUG][key] = lab
        for n in g["notes"]:
            for s in n["spawns"]:
                x, y = marker[n["fast_travel"]] if s["interior"] else (s["x"], s["y"])
                px, py = to_px(x, y)
                rows.append({"n": n["n"], "x": x, "y": y, "px": px, "py": py, "count": 1, "refs": [s["ref"]],
                             "source_type": key, "region": n["region"]})
                if s["interior"]:
                    inside.append({"space": s["cell"], "x": s["x"], "y": s["y"], "region": n["region"], "source_type": key})
    bg = esw._icon_background(map_style.BACKGROUND, to_px, marks=esw.channel_marker_icons("live"))
    rsm.render_exterior(bg, [dict(r) for r in rows], doc["title"],
                        os.path.join(a.out, "01 Full Maps (4096)", SLUG + "-map.jpg"),
                        os.path.join(a.out, "02 Numbered Maps (4096)", SLUG + "-map_numbered.jpg"))
    plain = map_style.background(rsm.S)
    marks = [(*to_px(x, y), icon) for x, y, _n, icon in esw.channel_marker_icons("live", size=ICON_PX)]
    tiles = os.path.join(a.out, "03 Region Tiles")
    os.makedirs(tiles, exist_ok=True)
    for region in sorted({r["region"] for r in rows}):
        rr = [r for r in rows if r["region"] == region]
        region_tile(plain, marks, rr, region_box(region, rr, to_px), f"{doc['title']} - {region}").save(
            os.path.join(tiles, f"{SLUG}-{region.lower().replace(' ', '-')}-map.jpg"), "JPEG", quality=88, optimize=True)
    with open(os.path.join(REPO, "data", "interior_cells.json"), encoding="utf-8") as fh:
        cells = {c["edid"]: {"edid": c["edid"], "name": c["name"], "cx": c["cx"], "cy": c["cy"], "range": c["mr"]}
                 for c in json.load(fh).values()}
    rsm.render_interiors(inside, cells, os.path.join(a.out, "04 Page Maps"), SLUG, "Delbert's notes")
    print(f"[delberts-maps] {len(rows)} spots -> {a.out}")


if __name__ == "__main__":
    main()
