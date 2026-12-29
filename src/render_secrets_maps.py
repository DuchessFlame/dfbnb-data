#!/usr/bin/env python3
r"""
render_secrets_maps.py - maps for the Quests > Secrets & Easter Eggs pages (28 Nov 2026).

Duchess: people prefer a map with the places marked over written directions, so
every Secrets page with places offers both. House style is render_spawn_maps.py's
(imported): watermark, the game's map-marker icons, numbers clear of the dots.

Reads  data/secrets/<slug>/map_points.tsv   n, type, label, x, y, source
         type: note (amber circle), place (white circle), key (cyan diamond),
               prize (yellow star) - shape as well as colour, for colour-blind readers.
Writes straight into the page's numbered PC folders (guide-folder-layout skill, 28 Nov 2026):
  01 Full Maps (4096)\<slug>-map.jpg            full 4096 map, marks only
  02 Numbered Maps (4096)\<slug>-map_numbered.jpg   full 4096 map, labelled
  03 Region Tiles\<slug>-<region>-map.jpg       close-up of the spots, labelled

Usage: python src/render_secrets_maps.py <slug> [<slug> ...]
Env:   MAPPALACHIA_DIR (default D:\Mappalachia)
       SECRETS_OUT = the PAGE folder (may contain {folder}); default .Quests\<folder>
"""
import argparse, csv, os, sys
from PIL import Image, ImageDraw

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import render_spawn_maps as rsm
import render_brain_in_a_jar_maps as brain   # bbox + map-marker icon cache
import render_event_swap_maps as esw
import map_style   # house map style (3 Dec 2026)
import map_watermark

QUESTS = os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff", ".Quests")
PAGES = {   # slug -> (PC photo folder under .Quests\<classification>, region for the close-up, map title)
    "pioneer-treasure-hunt": (os.path.join("Secrets & Easter Eggs", "Pioneer Treasure Hunt"), "Skyline Valley", "Pioneer Treasure Hunt"),
    "dustys-treasure-hunt": (os.path.join("Unmarked Quests", "Dustys Treasure Hunt"), "Burning Springs", "Dusty's Treasure Hunt"),
    "odd-looking-rock": (os.path.join("Secrets & Easter Eggs", "Odd Looking Rock"), "Burning Springs", "Odd Looking Rock"),
    "tnt-dome-2-key": (os.path.join("Unmarked Quests", "TNT Dome Keys", "TNT Dome 2 Key"), "Black Mountain Ordnance Works", "TNT Dome 2 Key"),
    "tnt-dome-3-key": (os.path.join("Unmarked Quests", "TNT Dome Keys", "TNT Dome 3 Key"), "Black Mountain Ordnance Works", "TNT Dome 3 Key"),
    "tnt-dome-7-key": (os.path.join("Unmarked Quests", "TNT Dome Keys", "TNT Dome 7 Key"), "Black Mountain Ordnance Works", "TNT Dome 7 Key"),
    "tnt-dome-8-key": (os.path.join("Unmarked Quests", "TNT Dome Keys", "TNT Dome 8 Key"), "Black Mountain Ordnance Works", "TNT Dome 8 Key"),
    "vault-51-keycards": (os.path.join("Unmarked Quests", "Vault 51 Keycards"), "The Forest", "Vault 51 Keycards"),
    "enola-walker-holotapes": (os.path.join("Unmarked Quests", "Enola Walker Holotapes"), "Cranberry Bog", "Enola Walker Holotapes"),
    "reubens-key": (os.path.join("Misc Quests", "Reubens Key"), "The Forest", "Reuben's Key"),
    "duchess-stash": (os.path.join("Misc Quests", "Duchess's Stash"), "The Ash Heap", "Duchess's Stash"),
    "mjolnir": (os.path.join("Secrets & Easter Eggs", "Mjolnir"), "Skyline Valley", "Mjölnir"),
    "ng-17-tower-lightning": (os.path.join("Secrets & Easter Eggs", "NG-17 Tower"), "Skyline Valley", "Big Meadows Gas Well Tower (NG-17)"),
    "flatwoods-hidden-cache": (os.path.join("Secrets & Easter Eggs", "Flatwoods Hidden Cache"), "The Forest", "Flatwoods Hidden Cache"),
    "watoga-population-signs": (os.path.join("Secrets & Easter Eggs", "Watoga Population Signs"), "Cranberry Bog", "Watoga Population Signs"),
    "survivor-stories-holotapes": (os.path.join("Lifetime Challenges", "Survivor Stories Holotapes"), "The Forest", "Survivor Stories Holotapes"),
    # 29 Nov 2026: location-layout page (build_collectable_spawns_json.py builds its data). One
    # close-up only (Duchess): titled Skyline Valley, it also takes in the 2 Vault 96 stashes (Savage Divide).
    "ranger-stash-locations": (os.path.join("Unmarked Quests", "Ranger Stash Locations"), "Skyline Valley", "Ranger Stash Locations"),
    "how-to-unlock-the-motherlode": (os.path.join("Unmarked Quests", "Motherlode"), "The Deep", "The Motherlode"),
}
# Several close-ups instead of one: slug -> [(file suffix, map title, spot numbers)] (29 Dec 2026).
CLOSEUPS = {"how-to-unlock-the-motherlode": [
    ("the-deep", "The Motherlode - ways into The Deep", {"1", "2"}),
    ("the-mire", "The Motherlode - The Mire", {"3"}),
    ("savage-divide", "The Motherlode - Savage Divide", {"4", "5", "6"})]}
# Interior map from data/secrets/<slug>/interior_points.tsv: slug -> (cell EDID, title, legend words).
INTERIORS = {"how-to-unlock-the-motherlode": ("UCB01", "Inside The Deep",
    {"place": "Where the manhole brings you in", "key": "Communist Commander with the key (top floor)", "prize": "The Motherlode (basement)"})}
# Close-up only shows these types (the domes' chains cross the whole map; the close-up is the dome).
CLOSEUP_ONLY = {s: {"prize"} for s in ("tnt-dome-2-key", "tnt-dome-3-key", "tnt-dome-7-key", "tnt-dome-8-key")}
TYPES = {   # type -> (legend label, colour, shape)
    "note": ("Note", (255, 193, 7), "circle"),
    "place": ("Riddle answer", (255, 255, 255), "circle"),
    "key": ("Key", (0, 209, 255), "diamond"),
    "prize": ("Prize", (255, 235, 59), "star"),
}
LEGEND = {  # per-page legend wording
    "dustys-treasure-hunt": {"note": "Note (one of these)", "key": "Dusty's Keys", "prize": "Storage room doors"},
    "pioneer-treasure-hunt": {"note": "Start note", "place": "Riddle answers", "prize": "Prize stump"},
    "odd-looking-rock": {"prize": "Odd Looking Rock"},
    "vault-51-keycards": {"prize": "Vault 51 entrance"},
    "enola-walker-holotapes": {"note": "Holotape", "prize": "Glassed Cavern (Part 6 + backpack)"},
    "reubens-key": {"key": "Reuben's Safe Key", "prize": "Shelters Claim Center (the safe)"},
    "duchess-stash": {"note": "Case Notes: Duchess", "place": "Mailboxes with a chalk X", "prize": "Duchess's Stash"},
    "mjolnir": {"prize": "Lightning spot (Mjölnir in a nuked storm)"},
    "ng-17-tower-lightning": {"prize": "Lightning strike point", "place": "Extractor tower", "note": "\"Orders\" note (top of the tower)"},
    "flatwoods-hidden-cache": {"note": "Responder in the fridge (holotape)", "place": "Graveyard behind the church", "prize": "Hidden Cache"},
    "watoga-population-signs": {"prize": "Population signs"},
    "survivor-stories-holotapes": {"note": "Survivor Stories holotapes"},
    "ranger-stash-locations": {"prize": "Ranger Stash"},
    "how-to-unlock-the-motherlode": {"key": "Ways into The Deep", "prize": "Where she drops you off"},
    **{s: {"key": "Key and code steps", "place": "Places to go", "prize": "The dome"}
       for s in ("tnt-dome-2-key", "tnt-dome-3-key", "tnt-dome-7-key", "tnt-dome-8-key")},
}


def load(slug, name="map_points.tsv"):
    with open(os.path.join(REPO, "data", "secrets", slug, name), encoding="utf-8") as fh:
        rd = csv.DictReader((ln for ln in fh if not ln.startswith("#")), delimiter="\t")
        return [{"n": r["n"], "type": r["type"], "label": r["label"],
                 "x": float(r["x"]), "y": float(r["y"])} for r in rd]


def setup_types(slug):
    words = LEGEND.get(slug, {})
    rsm._PAGE["slug"] = slug
    rsm.PAGE_TYPE_LABELS[slug] = {}
    for t, (lab, col, shape) in TYPES.items():
        key = "sx-" + t
        rsm.TYPE_COLOURS[key] = col
        rsm.TYPE_SHAPES[key] = shape
        rsm.PAGE_TYPE_LABELS[slug][key] = words.get(t, lab)


CROP = {"dustys-treasure-hunt": dict(pad=110, min_side=440),
        **{s: dict(pad=260, min_side=620) for s in ("tnt-dome-2-key", "tnt-dome-3-key", "tnt-dome-7-key", "tnt-dome-8-key")}}   # all spots inside one POI: zoom in


def close_up(bg, rows, title, slug=""):
    x0, y0, x1, y1 = brain.bbox(rows, **CROP.get(slug, dict(pad=320)))
    crop = bg.crop((x0, y0, x1, y1))
    k = rsm.TILE_WIDTH / (x1 - x0)
    crop = crop.resize((rsm.TILE_WIDTH, max(1, int((y1 - y0) * k))), Image.LANCZOS)
    for mx, my, _lbl, im in brain._MARKS:
        cx, cy = (mx - x0) * k, (my - y0) * k
        w = brain.TILE_ICON_PX
        if -w < cx < crop.width + w and -w < cy < crop.height + w:
            ic = im.resize((w, max(1, int(im.height * w / im.width))), Image.LANCZOS)
            crop.paste(ic, (int(cx - ic.width / 2), int(cy - ic.height / 2)), ic)
    d = ImageDraw.Draw(crop)
    loc = [dict(r, px=(r["px"] - x0) * k, py=(r["py"] - y0) * k) for r in rows]
    rsm.spread_dots(loc)
    for r in loc:
        rsm.draw_dot(d, r["px"], r["py"], fill=rsm.type_colour(r["source_type"]), shape=rsm.type_shape(r["source_type"]))
    f = rsm._font(48)
    rsm.place_labels(d, loc, f, gap=rsm.DOT_D * 0.6 + 6)
    for r in loc:
        rsm.draw_outlined_text(d, r["label_xy"], str(r["n"]), f, w=3)
    rsm.draw_legend(crop, title, rsm.legend_rows(loc))
    return map_watermark.apply(crop, corner="bottom-left")


def interior_map(slug, spaces, path):
    """The cell picture with the interior spots marked and labelled, cropped to them."""
    edid, title, words = INTERIORS[slug]
    sp = next(s for s in spaces.values() if s["edid"] == edid)
    img = Image.open(os.path.join(rsm.MAPPALACHIA, "img", "cell", edid + ".jpg")).convert("RGB")
    if img.size != (rsm.S, rsm.S):
        img = img.resize((rsm.S, rsm.S), Image.LANCZOS)
    to_px = rsm.projector(sp)
    rows = load(slug, "interior_points.tsv")
    for r in rows:
        r["px"], r["py"] = to_px(r["x"], r["y"])
        r.update(count=1, refs=[], source_type="sx-" + r["type"])
    d = ImageDraw.Draw(img)
    for r in rows:
        rsm.draw_dot(d, r["px"], r["py"], fill=rsm.type_colour(r["source_type"]), shape=rsm.type_shape(r["source_type"]))
    f = rsm._font(96)
    rsm.place_labels(d, rows, f, gap=rsm.DOT_D * 0.9)
    for r in rows:
        rsm.draw_outlined_text(d, r["label_xy"], str(r["n"]), f, w=5)
    keep = dict(rsm.PAGE_TYPE_LABELS[slug])
    for t, w in words.items():
        rsm.PAGE_TYPE_LABELS[slug]["sx-" + t] = w
    rsm.draw_legend(img, title, rsm.legend_rows(rows))
    rsm.PAGE_TYPE_LABELS[slug] = keep
    img = img.resize((rsm.INTERIOR_SIZE, rsm.INTERIOR_SIZE), Image.LANCZOS)
    map_watermark.apply(img, badge=False).save(path, "JPEG", quality=rsm.INTERIOR_QUALITY, optimize=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("slugs", nargs="+", choices=sorted(PAGES))
    a = ap.parse_args()
    conn = rsm._db()
    spaces = rsm.load_spaces(conn)
    to_px = rsm.projector(spaces[rsm.APPALACHIA_SPACE])
    plain_bg = map_style.BACKGROUND
    if not brain._MARKS:
        for mx, my, lbl, im in esw.channel_marker_icons("live", size=brain.TILE_ICON_PX * 2):
            px, py = to_px(mx, my)
            brain._MARKS.append((px, py, lbl, im))
    bg_path = esw._icon_background(plain_bg, to_px, marks=esw.channel_marker_icons("live"))
    bg = Image.open(plain_bg).convert("RGB")
    if bg.size != (rsm.S, rsm.S):
        bg = bg.resize((rsm.S, rsm.S), Image.LANCZOS)
    for slug in a.slugs:
        folder, region, title = PAGES[slug]
        out = os.environ.get("SECRETS_OUT") or os.path.join(QUESTS, folder)
        out = out.replace("{folder}", folder)
        d_full, d_num, d_reg = (os.path.join(out, n) for n in ("01 Full Maps (4096)", "02 Numbered Maps (4096)", "03 Region Tiles"))
        for d in (d_full, d_num, d_reg):
            os.makedirs(d, exist_ok=True)
        setup_types(slug)
        rows = load(slug)
        for r in rows:
            r["px"], r["py"] = to_px(r["x"], r["y"])
            r.update(count=1, refs=[], source_type="sx-" + r["type"])
        rsm.render_exterior(bg_path, [dict(r) for r in rows], title,
                            os.path.join(d_full, f"{slug}-map.jpg"), os.path.join(d_num, f"{slug}-map_numbered.jpg"))
        if slug in INTERIORS:
            d_page = os.path.join(out, "04 Page Maps")
            os.makedirs(d_page, exist_ok=True)
            interior_map(slug, spaces, os.path.join(d_page, f"{slug}-interior-map.jpg"))
        if slug in CLOSEUPS:
            for suffix, ttl, nums in CLOSEUPS[slug]:
                close_up(bg, [r for r in rows if r["n"] in nums], ttl, slug).save(
                    os.path.join(d_reg, f"{slug}-{suffix}-map.jpg"), "JPEG", quality=88, optimize=True)
            print(slug, len(rows), "spots ->", out)
            continue
        reg = region.lower().replace(" ", "-")
        only = CLOSEUP_ONLY.get(slug)
        close_up(bg, [r for r in rows if not only or r["type"] in only], f"{title} - {region}", slug).save(os.path.join(d_reg, f"{slug}-{reg}-map.jpg"), "JPEG", quality=88, optimize=True)
        print(slug, len(rows), "spots ->", out)


if __name__ == "__main__":
    main()
