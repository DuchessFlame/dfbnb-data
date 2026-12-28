#!/usr/bin/env python3
r"""
render_pre_war_food_maps.py — maps for the Pre-War Food pages (one page per food).

Reads dist/farming_spawns/pre_war_food_pages.json and each page's
<slug>_spawns.json (src/build_pre_war_food_guide.py) and the shared geo cache,
and draws with the shared render_spawn_maps.py code, so the house style is the
same as every farming map: illustrated Appalachia background, amber dots,
numbered map, watermark on every file, JPEG.

Output, under  <Guides and Stuff>/.Farming - Non Perishable/ :

  <Food>/01 Full Maps (4096)/<food-slug>.jpg               one folder per page
  <Food>/02 Numbered Maps (4096)/<food-slug>_numbered.jpg  (same layout as every
  <Food>/03 Region Tiles/<region-slug>-spawn-map.jpg       farming item: 01-04
  <Food>/04 Interior Maps/<cell>_<food-slug>.jpg           maps, 05 Gallery,
  <Food>/05 Gallery, 06 Spawn Photos                       06 Spawn Photos)
  <Food>/<food-slug>_exterior_coords.csv
  Every food on a shared page (a "(no rads)" twin, the Perk Bubblegums, Preserved
  InstaMash) is drawn on that page's ONE combined map — no sub-folders.
  Pre-War Food/05 Chance Maps/pre-war-food_chance.jpg      the MIXED pre-war
  Pre-War Food/05 Chance Maps/<region-slug>-chance-map.jpg food list — ONE set,
                                                           shared by every page

Site folders (upload the .jpg as is — maps stay JPEG):
  <Food> maps           -> /wp-content/uploads/guide-images/farming-non-perishable/<food-slug>/
  chance maps           -> /wp-content/uploads/guide-images/farming-non-perishable/pre-war-food/
The page only shows a map link once that file is on the server.

  set MAPPALACHIA_DIR=D:\Mappalachia
  python src/render_pre_war_food_maps.py --out "<Guides and Stuff>\.Farming - Non Perishable"
  python src/render_pre_war_food_maps.py --out "..." --skip-existing --budget-seconds 140
  python src/render_pre_war_food_maps.py --out "..." --folders-only   # just make folders
"""
import argparse, csv, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import map_style   # house map style (3 Dec 2026)

REPO = os.path.dirname(HERE)
SLUG = "pre-war-food"
DIST = os.path.join(REPO, "dist", "farming_spawns")
MANIFEST = os.path.join(DIST, "pre_war_food_pages.json")
GEO = os.path.join(REPO, "data", "farming_spawns", "geo_cache_pre_war_food.json")
MAP_FOLDERS = ["01 Full Maps (4096)", "02 Numbered Maps (4096)", "03 Region Tiles",
               "04 Interior Maps"]
PAGE_FOLDERS = MAP_FOLDERS + ["05 Gallery", "06 Spawn Photos"]
OWN_CHANCE = "05 Chance Maps"     # pages that split 100% from chance spots (chance_items)
CHANCE_FOLDER = os.path.join("Pre-War Food", "05 Chance Maps")
NO_RADS = " (no rads)"


def safe_folder(name):
    return "".join("-" if c in '<>:"/\\|?*' else c for c in name).strip()


def food_jobs(out_root):
    """-> [(page name, map title, page slug, folder, regions, page folder)] — ONE
    job per page. Every food on a shared page (Bubblegum + the Perk Bubblegums,
    InstaMash + Preserved InstaMash, a food + its "(no rads)" twin) goes on the
    same combined map (Duchess, 11 Oct 2026)."""
    pages = json.load(open(MANIFEST, encoding="utf-8"))["pages"]
    jobs = []
    for pg in pages:
        doc = json.load(open(os.path.join(DIST, f"{pg['slug']}_spawns.json"), encoding="utf-8"))
        page_dir = os.path.join(out_root, safe_folder(pg["name"]))
        if doc.get("fixed_items") is not None:
            regions = [r for fi in doc["fixed_items"] for r in (fi.get("regions") or [])]
        else:
            regions = doc.get("regions") or []
        jobs.append((pg["name"], pg["name"], pg["slug"], page_dir, regions, page_dir))
        CHANCE_REGIONS[pg["slug"]] = [r for ci in doc.get("chance_items") or []
                                      for r in ci.get("regions") or []]
    return jobs


CHANCE_REGIONS = {}      # page slug -> its chance_items regions, filled by food_jobs()


def food_points(regions, geo, R):
    pts = []
    for reg in regions:
        for loc in reg.get("locations") or []:
            # one photo can cover several spots ("#1 to #3"): draw every one of them
            for sp, ref in [(s, r) for s in loc.get("spawns") or []
                            for r in (s.get("refs") or [s.get("ref") or ""])]:
                g = geo.get(str(int(ref, 16))) if ref else None
                if g:
                    space, x, y = int(g["space"]), float(g["x"]), float(g["y"])
                else:
                    c = sp.get("coords") or loc.get("coords")
                    if not c:
                        continue
                    space, x, y = R.APPALACHIA_SPACE, float(c[0]), float(c[1])
                pts.append({"ref": ref, "space": space, "x": x, "y": y,
                            "region": reg.get("region", ""), "marker": loc.get("marker", ""),
                            "label": sp.get("label", ""),
                            # one legend row per food, labelled "Fixed spawn"; a
                            # Port-A-Diner gets its own row and colour
                            "source_type": "machine" if sp.get("source_type") == "machine"
                                           else "static"})
    return pts


def route_rows(rows, key):
    """Number the stops of a region that has a row in data/spawn_route_order.tsv in
    that order (the page's order); every other region stays A-Z."""
    from spawns_engine import route_order
    marks = route_order.load(f"{SLUG}:{key}")["markers"]
    def rank(r):
        o = marks.get(r["region"]) or []
        return (r["region"], o.index(r["marker"]) if r["marker"] in o else len(o),
                r["marker"], r["source_type"])
    rows = sorted(rows, key=rank)
    for i, r in enumerate(rows, 1):
        r["n"] = i
    return rows


def render_own_chance(name, key, root, pts, bg, to_px, boxes, R, conn):
    """A page that splits its spots: the ones under 100% get their own full, numbered and
    region maps in 05 Chance Maps, never mixed with the fixed ones (28 Dec 2026)."""
    out = os.path.join(root, OWN_CHANCE)
    os.makedirs(out, exist_ok=True)
    rows = route_rows(R.cluster_by_marker(
        [p for p in pts if p["space"] == R.APPALACHIA_SPACE], to_px), key)
    qty = rows + (R.inside_rows(pts, to_px, conn) if conn else [])
    tiles = R.render_qty_tiles(bg, qty, boxes, to_px, out, name,
                               lambda r: f"{R._region_slug(r)}-chance-map.jpg",
                               kind="Chance Spawns")
    R.render_exterior(bg, rows, name, os.path.join(out, f"{key}-chance-map.jpg"),
                      os.path.join(out, f"{key}-chance-map_numbered.jpg"))
    for r in qty:            # quantity numbers on the full map too, not dots
        r["px"], r["py"] = to_px(r["x"], r["y"])
    R.render_qty_full(bg, qty, name, os.path.join(out, f"{key}-chance-map.jpg"), kind="Chance Spawns")
    print(f"  {name:<36} chance: markers={len(rows):3} tiles={len(tiles):2}")


def render_food(name, key, root, regions, geo, spaces, boxes, R, tiles_only=False, conn=None):
    R._PAGE["slug"] = key          # per-page legend names (PAGE_TYPE_LABELS)
    pts = food_points(regions, geo, R)
    low = food_points(CHANCE_REGIONS.get(key) or [], geo, R)
    for p in low:
        p["source_type"] = "chance"
    ext = [p for p in pts if p["space"] == R.APPALACHIA_SPACE]
    to_px = R.projector(spaces[R.APPALACHIA_SPACE])
    rows = route_rows(R.cluster_by_marker(ext, to_px), key)
    bg = R.icon_background(to_px)   # map-marker icons, like every farming map
    tiles = []
    # yellow "how many" numbers, no dots; internal ones in white at the door (24 Dec 2026)
    qty = rows + (R.inside_rows(pts, to_px, conn) if conn else [])
    if qty:
        tiles = R.render_qty_tiles(bg, qty, boxes, to_px, os.path.join(root, "03 Region Tiles"),
                                   name, lambda r: f"{R._region_slug(r)}-spawn-map.jpg")
    if low:
        render_own_chance(name, key, root, low, bg, to_px, boxes, R, conn)
    if tiles_only:
        print(f"  {name:<36} {len(tiles)} region tiles")
        return
    if rows:
        R.render_exterior(
            bg, rows, name,
            os.path.join(root, "01 Full Maps (4096)", f"{key}.jpg"),
            os.path.join(root, "02 Numbered Maps (4096)", f"{key}_numbered.jpg"))
    if low and qty:      # split pages: the full map has quantity numbers, not dots
        for r in qty:
            r["px"], r["py"] = to_px(r["x"], r["y"])     # real spot, not the spread-out dot
        R.render_qty_full(bg, qty, name, os.path.join(root, "01 Full Maps (4096)", f"{key}.jpg"))
    ints = R.render_interiors(pts + low, spaces, os.path.join(root, "04 Interior Maps"), key, name)
    with open(os.path.join(root, f"{key}_exterior_coords.csv"), "w",
              newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["n", "region", "marker", "source_type", "count", "game_x", "game_y", "refs"])
        for r in rows:
            w.writerow([r["n"], r["region"], r["marker"], r.get("source_type", ""),
                        r["count"], round(r["x"], 1), round(r["y"], 1), " ".join(r["refs"])])
    print(f"  {name:<36} ext={len(ext):4} markers={len(rows):3} tiles={len(tiles):2} "
          f"interiors={len(ints):3}")


def render_shared_chance(out_dir, geo, spaces, boxes, R):
    """The mixed-list chance maps, once. Every page's chance_spawns.regions are the
    same spots (one mixed list as of Oct 2026); take the page with the most."""
    pages = json.load(open(MANIFEST, encoding="utf-8"))["pages"]
    best = None
    for pg in pages:
        cs = json.load(open(os.path.join(DIST, f"{pg['slug']}_spawns.json"),
                            encoding="utf-8")).get("chance_spawns") or {}
        if not best or (cs.get("total") or 0) > (best.get("total") or 0):
            best = cs
    pts = []
    for reg in (best or {}).get("regions", []):
        for m in reg.get("markers", []):
            for ref in (m.get("refs") or []) if isinstance(m, dict) else []:
                g = geo.get(str(int(ref, 16)))
                if g:
                    pts.append({"ref": ref, "space": int(g["space"]), "x": float(g["x"]),
                                "y": float(g["y"]), "region": reg.get("region", ""),
                                "marker": m.get("name", ""), "label": "",
                                "source_type": "chance"})
    ext = [p for p in pts if p["space"] == R.APPALACHIA_SPACE]
    if not ext:
        return []
    os.makedirs(out_dir, exist_ok=True)
    to_px = R.projector(spaces[R.APPALACHIA_SPACE])
    rows = R.cluster_by_marker(ext, to_px)
    bg = R.icon_background(to_px)   # map-marker icons, like every farming map
    _plain, numbered = R.render_exterior(
        bg, rows, "Pre-War Food — chance spawns",
        os.path.join(out_dir, f"{SLUG}_chance.jpg"),
        os.path.join(out_dir, f"{SLUG}_chance_numbered.jpg"))
    return R.render_region_tiles(numbered, rows, boxes, to_px, out_dir, SLUG,
                                 name_fn=lambda r: f"{R._region_slug(r)}-chance-map.jpg")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help='the ".Farming - Non Perishable" folder')
    ap.add_argument("--skip-existing", action="store_true",
                    help="skip a food that is already drawn")
    ap.add_argument("--budget-seconds", type=float, default=0,
                    help="stop (exit 3) after this long; run again to carry on")
    ap.add_argument("--only", help="one page slug, e.g. cram")
    ap.add_argument("--tiles-only", action="store_true",
                    help="redraw 03 Region Tiles and nothing else (use with --only)")
    ap.add_argument("--folders-only", action="store_true",
                    help="make every page's folders, draw nothing")
    args = ap.parse_args()
    t0 = time.time()

    jobs = food_jobs(args.out)
    for _pn, _fn, _k, folder, _r, page_dir in jobs:
        for f in PAGE_FOLDERS:
            os.makedirs(os.path.join(page_dir, f), exist_ok=True)
        for f in MAP_FOLDERS:
            os.makedirs(os.path.join(folder, f), exist_ok=True)
    if args.folders_only:
        print(f"folders ready for {len(jobs)} foods")
        return

    import render_spawn_maps as R
    geo = R.load_geo(GEO)
    conn = R._db()
    spaces = R.load_spaces(conn)
    boxes = R.region_bboxes(conn)

    for _pn, name, key, folder, regions, _pd in jobs:
        if args.only and key != args.only:
            continue
        if not regions or not any(l.get("spawns") for r in regions for l in r.get("locations") or []):
            continue                      # no fixed spawns — nothing to draw
        # the coords CSV is written last for every food, even one whose spawns are
        # all inside interiors (so it has no full map) — use it as the "done" mark
        done = os.path.join(folder, f"{key}_exterior_coords.csv")
        if args.skip_existing and os.path.exists(done):
            continue
        if args.budget_seconds and time.time() - t0 > args.budget_seconds:
            print("time budget reached — run again with --skip-existing to carry on")
            sys.exit(3)
        render_food(name, key, folder, regions, geo, spaces, boxes, R, args.tiles_only, conn)

    if not args.only and not args.tiles_only:
        out_dir = os.path.join(args.out, CHANCE_FOLDER)
        chance = os.path.join(out_dir, f"{SLUG}_chance.jpg")
        if not (args.skip_existing and os.path.exists(chance)):
            if args.budget_seconds and time.time() - t0 > args.budget_seconds:
                print("time budget reached — run again with --skip-existing to carry on")
                sys.exit(3)
            tiles = render_shared_chance(out_dir, geo, spaces, boxes, R)
            print(f"  shared pre-war food chance maps: {len(tiles)} region tiles")
    print("done")


if __name__ == "__main__":
    main()
