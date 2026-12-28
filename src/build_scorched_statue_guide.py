#!/usr/bin/env python3
r"""
build_scorched_statue_guide.py — /df/data-mining/fossilised-scorched/ (22 Dec 2026)

The "Petrified Corpse" statues (ScorchedStatue01-05): what searching one can give
you, in % order, how they fall apart, and where they stand.

  python src/build_scorched_statue_guide.py            # live
  python src/build_scorched_statue_guide.py --pts      # PTS
  python src/build_scorched_statue_guide.py --maps "<Guides and Stuff>\.Farming - Guides\Fossilised Scorched"

out: dist/farming_spawns/fossilised-scorched_spawns.json (+ dist/pts/...)
geo: data/farming_spawns/geo_cache_scorched_statues.json (seed locally with
     MAPPALACHIA_DB; CI rebuilds from it)

LOOT. ScorchedStatueScript hands out LLD_Scorched_Statue, which borrows the normal
Scorched body loot. All maths is rng76; this script only reads the lists the way the
game would for a statue before handing them over (clean_lists):
  * entries that need the body to HOLD a weapon or BE a Raider / Mole Miner / ... can
    never pass on a statue, so they come out;
  * a list without the "all levels" flag uses only its highest level tier (level 50+);
  * an amount with a level curve (LVIT) is read through the curve. rng76 reads the
    curve's X (50) as the amount, i.e. 50 rolls of steel instead of 7.
Checked against a 440,000-corpse simulation the same day.

HOW THEY BREAK. From the script's own notes and the statue's conditions: attacked =
breaks; searched = breaks but you get the loot; a player walking into its trigger =
ScorchedStatueProxyBreakChance (20%) to break after ScorchedStatueProxyBreakTimeMin
to Max (1 to 7) seconds.
"""
import collections
import datetime
import json
import os
import re
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import creature_inventory as CI
import rng76
from farming_spawns_config import ALL_REGIONS
from spawns_engine import build as ebuild

SLUG = "fossilised-scorched"
NAME = "Fossilised Scorched"
LOOT_LIST = "0050B312"                       # LLD_Scorched_Statue
STATUE_KEYWORD = "CHAL_ScorchedStatue"    # every statue carries the game's own challenge tag
BREAK = {"chance": "0050D7F5", "min": "0050D7F1", "max": "0050D7F3"}   # GLOBs
LEVEL = 100
MAPPALACHIA_DB = os.environ.get("MAPPALACHIA_DB", r"D:\Mappalachia\data\mappalachia.db")
GEO_CACHE = os.path.join(REPO, "data", "farming_spawns", "geo_cache_scorched_statues.json")
MAP_BASE = "/wp-content/uploads/guide-images/data-mining/fossilised-scorched/"
RENAMES = {
    "Enclave Research Facility": "Transmission Station 1AT-U03 (Enclave Research Facility)",
    "Mezzanine Level": "Top of the World (Mezzanine Level)",
}


# ── loot ────────────────────────────────────────────────────────────────────
def _conds(e):
    return [e[f"Cond{i}"] for i in range(1, 11) if e.get(f"Cond{i}")]


def _never(cond):
    """True for a check a statue can never pass."""
    if "GetEquipped(" in cond:
        return True
    return (cond.startswith("Subject.HasKeyword(")
            and not cond.rstrip().endswith(" 0.000000"))


def _or_groups(conds):
    """A AND B OR C = A AND (B OR C). The 4th operator bit is the OR flag."""
    groups, cur = [], []
    for c in conds:
        cur.append(c)
        m = re.search(r"\) (\d{8}) ", c)
        if not m or m.group(1)[3] != "1":
            groups.append(cur)
            cur = []
    return groups + ([cur] if cur else [])


def clean_lists(data, root):
    lv = data.lvli
    lv.entries_by_list = dict(lv.entries_by_list)
    todo, done = [root], set()
    while todo:
        lid = todo.pop()
        if lid in done:
            continue
        done.add(lid)
        flags, keep = lv.flags_for(lid), []
        for e in lv.entries_by_list.get(lid, []):
            conds = _conds(e)
            if any(all(_never(c) for c in g) for g in _or_groups(conds)):
                continue
            ok = True
            for c in conds:                              # level bands (extra ammo)
                m = re.search(r"GetLevel\(.*\) (\d{8}) .*\[GLOB:(\w+)\]", c)
                if m:
                    v = data.globs.value(m.group(2)) or 0
                    ok = ok and (LEVEL >= v if m.group(1)[:3] == "110" else LEVEL < v)
            try:
                tier = float(e.get("LVLV_MinimumLevel") or 1)
            except ValueError:
                tier = 1.0
            if not ok or tier > LEVEL:
                continue
            curve = (e.get("LVIT_QuantityCurve") or "").split(":")[0]
            if curve:
                y = data.curvs.interpolate(curve, data.resolver._entry_qty(e))
                if y is not None:
                    if int(y) <= 0:
                        continue
                    e = dict(e, LVIV_Quantity=str(int(y)), LVIT_QuantityCurve="")
            keep.append((tier, e))
        if keep and not (flags["level_filter"] or flags["use_all"] or flags["first_match"]):
            top = max(t for t, _e in keep)
            keep = [k for k in keep if k[0] == top]
        lv.entries_by_list[lid] = [e for _t, e in keep]
        for _t, e in keep:
            ref = (e.get("LVLO_Reference") or "").split(":")
            if ref[-1] == "LVLI":
                todo.append(ref[0].upper())


def loot(data):
    """(rows, ammo rows, melee Stimpak rate) — [(name, rate)], highest first."""
    clean_lists(data, LOOT_LIST)
    ctx = CI.Ctx(data)
    rows, ammo, stim = collections.defaultdict(float), [], 0
    for (group, name), cell in ctx.column(LOOT_LIST).items():
        if group == "Ammo":
            ammo.append((name, cell["rate"]))
        elif name == "Stimpak: Diluted":                 # the ammo list's melee fallback
            stim = cell["rate"]
        else:
            rows[name] = max(rows[name], cell["rate"])
    order = lambda r: (-round(r[1], 6), r[0].lower())
    return sorted(rows.items(), key=order), sorted(ammo, key=order), stim


# ── which statues ───────────────────────────────────────────────────────────
def statues(pts):
    """FormIDs of every activator tagged CHAL_ScorchedStatue in the newest ACTI export.
    Read from the game files so a new statue model shows up by itself (28 Dec 2026)."""
    import csv
    import tsv_source
    ch = "pts" if pts else "live"
    path = tsv_source.newest("ACTI_Export_*_ACTI.tsv", channel=ch, required=not pts)
    if path is None:
        path = tsv_source.newest("ACTI_Export_*_ACTI.tsv", channel="live")
    found = []
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            kws = [v for k, v in r.items() if k and k.startswith("KW_") and v]
            if any(v.split(":")[1:2] == [STATUE_KEYWORD] for v in kws):
                found.append(r["ACTI_FormID"].upper())
    if not found:
        sys.exit(f"[{SLUG}] no activator tagged {STATUE_KEYWORD} in {os.path.basename(path)}")
    print(f"[{SLUG}] {len(found)} statue models from {os.path.basename(path)}")
    return sorted(set(found))


# ── places ──────────────────────────────────────────────────────────────────
def places(pts=False):
    ok = os.path.exists(MAPPALACHIA_DB)
    geo = cur = None
    if ok:
        from spawns_engine.geo import Geo
        geo, cur = Geo(MAPPALACHIA_DB), sqlite3.connect(MAPPALACHIA_DB).cursor()
    cache = ebuild.load_cache(GEO_CACHE)
    if not ok and not cache:
        sys.exit(f"[{SLUG}] no Mappalachia DB and no geo cache")
    src = {"lvli_closure": set(), "direct_refrs": {},
           "placed_bases": {f: {"sig": "ACTI", "edid": "", "source_type": "static",
                                "via": "item-base"} for f in statues(pts)}}
    seen, _n = ebuild.resolve_placements(src, geo, cur, cache, ok)
    if ok:
        ebuild.save_cache({k: v for k, v in cache.items() if int(k) in seen}, GEO_CACHE)
    seen = {k: v[:3] + (RENAMES.get(v[3], v[3]),) + v[4:] for k, v in seen.items()}
    regions, _s, lost, _n_loc, total = ebuild.group_regions(seen, ALL_REGIONS, {})
    if lost:
        print("  unresolved:", dict(lost))
    return regions, total


# ── page ────────────────────────────────────────────────────────────────────
def interior_maps(prev):
    root = os.environ.get("GUIDES_ROOT") or ""
    path = os.path.join(root, ".Farming - Guides", NAME, "04 Interior Maps", "interior_cells.csv")
    if not root or not os.path.exists(path):
        return prev or []
    import csv
    out = []
    with open(path, encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("file"):
                n = int(r["total_spawns"])
                out.append({"name": RENAMES.get(r["display_name"], r["display_name"]),
                            "url": MAP_BASE + r["file"],
                            "desc": f"{n} inside ({r['region']})"})
    return sorted(out, key=lambda m: m["name"].lower())


def build(pts):
    tsv = os.path.join(REPO, "tsv", "pts") if pts else os.path.join(REPO, "tsv")
    data = rng76.Rng76Data.from_tsv_root(tsv)
    if not data.lvli.entries_by_list.get(LOOT_LIST):
        sys.exit(f"[{SLUG}] loot list {LOOT_LIST} not in the {'PTS' if pts else 'live'} export")
    num = {k: int(data.globs.value(v)) for k, v in BREAK.items()}
    rows, ammo, stim = loot(data)
    regions, total = places(pts)
    fmt = CI.pct

    table = [("Ammo for the weapon you have equipped", ammo[0][1])] + rows
    table.sort(key=lambda r: (-round(r[1], 6), r[0].lower()))
    every = [(l["marker"], r["region"], l["count"]) for r in regions for l in r["locations"]]
    top = sorted(every, key=lambda x: (-x[2], x[0]))[:10]

    blocks = [
        {"title": "How to Loot Them", "parts": [
            {"text": "In game they are called Petrified Corpses. Walk straight up and search them "
                     "straight away. If you are too slow or brush past them, they can fall apart, "
                     "and then you can't loot them."},
            {"list": [
                f"Getting close has a {num['chance']}% chance of setting one off. It then falls "
                f"apart {num['min']} to {num['max']} seconds later.",
                "Once it has fallen apart there is nothing to search.",
                "Shooting or hitting one breaks it, and you get no loot.",
                "Searching one also breaks it, but you get the loot.",
                "They leave radiation behind when they break."]}]},
        {"title": "What You Can Get", "parts": [
            {"text": "The chance of getting each item when you search one, highest first. These are "
                     "for level 75 and up. Below level 50 you get less junk."},
            {"text": "Caps are usually 1 to 3, with a 3% chance of 20."},
            {"table": {"heads": ["Item", "Chance"], "rows": [[n, fmt(r)] for n, r in table]}},
            {"sub": {"title": "Ammo by type", "parts": [
                {"text": "You only get ammo for the weapon you have equipped."
                         + (f" With a melee weapon you can get a Diluted Stimpak instead "
                            f"({fmt(stim)})." if stim else "")},
                {"table": {"heads": ["Ammo", "Chance"], "rows": [[n, fmt(r)] for n, r in ammo]}}]}}]},
        {"title": "Where to Find Them", "parts": [
            {"text": f"There are {total:,} fixed ones across {len(every)} locations. More can turn "
                     "up at random in places where Scorched live, so you will also find some that "
                     "are not on the maps."},
            {"sub": {"title": "Best places to look", "parts": [
                {"table": {"heads": ["Location", "Region", "How many"],
                           "rows": [[m, r, str(n)] for m, r, n in top]}}]}}]
            + [{"sub": {"title": r["region"], "pill": str(sum(l["count"] for l in r["locations"])),
                        "parts": [{"table": {"heads": ["Location", "How many"], "rows": [
                            [l["marker"], str(l["count"])] for l in
                            sorted(r["locations"], key=lambda l: (-l["count"], l["marker"]))]}}]}}
               for r in sorted(regions, key=lambda r: re.sub(r"^The ", "", r["region"]))
               if r["locations"]]},
    ]

    out = os.path.join(REPO, "dist", *(["pts"] if pts else []), "farming_spawns",
                       f"{SLUG}_spawns.json")
    try:
        prev = json.load(open(out, encoding="utf-8")).get("interior_maps")
    except Exception:
        prev = []
    doc = collections.OrderedDict([
        ("_meta", {"generated": datetime.date.today().isoformat(),
                   "source": "src/build_scorched_statue_guide.py"}),
        ("slug", SLUG), ("name", NAME), ("page_title", NAME), ("layout", "blocks"),
        ("total", total), ("blocks", blocks),
        # region names + counts only: the map cards need them, the refs live in the geo cache
        ("regions", [{"region": r["region"], "locations": [
            {"marker": l["marker"], "count": l["count"], "sources": l["sources"]}
            for l in r["locations"]]} for r in regions]),
        ("map_base", MAP_BASE), ("map_ext", ".jpg"), ("maps_expand", True),
        ("full_map", MAP_BASE + SLUG + ".jpg"),
        ("map_labels", {"full_desc": "Every outdoor location", "region_desc": "Outdoor locations"}),
        ("interior_maps", interior_maps(prev))])
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    print(f"[{SLUG}] {'PTS' if pts else 'live'}: {len(rows)} items + {len(ammo)} ammo, "
          f"{total} statues in {len(every)} locations")


def maps(root):
    import csv
    import map_style
    import render_event_swap_maps as ESW
    import render_spawn_maps as R
    regions, _t = places()
    geo = json.load(open(GEO_CACHE, encoding="utf-8"))
    pts = [{"ref": ref, "space": int(g["space"]), "x": g["x"], "y": g["y"],
            "region": r["region"], "marker": l["marker"], "source_type": "static"}
           for r in regions for l in r["locations"] for ref in l["refs"]
           for g in [geo[str(int(ref, 16))]]]
    for f in ("01 Full Maps (4096)", "02 Numbered Maps (4096)", "03 Region Tiles",
              "04 Interior Maps", "05 Gallery", "06 Spawn Photos"):
        os.makedirs(os.path.join(root, f), exist_ok=True)
    R._PAGE["slug"] = SLUG
    conn = R._db()
    spaces, boxes = R.load_spaces(conn), R.region_bboxes(conn)
    to_px = R.projector(spaces[R.APPALACHIA_SPACE])
    rows = R.cluster_by_marker([p for p in pts if p["space"] == R.APPALACHIA_SPACE], to_px)
    _pl, numbered = R.render_exterior(
        ESW._icon_background(map_style.BACKGROUND, to_px, marks=None), rows, NAME,
        os.path.join(root, "01 Full Maps (4096)", f"{SLUG}.jpg"),
        os.path.join(root, "02 Numbered Maps (4096)", f"{SLUG}_numbered.jpg"))
    tiles = R.render_region_tiles(numbered, rows, boxes, to_px, os.path.join(root, "03 Region Tiles"),
                                  SLUG, name_fn=lambda r: f"{R._region_slug(r)}-spawn-map.jpg")
    ints = R.render_interiors(pts, spaces, os.path.join(root, "04 Interior Maps"), SLUG, NAME)
    with open(os.path.join(root, f"{SLUG}_exterior_coords.csv"), "w", newline="",
              encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["n", "region", "marker", "count", "game_x", "game_y"])
        w.writerows([r["n"], r["region"], r["marker"], r["count"], round(r["x"], 1),
                     round(r["y"], 1)] for r in rows)
    print(f"  maps: {len(rows)} dots, {len(tiles)} region tiles, {len(ints)} interiors")


if __name__ == "__main__":
    if "--maps" in sys.argv:
        maps(sys.argv[sys.argv.index("--maps") + 1])
    else:
        build("--pts" in sys.argv)
