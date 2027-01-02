#!/usr/bin/env python3
r"""split_fixed_100.py — Fixed Spawn = always there (100%), on the config-driven pages.

The one-page-per-food pages do this in build_pre_war_food_guide.py. This is the same split
(spawns_engine/chance_split.py) for the pages farming_spawns_config builds. Runs at the end
of build_farming_used_for.py, after split_chance_spawns.py. Safe to run again.

PAGES lists the pages that follow the rule. Not on it:
  sugar-bombs   Duchess (28 Dec 2026): keep every spot as fixed, photos and route as they
                are. Its own fixed_note already gives the 11 always there / 120 at 25%.
  chems-*       same rule from now on; add each page when its maps are redrawn.
salt-pepper-spices-sugar is all 100% and has its own numbered maps, so it needs nothing.

    python src/split_fixed_100.py [dist_dir]
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from spawns_engine import sources as esources
from spawns_engine import chance_split as cs
from spawns_engine import internal
from split_chance_spawns import farming_geo

PAGES = ("canned-coffee", "cooking-oil", "cream", "honey", "honeycomb", "hotdog", "purified-water", "royal-jelly")
# Only things lying in the world are fixed spawns. Honey keeps its Honey Beasts: they
# always drop it.
FIXED_SOURCES = {"purified-water": ["direct", "static"]}
# Duchess, 28 Dec 2026: every spot on these pages is listed as fixed, under 100% or not. The
# count line gives the real chances (`fixed_rates_note`), so nothing reads as 100% that isn't.
ALL_FIXED = ("cream", "hotdog", "royal-jelly")


def spot_chances(cfg, tbls, rates):
    """{ref: chance} for every spot dedicated to the item. The item itself placed = 1."""
    fids = {i["formid"].upper() for i in cfg["items"]}
    closure = esources._closure(fids, tbls["c2p"])
    out = {}
    for lv in sorted(esources.dedicated_lists(fids, closure, tbls["p2c"])):
        refs = [int(rf, 16) for rf, _e, sig in tbls["lvli_refs"].get(lv, ()) if sig == "REFR"]
        if refs:
            p = rates.appearance([lv], fids)
            if not p:
                raise ValueError(f"{cfg['slug']}: list {lv} works out at 0%, so the lookup is wrong")
            out.update({r: round(p, 6) for r in refs})
    for i in cfg["items"]:
        table = tbls["misc_refs"] if i.get("sig") == "MISC" else tbls["alch_refs"]
        out.update({int(x[0], 16): 1 for x in table.get(i["formid"].upper(), []) if x[2] == "REFR"})
    return out


def off_map_pictures(doc):
    """Atlantic City and The Pitt aren't on the Appalachia map, so their chance spots show
    the inside map instead of a region map. True if anything changed."""
    ints, hit = {m["name"]: m["url"] for m in doc.get("interior_maps") or []}, False
    for reg in [r for c in doc.get("chance_items") or [] for r in c["regions"]]:
        if reg["region"] in ("Atlantic City", "The Pitt"):
            for loc in reg["locations"]:
                url = ints.get(f"{loc['marker']} ({reg['region']})")
                if url and loc.get("image_top") != url:
                    loc["image_top"], hit = url, True
    return hit


def stamp_internal(doc, regions, cache):
    """Set internal_total from the fixed spots only; returns their refs."""
    want = set(doc.get("fixed_sources") or ()) or None
    refs = [x for r in regions for l in r["locations"] for s in l["spawns"]
            for x in (s.get("refs") or [s["ref"]])
            if s.get("source_type") != "vendor" and (not want or s.get("source_type") in want)]
    spaces = [(cache.get(str(int(r, 16))) or {}).get("space") for r in refs]
    if None in spaces:
        doc.pop("internal_total", None)
    else:
        doc["internal_total"] = sum(int(x) != internal.APPALACHIA_SPACE for x in spaces)
    return refs


def rates_note(by, fmt):
    """{chance: how many} -> the words after the count line."""
    low = sorted((p, n) for p, n in by.items() if p < 0.9999)
    always = sum(n for p, n in by.items() if p >= 0.9999)
    if len(low) == 1 and not always:
        return f"Each one has a {fmt(low[0][0])} chance to spawn."
    if len(low) == 1:
        n = low[0][1]
        return (f"{always} {'is' if always == 1 else 'are'} always there. The other {n} "
                f"{'has' if n == 1 else 'each have'} a {fmt(low[0][0])} chance to spawn.")
    return " ".join([f"{always} always there."] * bool(always)
                    + [f"{n} with a {fmt(p)} chance to spawn." for p, n in low])


def split(doc, cfg, chances, cache, fmt):
    slug = cfg["slug"]
    if slug in FIXED_SOURCES:
        doc["fixed_sources"] = FIXED_SOURCES[slug]
    doc["maps_expand"] = True
    for reg in doc.get("regions") or []:
        for loc in reg["locations"]:
            for sp in loc["spawns"]:
                if sp.get("source_type") not in ("direct", "static"):
                    continue
                p = chances.get(int(sp["ref"], 16))
                if p is None:
                    raise ValueError(f"{slug}: {loc['marker']} {sp['ref']}: no chance found for this spot")
                if p < 0.9999:
                    sp["chance"] = p
    if slug in ALL_FIXED:
        by = {}
        for s in [s for r in doc["regions"] for l in r["locations"] for s in l["spawns"]]:
            if s.get("source_type") in ("direct", "static"):
                p = s.get("chance", 1)
                by[p] = by.get(p, 0) + len(s.get("refs") or [1])
        doc["chance_items"] = []
        stamp_internal(doc, doc["regions"], cache)
        doc["fixed_rates_note"] = rates_note(by, fmt)
        print(f"  [fixed-100] {slug:<18} all fixed: {doc['fixed_rates_note']}")
        return
    fixed, low = cs.halves(doc.get("regions") or [], doc["name"])
    if not cs.total(low) and "chance_items" in doc:
        return                                   # already split by an earlier run
    base = (doc.get("map_base") or "")
    ch = cs.chance_item([("name", doc["name"]), ("key", slug), ("map_base", base)], low,
                        doc.get("full_map") or f"{base}{slug}.jpg", cache, fmt)
    doc["regions"] = fixed
    doc["chance_items"] = [ch] if ch else []
    off_map_pictures(doc)
    doc["total"] = cs.total(fixed)
    refs = stamp_internal(doc, fixed, cache)
    if not refs:
        doc.pop("full_map", None)                # nothing is always there: no fixed map
    print(f"  [fixed-100] {slug:<18} fixed {len(refs):>4} | chance {ch['total'] if ch else 0:>4}"
          + (f" ({', '.join(ch['chances'])})" if ch else ""))


def run(dist_dir="dist", data_dir=None):
    import rng76
    import build_farming_used_for as B
    from farming_spawns_config import SETS_BY_SLUG
    pts = os.path.basename(os.path.normpath(dist_dir)) == "pts"
    data_dir = data_dir or os.path.join(os.path.dirname(HERE), "tsv", *(["pts"] if pts else []))
    tbls = esources.load_tables(data_dir)
    rates = B.VendorRates(rng76.Rng76Data.from_tsv_root(data_dir))
    for slug in PAGES:
        path = os.path.join(dist_dir, "farming_spawns", f"{slug}_spawns.json")
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as fh:
            doc = json.load(fh)
        split(doc, SETS_BY_SLUG[slug], spot_chances(SETS_BY_SLUG[slug], tbls, rates), farming_geo(slug), B._fmt_rate)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    run(sys.argv[1] if len(sys.argv) > 1 else "dist")
