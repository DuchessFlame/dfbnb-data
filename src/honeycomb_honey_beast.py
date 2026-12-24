#!/usr/bin/env python3
r"""
honeycomb_honey_beast.py — fold the Honey Beast CREATURE onto the Honeycomb
non-perishable farming spawn page.

Honey Beast is not its own cryptid page; its home is the Honeycomb item page
(build_honeycomb_spawns_json.py). This post-processor runs AFTER the farming build
rewrites dist/farming_spawns/honeycomb_spawns.json and attaches a `honey_beast`
object that the renderer surfaces as:
  * a second "Used For - Honey Beasts" sub-expand,
  * a "Honey Beasts" middle expand (creature intro + Drops + Events + REs),
  * Honey Beast creature spawns folded into Fixed Spawn Locations (labelled).

All Honey Beast content is derived by spawns_configs.cryptids.compute_bundle
(RACE->NPC->death lists + Mappalachia placements + rng76 rates), using the SAME
tested logic the cryptid pages use — no parallel pipeline. Fixed-spawn placements
resolve from a dedicated committed geo cache so CI (no DB) reproduces them.

The Honey Beast drops Honeycomb at 35%, and during the Big Bloom public event it
spawns as Beezlebaby / Beezlebub (SSE_LLD_Creature_HoneyBeast) — so the two
subjects genuinely belong on the same page.

Usage: run automatically by build_honeycomb_spawns_json.py, or:
    python src/honeycomb_honey_beast.py [--pts]
"""

import os, sys, json

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from spawns_configs import cryptids as C

# Honey Beast page config (creature seed). event_tokens catch the Big Bloom event
# quest ("Event: The Big Bloom" / Beezlebaby / Beezlebub) which the cryptid name
# alone doesn't match.
HONEY_BEAST = {
    "slug": "honey-beast",
    "name": "Honey Beast",
    "races": ["HoneyBeastRace"],
    "tokens": ["honeybeast"],
    "event_tokens": ["beezle", "big bloom", "bigbloom"],
    "mappalachia": ["Honey Beast"],
    "used_for_url": "",
    "check_enabled": True,      # read dead / switched-off flags from the game file
}

GEO_CACHE = os.path.join(REPO, "data", "honeycomb_honey_beast", "geo_cache.json")

INTRO = ("Honey Beasts are giant mutated bees found across Appalachia. They drop "
         "Honeycomb, which is why they share this page. During the "
         "Big Bloom public event they appear as Beezlebaby and Beezlebub.")


# Which placed creatures are really a Honey Beast spawn point (base FormID in the geo cache).
FIXED_BASES = {0x26BA73, 0x345A46}      # LvlHoneyBeast, LvlHoneyBeastScorched: only ever a Honey Beast
# Each placed creature's own state comes from SeventySix.esm (check_enabled, kept in the geo
# cache so CI has it): "starts dead" = a corpse, listed under Containers (38E524 at The Freak
# Show); switched off = not a spawn (the Beezlebub / Beezlebaby refs wait for The Big Bloom).
# Middle Mountain 6E2252/53/55 were checked 24 Dec 2026: alive, on, and nothing to do with
# Safe and Sound, which makes its own bees (MOON_Herd_LvlHoneyBeast).
# 74F231 is nearer Camp Liberty, but Duchess's directions reach it from the bridge.
MARKERS = {"74F231": "South River Bridge"}
REGION_ORDER = ["The Mire", "Savage Divide", "Skyline Valley"]     # the order she walks them
# Quests that spawn Honey Beasts through an encounter-wave keyword (LocEncMainHoneyBeast),
# which the name match in cryptids.resolve_events does not see.
MORE_EVENTS = [{"name": "Event: Fasnacht Day", "edid": "E01F_Fasnacht", "type": "Public Event",
                "location": "", "form_id": "0049886E", "spawns": True,
                "rate_display": "Honey Beast can spawn"}]


def _walk_groups(sections, base, n, one, many, notes=None):
    """Duchess's written steps (data/farming_guide_extras.json) in the renderer's
    loc.groups shape: map, words, photo, words, photo, in the order she wrote them."""
    out = []
    for s in sections:
        c = len(s["refs"]) if s.get("refs") else n
        g = {"head": s.get("head", ""), "breakdown": [{"count": c, "label": one if c == 1 else many}],
             "notes": (notes or []) + (s.get("notes") or []),
             "map": base + s["map"] if s.get("map") else ""}
        if s.get("steps"):          # none written yet: the renderer shows its "coming soon" slots
            g["steps"] = [{"img": base + x["img"]} if x.get("img") else x for x in s["steps"]]
        elif notes:                 # those slots don't print the notes, and the chance must show
            g["steps"] = [{"text": "Directions coming soon."}]
        out.append(g)
    return out


def _regions(rows, walks, base):
    """[(ref, region, marker, coords, chance or None)] -> regions[] for renderRegion."""
    regs = {}
    for ref, region, marker, xy, chance in rows:
        regs.setdefault(region, {}).setdefault(marker, []).append((ref, xy, chance))
    out = []
    for region in sorted(regs, key=lambda r: (REGION_ORDER + [r]).index(r)):
        order = list(walks)
        locs = []
        for marker in sorted(regs[region], key=lambda m: (order.index(m) if m in order else 99, m)):
            sp = sorted(regs[region][marker])
            n = len(sp)
            loc = {"marker": marker, "count": n, "sources": {"npc": n}, "image_top": "",
                   "directions": "", "image_bottom": "", "refs": [s[0] for s in sp],
                   "spawns": [{"label": "", "ref": r, "source_type": "npc", "coords": xy}
                              for r, xy, _c in sp]}
            notes = []
            if sp[0][2]:
                loc["chance"] = max(c for _r, _x, c in sp)
                pct = C._pct(loc["chance"])
                an = "an" if pct.startswith(("8", "11", "18")) else "a"
                notes = [f"{'Each spot' if n > 1 else 'This spot'} has {an} {pct} "
                         "chance to be a Honey Beast."]
            one, many = ("Honey Beast", "Honey Beasts") if not notes else ("possible spot", "possible spots")
            loc["groups"] = _walk_groups(walks.get(marker) or [{}],
                                         base, n, one, many, notes)
            locs.append(loc)
        out.append({"region": region, "locations": locs})
    return out


def _split_spawns(bundle, walks, base):
    """Fixed = a placed creature that can only be a Honey Beast. Chance = a shared
    creature spot that sometimes rolls one. Ambush furniture is neither (Duchess, 30 Nov 2026)."""
    cache = json.load(open(GEO_CACHE, encoding="utf-8"))
    fixed, chance, corpses = [], [], []
    for k, r in cache.items():
        if not isinstance(r, dict) or r.get("source_type") == "ambush" or r.get("initially_disabled"):
            continue
        ref = f"{int(k.rsplit(':', 1)[-1]):06X}"
        if r.get("starts_dead"):
            corpses.append(MARKERS.get(ref, r["marker"]))
            continue
        row = (ref, r["region"], MARKERS.get(ref, r["marker"]), [r["x"], r["y"]])
        if r.get("base") in FIXED_BASES:
            fixed.append(row + (None,))
        elif r.get("weight"):
            chance.append(row + (r["weight"],))
    fr, cr = _regions(fixed, walks, base), _regions(chance, walks, base)
    bundle["fixed_spawns"] = {"regions": fr, "total_markers": sum(len(r["locations"]) for r in fr),
                              "total_placements": len(fixed)}
    bundle["chance_spawns"] = {"regions": cr, "total_markers": sum(len(r["locations"]) for r in cr),
                               "total": len(chance)}
    return corpses


def _doc_path(dist_dir):
    return os.path.join(dist_dir, "farming_spawns", "honeycomb_spawns.json")


def _keep_from_doc(path):
    """Preserve hand-authored Honey Beast photography across rebuilds — read the
    existing doc's honey_beast.regions into the {(region,marker):{...}} keep shape
    (same structure ebuild.load_existing produces, but from the nested block)."""
    keep = {}
    try:
        old = json.load(open(path, encoding="utf-8"))
    except Exception:
        return keep
    hb = (old.get("honey_beast") or {}).get("fixed_spawns") or {}
    for reg in hb.get("regions", []):
        for loc in reg.get("locations", []):
            spawns = {}
            for sp in loc.get("spawns") or []:
                ref = sp.get("ref") or ""
                saved = {k: sp.get(k, "") for k in ("image_top", "directions", "image_bottom")
                         if sp.get(k)}
                if ref and saved:
                    spawns[ref] = saved
            keep[(reg.get("region", ""), loc.get("marker", ""))] = {
                "image_top": loc.get("image_top", ""),
                "directions": loc.get("directions", ""),
                "image_bottom": loc.get("image_bottom", ""),
                "spawns": spawns,
            }
    return keep


def inject(dist_dir=None):
    """Attach the Honey Beast bundle to honeycomb_spawns.json under dist_dir
    (default: repo dist/). Idempotent — re-run any time after the farming build."""
    dist_dir = dist_dir or os.path.join(REPO, "dist")
    doc_path = _doc_path(dist_dir)
    if not os.path.exists(doc_path):
        print(f"[honeycomb+honeybeast] {doc_path} not found — run the farming build first.")
        return
    keep = _keep_from_doc(doc_path)
    bundle = C.compute_bundle(HONEY_BEAST, GEO_CACHE, keep=keep)
    bundle["intro"] = INTRO

    doc = json.load(open(doc_path, encoding="utf-8"))
    extras = json.load(open(os.path.join(REPO, "data", "farming_guide_extras.json"),
                            encoding="utf-8")).get("honeycomb") or {}
    base = extras.get("img") or ""
    corpses = _split_spawns(bundle, extras.get("beast_walks") or {}, base)
    have = {e.get("edid") for e in bundle["events_activities"]}
    bundle["events_activities"] = sorted(
        bundle["events_activities"] + [e for e in MORE_EVENTS if e["edid"] not in have],
        key=lambda e: e["name"].lower())
    for reg in doc.get("regions") or []:
        for loc in reg["locations"]:
            w = (extras.get("walks") or {}).get(loc["marker"])
            if w:
                loc["groups"] = _walk_groups(w, base, len(loc["spawns"]), "Honeycomb", "Honeycomb")
    # A body already lying in the world is loot, not a creature: Containers, with the
    # chance off the Honey Beast's own death list.
    dr = doc.get("drop_rates") or {}
    bee = next((c for c in (dr.get("creatures") or {}).get("items") or [] if c["name"] == "Honey Beast"), None)
    types = (dr.get("containers") or {}).get("types")
    if bee and types is not None:
        types[:] = [t for t in types if not t["name"].startswith("Dead Honey Beast")] + [
            {"name": f"Dead Honey Beast ({m})", "rate": bee["rate"], "rate_display": bee["rate_display"]}
            for m in sorted(set(corpses))]
    doc["honey_beast"] = bundle
    json.dump(doc, open(doc_path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    fs = bundle["fixed_spawns"]
    print(f"[honeycomb+honeybeast] injected into {os.path.relpath(doc_path, REPO)} — "
          f"used_for:{len(bundle['used_for'])} events:{len(bundle['events_activities'])} "
          f"REs:{len(bundle['random_encounters'])} "
          f"drop-lists:{len(bundle['drops']['lists'])} "
          f"fixed:{fs['total_placements']}/{fs['total_markers']}m")


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    inject(os.path.join(REPO, "dist"))
    if "--pts" in argv:
        inject(os.path.join(REPO, "dist", "pts"))


if __name__ == "__main__":
    main()
