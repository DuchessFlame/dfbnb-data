#!/usr/bin/env python3
r"""farming_location_pages.py - region LOCATION pages for a farming item, in the
collectable-location-pages layout (one numbered row per stop, FT pill, tick, Maps,
Previous / Next). First used by Sugar Bombs, 24 Dec 2026:

    /bnb/farming/non-perishable/<item>/location-guide/<region>/
    renderer: assets/df-bnb-item-locations.js
    data:     dist/<item>_location_pages.json   (this file writes it)

An item opts in with `"location_pages": True` in farming_spawns_config.py. The words,
photos, order and numbers live in data/farming_guide_extras.json -> <item>.stops:

    {"n": 12, "region": "Forest", "ft": "Fraternity Row", "refs": ["4821CB", "483159"],
     "cell": "Eta Psi House", "note": "...", "directions": "...",
     "photos": [{"caption", "file", "w", "h"}]}

A stop is one place you walk to; it can hold several boxes (refs). Numbers are fixed
once published and match the numbered map (render_spawn_maps.py reads doc["stops"]).
The spawns come from the game data: a ref that is gone from the files drops out, and a
new one gets its own row at the end with the next free number and "Directions coming
soon", with a warning in the log, so nothing is ever missed.

Runs inside build_farming_used_for.py, so the live and PTS builds need no extra step.
"""
import collections
import json
import os
import re

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXTRAS = os.path.join(REPO, "data", "farming_guide_extras.json")


def _slug(s):
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")


def _pct(p):
    return f"{p * 100:.2f}".rstrip("0").rstrip(".") + "%"


def chance_text(ps):
    """'Always there' / '25% chance' / '1 is always there, 1 has a 25% chance'."""
    sure = [p for p in ps if p >= 0.9999]
    rest = sorted({_pct(p) for p in ps if p < 0.9999})
    if not rest:
        return "Always there" if len(ps) == 1 else f"All {len(ps)} are always there"
    r = " or ".join(rest)
    if not sure:
        return f"{r} chance to be there" if len(ps) == 1 else f"Each box has a {r} chance to be there"
    n = len(ps) - len(sure)
    return (f"{len(sure)} {'is' if len(sure) == 1 else 'are'} always there, "
            f"{n} {'has' if n == 1 else 'have'} a {r} chance")


def spot_chances(refs, closure, tables, rates, targets):
    """{ref: chance}. A box placed by a leveled list has that list's own chance (rng76);
    one placed as the item itself is always there."""
    lvli_refs = (tables or {}).get("lvli_refs", {})
    want, out = set(refs), {}
    for L in closure or ():
        for rf, _e, sig in lvli_refs.get(L) or ():
            r = str(rf)[-6:].upper()
            if sig == "REFR" and r in want:
                out[r] = rates.appearance([L], targets) if rates else 1.0
    return {r: out.get(r, 1.0) for r in refs}


def inject(slug, cfg, dist_dir, tables=None, closure=None, rates=None):
    path = os.path.join(dist_dir, "farming_spawns", f"{slug}_spawns.json")
    if not os.path.exists(path):
        return
    doc = json.load(open(path, encoding="utf-8"), object_pairs_hook=collections.OrderedDict)
    with open(EXTRAS, encoding="utf-8") as fh:
        stops = [dict(s) for s in (json.load(fh).get(slug) or {}).get("stops") or []]
    fixed = set(cfg.get("fixed_sources") or ["direct"])
    live = collections.OrderedDict()                    # ref -> (region, marker)
    for reg in doc.get("regions") or []:
        for loc in reg.get("locations") or []:
            for sp in loc.get("spawns") or []:
                if sp.get("source_type") in fixed and sp.get("ref"):
                    live[sp["ref"].upper()] = (reg["region"], loc["marker"])
    known = {r for s in stops for r in s["refs"]}
    top = max([s["n"] for s in stops] or [0])
    for ref, (region, marker) in live.items():
        if ref not in known:
            top += 1
            print(f"  [WARN] {slug}: new spawn {ref} at {marker} ({region}) has no stop yet - "
                  f"added as {top} with no directions")
            stops.append({"n": top, "region": region, "ft": marker, "refs": [ref], "directions": ""})
    chances = spot_chances(live, closure, tables, rates, {i["formid"].upper() for i in cfg["items"]})
    base = doc.get("map_base") or ""
    pages, kept = collections.OrderedDict(), []
    for s in sorted(stops, key=lambda s: s["n"]):
        refs = [r for r in s["refs"] if r in live]
        if not refs:
            print(f"  [WARN] {slug}: stop {s['n']} is not in the game data any more - left off")
            continue
        region = s["region"]
        cell = s.get("cell") or ""
        ps = [chances[r] for r in refs]
        kept.append({"n": s["n"], "ft": s.get("ft") or "", "refs": refs})
        pages.setdefault(region, []).append(collections.OrderedDict([
            ("id", refs[0]), ("n", s["n"]), ("count", len(refs)),
            ("fast_travel", s.get("ft") or ""), ("cell", cell),
            ("cell_map", f"{base}{_slug(region)}-{_slug(cell)}-cell-map.jpg" if cell else ""),
            ("chance", chance_text(ps)), ("note", s.get("note") or ""),
            ("directions", s.get("directions") or ""),
            ("photos", [{"caption": p["caption"], "url": base + p["file"], "w": p.get("w"), "h": p.get("h")}
                        for p in s.get("photos") or []]),
        ]))
    total = len(live)
    sure = sum(1 for p in chances.values() if p >= 0.9999)
    rest = sorted({_pct(p) for p in chances.values() if p < 0.9999})
    page_base = cfg.get("region_index_base") or ""
    interiors = doc.get("interior_maps") or []

    def maps(region):
        out = [{"name": region, "url": f"{base}{_slug(region)}-spawn-map.jpg",
                "desc": "Numbers match the rows"}] if region not in ("Atlantic City", "The Pitt") else []
        tail = f" ({region})"
        out += [{"name": m["name"].replace(tail, ""), "url": m["url"], "desc": m.get("desc") or ""}
                for m in interiors if tail in m["name"]]
        return out + [{"name": "Full 4K spawn map", "url": f"{base}{slug}.jpg", "desc": "Every fixed spawn"},
                      {"name": "Numbered 4K map", "url": f"{base}{slug}_numbered.jpg",
                       "desc": "Numbers match the rows"}]

    out = collections.OrderedDict([
        ("set", slug), ("name", cfg["name"]), ("category", cfg.get("location_pages_category") or ""),
        ("total_real", total), ("regions", len(pages)),
        ("pages", [collections.OrderedDict([
            ("slug", _slug(region)), ("region", region),
            ("title", f"{cfg['name']} Location Guide - {region}"),
            ("url", f"{page_base}{_slug(region)}/"),
            ("total", sum(l["count"] for l in locs)),
            ("locations", locs), ("maps", maps(region))]) for region, locs in pages.items()]),
    ])
    dst = os.path.join(dist_dir, f"{slug.replace('-', '_')}_location_pages.json")
    with open(dst, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)

    doc["stops"] = kept                                 # the map renderer numbers its dots from this
    doc["fixed_note"] = (f"{sure} of them are always there. The other {total - sure} each have a "
                         f"{' or '.join(rest)} chance to be there.") if sure and rest else ""
    if not doc["fixed_note"]:
        doc.pop("fixed_note")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    print(f"  {os.path.basename(dst):<34} {len(pages)} pages, {len(kept)} stops, {total} boxes "
          f"({sure} always there)")
