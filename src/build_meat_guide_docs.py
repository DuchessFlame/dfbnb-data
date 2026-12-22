#!/usr/bin/env python3
r"""
build_meat_guide_docs.py — turn each Farming - Meat doc into a farming-guide doc,
so the meat guide pages render through the SAME renderer as the Deathclaw Egg
guide (df-bnb-farming-non-perishable-guide.js), which is the baseline for every
farming page (Duchess, Sept 2026).

  in : dist/meat/<slug>.json                      (built by build_farming_meat_json.py)
  out: dist/farming_spawns/meat-<slug>_spawns.json (+ the dist/pts/ copy)

What the meat pages were missing next to the Deathclaw Egg page, and where each
part now comes from — nothing is typed, everything is read from the game data
through the same shared functions the farming pages use:

  Used For            build_farming_used_for.build_consumption / build_modifiers /
                      build_recipes / build_challenges (+ the creature's own
                      challenges from the meat doc)
  Farming Tips        weights from the ALCH record; perk cards from perk_ranks.py
                      (Butcher's Bounty, Good With Salt, Thru-Hiker); Refrigerated
                      backpack % from its ENCH record
  Collectrons /       build_farming_used_for._patch_camp_producers
  Resource Generators
  Containers          build_farming_used_for.container_types (rng76)
  Inventory           what the creature drops when killed, one column per variant
                      whose drops differ: Meat & Bits, Plans, Junk, Ammo
                      (creature_inventory.build_inventory, rng76 + plan_master)
  Creatures           every creature in the game that drops THIS page's own meat
                      and bits, other species included
                      (creature_inventory.build_creatures, rng76)
  Events & Activities the creature's own events + the meat's reward pools (rng76)
  Treasure Maps       treasure_map_sources (rng76)
  Vendors             build_farming_used_for.build_vendor_list (NPC2 vendor master)
  Fixed Spawn         the meat doc's fixed spawns, all ten regions, one photo slot
                      per spawn, labelled with the creature variant
  Chance to Spawn     the meat doc's weighted spawn points, names only
  map_base            /wp-content/uploads/guide-images/farming-meat/<slug>/

Hand-authored photos and directions already on a spawn are kept by `ref`.

  python src/build_meat_guide_docs.py                 # every meat page
  python src/build_meat_guide_docs.py radstag wolf    # named pages only
"""
import collections
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_farming_used_for as B
import creature_inventory as CI
import farming_spawns_sources as sources
import perk_ranks
import rng76

DIST = os.path.join(REPO, "dist")
TSV = os.path.join(REPO, "tsv")
OUT_DIR = os.path.join(DIST, "farming_spawns")
PTS_OUT_DIR = os.path.join(DIST, "pts", "farming_spawns")
MAP_ROOT = "/wp-content/uploads/guide-images/farming-meat/"

# Families this builder makes guide docs for. Insects (Dec 2026) are the same
# creature-seeded docs as meat; src/build_insect_guide_docs.py passes ctx["family"].
FAMILIES = {
    "meat": {"prefix": "meat-", "map_root": MAP_ROOT, "src": "dist/meat/"},
    "insects": {"prefix": "insect-", "src": "dist/insects/",
                "map_root": "/wp-content/uploads/guide-images/farming-insects/"},
}

ALL_REGIONS = ["Ash Heap", "Atlantic City", "Burning Springs", "Cranberry Bog",
               "Forest", "Savage Divide", "Skyline Valley", "The Mire",
               "The Pitt", "Toxic Valley"]

# The GLOB that gates the extra-meat roll on a creature's death list. It sits at
# 100 ChanceNone, so without the perk the roll never pays out; Butcher's Bounty is
# the card that opens it. Read from the list entry, never assumed per creature.
EXTRA_MEAT_GLOB = "ExtraMeatChance"


def r2(x):
    return round(x, 2)


# ── Farming tips ────────────────────────────────────────────────────────────
def _alch_keywords(formid):
    path = B._resolve_alch(TSV, effects=False)
    if not path:
        return ""
    fid = formid.upper()
    for r in B._read_tsv(path):
        if (r.get("ALCH_FormID") or "").strip().upper() == fid:
            return r.get("Keywords_Flat") or ""
    return ""


def _alch_name(formid):
    path = B._resolve_alch(TSV, effects=False)
    for r in B._read_tsv(path) if path else []:
        if (r.get("ALCH_FormID") or "").strip().upper() == formid.upper():
            return r.get("FULL") or ""
    return ""


def milking_tip(creature):
    """The Milking block of Farming Tips, read from the milking script's own values
    (tsv/MILKING_Export_*, tools/esm_brahmin_milking_extract.py) and its two chance
    curves (CURV POINTS export). Charisma picks the chance; nothing here is typed."""
    import csv
    import tsv_source
    path = tsv_source.newest("MILKING_Export_*.tsv", required=False)
    pts = tsv_source.newest("CURV_Export_*_POINTS.tsv", required=False)
    if not path or not pts:
        print("  [warn] milking: no MILKING / CURV points export - block left off")
        return None
    with open(path, encoding="utf-8", newline="") as f:
        p = {r["Property"]: r for r in csv.DictReader(f, delimiter="\t")}
    want = {p["MilkLargeChanceCurve"]["Ref_FormID"]: "large",
            p["MilkSmallChanceCurve"]["Ref_FormID"]: "small"}
    curve = {"large": {}, "small": {}}
    with open(pts, encoding="utf-8", errors="replace", newline="") as f:
        for r in csv.reader(f, delimiter="\t"):
            if r and r[0] in want:
                curve[want[r[0]]][int(float(r[2]))] = float(r[3])
    if not curve["large"] or not curve["small"]:
        raise ValueError("milking chance curves are missing from " + os.path.basename(pts))
    num = lambda k: int(float(p[k]["Value"]))
    large = f"{num('MilkLargeQuantityMin')}–{num('MilkLargeQuantityMax')}"
    small = f"{num('MilkSmallQuantityMin')}–{num('MilkSmallQuantityMax')}"
    lo, hi = num("MilkingDisabledTimeMin") // 60, num("MilkingDisabledTimeMax") // 60
    xs = sorted(set(curve["large"]) & set(curve["small"]))
    # The curves stop at 15 Charisma and hold their last value up to the game's own
    # Charisma cap (fAVDCharismaMax), so that whole stretch is one row.
    cap = None
    gm = tsv_source.newest("GMST_Export_*.tsv", required=False)
    if gm:
        with open(gm, encoding="utf-8", errors="replace", newline="") as f:
            for r in csv.reader(f, delimiter="\t"):
                if "fAVDCharismaMax" in r:
                    cap = next((int(float(v)) for v in r[r.index("fAVDCharismaMax") + 1:]
                                if re.fullmatch(r"\d+(\.\d+)?", v.strip())), None)
    last = f"{xs[-1]} to {cap}" if cap and cap > xs[-1] else f"{xs[-1]} or more"
    return {"heading": "Milking",
            "text": (f"Walk up to a live {creature} and choose Milk. The higher your Charisma, "
                     f"the better your chance of a big milking. If a milking fails, the "
                     f"{creature} kicks you and you get nothing. Each {creature} can be milked "
                     f"again after {lo} to {hi} minutes, and that wait is shared by everyone "
                     f"on the server."),
            "table": {"title": "Milk by Charisma",
                      "note": f"The chance stops going up at {xs[-1]} Charisma.",
                      "heads": ["Charisma", f"Chance of {large} milk", f"Chance of {small} milk"],
                      "rows": [[last if x == xs[-1] else str(x),
                                f"{curve['large'][x]:g}%", f"{curve['small'][x]:g}%"]
                               for x in xs]}}


def named_challenges(edids):
    """Lifetime and Pioneer Scouts challenges listed by EDID in the extras file (they
    carry no item FormID to match on); name, type and count come from CHAL + GLOB."""
    import csv
    import tsv_source
    if not edids:
        return []
    csv.field_size_limit(10 ** 9)
    path = tsv_source.newest("CHAL_Export_*.tsv", required=False)
    rows = {}
    if path:
        with open(path, encoding="utf-8", errors="replace", newline="") as f:
            rows = {r["EDID"]: r for r in csv.DictReader(f, delimiter="\t") if r["EDID"] in edids}
    out = []
    for e in edids:
        r = rows.get(e)
        if not r:
            print(f"  [warn] challenge {e} is no longer in the CHAL export")
            continue
        need = int(float(r.get("TNAM") or 0))
        m = re.search(r"Challenge_Global_0*(\d+)", "\t".join(v for v in r.values() if isinstance(v, str)))
        if not need and m:
            need = int(m.group(1))
        badge = re.search(r"_Badge_(Tadpole|Possum)_([A-Za-z]+)_Sub_", e)
        out.append({"name": r["FULL"], "edid": e, "page": "",
                    "type": f"{badge.group(1)} badge: {badge.group(2)}" if badge else r.get("CNAM") or "",
                    "required": need or ""})
    return out


def farming_tips(cons, formid, creature):
    if not cons:
        return None
    w = cons.get("weight") or 0
    obj = cons.get("object_type") or "Food"
    spoils = "ObjectTypeNonPerishable" not in _alch_keywords(formid)
    slugs = ["butchers_bounty", "traveling_pharmacy" if obj == "Chem" else "thru_hiker"]
    if spoils:
        slugs.append("good_with_salt")
    ft = collections.OrderedDict([
        # Creature meat is not a pick-up spawn, so the page's opening line says
        # how the meat is actually got rather than the loose-item wording.
        ("spawn_note", f"{cons.get('_name')} "
                       f"{'come' if cons.get('_plural') else 'comes'} from killing "
                       f"{creature}s and looting the body."),
        ("spoils", spoils),
        ("spoil_duration_hours", None),
        ("base_weight", w),
        ("object_type", obj),
        ("yield_perk", "butchers_bounty"),
        ("weight_perk", "traveling_pharmacy" if obj == "Chem" else "thru_hiker"),
        ("weight_perk_ranks", [
            {"rank": 1, "reduction": "45%", "weight": r2(w * 0.55)},
            {"rank": 2, "reduction": "90%", "weight": r2(w * 0.10)},
        ]),
        ("backpack_mod", "chemists" if obj == "Chem" else "grocers"),
        ("backpack_weight", r2(w * 0.10)),
        ("armour_mod", "thru_hikers"),
        ("armour_mod_per_piece", 0.20),
        ("armour_mod_weights", [
            {"pieces": 1, "reduction": "20%", "weight": r2(w * 0.80)},
            {"pieces": 2, "reduction": "40%", "weight": r2(w * 0.60)},
            {"pieces": 3, "reduction": "60%", "weight": r2(w * 0.40)},
            {"pieces": 4, "reduction": "80%", "weight": r2(w * 0.20)},
            {"pieces": 5, "reduction": "90% cap", "weight": r2(w * 0.10)},
        ]),
        ("magazines_affect_yield", False),
        ("good_with_salt", spoils),
        ("perk_cards", perk_ranks.cards(slugs)),
    ])
    if spoils:
        fr = perk_ranks.refrigerated_mod()
        if fr:
            ft["refrigerated"] = fr
    return ft


# ── Creatures (death drops) ─────────────────────────────────────────────────
def _is_extra_meat_pool(lvli, list_id):
    for e in lvli.entries_by_list.get((list_id or "").upper(), []):
        if EXTRA_MEAT_GLOB.lower() in (e.get("LVOG_ChanceNoneGlobal") or "").lower():
            return True
    return False


def clean_drops(drops, lvli, bb_card):
    """The meat doc's death lists, made readable:
      - a pool with no items at all (an empty leveled list — LLE_Creature_Small
        points at LLE_Creature_Small_Ammo, which has no entries) is dropped
      - the extra-meat pool is renamed and its 0% explained: it only pays out
        with Butcher's Bounty, at the perk's own per-rank chance."""
    out = {"lists": []}
    pcts = [r.get("percent") for r in (bb_card or {}).get("ranks", []) if r.get("percent")]
    for lst in (drops or {}).get("lists", []):
        rows = []
        for r in lst.get("rows", []):
            if r.get("kind") == "pool":
                if not r.get("item_count"):
                    continue
                if lvli is not None and _is_extra_meat_pool(lvli, r.get("sub_id")):
                    r = dict(r)
                    r["name"] = "Extra meat (Butcher's Bounty)"
                    need = ("Butcher's Bounty " + " / ".join(pcts)) if pcts else "Butcher's Bounty"
                    r["top_items"] = [{"name": t.get("name"), "rate_display": "needs " + need}
                                      for t in r.get("top_items", [])]
            rows.append(r)
        if rows:
            l2 = dict(lst)
            l2["rows"] = rows
            out["lists"].append(l2)
    return out


def _load_quest_names():
    """Quest EDID -> display name, from the QUEST export ("Event: X" -> "X")."""
    import csv
    import tsv_source
    csv.field_size_limit(10 ** 9)
    out = {}
    # Newest export by its name's date, through tsv_source (never by mtime).
    path = tsv_source.newest("QUEST_Export_*.tsv", required=False)
    if not path:
        return out
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        r = csv.reader(f, delimiter="\t")
        h = next(r)
        ie, iname = h.index("EDID"), h.index("FULL - Name")
        for row in r:
            if len(row) > max(ie, iname):
                name = re.sub(r"^Event:\s*", "", row[iname].strip())
                if name and not name.startswith("["):
                    out[row[ie].strip()] = name
    return out


def event_of(edid, quests):
    """'The Mothman Equinox' for an event-only death list (E07A_Mothman_LLD_...),
    read from the QUEST export; '' for an ordinary list."""
    m = re.match(r"^(.*?)_LLD_", edid or "")
    if m:
        parts = m.group(1).split("_")
        for i in range(len(parts), 0, -1):
            q = quests.get("_".join(parts[:i]))
            if q:
                return q
    return ""


def flat_drops(drops, quests):
    """One flat list of what the creature drops — item + % — with no pools and
    no per-list headings. A drop from an event-only death list (its EDID starts
    with the event quest's EDID, e.g. E07A_Mothman_LLD_...) carries a note naming
    the event, read from the QUEST export."""
    out, seen = [], {}
    for lst in (drops or {}).get("lists", []):
        edid = lst.get("edid") or ""
        note = ""
        m = re.match(r"^(.*?)_LLD_", edid)
        if m:
            parts = m.group(1).split("_")
            for i in range(len(parts), 0, -1):
                q = quests.get("_".join(parts[:i]))
                if q:
                    note = f"only drops during {q}"
                    break
        for r in lst.get("rows", []):
            if r.get("kind") != "item":
                continue
            key = (r.get("name"), note)
            if key in seen:
                continue
            seen[key] = True
            out.append({"name": r.get("name"), "qty": r.get("qty") or 1,
                        "rate_display": r.get("rate_display", ""), "note": note})
    return out


# ── Fixed spawns ────────────────────────────────────────────────────────────
def _existing_slots(path):
    """{ref: {image_top, directions, image_bottom}} from the last build, so
    photos and directions typed into the farming doc survive a rebuild."""
    keep = {}
    if not os.path.exists(path):
        return keep, {}
    try:
        doc = json.load(open(path, encoding="utf-8"))
    except Exception:
        return keep, {}
    markers = {}
    for reg in doc.get("regions", []):
        for loc in reg.get("locations", []):
            markers[(reg.get("region"), loc.get("marker"))] = {
                k: loc.get(k, "") for k in ("image_top", "directions", "image_bottom")}
            for sp in loc.get("spawns", []):
                if sp.get("ref"):
                    keep[sp["ref"]] = {k: sp.get(k, "") for k in
                                       ("image_top", "directions", "image_bottom")}
    return keep, markers


def _slot(a, b, key):
    return (a or {}).get(key) or (b or {}).get(key) or ""


def _spawn_label(sp, creature):
    """What is standing there: the creature variant, or "<Creature> Nest" for a
    nest (a looted container, not a live creature)."""
    if (sp.get("source_type") or "") == "nest":
        return f"{creature} Nest"
    # Queen spawn point (Scorchbeast: the Queen's fissure at Fissure Site Prime).
    if (sp.get("source_type") or "") == "queen":
        return f"{creature} Queen"
    # A placed corpse you loot (Scorchbeast corpses in and near the Glassed Cavern).
    if (sp.get("source_type") or "") == "corpse":
        return f"{creature} Corpse"
    return sp.get("variant") or creature


def _route_sort(items, order, key):
    """Put items in the walking-route order from data/spawn_route_order.tsv;
    anything the route doesn't name keeps its place behind the named ones."""
    if not order:
        return items
    pos = {k: i for i, k in enumerate(order)}
    return sorted(items, key=lambda x: pos.get(key(x), len(pos)))


def convert_regions(meat_doc, keep, keep_markers, creature, route=None):
    by_region = {r["region"]: r for r in (meat_doc.get("fixed_spawns") or {}).get("regions", [])}
    route = route or {"markers": {}, "spawns": {}}
    out = []
    for name in ALL_REGIONS:
        reg = by_region.get(name) or {"region": name, "locations": []}
        locs = []
        for loc in _route_sort(reg.get("locations", []), route["markers"].get(name),
                               lambda l: l.get("marker")):
            spawns = _route_sort(loc.get("spawns") or [],
                                 route["spawns"].get((name, loc.get("marker"))),
                                 lambda s: s.get("ref"))
            variants = collections.Counter(_spawn_label(sp, creature) for sp in spawns)
            seen = collections.Counter()
            new_spawns = []
            for sp in spawns:
                v = _spawn_label(sp, creature)
                seen[v] += 1
                label = f"{v} #{seen[v]}" if variants[v] > 1 else v
                k = keep.get(sp.get("ref"))
                new_spawns.append(collections.OrderedDict([
                    ("label", label), ("ref", sp.get("ref")),
                    ("source_type", sp.get("source_type") or "placement"),
                    ("coords", sp.get("coords")),
                    ("image_top", _slot(sp, k, "image_top")),
                    ("directions", _slot(sp, k, "directions")),
                    ("image_bottom", _slot(sp, k, "image_bottom")),
                ]))
            km = keep_markers.get((name, loc.get("marker")))
            new = collections.OrderedDict()
            new["marker"] = loc.get("marker")
            new["count"] = loc.get("count") or len(spawns)
            new["sources"] = loc.get("sources") or {"placement": new["count"]}
            for key in ("image_top", "directions", "image_bottom"):
                new[key] = _slot(loc, km, key)
            new["refs"] = loc.get("refs") or [s.get("ref") for s in spawns if s.get("ref")]
            new["coords"] = loc.get("coords")
            types = {_spawn_label(sp, creature): sp.get("source_type") or "placement"
                     for sp in spawns}
            new["breakdown"] = [{"label": v, "count": n, "source_type": types[v]}
                                for v, n in variants.items()] or \
                               [{"label": creature, "count": new["count"],
                                 "source_type": "placement"}]
            new["spawns"] = new_spawns
            if loc.get("spawns_compacted"):
                new["spawns_compacted"] = True
            locs.append(new)
        out.append({"region": name, "locations": locs})
    return out


def apply_spawn_text(regions, text, base):
    """Duchess's directions and photos from the extras file (`spawn_text`), so the page
    can be rebuilt from scratch. {marker: {map, photo, directions, spawns: {ref: {...}}}};
    a marker's photo and directions go on every spawn there, a `spawns` entry wins."""
    if not text:
        return
    url = lambda f: f if not f or f.startswith("/") else base + f
    used = set()
    for r in regions:
        for loc in r["locations"]:
            t = text.get(loc["marker"])
            if not t:
                continue
            used.add(loc["marker"])
            if t.get("map"):
                loc["image_top"] = url(t["map"])
            if t.get("getting_there"):      # the walk to the place, once at the top
                loc["directions"] = t["getting_there"]
            for sp in loc["spawns"]:
                s = dict(t, **(t.get("spawns") or {}).get(sp["ref"], {}))
                if s.get("directions"):
                    sp["directions"] = s["directions"]
                if s.get("photo"):
                    sp["image_bottom"] = url(s["photo"])
    for m in sorted(set(text) - used):
        print(f"  [warn] spawn_text marker not on the page any more: {m}")


def convert_chance(meat_doc):
    """Weighted spawn points -> names only, grouped by region (spawn-guide 9k).
    Meat chance points carry no map refs, so there are no chance map tiles and
    the page must not link to one (no_maps)."""
    by = collections.OrderedDict()
    for loc in (meat_doc.get("chance_spawns") or {}).get("locations", []):
        reg = loc.get("region") or "Unknown"
        by.setdefault(reg, []).append({"name": loc.get("marker"),
                                       "placements": loc.get("count") or 1})
    regions = [{"region": r, "markers": sorted(m, key=lambda x: (x["name"] or "").lower()),
                "placements": sum(x["placements"] for x in m)}
               for r, m in sorted(by.items())]
    return {"regions": regions,
            "total_markers": sum(len(r["markers"]) for r in regions),
            "total": sum(r["placements"] for r in regions),
            "no_maps": True}


# ── One page ────────────────────────────────────────────────────────────────
def _event_variants(evs, ex):
    """Mutated + Uninvited event rows from the game files (Duchess, 1 Nov 2026).

    ex["mutated_events"]: for every row that spawns the creature, add a
      "Mutated" twin when the game has MutatedEvents_LCP_<quest EDID>_MutationEnabled
      (GLOB export). Bethesda switches mutations on from its servers each week.
    ex["uninvited"] = NPC EDID (e.g. LvlScorchBeast_PartyCrasher): every quest
      whose QUEST-export PartyCrasher_NPC_n is that NPC, with the matching
      PartyCrasher_GLOB_n value as the chance (0.34 -> 34%). Grouped under the
      NPC's own name ("Uninvited Scorchbeast"), plus its Mutated twin.
    """
    import csv
    import tsv_source
    csv.field_size_limit(10 ** 9)
    if not (ex.get("mutated_events") or ex.get("uninvited")):
        return evs
    globs = {}
    gp = tsv_source.newest("GLOB_Export_*.tsv", required=False)
    if gp:
        with open(gp, encoding="utf-8", errors="replace", newline="") as f:
            r = csv.reader(f, delimiter="\t")
            h = next(r)
            ie, iv = h.index("EDID"), h.index("FLTV")
            for row in r:
                if len(row) > iv:
                    globs[row[ie]] = row[iv]

    def mutable(edid):
        return ("MutatedEvents_LCP_" + (edid or "") + "_MutationEnabled") in globs

    out = []
    for e in evs:
        out.append(e)
        if ex.get("mutated_events") and e.get("spawns") and mutable(e.get("edid")):
            out.append(dict(e, mutated=True))
    want = ex.get("uninvited")
    if not want:
        return out
    npc_name = ""
    npath = tsv_source.newest("NPC_Export_*.tsv", required=False)
    if npath:
        with open(npath, encoding="utf-8", errors="replace", newline="") as f:
            r = csv.reader(f, delimiter="\t")
            h = next(r)
            for row in r:
                if len(row) > 2 and row[1] == want:
                    npc_name = row[2]
                    break
    qpath = tsv_source.newest("QUEST_Export_*.tsv", required=False)
    if not qpath:
        return out
    with open(qpath, encoding="utf-8", errors="replace", newline="") as f:
        r = csv.reader(f, delimiter="\t")
        h = next(r)
        col = {c: i for i, c in enumerate(h)}
        for row in r:
            for n in range(10):
                i = col.get("PartyCrasher_NPC_%d" % n)
                if i is None or i >= len(row) or not row[i].endswith(":" + want):
                    continue
                g = row[col["PartyCrasher_GLOB_%d" % n]] if col.get("PartyCrasher_GLOB_%d" % n, 1e9) < len(row) else ""
                gedid = g.split(":")[1] if ":" in g else g
                try:
                    pct = float(globs.get(gedid, "")) * 100
                    rate = ("%.2f" % pct).rstrip("0").rstrip(".") + "%"
                except ValueError:
                    rate = ""
                qedid = row[col["EDID"]]
                base = {"name": row[col["FULL - Name"]], "edid": qedid,
                        "type": row[col["Quest Type"]], "form_id": row[col["FormID"]],
                        "spawns": True, "group": npc_name or "Uninvited",
                        "uninvited": npc_name, "rate_display": rate}
                out.append(base)
                if mutable(qedid):
                    out.append(dict(base, mutated=True))
    return out


def _fixed_counts(regions, creature, labels):
    """[{count, label}] per source type, in the order the extras file lists them
    (labels = {source_type: [singular, plural]}; true = default labels)."""
    tally = collections.Counter()
    for r in regions:
        for l in r.get("locations") or []:
            for st, n in (l.get("sources") or {}).items():
                tally[st] += n
    default = {"ambush": ["Ambush point", "Ambush points"],
               "nest": [f"{creature} Nest", f"{creature} Nests"],
               "corpse": [f"{creature} Corpse", f"{creature} Corpses"],
               "queen": [f"{creature} Queen spawn", f"{creature} Queen spawns"],
               "placement": [f"Fixed {creature} spawn", f"Fixed {creature} spawns"]}
    order = list(labels) if isinstance(labels, dict) else []
    order += [st for st in tally if st not in order]
    out = []
    for st in order:
        n = tally.get(st, 0)
        if not n:
            continue
        one, many = (labels.get(st) if isinstance(labels, dict) and labels.get(st)
                     else default.get(st, [st, st + "s"]))
        out.append({"source_type": st, "count": n, "label": one if n == 1 else many})
    return out


def _main_meat(meats, creature):
    """The page's lead item: '<Creature> Meat', else the first named after the
    creature, else the first. (It used to be meats[0], which is alphabetical, so
    the Scorchbeast page was built around Scorchbeast Brain.)"""
    want = f"{creature} meat".lower()
    for m in meats:
        if (m.get("name") or "").lower() == want:
            return m
    for m in meats:
        if (m.get("name") or "").lower().startswith(creature.lower()):
            return m
    return meats[0]


def _subject(names, creature):
    """'Scorchbeast Brain, Heart, Liver, Lung and Meat' / 'Intestine and Rabbit Leg'."""
    pre = creature + " "
    if len(names) > 1 and all(n.startswith(pre) for n in names):
        names = [names[0]] + [n[len(pre):] for n in names[1:]]
    if len(names) == 1:
        return names[0]
    return ", ".join(names[:-1]) + " and " + names[-1]


def _merged_recipes(meats, ctx):
    """Every recipe that uses ANY of the page's items, once each. `uses` says which
    of the page's items it takes and how many."""
    by = collections.OrderedDict()
    for m in meats:
        for r in B.build_recipes(m["name"], ctx["recipe_guide"], ctx["bench_cat"],
                                 TSV, ctx["guide_urls"]):
            key = r.get("recipe_edid") or r.get("form_id") or r.get("name")
            use = {"name": m["name"], "qty": r.get("item_qty")}
            if key in by:
                by[key]["uses"].append(use)
                for i in by[key].get("ingredients") or []:
                    if (i.get("name") or "").strip().lower() == m["name"].lower():
                        i["is_main"] = True
            else:
                r["uses"] = [use]
                by[key] = r
    return sorted(by.values(), key=lambda r: (r.get("name") or "").lower())


def build_one(meat_path, ctx):
    md = json.load(open(meat_path, encoding="utf-8"))
    slug = md.get("slug") or os.path.basename(meat_path)[:-5]
    creature = md.get("name") or slug
    family = ctx.get("family", "meat")
    fam = FAMILIES[family]
    meats = [m for m in (md.get("meat_items") or []) if m.get("form_id")]
    if not meats:
        print(f"  [skip] {slug}: no meat item")
        return None
    main = _main_meat(meats, creature)
    ex = ctx.get("extras", {}).get(slug) or {}
    # Items the creature gives without being killed (Brahmin Milk). They join every
    # section that works per item; only the death lists don't know them.
    given = [{"name": _alch_name(f), "form_id": f} for f in ex.get("extra_items") or []]
    meats = meats + given
    multi = len(meats) > 1
    formid = main["form_id"].upper()
    item = main.get("name") or f"{creature} Meat"
    targets = {m["form_id"].upper() for m in meats}
    out_path = os.path.join(OUT_DIR, f"{fam['prefix']}{slug}_spawns.json")
    keep, keep_markers = _existing_slots(out_path)

    # Used For. A creature can drop several items (Scorchbeast: Brain, Heart,
    # Liver, Lung, Meat). Every section covers ALL of them (Duchess, 31 Oct 2026),
    # not just the first one.
    names = [m.get("name") or "" for m in meats]
    subject = _subject(names, creature) if multi else item
    cons = B.build_consumption(formid, TSV, item)
    per_item = []
    if multi:
        for m in meats:
            c = cons if m is main else B.build_consumption(m["form_id"].upper(), TSV, m["name"])
            per_item.append({"name": m["name"], "form_id": m["form_id"].upper(),
                             "consumption": c})
    # Shown under When Consumed only (Spoiled Brahmin Milk).
    for f in ex.get("also_consumed") or []:
        n = _alch_name(f)
        per_item.append({"name": n, "form_id": f, "consumption": B.build_consumption(f, TSV, n)})
    challenges = list(md.get("used_for") or [])
    have = {c.get("edid") for c in challenges}
    for m in meats:
        for c in B.build_challenges(m["form_id"].upper(), DIST):
            if c.get("edid") not in have:
                challenges.append(c)
                have.add(c.get("edid"))
    extra_ch = [c for c in named_challenges(ex.get("challenge_edids")) if c["edid"] not in have]
    challenges += extra_ch
    used_for = collections.OrderedDict([
        ("consumption", cons),
        ("modifiers", ctx["modifiers"]),
        ("challenges", challenges),
        ("recipes", _merged_recipes(meats, ctx) if multi else
                    B.build_recipes(item, ctx["recipe_guide"], ctx["bench_cat"],
                                    TSV, ctx["guide_urls"])),
    ])
    if multi:
        used_for["items"] = per_item
        used_for["subject"] = subject
    # Duchess's own wording for a recipe learned from a quest line (extras
    # `recipe_obtain` = {recipe EDID: text}); the export only names the quest's EDID.
    for r in used_for["recipes"]:
        t = (ex.get("recipe_obtain") or {}).get(r.get("recipe_edid") or "")
        if t:
            r["how_to_obtain"] = t
    if extra_ch:
        used_for["challenges_heading"] = "Challenges"
    if cons is not None:
        cons["_name"] = subject
        cons["_plural"] = multi
    tips = farming_tips(cons, formid, creature)
    if cons is not None:
        cons.pop("_name", None)
        cons.pop("_plural", None)
    if tips is not None and multi:
        tips["subject"] = subject
        # Weights per item, only when they differ (all five Scorchbeast parts are 2).
        ws = [(p["name"], (p["consumption"] or {}).get("weight"))
              for p in per_item[:len(meats)]]
        if len({w for _, w in ws if w is not None}) > 1:
            tips["item_weights"] = [
                {"name": n, "base_weight": w, "thru_hiker": [r2(w * 0.55), r2(w * 0.10)],
                 "grocers": r2(w * 0.10)} for n, w in ws if w is not None]
        # Items that do not spoil, when the page mixes both kinds.
        no_spoil = [p["name"] for p in per_item[:len(meats)]
                    if "ObjectTypeNonPerishable" in _alch_keywords(p["form_id"])]
        if no_spoil and len(no_spoil) < len(per_item):
            tips["no_spoil_items"] = no_spoil

    if tips is not None and given:
        # Butcher's Bounty only works on what is looted off the body.
        tips["yield_subject"] = item
        tips["spawn_note"] = (f"{item} comes from killing {creature} and looting the body. "
                              f"{given[0]['name']} comes from milking a live {creature}, so "
                              f"milk it first.")
        if ex.get("milking"):
            tip = milking_tip(creature)
            if tip:
                tips["tips"] = [tip]

    # Page-specific tips written by Duchess (extras `tips`), e.g. the Rad Ant Lager spot.
    if tips is not None and ex.get("tips"):
        tips["tips"] = (tips.get("tips") or []) + ex["tips"]

    # Closure (vendors, containers, events, treasure maps)
    src = sources.get_sources([{"formid": m["form_id"], "sig": "ALCH"} for m in meats],
                              ctx["tables"])
    closure = src["lvli_closure"]
    item_closure = {f.upper() for f in closure}

    doc = collections.OrderedDict()
    doc["_meta"] = {"generated": (md.get("_meta") or {}).get("generated"),
                    "source": fam["src"] + slug + ".json + farming pipeline "
                              "(src/build_meat_guide_docs.py)"}
    doc["set"] = family
    doc["slug"] = fam["prefix"] + slug
    doc["name"] = subject if given else item
    doc["page_title"] = f"{creature} Location Guide"
    doc["blurb"] = ex.get("blurb") or md.get("blurb", "")
    # Map download links (Sept 2026). Every meat guide gets its map folder and its
    # 4K full-map path. The page itself HEAD-checks each map and only shows the
    # link once the file is on the server, so these can be stamped before the
    # maps are uploaded — no dead links, and nothing to switch on by hand.
    doc["map_base"] = fam["map_root"] + slug + "/"
    doc["map_ext"] = ".jpg"
    doc["full_map"] = doc["map_base"] + slug + ".jpg"
    if ex.get("map_ext"):
        doc["map_ext"] = ex["map_ext"]
    if ex.get("full_map"):
        doc["full_map"] = doc["map_base"] + ex["full_map"]
    # A note for the top card, written by Duchess (e.g. the fissure-site timing).
    if ex.get("intro_note"):
        doc["intro_note"] = ex["intro_note"]
    # Maps root expand switch, page by page (guide-maps-expand).
    if ex.get("maps_expand"):
        doc["maps_expand"] = True
    if ex.get("vendors_note"):
        doc["vendors_note"] = ex["vendors_note"]
    if ex.get("recipe_obtain_expand"):
        doc["recipe_obtain_expand"] = True
    # Workshops root expand: which workshop attacks bring this creature, where,
    # and how many (data/workshop_attacks.json). No entry = no expand.
    if ctx.get("workshops", {}).get(slug):
        doc["workshop_attacks"] = ctx["workshops"][slug]
    # The gallery (art, interior cell maps) still waits for
    # data/meat_spawn_maps_live.txt — a gallery thumb has no check of its own.
    if slug in ctx["maps_live"]:
        doc["map_regions"] = ctx["maps_live"][slug]
        if ex.get("gallery"):
            doc["gallery"] = [dict({"url": doc["map_base"] + g["file"],
                                    "caption": g.get("caption", "")},
                                   **({"credit": g["credit"]} if g.get("credit") else {}))
                              for g in ex["gallery"] if g.get("file")]

    bb = (tips or {}).get("perk_cards", {}).get("butchers_bounty")
    drops = clean_drops(md.get("drops"), ctx["lvli"], bb)
    s = md.get("npc_summary") or {}
    bits = []
    if s.get("npc_count"):
        bits.append(f"{s['npc_count']} variant" + ("" if s["npc_count"] == 1 else "s"))
    if s.get("level_min") is not None and s.get("level_max") is not None:
        bits.append(f"level {s['level_min']}" if s["level_min"] == s["level_max"]
                    else f"levels {s['level_min']}–{s['level_max']}")
    if s.get("health_max"):
        bits.append(f"up to {s['health_max']:,} HP")
    yields = ", ".join(f"{m['name']} ({m['rate_display']})" if m.get("rate_display")
                       else m["name"] for m in meats)
    # Just the drop line — the variant / level / HP summary was dropped on request.
    note = f"Every {creature} you kill drops {yields}."
    # Inventory (what this creature drops) + Creatures (who drops this creature's
    # meat and bits). The old flat drop list is kept in `items` only as a fallback
    # for a renderer that predates `rows`.
    lists = [{"form_id": l.get("form_id"), "edid": l.get("edid")}
             for l in (md.get("drops") or {}).get("lists", []) if l.get("form_id")]
    doc["inventory"] = CI.build_inventory(
        ctx["inv"], lists, base_name=creature,
        event_note=lambda e: ("only during " + event_of(e, ctx["quests"]))
        if event_of(e, ctx["quests"]) else "")
    own = CI.own_items(ctx["inv"], slug, md.get("meat_items"))
    creature_rows = CI.build_creatures(ctx["inv"], own)
    # Every Rad Ant record is named for its caste (Glowing Ant, Soldier Ant ...), so a
    # lone column took the shortest one. With one death list it is simply the creature.
    cols = doc["inventory"].get("columns") or []
    if family == "insects" and len(cols) == 1 and cols[0] != creature:
        for r in creature_rows:
            if r.get("creature") == cols[0]:
                r["creature"] = creature
        doc["inventory"]["columns"] = [creature]
    doc["drop_rates"] = collections.OrderedDict([
        ("creatures", {"note": "", "rows": creature_rows,
                       "items": flat_drops(drops, ctx["quests"])}),
        ("collectrons", None),
        ("resource_generators", None),
    ])
    B._patch_camp_producers(doc, targets, DIST)
    B._patch_containers(doc, closure, targets, ctx["rates"], ctx["cont_names"], ctx["tables"])
    # QA containers ("Test Cooler") are dev-only and never placed for players.
    cont = doc["drop_rates"].get("containers")
    if isinstance(cont, dict) and isinstance(cont.get("types"), list):
        cont["types"] = [t for t in cont["types"]
                         if not re.match(r"(?i)^(test|qa|debug)\b", t.get("name") or "")]
    # Everything that can come out of the creature's own containers (nests,
    # pre-placed corpses, guano piles), not just the chance of its meat.
    loot = CI.container_loot(ctx["inv"], creature)
    if loot:
        if not isinstance(doc["drop_rates"].get("containers"), dict):
            doc["drop_rates"]["containers"] = {"types": []}
        # The page's own items (its meat + the parts it owns). The Containers
        # expand lists only these per container (Duchess, 31 Oct 2026: someone
        # farming Scorchbeast meat doesn't care about the Radstag meat in a pile).
        loot["own_ids"] = sorted(own)
        doc["drop_rates"]["containers"]["loot"] = loot
    if tips is not None:
        doc["farming_tips"] = tips
    doc["used_for"] = used_for
    doc["vendor_list"] = B.build_vendor_list([], {"items": [{"formid": m["form_id"].upper()}
                                                            for m in meats], "name": subject},
                                             item_closure=item_closure,
                                             vendor_master=ctx["vendors"], rates=ctx["rates"])

    # Events: the creature's own (from the meat doc) + reward pools that pay the meat.
    item_events = {"events_activities": []}
    B._patch_events_activities(item_events, ctx["rates"], targets,
                               closure_lists=closure, tables=ctx["tables"])
    evs = list(md.get("events_activities") or [])
    seen = {(e.get("edid") or e.get("name")) for e in evs}
    for e in item_events.get("events_activities") or []:
        k = e.get("edid") or e.get("name")
        if k not in seen and (e.get("rate_value") is None or e.get("rate_value") > 0):
            evs.append(e)
            seen.add(k)
    evs = _event_variants(evs, ex)
    doc["events_activities"] = evs
    # Event map photos (extras event_images = {quest EDID: file}), only once the
    # page pictures are live, like the gallery.
    if slug in ctx["maps_live"] and ex.get("event_images") and doc.get("map_base"):
        for e in evs:
            f = ex["event_images"].get(e.get("edid") or "")
            if f:
                # A shared event picture is a full path, the page's own a file name.
                e["image"] = f if f.startswith("/") else doc["map_base"] + f

    doc["random_encounters"] = list(md.get("random_encounters") or [])
    B._patch_random_encounters(doc)

    from spawns_engine import route_order
    doc["regions"] = convert_regions(md, keep, keep_markers, creature,
                                     route_order.load(fam["prefix"] + slug))
    apply_spawn_text(doc["regions"], ex.get("spawn_text"), doc["map_base"])
    # Fixed Spawn Locations count list + note (Duchess, 31 Oct 2026): "There are
    # {N} Fissure Sites, {N} Nests, {N} Scorchbeast Corpses" as a list at the top of
    # Fixed Spawn Locations, and the author note under it (it used to sit in the
    # intro card). Switched on per page in data/meat_guide_extras.json.
    if ex.get("fixed_counts"):
        doc["fixed_counts"] = _fixed_counts(doc["regions"], creature, ex["fixed_counts"])
    if ex.get("fixed_note"):
        doc["fixed_note"] = ex["fixed_note"]
    doc["chance_spawns"] = convert_chance(md)
    n = doc["chance_spawns"]["total_markers"]
    if n:
        doc["chance_spawns"]["lead"] = (
            f"{creature}s can spawn at {n} location{'' if n == 1 else 's'} that share a "
            f"spawn pool with other creatures, so a {creature} is not guaranteed there. "
            f"They are listed by name only.")
        if ex.get("chance_lead"):
            doc["chance_spawns"]["lead"] = ex["chance_lead"]
    doc["breakdown_lead"] = "Spawns here:"
    # Interior cell maps for the Maps expand: read from the map folder on Duchess's PC,
    # carried forward from the last build when there is none (CI).
    if family == "insects":
        ints = _interior_maps(creature, slug, doc["map_base"], out_path)
        if ints:
            doc["interior_maps"] = ints
    B._patch_treasure_maps(doc, ctx["rates"], targets, DIST)
    doc.setdefault("treasure_maps", {"maps": []})

    os.makedirs(OUT_DIR, exist_ok=True)
    txt = json.dumps(doc, ensure_ascii=False, indent=1)
    open(out_path, "w", encoding="utf-8").write(txt)
    os.makedirs(PTS_OUT_DIR, exist_ok=True)
    open(os.path.join(PTS_OUT_DIR, os.path.basename(out_path)), "w",
         encoding="utf-8").write(txt)
    n_fixed = sum(l["count"] for r in doc["regions"] for l in r["locations"])
    print(f"  {fam['prefix']}{slug:<20} fixed:{n_fixed:>4}  recipes:{len(used_for['recipes']):>2}"
          f"  challenges:{len(challenges):>2}  vendors:{len(doc['vendor_list']):>2}"
          f"  events:{len(evs):>2}  containers:{len(doc['drop_rates']['containers']['types']) if isinstance(doc['drop_rates'].get('containers'), dict) else 0:>2}"
          f"  maps:{len(doc['treasure_maps']['maps']):>2}")
    return out_path


def _interior_maps(creature, slug, map_base, out_path):
    import render_all_maps as RA
    cat = os.path.join(RA.GUIDES_ROOT, ".Farming - Insects")
    if os.path.isdir(cat):
        from finish_chem_maps import interior_maps
        return interior_maps(RA.item_folder(cat, creature, slug), map_base)
    if os.path.exists(out_path):
        return json.load(open(out_path, encoding="utf-8")).get("interior_maps") or []
    return []


def load_ctx():
    rg = json.load(open(os.path.join(DIST, "recipe_guide.json"), encoding="utf-8"))
    data = rng76.Rng76Data.from_tsv_root(TSV)
    return {
        "recipe_guide": rg,
        "bench_cat": B._bench_category_map(os.path.join(DIST, "cobj-recipes.json")),
        "guide_urls": B._load_guide_urls(),
        "modifiers": B.build_modifiers(TSV),
        "tables": sources.load_tables(TSV),
        "rates": B.VendorRates(data),
        "lvli": data.lvli,
        "cont_names": B._load_cont_names(TSV),
        "vendors": B._load_vendor_master(DIST),
        "maps_live": _maps_live(),
        "extras": _extras(),
        "workshops": _workshop_attacks(),
        "quests": _load_quest_names(),
        "inv": CI.Ctx(data),
    }


def _extras():
    """{slug: {full_map, gallery[]}} from data/meat_guide_extras.json."""
    path = os.path.join(REPO, "data", "meat_guide_extras.json")
    if not os.path.exists(path):
        return {}
    d = json.load(open(path, encoding="utf-8"))
    return {k: v for k, v in d.items() if not k.startswith("_")}


def _workshop_attacks():
    """{slug: workshop_attacks block} from data/workshop_attacks.json (Workshops
    root expand). Hand-checked against the game files; sources in its _note."""
    path = os.path.join(REPO, "data", "workshop_attacks.json")
    if not os.path.exists(path):
        return {}
    d = json.load(open(path, encoding="utf-8"))
    return {k: v for k, v in d.items() if not k.startswith("_")}


def _maps_live():
    """{slug: [region names that have an uploaded tile]} from
    data/meat_spawn_maps_live.txt — `slug  region-slug region-slug ...`."""
    path = os.path.join(REPO, "data", "meat_spawn_maps_live.txt")
    out = {}
    if not os.path.exists(path):
        return out
    by_slug = {re.sub(r"[^a-z0-9]+", "-", r.lower()).strip("-"): r for r in ALL_REGIONS}
    for ln in open(path, encoding="utf-8"):
        parts = ln.split("#")[0].split()
        if parts:
            out[parts[0].lower()] = [by_slug[x] for x in parts[1:] if x in by_slug]
    return out


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    want = {a.lower() for a in argv if not a.startswith("-")}
    paths = sorted(p for p in glob.glob(os.path.join(DIST, "meat", "*.json"))
                   if os.path.basename(p) != "meat.json")
    if want:
        paths = [p for p in paths if os.path.basename(p)[:-5] in want]
    ctx = load_ctx()
    print(f"[meat-guides] {len(paths)} page(s)")
    for p in paths:
        try:
            build_one(p, ctx)
        except Exception as e:
            print(f"  [fail] {os.path.basename(p)}: {e}")
            raise


if __name__ == "__main__":
    main()
