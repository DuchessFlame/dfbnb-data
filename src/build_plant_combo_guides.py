#!/usr/bin/env python3
r"""
build_plant_combo_guides.py — one farming-guide page for several plant items that
grow from the SAME node, rendered by the Deathclaw Egg renderer
(df-bnb-farming-non-perishable-guide.js), the baseline for every farming page.

First page: Strangler Pod, Strangler Bloom & Swamp Plant (Sept 2026).
  The game places ONE leveled flora list, LPI_FloraSwampPod01, at every spot. A
  spot grows a Strangler Bloom when its REFR carries SFM04_Organic_ChosenPodsKeyword
  and a Strangler Pod when it doesn't (in nuke zones a Glow Pod can swap in).
  Harvesting a Strangler Bloom rolls LL_Flora_SwampPodFlower01, which can also hand
  out a Swamp Plant (LL_Flora_SwampPlant). So all three share one set of spawns.

  in : dist/plants/<plant>.json for each plant on the page   (build_spawns.py plants)
  out: dist/farming_spawns/plant-<page>_spawns.json          (default = live)
       dist/pts/farming_spawns/plant-<page>_spawns.json       (--pts)

Page shape (read by the renderer's multi-item path):
  regions / chance_spawns / map_base / full_map  — shared by every item, because
                                                  the spawns ARE shared
  sub_items[]  — one farming doc per item: name, used_for, farming_tips,
                 drop_rates (collectrons / resource generators / containers),
                 vendor_list, events_activities, treasure_maps. The renderer draws
                 every root expand with one sub-expand per item inside it.

Nothing is typed per item: the items come from each plant's FLOR `Produce`, walked
down through its harvest lists (so Swamp Plant is found through the Bloom's list),
and every section is filled by the same shared functions the other farming pages
use (build_farming_used_for, perk_ranks, rng76). Hand-authored photos and
directions already in the page are kept by `ref`.

Also builds one page per CAMP crop (load_crops / build_crop, Dec 2026): same page,
single item, plus how to plant it.

  python src/build_plant_combo_guides.py            # live
  python src/build_plant_combo_guides.py crops      # the crop pages only
  python src/build_plant_combo_guides.py wild       # the wild plant pages only (load_wild / build_wild)
  python src/build_plant_combo_guides.py --pts      # PTS
"""
import collections
import csv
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
import build_farming_routes  # route pages (Thistle)
import farming_spawns_sources as sources
import perk_ranks
import rng76
import tsv_source

csv.field_size_limit(10 ** 9)

ALL_REGIONS = ["Ash Heap", "Atlantic City", "Burning Springs", "Cranberry Bog",
               "Forest", "Savage Divide", "Skyline Valley", "The Mire",
               "The Pitt", "Toxic Valley"]
PLANT_MAPS = "/wp-content/uploads/guide-images/farming-plants/"

# ── The combined pages ──────────────────────────────────────────────────────
# key = the page's URL slug (/bnb/farming/plants/<key>/<key>-guide/), which is
# also the plants doc whose spawns the page shows and its map folder.
#   plants  — the plant docs (dist/plants/<slug>.json) whose fixed spawns are
#             merged (deduped by ref). Their FLOR records seed the items, and a
#             UseLPI_ flora pulls in every flora its LPI_ node list can grow
#             (that is how the Strangler Bloom joins the Strangler Pod page, even
#             though the Bloom has no plants doc of its own any more)
#   skip    — produce EDIDs to leave off (the nuke-zone Glow Pod swap is its own
#             plant, not this page)
COMBOS = {
    "strangler-pod": {
        "title": "Strangler Pod, Strangler Bloom & Swamp Plant",
        "plants": ["strangler-pod"],
        "skip_edids": ["FloraSpecimenJarPurple"],
        "spot_label": "Strangler Pod or Strangler Bloom",
        "blurb": ("Strangler Pods and Strangler Blooms grow from the same spots in "
                  "Fallout 76, and picking a Strangler Bloom can also give you a "
                  "Swamp Plant. Each spot grows either a Pod or a Bloom."),
    },
}


def r2(x):
    return round(x, 2)


# ── Items: FLOR produce -> harvest lists -> ALCH ────────────────────────────
def _flor_rows(tsv_root):
    cands = [p for p in glob.glob(os.path.join(tsv_root, "FLOR_Export_*.tsv"))
             if not p.endswith("_Refs.tsv")]
    path = max(cands, key=tsv_source.export_key) if cands else None
    return {(r.get("FLOR_FormID") or "").strip().upper(): r
            for r in (B._read_tsv(path) if path else [])}


def _alch_rows(tsv_root):
    path = B._resolve_alch(tsv_root, effects=False)
    return {(r.get("ALCH_FormID") or "").strip().upper(): r
            for r in (B._read_tsv(path) if path else [])}


_REF = re.compile(r"([0-9A-Fa-f]{8}):([^:\t]*):([A-Za-z]{4})")


def _leaves(fid, sig, lvli, alch, out, depth=0):
    """Walk a produce reference down to the ALCH items it can hand out."""
    fid = fid.upper()
    if sig == "ALCH":
        if fid in alch and fid not in out:
            out.append(fid)
        return
    if sig != "LVLI" or depth > 6:
        return
    for e in lvli.entries_by_list.get(fid, []):
        m = _REF.match((e.get("LVLO_Reference") or "").strip())
        if m:
            _leaves(m.group(1), m.group(3).upper(), lvli, alch, out, depth + 1)


def _lpi_lists(lvli):
    """LVLI EDID (lower) -> FormID, read off the entries table."""
    out = {}
    for fid, rows in lvli.entries_by_list.items():
        for e in rows[:1]:
            ed = (e.get("LVLI_EDID") or "").strip().lower()
            if ed:
                out[ed] = fid
    return out


def page_flora(plant_docs, flor, lvli):
    """Every FLOR on the page, in order: the plants' own flora, then — for a
    UseLPI_<X> flora — the flora its LPI_<X> node list places (the game's own
    contract, spawn-guide 9m: exact name first, then a prefix match)."""
    out = []
    edid_to_list = None
    for doc in plant_docs:
        for fl in doc.get("flora") or []:
            fid = (fl.get("form_id") or "").upper()
            if fid and fid not in out:
                out.append(fid)
    for fid in list(out):
        ed = ((flor.get(fid) or {}).get("FLOR_EDID") or "")
        if not ed.lower().startswith("uselpi_"):
            continue
        if edid_to_list is None:
            edid_to_list = _lpi_lists(lvli)
        want = "lpi_" + ed[len("UseLPI_"):].lower()
        lid = edid_to_list.get(want) or next(
            (v for k, v in sorted(edid_to_list.items()) if k.startswith(want.rstrip("0123456789"))), None)
        for e in lvli.entries_by_list.get(lid or "", []):
            m = _REF.match((e.get("LVLO_Reference") or "").strip())
            if m and m.group(3).upper() == "FLOR" and m.group(1).upper() not in out:
                out.append(m.group(1).upper())
    return out


def page_items(combo, plant_docs, flor, alch, lvli):
    """[{form_id, name, edid, parent}] in the plants' own order.

    `parent` is set on a harvest-only item: one that is never the MAIN produce of
    any of the page's flora (the first item its produce list hands out) but turns
    up further down a harvest list — Swamp Plant, found inside the Strangler
    Bloom's list. It names the item whose harvest gives it."""
    order, main_of, came_from = [], set(), {}
    skip = {s.lower() for s in combo.get("skip_edids") or []}
    for fl_id in page_flora(plant_docs, flor, lvli):
        row = flor.get(fl_id)
        m = _REF.match(((row or {}).get("Produce") or "").strip())
        if not m:
            continue
        found = []
        _leaves(m.group(1), m.group(3).upper(), lvli, alch, found)
        found = [f for f in found if (alch[f].get("ALCH_EDID") or "").lower() not in skip]
        if not found:
            continue
        main_of.add(found[0])
        for fid in found:
            came_from.setdefault(fid, found[0])
            if fid not in order:
                order.append(fid)
    items = []
    for fid in order:
        r = alch[fid]
        parent = came_from.get(fid) if fid not in main_of else None
        items.append({"form_id": fid, "edid": r.get("ALCH_EDID") or "",
                      "name": (r.get("FULL") or "").strip(), "parent": parent,
                      "via": None})
    # The harvest list a harvest-only item comes out of, for its chance note.
    for it in items:
        if not it["parent"]:
            continue
        for fl_id in page_flora(plant_docs, flor, lvli):
            m = _REF.match(((flor.get(fl_id) or {}).get("Produce") or "").strip())
            if m and m.group(3).upper() == "LVLI":
                found = []
                _leaves(m.group(1), "LVLI", lvli, alch, found)
                if it["form_id"] in found:
                    it["via"] = m.group(1).upper()
                    break
    return items


# ── Farming tips (plant items: Green Thumb, weight perks) ───────────────────
def farming_tips(cons, keywords, spawn_note, channel):
    if not cons:
        return None
    w = cons.get("weight") or 0
    obj = cons.get("object_type") or "Food"
    spoils = "ObjectTypeNonPerishable" not in keywords
    weight_perk = "traveling_pharmacy" if obj == "Chem" else "thru_hiker"
    slugs = ["green_thumb", weight_perk] + (["good_with_salt"] if spoils else [])
    ft = collections.OrderedDict()
    if spawn_note:
        ft["spawn_note"] = spawn_note
    ft.update([
        ("spoils", spoils),
        ("spoil_duration_hours", None),
        ("base_weight", w),
        ("object_type", obj),
        ("yield_perk", "green_thumb"),
        ("weight_perk", weight_perk),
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
        ("perk_cards", perk_ranks.cards(slugs, channel)),
    ])
    if spoils:
        fr = perk_ranks.refrigerated_mod(channel)
        if fr:
            ft["refrigerated"] = fr
    return ft


# ── One item's sections ─────────────────────────────────────────────────────
def item_doc(item, ctx, spawn_note):
    fid, name = item["form_id"], item["name"]
    sig = item.get("sig") or "ALCH"                # MISC: a plant that gives junk
    targets = {fid}
    cons = B.build_consumption(fid, ctx["tsv"], name) if sig == "ALCH" else None
    used_for = collections.OrderedDict([
        ("consumption", cons),
        ("modifiers", ctx["modifiers"]),
        ("challenges", B.build_challenges(fid, ctx["dist"])),
        ("recipes", B.build_recipes(name, ctx["recipe_guide"], ctx["bench_cat"],
                                    ctx["tsv"], ctx["guide_urls"])),
    ])
    if sig == "MISC":
        junk = B._build_junk_used_for({"items": [{"formid": fid, "full": name}]}, ctx["dist"], ctx["tsv"])
        used_for["lead"], used_for["challenges"] = junk["lead"], junk["challenges"]
    src = sources.get_sources([{"formid": fid, "sig": sig}], ctx["tables"])
    closure = src["lvli_closure"]
    doc = collections.OrderedDict()
    doc["name"] = name
    doc["form_id"] = fid
    doc["used_for"] = used_for
    kw = (ctx["alch"].get(fid) or {}).get("Keywords_Flat") or ""
    tips = (junk_tips(fid, ctx, spawn_note) if sig == "MISC"
            else farming_tips(cons, kw, spawn_note, ctx["channel"]))
    if tips:
        doc["farming_tips"] = tips
    doc["drop_rates"] = collections.OrderedDict([
        ("creatures", None), ("collectrons", None), ("resource_generators", None)])
    B._patch_camp_producers(doc, targets, ctx["dist"])
    B._patch_containers(doc, closure, targets, ctx["rates"], ctx["cont_names"], ctx["tables"])
    cont = doc["drop_rates"].get("containers")
    if isinstance(cont, dict) and isinstance(cont.get("types"), list):
        cont["types"] = [t for t in cont["types"]
                         if not re.match(r"(?i)^(test|qa|debug)\b", t.get("name") or "")]
    doc["vendor_list"] = B.build_vendor_list(
        [], {"items": [{"formid": fid}], "name": name},
        item_closure={f.upper() for f in closure},
        vendor_master=ctx["vendors"], rates=ctx["rates"])
    doc["events_activities"] = []
    B._patch_events_activities(doc, ctx["rates"], targets,
                               closure_lists=closure, tables=ctx["tables"])
    # One row per event + chance: an event with several reward lists at the same
    # rate (Project Paradise habitats) would otherwise repeat the same line.
    seen, evs = set(), []
    for e in doc["events_activities"]:
        if e.get("rate_value") is not None and e["rate_value"] <= 0:
            continue
        k = (e.get("name"), e.get("type"), e.get("rate_display"))
        if k not in seen:
            seen.add(k)
            evs.append(e)
    doc["events_activities"] = evs
    B._patch_treasure_maps(doc, ctx["rates"], targets, ctx["dist"])
    doc.setdefault("treasure_maps", {"maps": []})
    return doc


# ── Shared spawns ───────────────────────────────────────────────────────────
def _existing_slots(path):
    keep, markers = {}, {}
    if not os.path.exists(path):
        return keep, markers
    try:
        doc = json.load(open(path, encoding="utf-8"))
    except Exception:
        return keep, markers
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


def merge_regions(plant_docs, keep, keep_markers, label):
    """Fixed spawns of every plant on the page, merged per region + marker and
    deduped by ref (the plants share one node, so most refs repeat)."""
    by = collections.OrderedDict((r, collections.OrderedDict()) for r in ALL_REGIONS)
    for doc in plant_docs:
        for reg in (doc.get("fixed_spawns") or {}).get("regions", []):
            bucket = by.setdefault(reg["region"], collections.OrderedDict())
            for loc in reg.get("locations", []):
                cur = bucket.setdefault(loc.get("marker"), {
                    "refs": [], "spawns": {}, "coords": loc.get("coords"),
                    "compacted": False, "src": loc})
                for ref in loc.get("refs") or []:
                    if ref not in cur["refs"]:
                        cur["refs"].append(ref)
                for sp in loc.get("spawns") or []:
                    if sp.get("ref") and sp["ref"] not in cur["spawns"]:
                        cur["spawns"][sp["ref"]] = sp
                cur["compacted"] = cur["compacted"] or bool(loc.get("spawns_compacted"))
    out = []
    for region, markers in by.items():
        locs = []
        for marker in sorted(markers, key=lambda m: (m or "").lower()):
            cur = markers[marker]
            n = max(len(cur["refs"]), len(cur["spawns"]))
            km = keep_markers.get((region, marker))
            loc = collections.OrderedDict()
            loc["marker"] = marker
            loc["count"] = n
            loc["sources"] = {"static": n}
            for key in ("image_top", "directions", "image_bottom"):
                loc[key] = _slot(cur["src"], km, key)
            loc["refs"] = cur["refs"]
            loc["coords"] = cur["coords"]
            loc["breakdown"] = [{"label": label, "count": n, "source_type": "static"}]
            spawns = []
            if not cur["compacted"]:
                for i, (ref, sp) in enumerate(cur["spawns"].items(), 1):
                    k = keep.get(ref)
                    spawns.append(collections.OrderedDict([
                        ("label", f"{label} #{i}" if n > 1 else label),
                        ("ref", ref), ("source_type", "static"),
                        ("coords", sp.get("coords")),
                        ("image_top", _slot(sp, k, "image_top")),
                        ("directions", _slot(sp, k, "directions")),
                        ("image_bottom", _slot(sp, k, "image_bottom")),
                    ]))
            loc["spawns"] = spawns
            if cur["compacted"]:
                loc["spawns_compacted"] = True
            locs.append(loc)
        out.append({"region": region, "locations": locs})
    return out


def merge_chance(plant_docs):
    """Weighted flora points, names only, by region (spawn-guide 9k). Plant
    chance points carry no map refs, so there are no chance maps (no_maps)."""
    by = collections.OrderedDict()
    for doc in plant_docs:
        for loc in (doc.get("chance_spawns") or {}).get("locations", []):
            reg = loc.get("region") or "Unknown"
            names = by.setdefault(reg, collections.OrderedDict())
            m = loc.get("marker")
            names[m] = names.get(m, 0) + (loc.get("count") or 1)
    regions = [{"region": r, "placements": sum(m.values()),
                "markers": [{"name": k, "placements": v}
                            for k, v in sorted(m.items(), key=lambda x: (x[0] or "").lower())]}
               for r, m in sorted(by.items())]
    return {"regions": regions,
            "total_markers": sum(len(r["markers"]) for r in regions),
            "total": sum(r["placements"] for r in regions),
            "no_maps": True}


# ── One page ────────────────────────────────────────────────────────────────
def build_one(key, combo, ctx):
    plant_docs = []
    for p in combo["plants"]:
        path = os.path.join(ctx["plants_dir"], p + ".json")
        if not os.path.exists(path):
            path = os.path.join(ctx["repo_dist"], "plants", p + ".json")
        if os.path.exists(path):
            plant_docs.append(json.load(open(path, encoding="utf-8")))
    if not plant_docs:
        print(f"  [skip] {key}: no plant docs")
        return None
    items = page_items(combo, plant_docs, ctx["flor"], ctx["alch"], ctx["lvli"])
    if not items:
        print(f"  [skip] {key}: no produce resolved")
        return None

    slug = "plant-" + key
    out_path = os.path.join(ctx["out_dir"], f"{slug}_spawns.json")
    keep, keep_markers = _existing_slots(out_path)

    # A harvest-only item (Swamp Plant) has no spot of its own: say where it comes
    # from, with the chance read from the harvest list that hands it out.
    by_fid = {it["form_id"]: it for it in items}
    subs = []
    for it in items:
        note = None
        parent = by_fid.get(it.get("parent") or "")
        if parent:
            p = ctx["rates"].appearance([it["via"]], {it["form_id"]}) if it.get("via") else 0
            pct = B._fmt_rate(p) if p else ""
            note = (f"{it['name']} comes from picking a {parent['name']}"
                    + (f" \u2014 a {pct} chance each time." if pct else "."))
        subs.append(item_doc(it, ctx, note))

    doc = collections.OrderedDict()
    doc["_meta"] = {"generated": max(((d.get("_meta") or {}).get("generated") or "")
                                     for d in plant_docs),
                    "source": "dist/plants/{" + ",".join(combo["plants"]) + "}.json + "
                              "farming pipeline (src/build_plant_combo_guides.py)"}
    doc["set"] = "plants"
    doc["slug"] = slug
    doc["name"] = combo["title"]
    doc["page_title"] = combo["title"] + " Location Guide"
    doc["blurb"] = combo.get("blurb", "")
    doc["map_base"] = PLANT_MAPS + key + "/"
    doc["map_ext"] = ".jpg"
    doc["full_map"] = doc["map_base"] + key + ".jpg"
    doc["breakdown_lead"] = "Grows here:"
    doc["items"] = [{"name": it["name"], "form_id": it["form_id"]} for it in items]
    doc["sub_items"] = subs
    doc["regions"] = merge_regions(plant_docs, keep, keep_markers, combo["spot_label"])
    doc["chance_spawns"] = merge_chance(plant_docs)
    n = doc["chance_spawns"]["total_markers"]
    if n:
        doc["chance_spawns"]["lead"] = (
            f"These plants can also grow at {n} location{'' if n == 1 else 's'} where "
            f"the spot is shared with other plants, so they are not guaranteed there. "
            f"They are listed by name only.")

    os.makedirs(ctx["out_dir"], exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    n_fixed = sum(l["count"] for r in doc["regions"] for l in r["locations"])
    print(f"  {slug:<24} fixed:{n_fixed:>4}  chance:{n:>3}  items: "
          + ", ".join(f"{s['name']} (v{len(s['vendor_list'])} e{len(s['events_activities'])}"
                      f" m{len(s['treasure_maps']['maps'])})" for s in subs))
    return out_path


# ── CAMP crops: one page per crop you can plant ─────────────────────────────
# Every crop on the C.A.M.P. build menu (Resources > Food) gets its own page on
# this renderer, with a "Planting" section in Farming Tips. The list, the cost,
# the grow-back time and the harvest boosts are all read from
# dist/build_menu_items.json (build_build_menu_items_json.py food_items(), which
# reads them from the COBJ / FLOR / RESO records), so a new crop joins by itself
# once it has a plant page in guide_index.tsv. Pot plants are left out: they need
# a plan and take 2 flowers + Ceramic, so they are not "plant what you pick".
_CROP_URL = re.compile(r"/farming/plants/([a-z0-9-]+)/")
CAMP_FOOD_URL = "/df/camp/food/"


def load_crops(ctx):
    """[{key, item_id, item, qty, extra, row}] for every plantable crop."""
    with open(ctx["dist_file"]("build_menu_items.json"), encoding="utf-8") as fh:
        rows = [i for i in json.load(fh)["items"] if i.get("bucket") == "Crops"]
    by_name = collections.defaultdict(list)
    for fid, r in ctx["alch"].items():
        by_name[(r.get("FULL") or "").strip()].append(fid)
    learn = _learned_from(ctx["tsv"])
    # The PTS copy of the build menu carries no guide links: use the live ones.
    with open(os.path.join(ctx["repo_dist"], "build_menu_items.json"), encoding="utf-8") as fh:
        live_url = {i.get("cobjFormId"): i.get("guideUrl") for i in json.load(fh)["items"]
                    if i.get("guideUrl")}
    out = []
    for r in rows:
        r["guideUrl"] = r.get("guideUrl") or live_url.get(r.get("cobjFormId"))
        m = _CROP_URL.search(r.get("guideUrl") or "")
        if not m:
            print(f"  [crops] {r.get('displayName')}: no plant page yet - skipped")
            continue
        fid = learn.get((r.get("cobjFormId") or "").upper())
        if fid not in ctx["alch"]:
            print(f"::warning::[crops] {r.get('displayName')}: crop item not found - skipped")
            continue
        item = (ctx["alch"][fid].get("FULL") or "").strip()
        cost = r.get("craftingRequirements") or []
        own = next((c for c in cost if c["name"] == item), None)
        if not own:
            print(f"::warning::[crops] {r.get('displayName')}: recipe does not take its own crop - skipped")
            continue
        out.append({"key": m.group(1), "item_id": fid, "item": item, "qty": int(own["qty"]),
                    "extra": [c for c in cost if c is not own], "row": r})
    return sorted(out, key=lambda c: c["key"])


def _learned_from(tsv_root):
    """COBJ FormID -> the item that teaches it when picked up (GNAM)."""
    cands = [p for p in glob.glob(os.path.join(tsv_root, "COBJ_Export_*.tsv"))
             if not p.endswith("_Refs.tsv")]
    out = {}
    with open(max(cands, key=tsv_source.export_key), encoding="utf-8",
              errors="replace", newline="") as fh:
        rd = csv.reader(fh, delimiter="\t")
        head = next(rd)
        a, b = head.index("COBJ_FormID"), head.index("GNAM_FormID")
        for row in rd:
            if len(row) > max(a, b):
                out[row[a].strip().upper()] = row[b].strip().upper()
    return out


def _row_value(row, label):
    pre = label + ": "
    return next((x[len(pre):] for x in row.get("outputRows") or [] if x.startswith(pre)), "")


def planting_tip(crop, crops):
    """The "Planting" block of Farming Tips: what it costs and how it works."""
    item, n, row = crop["item"], crop["qty"], crop["row"]
    extra = " and ".join(f"{int(c['qty'])} {c['name']}" for c in crop["extra"])
    ten = " and ".join([f"{n * 10} {item}"] + [f"{int(c['qty']) * 10} {c['name']}" for c in crop["extra"]])
    steps = [
        f"Pick up {item} once, anywhere in the world. That unlocks the plant for good. "
        f"There is no plan to buy or find.",
        f"Collect 1 {item} for every plant you want." if n == 1 else
        f"Collect {n} {item} for every plant you want.",
        "Open the build menu in your C.A.M.P. and go to Resources, then Food."
        + (f" It's listed as {row['displayName']}." if row.get("displayName") not in (None, item) else ""),
        f"Each plant uses up {n} {item}" + (f" and {extra}." if extra else ".")
        + f" So 10 plants need {ten}.",
        f"Plant before you eat, cook or sell your last {item}. It spoils over time, "
        f"and spoiled food can't be planted.",
    ]
    give, grow = _row_value(row, "Amount per Harvest"), _row_value(row, "Grows Back")
    if give:
        steps.append(f"What you get per pick: {give}"
                     + (" (before any boosts)." if row.get("harvestBoosts") else "."))
    if grow:
        steps.append(f"Growing back: {grow[0].lower() + grow[1:]}. All your crops share that timer, "
                     f"so more plants give you more to pick at once, not faster growing.")
    if any(b["name"].startswith("Turbo-Fert") and b["works"] for b in row.get("harvestBoosts") or []):
        steps.append("A Turbo-Fert Fertilizer grenade regrows planted crops you've picked straight away. "
                     "It doesn't work on wild ones.")
    lead = (f"It's one for one: every {item} you pick in the wild can become 1 plant at home."
            if n == 1 else f"Every {n} {item} you pick in the wild can become 1 plant at home.")
    return {"heading": f"Planting {item} at your C.A.M.P.", "text": lead, "list": steps,
            "links": [{"name": "C.A.M.P. Food page", "url": CAMP_FOOD_URL}],
            "links_lead": "For every crop's cost and grow-back time, see the"}, {
            "heading": "Other crops you can plant", "text": "",
            "links": [{"name": c["item"], "url": c["row"]["guideUrl"]}
                      for c in sorted(crops, key=lambda c: c["item"].lower()) if c is not crop],
            "links_lead": "These work the same way:"}


def boost_notes(row):
    """(magazine lines, other lines) for the harvest boosts that work on it."""
    mags, other = [], []
    for b in row.get("harvestBoosts") or []:
        if not b.get("works") or b["name"] == "Green Thumb" or b["name"].startswith("Turbo-Fert"):
            continue                       # both have their own line already
        line = {"name": b["name"], "text": b["effect"], "type": b["type"]}
        (mags if b["type"] == "Magazine" else other).append(line)
    return mags, other


def crop_interiors(key, map_base, prev):
    """Interior cell maps from the item folder's interior_cells.csv. CI has no
    Guides folder, so the last list is carried forward there."""
    import render_all_maps as A
    root = os.path.join(A.GUIDES_ROOT, ".Farming - Plants")
    if not os.path.isdir(root):
        return prev or []
    path = os.path.join(A.item_folder(root, key.replace("-", " "), key),
                        "04 Interior Maps", "interior_cells.csv")
    if not os.path.exists(path):
        return []
    out = []
    with open(path, encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("file"):
                n = int(r.get("total_spawns") or 0)
                out.append({"name": f"{r.get('display_name')} ({r.get('region')})",
                            "url": map_base + r["file"],
                            "desc": f"{n} spawn{'' if n == 1 else 's'} inside"})
    return out


def build_crop(crop, crops, ctx):
    key = crop["key"]
    path = os.path.join(ctx["plants_dir"], key + ".json")
    if not os.path.exists(path):
        path = os.path.join(ctx["repo_dist"], "plants", key + ".json")
    if not os.path.exists(path):
        print(f"  [skip] {key}: no plant doc")
        return None
    pd = json.load(open(path, encoding="utf-8"))
    slug = "plant-" + key
    out_path = os.path.join(ctx["out_dir"], f"{slug}_spawns.json")
    keep, keep_markers = _existing_slots(out_path)
    prev = {}
    if os.path.exists(out_path):
        prev = json.load(open(out_path, encoding="utf-8"))

    item = item_doc({"form_id": crop["item_id"], "name": crop["item"]}, ctx, None)
    ft = item["farming_tips"]
    ft["tips"] = list(planting_tip(crop, crops))
    mags, other = boost_notes(crop["row"])
    ft["magazine_notes"], ft["harvest_notes"] = mags, other
    # Challenges that name the plant rather than the item ("Harvest Corn, ...").
    have = {c.get("edid") for c in item["used_for"]["challenges"]}
    item["used_for"]["challenges"] += [c for c in pd.get("used_for") or [] if c.get("edid") not in have]

    doc = collections.OrderedDict()
    doc["_meta"] = {"generated": (pd.get("_meta") or {}).get("generated") or "",
                    "source": f"dist/plants/{key}.json + dist/build_menu_items.json + "
                              "farming pipeline (src/build_plant_combo_guides.py)"}
    doc["set"], doc["slug"] = "plants", slug
    doc.update(item)
    doc["page_title"] = pd.get("page_title") or f"{crop['item']} Location Guide"
    doc["blurb"] = pd.get("blurb") or ""
    doc["map_base"] = PLANT_MAPS + key + "/"
    doc["map_ext"] = ".jpg"
    doc["full_map"] = doc["map_base"] + key + ".jpg"
    doc["maps_expand"] = True
    doc["interior_maps"] = crop_interiors(key, doc["map_base"], prev.get("interior_maps"))
    doc["breakdown_lead"] = "Grows here:"
    doc["regions"] = merge_regions([pd], keep, keep_markers, crop["item"])
    doc["chance_spawns"] = merge_chance([pd])
    for k in ("gallery",):
        if prev.get(k):
            doc[k] = prev[k]
    os.makedirs(ctx["out_dir"], exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    n = sum(l["count"] for r in doc["regions"] for l in r["locations"])
    print(f"  {slug:<24} fixed:{n:>5}  {crop['item']}: v{len(doc['vendor_list'])} "
          f"e{len(doc['events_activities'])} m{len(doc['treasure_maps']['maps'])} "
          f"r{len(doc['used_for']['recipes'] or [])} c{len(doc['used_for']['challenges'])} "
          f"int{len(doc['interior_maps'])}")
    return out_path


# ── Wild plants: one page per plant in data/plant_guide_extras.json ─────────
# Plants you can only pick, not grow (Dec 2026: Kaleidopore, Pitcher Plant, Fever
# Blossom, Ginseng Root, Lure Weed, Tato Blossom). The item, its uses and every spot
# come from the game files; the extras file only holds Duchess's own words, photos and
# the marker names her directions start from. A new plant = a new block there, plus its
# slug in PLANT_COMBO_PAGES (df-bnb-guide.js and the renderer).
EXTRAS = os.path.join(REPO, "data", "plant_guide_extras.json")
V94_GATE = "NukeFlora_SwapPercent_V94"


def load_wild():
    try:
        with open(EXTRAS, encoding="utf-8") as fh:
            return {k: v for k, v in json.load(fh).items() if not k.startswith("_")}
    except OSError:
        return {}


def wild_item(pd, ctx):
    """The item a plant hands out: (FormID, signature). The nuked version is skipped."""
    for fl in pd.get("flora") or []:
        if "florarad" in (fl.get("edid") or "").lower():
            continue
        m = _REF.match(((ctx["flor"].get(fl["form_id"].upper()) or {}).get("Produce") or "").strip())
        todo = [(m.group(1).upper(), m.group(3).upper())] if m else []
        while todo:
            fid, sig = todo.pop(0)
            if sig in ("ALCH", "MISC"):
                return fid, sig
            for e in ctx["lvli"].entries_by_list.get(fid, []):
                r = _REF.match((e.get("LVLO_Reference") or "").strip())
                if r:
                    todo.append((r.group(1).upper(), r.group(3).upper()))
    return None, None


def spot_chances(pd, ctx):
    """({LPI list FormID (int): chance the plant is standing there}, Vault 94 swap).

    A spot placed through an LPI_ list can carry its own roll (Ginseng: 65%, otherwise
    an already-picked plant). The swap is the chance, inside Vault 94 only, that the
    nuked version grows instead: (chance, plant name, what it gives)."""
    own = {f["form_id"].upper() for f in pd.get("flora") or []
           if "florarad" not in (f.get("edid") or "").lower()}
    res, out, swap = ctx["rates"].res, {}, None
    for lid, rows in ctx["lvli"].entries_by_list.items():
        if not (rows and (rows[0].get("LVLI_EDID") or "").lower().startswith("lpi_")):
            continue
        refs = [_REF.match((e.get("LVLO_Reference") or "").strip()) for e in rows]
        if not any(m and m.group(1).upper() in own for m in refs):
            continue
        for e, m in zip(rows, refs):
            conds = [e[f"Cond{i}"] for i in range(1, 11) if e.get(f"Cond{i}")]
            p = res.extract_grp_chance(conds)
            if m and m.group(1).upper() in own:
                out[int(lid, 16)] = 1.0 if p is None else p
            elif m and p is not None and any(V94_GATE in c for c in conds):
                fl = ctx["flor"].get(m.group(1).upper()) or {}
                r = _REF.match((fl.get("Produce") or "").strip())
                gives = (ctx["alch"].get(r.group(1).upper()) or {}).get("FULL") if r else ""
                swap = (p, fl.get("FLOR_FULL") or "", (gives or "").strip())
    return out, swap


def _placed_bases(key):
    """{ref hex: FormID (int) of what is placed there}, from the committed geo cache."""
    path = os.path.join(REPO, "data", "plant_spawns", key + ".json")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as fh:
        return {f"{int(k.rsplit(':', 1)[1]):06X}": v.get("base") for k, v in json.load(fh).items()}


def _grows_outdoors(key):
    path = os.path.join(REPO, "data", "plant_spawns", key + ".json")
    with open(path, encoding="utf-8") as fh:
        return any(v.get("space") == 2480661 for v in json.load(fh).values())   # Appalachia


def _pct(p):
    return f"{round(p * 100, 1):g}%"


LOOSE_DIR = os.path.join(REPO, "data", "plant_loose_spawns")


def loose_spots(key, ex, fid, ctx):
    """The item lying loose in the world, not on a plant (extras `loose`): every spot
    of the placed lists that can only ever give this item (Cranberries: bowls, fridges
    and the boat at Mac's Farm). -> (spots, chance). Needs the Mappalachia database;
    without it the committed cache in data/plant_loose_spawns/ is used."""
    if not ex.get("loose"):
        return [], 1.0
    path = os.path.join(LOOSE_DIR, key + ".json")
    lids = [i.upper() for i in ex["loose"]["lists"]]
    from spawns_configs import plants as P
    if os.path.exists(P.MAPPALACHIA_DB):
        import sqlite3
        from spawns_engine.geo import Geo
        geo = Geo(P.MAPPALACHIA_DB)
        con = sqlite3.connect(f"file:{P.MAPPALACHIA_DB}?mode=ro&immutable=1", uri=True)
        cache = {}
        for lid in lids:
            for inst, space, x, y in con.execute(
                    "SELECT instanceFormID, spaceFormID, x, y FROM Position WHERE referenceFormID = ? "
                    "ORDER BY instanceFormID", (int(lid, 16),)):
                region, marker, _ = geo.resolve(space, x, y)
                cache[f"{key}:{inst}"] = {"page": key, "base": int(lid, 16), "space": space,
                                          "x": round(x, 1), "y": round(y, 1), "region": region,
                                          "marker": marker, "source_type": "direct"}
        con.close()
        os.makedirs(LOOSE_DIR, exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(cache, fh, ensure_ascii=False, indent=0)
    if not os.path.exists(path):
        print(f"::warning::[wild] {key}: no loose spot cache")
        return [], 1.0
    with open(path, encoding="utf-8") as fh:
        cache = json.load(fh)
    spots = [dict(v, ref=f"{int(k.rsplit(':', 1)[1]):06X}") for k, v in cache.items()]
    return spots, ctx["rates"].appearance([lids[0]], {fid})


def add_loose(regions, spots, keep):
    by = {r["region"]: r for r in regions}
    for s in spots:
        reg = by.get(s["region"])
        if reg is None:
            print(f"::warning::[wild] loose spot {s['ref']} has no region")
            continue
        loc = next((l for l in reg["locations"] if l["marker"] == s["marker"]), None)
        if loc is None:
            loc = collections.OrderedDict([
                ("marker", s["marker"]), ("count", 0), ("sources", {}), ("image_top", ""),
                ("directions", ""), ("image_bottom", ""), ("refs", []),
                ("coords", [s["x"], s["y"]]), ("breakdown", []), ("spawns", [])])
            reg["locations"].append(loc)
        k = keep.get(s["ref"]) or {}
        loc["spawns"].append(collections.OrderedDict([
            ("label", ""), ("ref", s["ref"]), ("source_type", "direct"),
            ("coords", [s["x"], s["y"]]), ("image_top", k.get("image_top", "")),
            ("directions", k.get("directions", "")), ("image_bottom", k.get("image_bottom", ""))]))
        loc["refs"].append(s["ref"])
        loc["count"] += 1


def shape_wild(regions, ex, key, name, chances, swap, base_of):
    """Marker names, walking order, per-spot chances, directions and photos."""
    from spawns_engine import route_order
    pics = PLANT_MAPS + (ex.get("server_folder") or key) + "/"
    loose_name = (ex.get("loose") or {}).get("label") or name
    by = {r["region"]: r for r in regions}
    for mv in ex.get("merge") or []:
        src = next((l for l in by[mv["from"][0]]["locations"] if l["marker"] == mv["from"][1]), None)
        dst = next((l for l in by[mv["to"][0]]["locations"] if l["marker"] == mv["to"][1]), None)
        if src and dst and mv.get("refs"):        # only some of the spots move
            take = set(mv["refs"])
            for side, keep_it in ((dst, True), (src, False)):
                side["spawns"] = ([s for s in src["spawns"] if s["ref"] in take] if keep_it else []) \
                    + [s for s in side["spawns"] if keep_it or s["ref"] not in take]
                side["refs"] = [s["ref"] for s in side["spawns"]]
                side["count"] = len(side["spawns"])
            continue
        if not src or not dst:
            print(f"::warning::[wild] {key}: can't merge {mv['from']} into {mv['to']}")
            continue
        for s in src["spawns"]:
            s["note"] = mv.get("note") or ""
        dst["spawns"] += src["spawns"]
        dst["refs"] += src["refs"]
        dst["count"] += src["count"]
        by[mv["from"][0]]["locations"].remove(src)
    route = route_order.load("plant-" + key)
    text, used = ex.get("spawn_text") or {}, set()
    room_of = {r: rm["name"] for rm in ex.get("rooms") or [] for r in rm["refs"]}
    room_rank = {rm["name"]: i for i, rm in enumerate(ex.get("rooms") or [])}
    sure = total = 0
    tally = collections.Counter()
    for reg in regions:
        for loc in reg["locations"]:
            loc["marker"] = (ex.get("rename") or {}).get(f"{reg['region']}|{loc['marker']}", loc["marker"])
        rank = {m: i for i, m in enumerate(route["markers"].get(reg["region"], []))}
        reg["locations"].sort(key=lambda l: (rank.get(l["marker"], 999), l["marker"].lower()))
        for loc in reg["locations"]:
            where = f"{reg['region']}|{loc['marker']}"
            t = text.get(where) or {}
            used.add(where)
            order = {r: i for i, r in enumerate(route["spawns"].get((reg["region"], loc["marker"]), []))}
            loc["spawns"].sort(key=lambda s: (room_rank.get(room_of.get(s["ref"]), 99), order.get(s["ref"], 999)))
            loc["refs"] = [s["ref"] for s in loc["spawns"]] or loc["refs"]
            loc["count"] = len(loc["refs"])
            n_loose = sum(1 for s in loc["spawns"] if s.get("source_type") == "direct")
            loc["sources"] = {k: v for k, v in (("static", loc["count"] - n_loose), ("direct", n_loose)) if v}
            if t.get("map"):
                loc["image_top"] = pics + t["map"]
            if t.get("getting_there"):
                loc["directions"] = t["getting_there"]
            rates = collections.OrderedDict()
            authored, seen_num = t.get("spawns") or {}, {}
            kind_n = collections.Counter(s.get("source_type") for s in loc["spawns"])
            kind_i = collections.Counter()
            for s in loc["spawns"]:
                kind = s.get("source_type")
                nm = loose_name if kind == "direct" else name
                kind_i[kind] += 1
                i = kind_i[kind]
                seen_num[s["ref"]] = i
                p = chances.get(base_of.get(s["ref"]), 1.0)
                if swap and p < 1 and loc["marker"].startswith("Vault 94"):
                    p *= 1 - swap[0]
                total += 1
                sure += p >= 1
                rates.setdefault((nm, kind, room_of.get(s["ref"]), p), []).append(s)
                tally[room_of.get(s["ref"])] += 1
                bits = [s.get("note") or "", room_of.get(s["ref"]) or "",
                        f"{_pct(p)} chance to be there" if p < 1 else ""]
                s["note"] = ", ".join(b for b in bits if b)
                if not s["note"]:
                    s.pop("note")
                s["label"] = f"{nm} #{i}" if kind_n[kind] > 1 else nm
                a = authored.get(s["ref"]) or {}
                if a.get("directions"):
                    s["directions"] = a["directions"]
                if a.get("item"):
                    s["image_bottom"] = pics + a["item"]
            for r in authored:
                if r not in seen_num:
                    print(f"::warning::[wild] {key}: {where}: spot {r} is no longer in the game files")
            # Spots that share one photo and one set of directions become one block.
            for grp in t.get("groups") or []:
                mem = [s for s in loc["spawns"] if s["ref"] in grp]
                if len(mem) > 1:
                    nums = sorted(seen_num[s["ref"]] for s in mem)
                    head = next((s for s in mem if s["ref"] in authored), mem[0])
                    nm = loose_name if head.get("source_type") == "direct" else name
                    head["label"] = f"{nm} #{nums[0]} {'and' if len(nums) == 2 else 'to'} #{nums[-1]}"
                    head["refs"] = [s["ref"] for s in mem]
                    loc["spawns"] = [s for s in loc["spawns"] if s is head or s not in mem]
            loc["breakdown"] = [dict({"label": nm + (f" ({rm})" if rm else ""), "count": len(v),
                                      "source_type": kind or "static"},
                                     **({"rate_display": _pct(p)} if p < 1 else {}))
                                for (nm, kind, rm, p), v in rates.items()]
    for where in text:
        if where not in used:
            print(f"::warning::[wild] {key}: no marker called {where} any more")
    counts = []
    if room_of:
        counts = [{"count": tally[rm["name"]], "label": f"in {'the ' if rm['name'] == 'Lobby' else ''}{rm['name']}"}
                  for rm in ex["rooms"]]
        if tally[None]:
            counts.append({"count": tally[None], "label": "in other rooms"})
    elif ex.get("loose"):
        n_loose = sum(l["sources"].get("direct", 0) for r in regions for l in r["locations"])
        lo = chances.get(int(ex["loose"]["lists"][0], 16), 1.0)
        counts = [{"count": total - n_loose, "label": ex["loose"]["plants_label"]},
                  {"count": n_loose, "label": f"{loose_name}, each with a {_pct(lo)} chance to be there"}]
    elif sure < total:
        lo = min(p for p in chances.values())
        counts = [{"count": sure, "label": "always there"},
                  {"count": total - sure, "label": f"with a {_pct(lo)} chance to be there"}]
    return regions, counts


def junk_tips(fid, ctx, spawn_note):
    """Farming Tips for a plant that gives a junk item (Pitcher Plant: Digested Goo)."""
    w = 0.0
    path = tsv_source.newest("MISC_Export_*.tsv", channel=ctx["channel"], required=False)
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as fh:
        rd = csv.reader(fh, delimiter="\t")
        col = next(rd).index("Weight")
        for row in rd:
            if row and row[0].upper() == fid:
                w = float(row[col] or 0)
                break
    cards = perk_ranks.cards(["green_thumb", "pack_rat"], ctx["channel"])
    ranks = []
    for r in (cards.get("pack_rat") or {}).get("ranks") or []:
        if r.get("percent"):
            ranks.append({"rank": r["rank"], "reduction": r["percent"],
                          "weight": r2(w * (1 - float(r["percent"].rstrip("%")) / 100))})
    ft = collections.OrderedDict()
    if spawn_note:
        ft["spawn_note"] = spawn_note
    ft.update([("spoils", False), ("base_weight", w), ("object_type", "Junk"),
               ("yield_perk", "green_thumb"), ("weight_perk", "pack_rat"), ("weight_perk_ranks", ranks),
               ("backpack_mod", None), ("armour_mod", "pack_rats"), ("magazines_affect_yield", False),
               ("good_with_salt", False), ("perk_cards", cards)])
    return ft


def _misc_rows(channel):
    path = tsv_source.newest("MISC_Export_*.tsv", channel=channel, required=False)
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as fh:
        rd = csv.reader(fh, delimiter="\t")
        head = next(rd)
        a, b = head.index("FormID"), head.index("FULL")
        for row in rd:
            if len(row) > max(a, b):
                yield {"FormID": row[a], "FULL": row[b]}


def wild_boosts(url, ctx):
    """(magazine lines, other lines) from dist/harvest_boosts.json, by the page's own URL."""
    # The PTS copy carries no guide links yet, so the live one stands in for it.
    for path in (ctx["dist_file"]("harvest_boosts.json"),
                 os.path.join(ctx["repo_dist"], "harvest_boosts.json")):
        with open(path, encoding="utf-8") as fh:
            hb = json.load(fh)
        row = next((p for p in hb["plants"] if p.get("url") == url), None)
        if row:
            break
    mags, other = [], []
    if not row:
        print(f"::warning::[wild] no harvest boosts row for {url}")
        return mags, other
    for b in hb["boosts"]["plants"]:
        if row.get(b["key"]) != "yes" or b["key"] == "green_thumb":
            continue
        txt = b["effect"]
        if b["key"] == "backwoodsman_4" and row.get("backwoodsman_4_owned") == "yes":
            txt += ", plus a guaranteed extra one in a location with a player-owned workshop"
        (mags if b["type"] == "Magazine" else other).append({"name": b["name"], "text": txt, "type": b["type"]})
    return mags, other


def region_recipes(name, ctx):
    """Regional versions of a recipe (Healing Salve, Disease Cure) that use `name`.
    recipe_guide.json lists them under the main recipe as region_variants, with their
    own ingredients, so build_recipes() never sees them."""
    if "cobj_edids" not in ctx:
        path = max((p for p in glob.glob(os.path.join(ctx["tsv"], "COBJ_Export_*.tsv"))
                    if not p.endswith("_Refs.tsv")), key=tsv_source.export_key)
        with open(path, encoding="utf-8", errors="replace", newline="") as fh:
            ctx["cobj_edids"] = {r[1] for r in csv.reader(fh, delimiter="\t") if len(r) > 1}
    recs = []
    for rec in B._iter_recipe_entries(ctx["recipe_guide"]):
        for v in rec.get("region_variants") or []:
            if name not in (v.get("ingredients") or {}) or v["edid"] == rec.get("recipe_edid"):
                continue
            stem = re.sub(r"_Workbench(ChemLab|Cooking)$", "", v["edid"])
            bench = [b for s, b in (("ChemLab", "Chemistry Station"), ("Cooking", "Cooking Station"))
                     if any(e.endswith(re.sub("^co_[a-z]+_", "", stem) + "_Workbench" + s) for e in ctx["cobj_edids"])]
            recs.append(dict(rec, name=f"{rec['name']} ({v['region']})", recipe_edid=v["edid"],
                             workbench=" or ".join(bench) or rec.get("workbench"), howToObtain=[],
                             ingredients=[{"name": n, "qty": q} for n, q in v["ingredients"].items()],
                             region_variants=None))
    return B.build_recipes(name, {"categories": recs}, ctx["bench_cat"], ctx["tsv"], ctx["guide_urls"])


def build_wild(key, ex, ctx):
    path = os.path.join(ctx["plants_dir"], key + ".json")
    if not os.path.exists(path):
        path = os.path.join(ctx["repo_dist"], "plants", key + ".json")
    if not os.path.exists(path):
        print(f"  [skip] {key}: no plant doc")
        return None
    pd = json.load(open(path, encoding="utf-8"))
    fid, sig = wild_item(pd, ctx)
    if not fid:
        print(f"::warning::[wild] {key}: no item found - skipped")
        return None
    if sig == "MISC":
        name = ctx["misc_name"](fid)
    else:
        name = (ctx["alch"][fid].get("FULL") or "").strip()
    slug = "plant-" + key
    out_path = os.path.join(ctx["out_dir"], f"{slug}_spawns.json")
    keep, keep_markers = _existing_slots(out_path)
    prev = json.load(open(out_path, encoding="utf-8")) if os.path.exists(out_path) else {}

    spot = ex.get("spot_label") or pd["name"]
    note = f"{name} comes from picking {spot}s." if spot != name and not spot.startswith(name) else None
    if "spawn_note" in ex:                        # "" = the normal pick-up history line
        note = ex["spawn_note"] or None
    item = item_doc({"form_id": fid, "name": name, "sig": sig}, ctx, note)
    ft = item["farming_tips"]
    if ex.get("tips"):
        ft["tips"] = ex["tips"]
    ft["magazine_notes"], ft["harvest_notes"] = wild_boosts(pd.get("url"), ctx)
    have = {c.get("edid") for c in item["used_for"]["challenges"]}
    item["used_for"]["challenges"] += [c for c in pd.get("used_for") or [] if c.get("edid") not in have]
    item["used_for"]["recipes"] = sorted(item["used_for"]["recipes"] + region_recipes(name, ctx),
                                         key=lambda r: r["name"].lower())

    chances, swap = spot_chances(pd, ctx)
    regions = merge_regions([pd], keep, keep_markers, spot)
    base_of = _placed_bases(key)
    loose, loose_p = loose_spots(key, ex, fid, ctx)
    if loose:
        add_loose(regions, loose, keep)
        base_of.update((s["ref"], s["base"]) for s in loose)
        chances.update((int(i, 16), loose_p) for i in ex["loose"]["lists"])
    regions, counts = shape_wild(regions, ex, key, spot, chances, swap, base_of)
    notes = list(ex.get("fixed_note") or [])
    if swap and any(l["marker"].startswith("Vault 94") for r in regions for l in r["locations"]):
        notes.append(f"Inside Vault 94, each spot has a {_pct(swap[0])} chance to grow the nuked version "
                     f"({swap[1]}) instead, which gives {swap[2]}.")

    doc = collections.OrderedDict()
    doc["_meta"] = {"generated": (pd.get("_meta") or {}).get("generated") or "",
                    "source": f"dist/plants/{key}.json + data/plant_guide_extras.json + "
                              "farming pipeline (src/build_plant_combo_guides.py)"}
    doc["set"], doc["slug"] = "plants", slug
    doc.update(item)
    doc["page_title"] = pd.get("page_title") or f"{pd['name']} Location Guide"
    doc["blurb"] = ex.get("blurb") or pd.get("blurb") or ""
    # server_folder: only when the folder on the server isn't the slug (Thistle).
    if ex.get("server_folder"):
        doc["server_folder"] = ex["server_folder"]
    doc["map_base"] = PLANT_MAPS + (ex.get("server_folder") or key) + "/"
    doc["map_ext"] = ".jpg"
    if _grows_outdoors(key):                       # indoor-only plants have no 4K world map
        doc["full_map"] = doc["map_base"] + key + ".jpg"
    doc["maps_expand"] = True
    doc["interior_maps"] = crop_interiors(key, doc["map_base"], prev.get("interior_maps"))
    doc["breakdown_lead"] = "Grows here:"
    doc["in_place_caption"] = "Plant in place"
    if counts:
        doc["fixed_counts"] = counts
    if notes:
        doc["fixed_note"] = notes
    doc["regions"] = regions
    routes = build_farming_routes.link_rows(key)   # regions walked as routes, each on its own page
    if routes:
        doc["route_links"] = routes
    doc["chance_spawns"] = merge_chance([pd])
    if ex.get("gallery"):
        doc["gallery"] = [dict({"url": doc["map_base"] + g["file"], "caption": g["caption"],
                                "credit": g["credit"]}, **({"fit": g["fit"]} if g.get("fit") else {}))
                          for g in ex["gallery"]]
    if ex.get("server_folder"):                   # photos kept from the old plant doc
        old, new = PLANT_MAPS + key + "/", doc["map_base"]
        for loc in (l for r in regions for l in r["locations"]):
            for o in [loc] + loc["spawns"]:
                for f in ("image_top", "image_bottom"):
                    if str(o.get(f) or "").startswith(old):
                        o[f] = new + o[f][len(old):]
                    # photo_folder: numbered photos that sit in a sub-folder on the server
                    pf = ex.get("photo_folder") or {}
                    if pf and str(o.get(f) or "").startswith(new) and re.fullmatch(pf["match"], o[f][len(new):]):
                        o[f] = new + pf["folder"] + o[f][len(new):]
    os.makedirs(ctx["out_dir"], exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    if routes:
        build_farming_routes.build(key, ctx["channel"] == "pts")
    n = sum(l["count"] for r in regions for l in r["locations"])
    uf = doc["used_for"]
    print(f"  {slug:<24} fixed:{n:>5}  {name} [{fid} {sig}]: v{len(doc['vendor_list'])} "
          f"e{len(doc['events_activities'])} m{len(doc['treasure_maps']['maps'])} "
          f"r{len(uf['recipes'] or [])} c{len(uf['challenges'])} int{len(doc['interior_maps'])} "
          f"cont{len((doc['drop_rates'].get('containers') or {}).get('types') or [])}")
    return out_path


def load_ctx(pts):
    channel = "pts" if pts else "live"
    dist = os.path.join(REPO, "dist", "pts") if pts else os.path.join(REPO, "dist")
    tsv = os.path.join(REPO, "tsv", "pts") if pts else os.path.join(REPO, "tsv")
    data = rng76.Rng76Data.from_tsv_root(tsv)

    def dist_file(name):
        p = os.path.join(dist, name)
        return p if os.path.exists(p) else os.path.join(REPO, "dist", name)

    return {
        "dist_file": dist_file,
        "channel": channel,
        "dist": dist,
        "repo_dist": os.path.join(REPO, "dist"),
        "tsv": tsv,
        "plants_dir": os.path.join(dist, "plants"),
        "out_dir": os.path.join(dist, "farming_spawns"),
        "recipe_guide": json.load(open(dist_file("recipe_guide.json"), encoding="utf-8")),
        "bench_cat": B._bench_category_map(dist_file("cobj-recipes.json")),
        "guide_urls": B._load_guide_urls(),
        "modifiers": B.build_modifiers(tsv),
        "tables": sources.load_tables(tsv),
        "rates": B.VendorRates(data),
        "lvli": data.lvli,
        "cont_names": B._load_cont_names(tsv),
        "vendors": B._load_vendor_master(dist),
        "flor": _flor_rows(tsv),
        "alch": _alch_rows(tsv),
        "misc_name": lambda fid: next(
            (r["FULL"].strip() for r in _misc_rows(channel) if r["FormID"].upper() == fid), fid),
    }


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    pts = "--pts" in argv
    want = [a.lower() for a in argv if not a.startswith("-")]
    ctx = load_ctx(pts)
    keys = [k for k in COMBOS if not want or k in want]
    print(f"[plant-combo-guides] {len(keys)} page(s) — {ctx['channel']}")
    for k in keys:
        build_one(k, COMBOS[k], ctx)
    crops = load_crops(ctx)
    print(f"[plant-combo-guides] {len(crops)} CAMP crop(s): " + ", ".join(c["key"] for c in crops))
    for c in crops:
        if not want or c["key"] in want or "crops" in want:
            build_crop(c, crops, ctx)
    wild = load_wild()
    print(f"[plant-combo-guides] {len(wild)} wild plant(s): " + ", ".join(wild))
    for k, ex in wild.items():
        if not want or k in want or "wild" in want:
            build_wild(k, ex, ctx)
    # The Nuka-Cola pages use the same sections and need the same built files, so they
    # run here, after everything they read exists (both workflows call this script).
    if not want:
        import build_nuka_cola_guide_docs
        build_nuka_cola_guide_docs.main(["--pts"] if pts else [], ctx)
        import build_nuka_cola_machines
        build_nuka_cola_machines.main(["--pts"] if pts else [], ctx)


if __name__ == "__main__":
    main()
