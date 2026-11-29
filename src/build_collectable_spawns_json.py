#!/usr/bin/env python3
r"""
build_collectable_spawns_json.py — dist JSON for the "{Item} Spawn Locations" pages.

Pipeline position (see the spawn-guide skill):
  xEdit MISC2/ACTI2 export  ->  crossref_mappalachia_markers (region + nearest marker)
  ->  THIS script  ->  dist/collectable_spawns_<set>.json (+ manifest)  ->  renderer.

What it does:
  * Calls crossref_mappalachia_markers.resolve_dataset() to get every placement resolved to a
    region + nearest map marker (from the Mappalachia DB locally, or the committed geo_cache.json
    in CI). No Mappalachia DB is required here.
  * Groups per set -> all ten regions (A-Z, empty ones included) -> one location per marker (A-Z),
    with a count, the source ref FormIDs and a representative coordinate.
  * Emits empty image_top / directions / image_bottom slots for the user to hand-fill, and
    MERGES — never clobbers — any non-empty hand-authored values on rebuild (§4d).

Channels: reads tsv/, writes dist/. No PTS path logic — the PTS workflow normalizes
tsv/pts -> tsv, wipes dist, runs this, and relocates dist/* -> dist/pts/.

Env overrides:
  INPUT_GLOB     export TSVs to resolve      default <repo>/tsv/*2_Export_*.tsv
  MAPPALACHIA_DB Mappalachia SQLite          default D:\Mappalachia\data\mappalachia.db
  OUT_DIR        output dir                  default <repo>/dist
"""

import os, re, csv, json, datetime
from collections import defaultdict

import crossref_mappalachia_markers as xref
import collectable_challenges as cchal   # CHAL export -> the page's challenge block

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
OUT_DIR = os.environ.get("OUT_DIR", os.path.join(REPO, "dist"))

# All ten regions every page renders, in A-Z order (empty ones still appear).
REGIONS_AZ = [
    "Ash Heap", "Atlantic City", "Burning Springs", "Cranberry Bog", "Forest",
    "Savage Divide", "Skyline Valley", "The Mire", "The Pitt", "Toxic Valley",
]

# Markers render A-Z within a region, EXCEPT where one marker's directions start
# from another marker's spawn — then the referenced marker must render first.
# Maps (region, marker) -> the string to sort that marker by instead of its name.
# Give the dependent marker a key that sorts just after the marker it depends on.
MARKER_SORT_OVERRIDES = {
    # "Nuka-World On Tour" directions begin at the Rollins Labor Camp spawn,
    # so Rollins must render immediately above it (else they read out of order).
    ("Ash Heap", "Nuka-World On Tour"): "rollins labor camp~1",
    # "Dolly Sods Campground" Spawn 1 continues from the Dolly Sods Lookout cabin
    # bathroom, so the Lookout must render immediately above the Campground.
    ("The Mire", "Dolly Sods Campground"): "dolly sods lookout~1",
}

def marker_sort_key(region, marker):
    return MARKER_SORT_OVERRIDES.get((region, marker), marker.lower())

# Per-set display metadata. Unknown slugs fall back to a humanised slug.
SET_META = {
    "pint-sized-slasher-masks": {
        "name": "Pint-Sized Slasher Masks",
        "page_title": "Pint-Sized Slasher Masks Spawn Locations",
        "blurb": "Every known spawn location for the Pint-Sized Slasher Masks, grouped by region.",
        # Full-region overview map offered as a download in the intro card. Same
        # uploads folder as the per-marker mask images.
        # DATED FILENAME on purpose: the map is re-rendered when placements or the
        # watermark change, and a same-name replacement sits behind browser and CDN
        # caches for days. Bump the date here and upload under the new name.
        "full_map": "/wp-content/uploads/guide-images/collectables/Slasher-Masks/Slasher-Mask-Locations/slasher_masks-2026-09.jpg",
        # The same map with every mask numbered. Pairs with the printable tick-off
        # checklist: the numbers on this map are the numbers on that sheet, both
        # coming from tsv/collectable_map_numbers.tsv. Dated for the same cache
        # reason as full_map above.
        "numbered_map": "/wp-content/uploads/guide-images/collectables/Slasher-Masks/Slasher-Mask-Locations/slasher_masks_numbered-2026-09.jpg",
        # ── Editorial intro-card blocks ─────────────────────────────────
        # The quest the masks belong to. Datamined: SDOW_MQ01_Bodies, FULL
        # "The Slasher: Masked Truth" (QUST), DESC as written in game.
        "quest": {
            "name": "The Slasher: Masked Truth",
            "desc": "Investigate the masked corpses left in the wake of a mysterious "
                    "group's arrival.",
        },
        # What a mask itself pays on pickup, separate from the challenge tiers
        # below it. GLOB SDOW_SlasherClue_XP_Reward = 400. There is no caps
        # global on the MISC and no caps field on any of the four tiers, so XP
        # is the whole reward — say so rather than leaving readers to assume.
        "rewards": {
            "heading": "Rewards",
            "items": ["400 XP (base) per mask collected"],
        },
        # The last tier is named "Collect The Remaining Pint-Sized Slasher
        # Masks" and fires at 50 of 108, which reads like a completion tier and
        # is not one. Nothing in CHAL, GMRW or COBJ pays out past 50.
        "challenges_note": "There is no reward for collecting all 108 masks",
        "tips": {
            "heading": "Tips",
            "items": [
                "When you get close to a mask, you will hear a laughing sound.",
                "You can turn up the volume of the laugh by going to "
                "Settings > Audio > Effects",
                "You can track the challenges in game by going to "
                "Menu > Challenges > Appalachia > (Seasonal) Collect Pint-Sized "
                "Slasher Masks",
            ],
        },
    },
    "coloured-baseball-bats": {
        "name": "Coloured Baseball Bats",
        "page_title": "Coloured Baseball Bats Spawn Locations",
        "blurb": "Every known spawn location for the coloured baseball bats, grouped by region.",
    },
    "misc-clean-items": {
        "name": "Misc & Clean Items",
        "page_title": "Misc & Clean Items Spawn Locations",
        "blurb": "Every known spawn location for the misc & clean items, grouped by region.",
    },
    "musical-instruments": {
        "name": "Musical Instruments",
        "page_title": "Musical Instruments Spawn Locations",
        "blurb": "Every known spawn location for the musical instruments, grouped by region.",
    },
    "plushies": {
        "name": "Plushies",
        "page_title": "Plushies Spawn Locations",
        "blurb": "Every known spawn location for the plushies, grouped by region.",
    },
    "robot-models": {
        "name": "Robot Models",
        "page_title": "Robot Models Spawn Locations",
        "blurb": "Every known spawn location for the robot models, grouped by region.",
    },
    # Pint-Sized Phantoms grave sites — a TSV-sourced set (see GRAVE_* below). It
    # renders through the SAME df-bnb-collectables-spawns.js engine + collect
    # tracking as the mask pages, but lives under Treasure Maps, so its source is
    # tsv/phantom_grave_sites.tsv (regions pre-resolved) rather than resolve_dataset.
    "pint-sized-phantom-graves": {
        "name": "Pint-Sized Phantoms' Grave Sites",
        "page_title": "Pint-Sized Phantoms' Grave Site Locations",
        "blurb": "Every grave site for the Pint-Sized Phantoms' treasure map, grouped by region.",
        # Overview + numbered maps from src/render_treasure_map_locations.py (numbers =
        # grave site numbers). Dated names for the same CDN-cache reason as the masks.
        "full_map": "/wp-content/uploads/guide-images/treasure-maps/slasher-grave-locations/slasher_graves-2026-09.jpg",
        "numbered_map": "/wp-content/uploads/guide-images/treasure-maps/slasher-grave-locations/slasher_graves_numbered-2026-09.jpg",
    },
    # Two more TSV-sourced dig-site sets that render through the SAME
    # df-bnb-collectables-spawns.js engine + collect tracking, but live under
    # Treasure Maps. Regions are pre-resolved in their committed TSVs (see
    # DIG_SETS / build_dig_set), so CI needs no Mappalachia DB.
    "treasure-maps-locations": {
        "name": "Treasure Map Locations",
        "page_title": "Treasure Map Dig Locations",
        "blurb": "Every treasure-map dig site in Appalachia, grouped by region.",
        # render_treasure_map_locations.py — numbers = the mound's map number (01-35).
        "full_map": "/wp-content/uploads/guide-images/treasure-maps/treasure-map-locations/treasure_map_locations-2026-09.jpg",
        "numbered_map": "/wp-content/uploads/guide-images/treasure-maps/treasure-map-locations/treasure_map_locations_numbered-2026-09.jpg",
    },
    "u-mine-it": {
        "name": "U Mine It Dig Locations",
        "page_title": "U Mine It (Lucky Strike) Dig Locations",
        "blurb": "Every U-Mine-It / Lucky Strike dig site in Appalachia, grouped by region.",
        # render_treasure_map_locations.py — numbers run 1..N in page order.
        "full_map": "/wp-content/uploads/guide-images/treasure-maps/u-mine-it-locations/u_mine_it_locations-2026-09.jpg",
        "numbered_map": "/wp-content/uploads/guide-images/treasure-maps/u-mine-it-locations/u_mine_it_locations_numbered-2026-09.jpg",
    },
}

# ── Pint-Sized Phantoms grave sites (TSV-sourced collectables-spawns set) ──────
# Two inputs, deliberately separated, because they change for different reasons and
# on different clocks:
#
#   tsv/phantom_grave_sites.tsv   PLACEMENTS — machine-generated from the newest REFR
#                                 export by build_phantom_grave_sites_tsv.py. Bethesda
#                                 churns ref FormIDs and markers; this file follows them.
#   tsv/phantom_grave_notes.tsv   EDITORIAL — hand-authored directions + the three photo
#                                 slots, keyed on the grave's identity, NOT on its ref.
#
# The two are joined here by grave key. That key is the thing the player is told to
# find and is the only stable identity a grave has:
#
#     "7"                             -> numbered grave 7, wherever Bethesda moves it
#     "@Philippi Battlefield Cemetery" -> an unnumbered grave, keyed on its marker
#
# This matters. Before the split, the editorial columns lived inside the generated
# file and were carried across rebuilds keyed on ref_formid. When graves 05/07/09 were
# re-placed under new refs (00930AA0/AA7/AAE, EDIDs SDOW__GraveNN) the join key changed,
# the merge missed, and the directions + three photo paths were silently deleted by a
# routine rebuild. A placement rebuild can no longer touch editorial content at all,
# because it no longer writes it.
GRAVE_SLUG = "pint-sized-phantom-graves"
GRAVE_BASE = "008F1672"          # SDOW_MQ02_Graves_GraveActivator01 ("Disturbed Grave")

# Read the placements for THIS channel — tsv/pts/ on a PTS build, tsv/ on live —
# falling back to live when PTS has none. That fallback is safe in this direction
# only: a PTS page showing live data is merely behind, while a live page showing
# PTS data is wrong, which is how the grave page shipped graves that weren't there.
import tsv_source as _ts
# The channel this RUN is on ('pts' with --pts or DFBNB_CHANNEL=pts, else 'live').
# Every per-channel read in this file goes through it — derived TSVs and the CHAL
# join alike — so a PTS build never mixes in live data.
RUN_CHANNEL = _ts.channel_of()
GRAVE_TSV = _ts.derived_read("phantom_grave_sites.tsv", RUN_CHANNEL)
GRAVE_NOTES_TSV = os.path.join(REPO, "tsv", "phantom_grave_notes.tsv")

#   tsv/collectable_marker_overrides.tsv   EDITORIAL — the fast-travel marker a
#   reader should actually use, for the Mappalachia-resolved sets. See
#   load_marker_overrides() for why the derived name is not always the right one.
MARKER_OVERRIDES_TSV = "collectable_marker_overrides.tsv"

#   tsv/collectable_map_numbers.tsv   GENERATED by src/render_slasher_maps.py — the
#   number each placement carries on the numbered map, so the page's printable
#   checklist agrees with the map a reader prints beside it.
MAP_NUMBERS_TSV = "collectable_map_numbers.tsv"
# The grave TSV uses "The Forest"; the ten canonical regions call it "Forest".
GRAVE_REGION_ALIASES = {"the forest": "Forest"}


_GRAVE_NOTES = None


def _grave_notes_cache():
    """load_grave_notes(), parsed once. _read_grave_rows needs the overrides per row."""
    global _GRAVE_NOTES
    if _GRAVE_NOTES is None:
        _GRAVE_NOTES = load_grave_notes()
    return _GRAVE_NOTES


def grave_key(site_number, marker):
    """Stable editorial key for a grave: its number, else '@<marker>'."""
    sn = (site_number or "").strip()
    if sn:
        return sn
    return "@" + (marker or "").strip()


def load_grave_notes():
    """tsv/phantom_grave_notes.tsv -> {grave_key: {directions, photo_*, *_override}}.

    region_override / marker_override are EDITORIAL corrections to the two generated
    columns in the sites TSV. Mappalachia resolves those from coordinates, which is
    right for placement but sometimes wrong for the page: a grave can sit inside one
    region's polygon while every player reaches it from the next region over, and a
    workshop marker cannot be fast-travelled to at all, so the nearest-marker name is
    not the name a reader needs. Overrides live here, with the other hand-authored
    content, precisely so a placement rebuild cannot silently revert them.

    Hand-authored and never written by any build script. Missing file is not an
    error — the page simply renders without directions or photos.
    """
    notes = {}
    if not os.path.exists(GRAVE_NOTES_TSV):
        return notes
    with open(GRAVE_NOTES_TSV, encoding="utf-8") as f:
        header = f.readline().rstrip("\n").split("\t")
        idx = {h.strip(): i for i, h in enumerate(header)}
        for line in f:
            if not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")

            def cell(name):
                i = idx.get(name)
                return cols[i].strip() if i is not None and i < len(cols) else ""

            key = cell("grave")
            if not key:
                continue
            notes[key] = {c: cell(c) for c in
                          ("directions", "photo_region", "photo_approach", "photo_spawn",
                           "region_override", "marker_override")}
    return notes

# Sets that share the export/cross-ref pipeline but belong to a DIFFERENT category and are
# built elsewhere. "treasure-maps" is its own category — its dig sites come from the ACTI2
# export and are emitted by build_treasure_maps_json.py (treasure_map_locations), NOT here.
SKIP_SETS = {"treasure-maps"}


def meta_for(slug):
    if slug in SET_META:
        return SET_META[slug]
    name = slug.replace("-", " ").title()
    return {"name": name, "page_title": f"{name} Spawn Locations",
            "blurb": f"Every known spawn location for {name}, grouped by region."}


def as_float(s):
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


# The hand-authored photo/text slots on one spawn, in render order.
SPAWN_SLOTS = ("image_top", "directions", "image_bottom")


def load_existing_handfills(path):
    """Return {(region, marker): {image_top, directions, image_bottom}} for non-empty
    hand-authored values in an existing dist JSON, so a rebuild never loses them."""
    keep = {}
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        return keep
    for reg in data.get("regions", []):
        rname = reg.get("region", "")
        for loc in reg.get("locations", []):
            saved = {k: loc.get(k, "") for k in ("image_top", "directions", "image_bottom")
                     if loc.get(k)}
            if saved:
                keep[(rname, loc.get("marker", ""))] = saved
    return keep


def load_existing_spawn_handfills(path):
    """Hand-authored per-spawn values from an existing dist JSON, two ways in:

        by_ref : {ref_formid: {image_top, directions, image_bottom}}
        by_key : {(region, marker, label): {...}}

    A spawn's REF FormID is its only stable identity — a marker can be renamed or
    merged between passes (Mappalachia's name vs an editorial one) and a rebuild
    keyed on the marker alone then silently drops that marker's directions and
    photos. Ref first, (region, marker, label) as the fallback for a spawn with no
    ref. This is the promise the workflow makes about this build: "hand-filled
    directions/images are merge-preserved on rebuild".
    """
    by_ref, by_key = {}, {}
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        return by_ref, by_key
    for reg in data.get("regions", []):
        rname = reg.get("region", "")
        for loc in reg.get("locations", []):
            marker = loc.get("marker", "")
            refs = loc.get("refs") or []
            for i, sp in enumerate(loc.get("spawns") or []):
                saved = {k: sp.get(k, "") for k in SPAWN_SLOTS if sp.get(k)}
                if not saved:
                    continue
                label = sp.get("label") or f"Spawn {i + 1}"
                by_key[(rname, marker, label)] = saved
                if i < len(refs) and refs[i]:
                    by_ref[refs[i]] = saved
    return by_ref, by_key


def load_existing_marker_notes(path):
    """Hand-authored marker-level `note` from an existing dist JSON: (by_ref, by_key).

    A third kind of hand-written content, separate from the per-spawn directions: a
    note about how to RUN the marker — "clear the area first, then fast travel back
    so you start from the spawn-in point". It belongs to the marker, not to any one
    corpse, so it is stored against every REFR at that marker and recovered from
    whichever one survives. (region, marker) is the fallback.
    """
    by_ref, by_key = {}, {}
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        return by_ref, by_key
    for reg in data.get("regions", []):
        rname = reg.get("region", "")
        for loc in reg.get("locations", []):
            note = (loc.get("note") or "").strip()
            if not note:
                continue
            by_key[(rname, loc.get("marker", ""))] = note
            for ref in loc.get("refs") or []:
                if ref:
                    by_ref[ref] = note
    return by_ref, by_key


def load_existing_top(path):
    """Return hand-added top-level fields (blurb_quote, full_map) from an existing
    dist JSON so a rebuild never drops values that aren't derived from SET_META."""
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        return {}
    return {k: data[k] for k in ("blurb_quote", "full_map", "numbered_map", "challenges",
                                "quest", "rewards", "challenges_note", "tips")
            if data.get(k)}


def load_marker_overrides(slug, channel="live"):
    """tsv/collectable_marker_overrides.tsv -> {ref_formid: {region, marker}} for one set.

    Mappalachia resolves a placement's marker by PROXIMITY, which is the right answer
    for where a thing is and the wrong answer for how a player gets to it. The nearest
    marker is regularly not the one you would fast-travel to: it can be across a ridge,
    be a workshop you cannot travel to, or be further by road than a marker that is
    further as the crow flies. Duchess walks these routes and names the marker that is
    actually fastest to reach the spawn from — that is routing information, not a typo,
    and it must outlive every rebuild.

    Keyed on the REFR FormID, never on the derived marker name, for the same reason the
    hand-fills are: the derived name is the thing being overridden, so keying on it
    would break the override the moment Mappalachia changed its mind. An override also
    MERGES placements onto one marker (two corpses cleared in a single run-in), which a
    name-keyed table cannot express.

    Hand-authored, never written by a build script. Missing file is not an error.
    """
    path = _ts.derived_read(MARKER_OVERRIDES_TSV, channel)
    out = {}
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as fh:
        header = fh.readline().rstrip("\n").split("\t")
        idx = {name: i for i, name in enumerate(header)}
        for line in fh:
            if not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")

            def cell(name):
                i = idx.get(name, -1)
                return cols[i].strip() if 0 <= i < len(cols) else ""

            if cell("set") != slug:
                continue
            ref = cell("ref_formid").upper()
            if not ref:
                continue
            out[ref] = {"region": cell("region_override"),
                        "marker": cell("marker_override")}
    return out


def load_map_numbers(slug, channel="live"):
    """tsv/collectable_map_numbers.tsv -> {ref_formid: map_number} for one set.

    Written by the map renderer, which owns the numbering: the numbers are assigned
    in ITS traversal order, and this build orders placements differently (region A-Z,
    then marker, then placement), so it cannot recompute them. Reading them keeps the
    printable checklist and the numbered map in agreement — the whole point of the
    checklist being that you tick it off with the map in your other hand.

    Missing file is not an error: the checklist just falls back to page order.
    """
    path = _ts.derived_read(MAP_NUMBERS_TSV, channel)
    out = {}
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as fh:
        header = fh.readline().rstrip("\n").split("\t")
        idx = {name: i for i, name in enumerate(header)}
        for line in fh:
            if not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")

            def cell(name):
                i = idx.get(name, -1)
                return cols[i].strip() if 0 <= i < len(cols) else ""

            if cell("set") != slug:
                continue
            ref, n = cell("ref_formid").upper(), cell("map_number")
            if ref and n.isdigit():
                out[ref] = int(n)
    return out


# Optional editorial blocks rendered in the intro card above the search field.
# SET_META is canonical; anything hand-added to dist survives a rebuild the same
# way blurb_quote and full_map do, so a set that gained a block by hand does not
# lose it on the next run.
EDITORIAL_KEYS = ("quest", "rewards", "challenges_note", "tips")


def _editorial(meta, existing_top):
    """{key: value} for the editorial blocks this set actually has."""
    out = {}
    for k in EDITORIAL_KEYS:
        v = meta.get(k) or existing_top.get(k)
        if v:
            out[k] = v
    return out


def _prune_optional(doc):
    """Drop optional top-level keys that resolved to nothing.

    A set with no numbered map should not carry `"numbered_map": ""` — an always-empty
    field reads like a missing file rather than a set that never had one, and it puts
    a meaningless line in every unrelated diff. Absent means "not applicable".
    """
    for k in ("numbered_map",) + EDITORIAL_KEYS:
        if not doc.get(k):
            doc.pop(k, None)
    return doc


def build_set(slug, rows):
    """Build one set's JSON dict from its resolved rows."""
    meta = meta_for(slug)
    out_path = os.path.join(OUT_DIR, f"collectable_spawns_{slug}.json")
    handfills = load_existing_handfills(out_path)          # legacy marker-level shape
    hf_by_ref, hf_by_key = load_existing_spawn_handfills(out_path)
    note_by_ref, note_by_key = load_existing_marker_notes(out_path)
    map_numbers = load_map_numbers(slug, RUN_CHANNEL)
    existing_top = load_existing_top(out_path)
    # SET_META is canonical; fall back to any hand-added value already in dist.
    full_map = meta.get("full_map") or existing_top.get("full_map", "")
    numbered_map = meta.get("numbered_map") or existing_top.get("numbered_map", "")
    blurb_quote = meta.get("blurb_quote") or existing_top.get("blurb_quote", "")
    editorial = _editorial(meta, existing_top)
    # In-game challenges that count this set's items, joined from the CHAL export
    # (see collectable_challenges). Falls back to whatever the committed dist already
    # carries so a channel without the export never blanks a populated block.
    challenges = (cchal.challenges_for_set(slug, channel=RUN_CHANNEL)
                  or existing_top.get("challenges"))
    if challenges:
        print(f"[collectable_spawns] {slug}: {cchal.build_report(challenges)}")

    # region -> marker -> aggregate
    by_region = defaultdict(lambda: defaultdict(lambda: {"count": 0, "refs": [], "coord": None}))
    # Editorial marker/region wins over the proximity-derived one. Applied BEFORE
    # aggregation so an override also merges placements onto a shared marker.
    overrides = load_marker_overrides(slug, RUN_CHANNEL)
    for r in rows:
        region = r.get("region") or ""            # may be "" for a polygon-gap placement
        marker = r.get("marker") or "(unknown location)"
        ov = overrides.get((r.get("ref_formid") or "").strip().upper())
        if ov:
            region = ov["region"] or region
            marker = ov["marker"] or marker
        agg = by_region[region][marker]
        agg["count"] += 1
        ref = (r.get("ref_formid") or "").strip()
        if ref:
            agg["refs"].append(ref)
        if agg["coord"] is None:
            x, y = as_float(r.get("x")), as_float(r.get("y"))
            if x is not None and y is not None:
                agg["coord"] = [x, y]

    regions_out = []
    total = 0
    for region in REGIONS_AZ:
        locs = []
        for marker in sorted(by_region.get(region, {}), key=lambda m: marker_sort_key(region, m)):
            agg = by_region[region][marker]
            total += agg["count"]
            # One entry per placement at this marker — the shape the renderer reads
            # ("New model: loc.spawns[] holds one entry per corpse at this marker").
            # Directions and photos are per corpse, so they cannot live on the
            # marker: the marker-level slots below are legacy and are migrated onto
            # Spawn 1 rather than dropped.
            legacy = handfills.get((region, marker), {})
            refs = agg["refs"]
            spawns = []
            for i in range(agg["count"]):
                label = f"Spawn {i + 1}"
                ref = refs[i] if i < len(refs) else ""
                hf = (hf_by_ref.get(ref) if ref else None) \
                     or hf_by_key.get((region, marker, label)) \
                     or (legacy if i == 0 else None) or {}
                sp = {"label": label}
                # The number this placement carries on the numbered map. Emitted only
                # when the map has published one, so a set with no map stays clean.
                if ref and ref.upper() in map_numbers:
                    sp["map_number"] = map_numbers[ref.upper()]
                sp.update({
                    "image_top": hf.get("image_top", ""),
                    "directions": hf.get("directions", ""),
                    "image_bottom": hf.get("image_bottom", ""),
                })
                spawns.append(sp)
            # Marker-level routing note, recovered by REFR first so it follows the
            # marker through a rename or a merge. Slotted after `count`, matching
            # the published shape the renderer reads.
            note = next((note_by_ref[r] for r in refs if r in note_by_ref),
                        note_by_key.get((region, marker), ""))
            loc = {"marker": marker, "count": agg["count"]}
            if note:
                loc["note"] = note
            loc.update({
                "spawns": spawns,
                "refs": refs,
                "coords": agg["coord"] or [],
            })
            locs.append(loc)
        regions_out.append({"region": region, "locations": locs})

    # placements that resolved to a marker but NO region (polygon gaps) — surface them so
    # they can be hand-assigned, rather than silently dropped.
    orphan_markers = sorted(by_region.get("", {}), key=lambda m: m.lower())

    doc = {
        "_meta": {
            "generated": datetime.date.today().isoformat(),
            "source": "xEdit MISC2/ACTI2 export + Mappalachia (regions & markers)",
        },
        "set": slug,
        "name": meta["name"],
        "page_title": meta["page_title"],
        "blurb": meta["blurb"],
        "blurb_quote": blurb_quote,
        "full_map": full_map,
        "numbered_map": numbered_map,
        **editorial,
        "challenges": challenges or {"heading": "", "items": []},
        "total": total,
        "regions": regions_out,
        "unplaced": [{"marker": m, "count": by_region[""][m]["count"]} for m in orphan_markers],
    }
    return _prune_optional(doc), out_path


def load_grave_spawn_handfills(path):
    """{(region, marker, label): {image_region, image_top, directions, image_bottom}} for
    non-empty hand-authored spawn values in an existing grave JSON, so a rebuild never
    loses them. image_region is grave-only — the third photo slot (see GRAVE_SLOTS)."""
    keep = {}
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        return keep
    for reg in data.get("regions", []):
        rname = reg.get("region", "")
        for loc in reg.get("locations", []):
            marker = loc.get("marker", "")
            for sp in loc.get("spawns", []) or []:
                label = sp.get("label", "")
                saved = {k: sp.get(k, "") for k in
                         ("image_region", "image_top", "directions", "image_bottom")
                         if sp.get(k)}
                if saved:
                    keep[(rname, marker, label)] = saved
    return keep


def _read_grave_rows():
    """Parse tsv/phantom_grave_sites.tsv into a list of row dicts."""
    rows = []
    with open(GRAVE_TSV, encoding="utf-8") as f:
        header = f.readline().rstrip("\n").split("\t")
        idx = {h.strip(): i for i, h in enumerate(header)}

        def cell(cols, name):
            i = idx.get(name)
            return cols[i].strip() if i is not None and i < len(cols) else ""

        for line in f:
            if not line.strip():
                continue
            cols = line.rstrip("\n").split("\t")
            site_number = cell(cols, "site_number")
            marker = cell(cols, "closest_fast_travel")
            region = cell(cols, "region")
            # Editorial overrides win over the generated columns. Key on the ORIGINAL
            # marker so an unnumbered grave ("@<marker>") still resolves after its own
            # marker has been overridden.
            ov = _grave_notes_cache().get(grave_key(site_number, marker), {})
            region = ov.get("region_override") or region
            marker = ov.get("marker_override") or marker
            rows.append({
                "region": region,
                "site_number": site_number,
                "ref_formid": cell(cols, "ref_formid"),
                "marker": marker,
                # Provenance: which export (or manual verification) this row came from.
                "source_export": cell(cols, "source_export"),
                "x": cell(cols, "x"), "y": cell(cols, "y"),
            })
    return rows


def build_grave_set():
    """Reshape the grave-sites TSV into a collectable_spawns_<slug>.json dict + path."""
    meta = meta_for(GRAVE_SLUG)
    out_path = os.path.join(OUT_DIR, f"collectable_spawns_{GRAVE_SLUG}.json")
    notes = load_grave_notes()
    handfills = load_grave_spawn_handfills(out_path)
    existing_top = load_existing_top(out_path)
    full_map = meta.get("full_map") or existing_top.get("full_map", "")
    numbered_map = meta.get("numbered_map") or existing_top.get("numbered_map", "")
    blurb_quote = meta.get("blurb_quote") or existing_top.get("blurb_quote", "")
    editorial = _editorial(meta, existing_top)
    # In-game challenges that count this set's items, same join build_set does —
    # the output dict below has always referenced `challenges`, but the lookup was
    # only ever added to build_set, so every full run died here with a NameError
    # (the graves set builds after the resolved-row sets, so the failure landed at
    # the very end of the job). Read on THIS run's channel: a PTS build joining the
    # live CHAL export is the channel-crossing tsv_source exists to stop.
    challenges = (cchal.challenges_for_set(GRAVE_SLUG, channel=RUN_CHANNEL)
                  or existing_top.get("challenges"))
    if challenges:
        print(f"[collectable_spawns] {GRAVE_SLUG}: {cchal.build_report(challenges)}")

    # Numbers published by render_treasure_map_locations.py, so the printable
    # checklist reads the same numbers as the numbered map.
    map_numbers = load_map_numbers(GRAVE_SLUG, RUN_CHANNEL)

    def region_norm(r):
        return GRAVE_REGION_ALIASES.get((r or "").strip().lower(), (r or "").strip())

    def site_sort(sn):
        try:
            return (0, int(sn))
        except (TypeError, ValueError):
            return (1, 0)          # unnumbered graves sort last within a marker

    # region -> marker -> list of grave rows
    by_region = defaultdict(lambda: defaultdict(list))
    for r in _read_grave_rows():
        region = region_norm(r["region"])
        marker = r["marker"] or "(unknown location)"
        by_region[region][marker].append(r)

    regions_out, total = [], 0
    for region in REGIONS_AZ:
        locs = []
        for marker in sorted(by_region.get(region, {}), key=lambda m: marker_sort_key(region, m)):
            graves = sorted(by_region[region][marker], key=lambda r: site_sort(r["site_number"]))
            spawns = []
            for g in graves:
                label = f"Grave Site #{g['site_number']}" if g["site_number"] else "Grave Site"
                # Editorial content comes from phantom_grave_notes.tsv, keyed on the
                # grave's identity. handfills (keyed region+marker+label, read back out
                # of the previously published JSON) is only a legacy safety net for
                # anything not yet migrated into the notes file — it is never written.
                nt = notes.get(grave_key(g["site_number"], marker), {})
                hf = handfills.get((region, marker, label), {})
                spawns.append({
                    "label": label,
                    # image_region is the grave page's extra first slot (Region map).
                    "image_region": nt.get("photo_region") or hf.get("image_region", ""),
                    "image_top": nt.get("photo_approach") or hf.get("image_top", ""),
                    "directions": nt.get("directions") or hf.get("directions", ""),
                    "image_bottom": nt.get("photo_spawn") or hf.get("image_bottom", ""),
                    "refs": [g["ref_formid"]] if g["ref_formid"] else [],
                })
                if (g["ref_formid"] or "").upper() in map_numbers:
                    spawns[-1]["map_number"] = map_numbers[g["ref_formid"].upper()]
            total += len(spawns)
            locs.append({"marker": marker, "count": len(spawns), "spawns": spawns})
        regions_out.append({"region": region, "locations": locs})

    # Provenance, not build time. "generated" is when this file was written and says
    # nothing about whether the data is current; "observed" is the placement export the
    # rows actually came from. Where rows disagree, the OLDEST wins — a set is only as
    # fresh as its stalest row.
    sources = sorted({r["source_export"] for r in _read_grave_rows() if r["source_export"]})
    data = {
        "_meta": {
            "generated": datetime.date.today().isoformat(),
            "observed": sources[0] if sources else "unknown",
            "observed_all": sources,
            "source": "tsv/phantom_grave_sites.tsv (placements) + tsv/phantom_grave_notes.tsv "
                      "(directions/photos, keyed on grave identity) — reshaped for the "
                      "collectables-spawns engine",
        },
        "set": GRAVE_SLUG,
        "name": meta["name"],
        "page_title": meta["page_title"],
        "blurb": meta["blurb"],
        "blurb_quote": blurb_quote,
        "full_map": full_map,
        "numbered_map": numbered_map,
        **editorial,
        "challenges": challenges or {"heading": "", "items": []},
        "total": total,
        "regions": regions_out,
        "unplaced": [],
    }
    return _prune_optional(data), out_path


# ── TSV-sourced dig-site sets (Treasure Maps locations + U Mine It) ──────────
# Both live under Treasure Maps and render through the SAME collectables-spawns
# engine + collect tracking. Their committed TSVs already carry region +
# closest_fast_travel, so CI needs no Mappalachia DB.
DIG_SETS = {
    # Same channel rule as the graves TSV above: read this channel's file, fall
    # back to live if PTS hasn't generated one.
    "treasure-maps-locations": _ts.derived_read("treasure_map_dig_sites.tsv", RUN_CHANNEL),
    "u-mine-it": _ts.derived_read("u_mine_it_dig_sites.tsv", RUN_CHANNEL),
}


def _dig_label(ref_edid, site_number, idx):
    """Per-site label. A hand-set site_number wins; else a treasure-map mound is named
    by its map number; else generic 'Dig Site #N' within the marker."""
    sn = str(site_number or "").strip()
    if sn:
        return f"Dig Site #{sn}"
    m = re.search(r"(\d+)\s*$", ref_edid or "")
    if m and "treasuremapmound" in (ref_edid or "").lower():
        return f"Treasure Map {int(m.group(1)):02d}"
    return f"Dig Site #{idx + 1}"


def _read_dig_rows(tsv_path):
    with open(tsv_path, newline="", encoding="utf-8") as f:
        return [{k: (r.get(k) or "").strip() for k in
                 ("region", "site_number", "ref_edid", "ref_formid",
                  "closest_fast_travel", "directions", "photo_approach", "photo_spawn")}
                for r in csv.DictReader(f, delimiter="\t")]


def build_dig_set(slug):
    """Reshape a committed dig-site TSV into collectable_spawns_<slug>.json — the
    per-spawn, 2-photo (Map location / Directions / Item in place) layout the grave
    page uses. Editorial directions/photos live IN the TSV (merge-preserved by the
    TSV generator) and are also merge-preserved from any published JSON by identity."""
    tsv_path = DIG_SETS[slug]
    meta = meta_for(slug)
    out_path = os.path.join(OUT_DIR, f"collectable_spawns_{slug}.json")
    handfills = load_grave_spawn_handfills(out_path)     # (region,marker,label) safety net
    existing_top = load_existing_top(out_path)
    full_map = meta.get("full_map") or existing_top.get("full_map", "")
    numbered_map = meta.get("numbered_map") or existing_top.get("numbered_map", "")
    blurb_quote = meta.get("blurb_quote") or existing_top.get("blurb_quote", "")
    editorial = _editorial(meta, existing_top)
    challenges = (cchal.challenges_for_set(slug, channel=RUN_CHANNEL)
                  or existing_top.get("challenges"))

    map_numbers = load_map_numbers(slug, RUN_CHANNEL)   # see build_grave_set

    by_region = defaultdict(lambda: defaultdict(list))
    for r in _read_dig_rows(tsv_path):
        region = r["region"] or ""
        marker = r["closest_fast_travel"] or "(unknown location)"
        by_region[region][marker].append(r)

    regions_out, total = [], 0
    for region in REGIONS_AZ:
        locs = []
        for marker in sorted(by_region.get(region, {}), key=lambda m: marker_sort_key(region, m)):
            spawns = []
            for i, g in enumerate(by_region[region][marker]):
                label = _dig_label(g["ref_edid"], g["site_number"], i)
                hf = handfills.get((region, marker, label), {})
                spawns.append({
                    "label": label,
                    "image_top": g["photo_approach"] or hf.get("image_top", ""),
                    "directions": g["directions"] or hf.get("directions", ""),
                    "image_bottom": g["photo_spawn"] or hf.get("image_bottom", ""),
                    "refs": [g["ref_formid"]] if g["ref_formid"] else [],
                })
                if (g["ref_formid"] or "").upper() in map_numbers:
                    spawns[-1]["map_number"] = map_numbers[g["ref_formid"].upper()]
            total += len(spawns)
            locs.append({"marker": marker, "count": len(spawns), "spawns": spawns})
        regions_out.append({"region": region, "locations": locs})

    data = {
        "_meta": {
            "generated": datetime.date.today().isoformat(),
            "source": f"{os.path.relpath(tsv_path, REPO)} (placements + editorial, regions "
                      "pre-resolved) — reshaped for the collectables-spawns engine",
        },
        "set": slug, "name": meta["name"], "page_title": meta["page_title"],
        "blurb": meta["blurb"], "blurb_quote": blurb_quote, "full_map": full_map,
        "numbered_map": numbered_map,
        **editorial,
        # Same block every other set carries. It was missing here, so once the
        # graves NameError stopped killing the job before these two sets were
        # written, a rebuild would have dropped the key off both dig pages.
        "challenges": challenges or {"heading": "", "items": []},
        "total": total, "regions": regions_out, "unplaced": [],
    }
    return _prune_optional(data), out_path


def _manifest_entry(data):
    region_counts = {reg["region"]: len(reg["locations"]) for reg in data["regions"] if reg["locations"]}
    return {"set": data["set"], "name": data["name"], "page_title": data["page_title"],
            "total": data["total"], "regions": region_counts, "unplaced": len(data["unplaced"])}


# ── Ranger Stash Locations (Quests > Unmarked Quests, 29 Nov 2026) ───────────
# NOT a collectable: an Unmarked Quest page that borrows this location layout
# (Duchess: "it's still an unmarked quest"). Placements are the committed
# data/secrets/ranger-stash-locations/stashes.tsv (25 REFRs of CONT
# Storm_RangerStashBox01_Loot, regions + markers already checked in Mappalachia),
# so CI needs no Mappalachia DB. One location per stash, so every stash gets its
# own expand ("Stash 7 - Grindstone Arch"); numbers match the numbered map.
# Photos and maps are only written once they are on the server
# (data/server_listing.tsv), so the page never asks for a missing picture.
RANGER_SLUG = "ranger-stash-locations"
RANGER_TSV = os.path.join(REPO, "data", "secrets", RANGER_SLUG, "stashes.tsv")
RANGER_IMG = "guide-images/quests/secrets-and-easter-eggs/ranger-stash-locations/"
RANGER_META = {
    "name": "Ranger Stash Locations",
    "page_title": "Ranger Stash Locations",
    "category": "Unmarked Quests",
    "item_word": "stashes",
    "item_singular": "stash",
    "track": False,          # no challenge, so no Track line (and no guide fetch)
}


def _server_paths():
    path = os.path.join(REPO, "data", "server_listing.tsv")
    try:
        with open(path, encoding="utf-8") as fh:
            return {ln.split("\t", 1)[0].strip() for ln in fh if ln.strip() and not ln.startswith("#")}
    except OSError:
        return set()


def build_ranger_set():
    """Ranger Stash Locations -> collectable_spawns_ranger-stash-locations.json dict + path."""
    out_path = os.path.join(OUT_DIR, f"collectable_spawns_{RANGER_SLUG}.json")
    existing_top = load_existing_top(out_path)
    on_server = _server_paths()

    def hosted(name):
        rel = RANGER_IMG + name
        return "/wp-content/uploads/" + rel if rel in on_server else ""

    with open(RANGER_TSV, encoding="utf-8") as fh:
        rows = list(csv.DictReader((ln for ln in fh if not ln.startswith("#")), delimiter="\t"))
    rows.sort(key=lambda r: int(r["n"]))
    by_region = defaultdict(list)
    for r in rows:
        by_region[r["region"]].append(r)
    regions_out = []
    for region in sorted(by_region, key=lambda x: re.sub(r"^the\s+", "", x.lower())):
        locs = []
        for r in by_region[region]:
            n = int(r["n"])
            locs.append({
                "marker": f"Stash {n} \u2013 {r['marker']}",
                "spawns": [{
                    "label": f"Stash {n}",
                    "map_number": n,
                    "image_top": hosted(f"ranger-stash-{n:02d}-map.avif"),
                    "directions": r["directions"],
                    "image_bottom": hosted(f"ranger-stash-{n:02d}.avif"),
                }],
                "refs": [r["ref"]],
                "coords": [float(r["x"]), float(r["y"]), float(r["z"])],
            })
        regions_out.append({"region": region, "locations": locs})
    region_maps = [{"name": "Skyline Valley", "desc": "Every stash, numbered",
                    "url": hosted(f"{RANGER_SLUG}-skyline-valley-map.jpg")}]
    doc = {
        "_meta": {
            "generated": datetime.date.today().isoformat(),
            "source": "data/secrets/ranger-stash-locations/stashes.tsv (SeventySix.esm REFRs + Mappalachia regions/markers)",
        },
        "set": RANGER_SLUG,
        **RANGER_META,
        "blurb": "",
        "blurb_quote": existing_top.get("blurb_quote", ""),
        "full_map": hosted(f"{RANGER_SLUG}-map.jpg"),
        "numbered_map": hosted(f"{RANGER_SLUG}-map_numbered.jpg"),
        "region_maps": [m for m in region_maps if m["url"]],
        "challenges": {"heading": "", "items": []},
        "total": len(rows),
        "regions": regions_out,
        "unplaced": [],
    }
    if not doc["region_maps"]:
        doc.pop("region_maps")
    return _prune_optional(doc), out_path


def build_ranger_only():
    """Build ONLY Ranger Stash Locations (no Mappalachia), then rebuild the manifest."""
    os.makedirs(OUT_DIR, exist_ok=True)
    data, path = build_ranger_set()
    json.dump(data, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    print(f"[collectable_spawns] {RANGER_SLUG}: {data['total']} stashes -> {os.path.basename(path)}")
    _rebuild_manifest_from_docs()


def build_graves_only():
    """Build ONLY the grave-sites set (no Mappalachia resolve) and merge its manifest
    entry in place, leaving every other set's JSON and manifest row untouched."""
    if not os.path.exists(GRAVE_TSV):
        print(f"[collectable_spawns] {GRAVE_TSV} not found — nothing to build.")
        return
    os.makedirs(OUT_DIR, exist_ok=True)
    data, out_path = build_grave_set()
    json.dump(data, open(out_path, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    rc = {reg["region"]: len(reg["locations"]) for reg in data["regions"] if reg["locations"]}
    print(f"[collectable_spawns] {GRAVE_SLUG}: {data['total']} grave sites across "
          f"{len(rc)} region(s) -> {os.path.basename(out_path)}")

    mpath = os.path.join(OUT_DIR, "collectable_spawns_manifest.json")
    try:
        manifest = json.load(open(mpath, encoding="utf-8"))
    except Exception:
        manifest = {"_meta": {"generated": datetime.date.today().isoformat()}, "sets": []}
    sets = [s for s in manifest.get("sets", []) if s.get("set") != GRAVE_SLUG]
    sets.append(_manifest_entry(data))
    manifest["sets"] = sets
    json.dump(manifest, open(mpath, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    print(f"[collectable_spawns] merged {GRAVE_SLUG} into manifest ({len(sets)} set(s)).")


def main():
    resolved_rows, cache, db_ok = xref.resolve_dataset(verbose=True)
    if not resolved_rows:
        print("[collectable_spawns] no resolved placements — nothing to build.")
        return

    # Local runs (Mappalachia DB present) refresh the committed geo cache so the CI patch/PTS
    # builds — which have no DB — can re-resolve every ref by FormID from data/.../geo_cache.json.
    if db_ok:
        xref.save_geo_cache(cache)
        print(f"[collectable_spawns] refreshed geo cache ({len(cache)} refs) for CI rebuilds.")

    by_set = defaultdict(list)
    for r in resolved_rows:
        by_set[r.get("set") or ""].append(r)

    os.makedirs(OUT_DIR, exist_ok=True)
    manifest_sets = []
    for slug in sorted(by_set):
        if not slug or slug in SKIP_SETS:
            continue
        data, out_path = build_set(slug, by_set[slug])
        # Guard (27 Oct 2026): the 25 Oct export change made every mask resolve to
        # "Appalachia" with no region, the set built with 0 placements, and writing it
        # over the old doc also threw away every hand-filled photo / direction (they
        # are carried over FROM this file). A set that had placements never gets
        # replaced by an empty one — keep the old doc and shout in the build log.
        try:
            _old = json.load(open(out_path, encoding="utf-8"))
        except Exception:
            _old = {}
        if (_old.get("total") or 0) > 0 and not data.get("total"):
            print(f"::warning::[collectable_spawns] {slug}: new build has 0 placements "
                  f"(was {_old['total']}; {sum(u.get('count', 1) for u in data.get('unplaced', []))} "
                  f"unplaced) — kept the old doc. Check the resolver / export.")
            data = _old
        json.dump(data, open(out_path, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        region_counts = {reg["region"]: len(reg["locations"]) for reg in data["regions"] if reg["locations"]}
        manifest_sets.append({
            "set": slug, "name": data["name"], "page_title": data["page_title"],
            "total": data["total"], "regions": region_counts,
            "unplaced": len(data["unplaced"]),
        })
        unpl = f"  ({len(data['unplaced'])} unplaced)" if data["unplaced"] else ""
        print(f"[collectable_spawns] {slug}: {data['total']} placements across "
              f"{len(region_counts)} region(s){unpl} -> {os.path.basename(out_path)}")

    # Pint-Sized Phantoms grave sites — TSV-sourced, so it isn't in resolved_rows.
    # Built here too (not just via --graves-only) so a full rebuild keeps it current.
    if os.path.exists(GRAVE_TSV):
        gdata, gpath = build_grave_set()
        json.dump(gdata, open(gpath, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        manifest_sets.append(_manifest_entry(gdata))
        grc = {reg["region"]: len(reg["locations"]) for reg in gdata["regions"] if reg["locations"]}
        print(f"[collectable_spawns] {GRAVE_SLUG}: {gdata['total']} grave sites across "
              f"{len(grc)} region(s) -> {os.path.basename(gpath)}")

    # Ranger Stash Locations (Unmarked Quests) - TSV-sourced, no DB needed.
    if os.path.exists(RANGER_TSV):
        rdata, rpath = build_ranger_set()
        json.dump(rdata, open(rpath, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        manifest_sets.append(_manifest_entry(rdata))
        print(f"[collectable_spawns] {RANGER_SLUG}: {rdata['total']} stashes -> {os.path.basename(rpath)}")

    # TSV-sourced dig-site sets (Treasure Maps locations + U Mine It). Regions are
    # pre-resolved in their committed TSVs, so these build with no Mappalachia DB.
    for slug in DIG_SETS:
        if not os.path.exists(DIG_SETS[slug]):
            print(f"[collectable_spawns] {slug}: {os.path.basename(DIG_SETS[slug])} not found — skipped.")
            continue
        ddata, dpath = build_dig_set(slug)
        try:
            _old = json.load(open(dpath, encoding="utf-8"))
        except Exception:
            _old = {}
        if (_old.get("total") or 0) > 0 and not ddata.get("total"):
            print(f"::warning::[collectable_spawns] {slug}: new build has 0 dig sites "
                  f"(was {_old['total']}) — kept the old doc.")
            ddata = _old
        json.dump(ddata, open(dpath, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        manifest_sets.append(_manifest_entry(ddata))
        drc = {reg["region"]: len(reg["locations"]) for reg in ddata["regions"] if reg["locations"]}
        print(f"[collectable_spawns] {slug}: {ddata['total']} dig sites across "
              f"{len(drc)} region(s) -> {os.path.basename(dpath)}")

    # ONE manifest writer for every entry point. A full run used to write
    # manifest_sets in BUILD order while --graves-only / --dig-only rebuilt it from
    # disk in FILENAME order, so the file's set order flipped depending on which
    # build last touched it — pure churn in the diff, and it made "does a clean run
    # reproduce the repo?" impossible to answer. Rebuilding from the on-disk docs
    # also means a run that skipped a set (missing export) cannot drop it.
    if len(manifest_sets) != len(_rebuild_manifest_from_docs()):
        print("[collectable_spawns] note: manifest lists sets this run did not build "
              "— they came from docs already on disk, which is the intent.")


def _rebuild_manifest_from_docs():
    """Rebuild the manifest from EVERY committed collectable_spawns_<set>.json on disk,
    so a targeted build (graves-only / dig-only, or a run missing an export) never drops
    a set that already has a doc."""
    import glob
    sets = []
    for f in sorted(glob.glob(os.path.join(OUT_DIR, "collectable_spawns_*.json"))):
        if f.endswith("_manifest.json"):
            continue
        try:
            d = json.load(open(f, encoding="utf-8"))
        except Exception:
            continue
        if isinstance(d, dict) and d.get("set") and "regions" in d:
            sets.append(_manifest_entry(d))
    mpath = os.path.join(OUT_DIR, "collectable_spawns_manifest.json")
    json.dump({"_meta": {"generated": datetime.date.today().isoformat()}, "sets": sets},
              open(mpath, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    print(f"[collectable_spawns] manifest rebuilt from {len(sets)} on-disk set(s): "
          f"{[s['set'] for s in sets]}")
    return sets


def build_dig_only():
    """Build ONLY the TSV-sourced dig-site sets (Treasure Maps locations + U Mine It) —
    no Mappalachia resolve — then rebuild the manifest from all on-disk docs so the mask
    / grave sets are preserved."""
    os.makedirs(OUT_DIR, exist_ok=True)
    for slug in DIG_SETS:
        if not os.path.exists(DIG_SETS[slug]):
            print(f"[collectable_spawns] {slug}: {os.path.basename(DIG_SETS[slug])} not found — skipped.")
            continue
        data, path = build_dig_set(slug)
        json.dump(data, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        drc = {reg["region"]: len(reg["locations"]) for reg in data["regions"] if reg["locations"]}
        print(f"[collectable_spawns] {slug}: {data['total']} dig sites across "
              f"{len(drc)} region(s) -> {os.path.basename(path)}")
    _rebuild_manifest_from_docs()


if __name__ == "__main__":
    import sys
    if "--graves-only" in sys.argv[1:]:
        build_graves_only()
    elif "--dig-only" in sys.argv[1:]:
        build_dig_only()
    elif "--ranger-only" in sys.argv[1:]:
        build_ranger_only()
    else:
        main()
