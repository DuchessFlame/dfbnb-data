#!/usr/bin/env python3
r"""
spawns_configs.farming — the farming/egg family driver for the shared spawns engine.

Owns the item sets (Cream + the egg sets, defined in farming_spawns_config), the
per-slug geo caches, PTS support, and the exact farming output-doc shape
(drop_rates / farming_tips / used_for / additional_expands come straight from the
config). Heavy lifting lives in spawns_engine.

A NEW farming item = one dict appended to farming_spawns_config.ALL_SETS. No new code.
"""

import os, sys, sqlite3, datetime, json, argparse

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
REPO = os.path.dirname(SRC)
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from farming_spawns_config import ALL_SETS, SETS_BY_SLUG, ALL_REGIONS
from spawns_engine import route_order
from spawns_engine.geo import Geo
from spawns_engine import sources as esources
from spawns_engine import build as ebuild
from spawns_engine import events as eevents
from spawns_engine import internal
from spawns_engine.classify import make_farming_classify
from prune_outputs import prune_outputs
import perk_ranks

MAPPALACHIA_DB = os.environ.get("MAPPALACHIA_DB", r"D:\Mappalachia\data\mappalachia.db")


def _slug_key(slug):
    """'deathclaw-egg' -> 'deathclaw_egg' (for filenames and env-var suffixes)."""
    return slug.replace("-", "_")


def _geo_cache_path(slug):
    env_key = f"FARMING_GEO_CACHE_{_slug_key(slug).upper()}"
    default = os.path.join(REPO, "data", "farming_spawns", f"geo_cache_{_slug_key(slug)}.json")
    return os.environ.get(env_key, default)


def _source_tag(cfg):
    sigs = sorted({item["sig"] for item in cfg["items"]})
    return f"Game-file exports (LVLI/{'/'.join(sigs)}) + Mappalachia Position (cached for CI)"


def _log_prefix(cfg):
    return f"[{cfg['slug']}-spawns]"


def _origin_maps(cfg, tbls):
    """Partition an item's DIRECT world REFRs by origin so each fixed-spawn marker
    can be broken down by type. Returns (world_refs, static_item):
      world_refs  : set(int) of REFRs placed via the world_spawns LPI list(s)
                    (loose spawns that roll the world-spawn chance, e.g. raw eggs).
      static_item : {int(refr): item FULL name} for REFRs placed straight from an
                    item's own ALCH/MISC record (guaranteed 100% static spawns,
                    e.g. cracked eggs).
    Keyed by int FormID so they match `seen`'s instance keys."""
    dr = cfg.get("drop_rates") or {}
    ws = dr.get("world_spawns") or {}
    world_ids = set()
    if ws.get("list_id"):
        world_ids.add(ws["list_id"].upper())
    for x in (ws.get("list_ids") or []):
        world_ids.add(str(x).upper())
    world_refs = set()
    for lv in world_ids:
        for rf, _redid, rsig in tbls["lvli_refs"].get(lv, ()):
            if rsig == "REFR":
                world_refs.add(int(rf, 16))
    static_item = {}
    for rec in cfg["items"]:
        fid = rec["formid"].upper()
        refs = (tbls["misc_refs"].get(fid, []) if rec.get("sig") == "MISC"
                else tbls["alch_refs"].get(fid, []))
        for rf, _redid, rsig in refs:
            if rsig == "REFR":
                static_item.setdefault(int(rf, 16), rec["full"])
    return world_refs, static_item


def _drop_excluded(cfg, tbls, seen):
    """Drop the world placements of any item flagged `exclude_from_fixed_spawns`.

    Some sets carry a companion item that is really a BY-PRODUCT of the main one
    rather than a thing you farm in its own right — e.g. the Cracked Deathclaw
    Egg, which you get out of a nest. It stays in cfg["items"] so the LVLI
    closure, nest yield, drop rates, used_for and vendor data still see it, but
    its own loose world points are removed here so Fixed Spawn Locations lists
    only the real item (and the nests). Mutates `seen` in place."""
    # exclude_refs / exclude_markers: placements the page must not list, each with its
    # reason beside it in the config.
    for inst in [i for i, v in seen.items() if f"{i:06X}" in (cfg.get("exclude_refs") or ())
                 or v[3] in (cfg.get("exclude_markers") or ())]:
        del seen[inst]
    excl = [r for r in cfg["items"] if r.get("exclude_from_fixed_spawns")]
    if not excl:
        return
    drop_types = {r["world_source_type"] for r in excl if r.get("world_source_type")}
    drop_insts = set()                      # legacy: placed via the item's ref column
    for rec in excl:
        fid = rec["formid"].upper()
        refs = (tbls["misc_refs"].get(fid, []) if rec.get("sig") == "MISC"
                else tbls["alch_refs"].get(fid, []))
        for rf, _redid, rsig in refs:
            if rsig == "REFR":
                drop_insts.add(int(rf, 16))
    for inst in [i for i, v in seen.items() if v[4] in drop_types or i in drop_insts]:
        del seen[inst]


def _attach_breakdowns(cfg, tbls, seen, regions_out):
    """When cfg opts in (per_marker_breakdown), attach a per-marker `breakdown`
    list — [{label, count, rate_key, note}] — so the renderer can show how many of
    each source type sit at a marker and each one's %. rate_key is resolved to a %
    at render time from drop_rates ("static" -> 100%), so the numbers can never
    drift from the computed headline rates. Loose-world before loose-static before
    nests, matching the fixed-spawn reading order."""
    if not cfg.get("per_marker_breakdown"):
        return
    from collections import defaultdict
    world_refs, static_item = _origin_maps(cfg, tbls)
    dr = cfg.get("drop_rates") or {}
    ws = dr.get("world_spawns") or {}
    cn = dr.get("containers") or {}
    world_label = ws.get("marker_label") or (cfg["items"][0]["full"])
    nest_label = cn.get("marker_label") or "Nest"
    nest_note = cn.get("marker_yield") or ""

    # source_type -> label for base-placed items (pull-by-base, 100% static spawns).
    static_type_label = {rec.get("world_source_type"): rec["full"]
                         for rec in cfg["items"] if rec.get("world_source_type")}

    def _key_for(inst, stype):
        """The breakdown bucket a placement belongs to, or None when it isn't a
        fixed-spawn source (vendors etc.)."""
        if stype == "nest":
            return ("nest",)
        if stype in static_type_label:              # base-placed item (100% static)
            return ("static", static_type_label[stype])
        if stype == "direct":
            if inst in static_item:                 # legacy: cracked via ref column
                return ("static", static_item[inst])
            return ("world",)                       # world LPI point (50%)
        return None

    tally = defaultdict(lambda: defaultdict(int))   # (region, marker) -> key -> n
    ref_key = {}                                    # ref hex -> bucket key
    for inst, (_x, _y, region, marker, stype) in seen.items():
        key = _key_for(inst, stype)
        if key is None:
            continue
        tally[(region, marker)][key] += 1
        ref_key[f"{int(inst):06X}"] = key

    order = {"world": 0, "static": 1, "nest": 2}
    for reg in regions_out:
        for loc in reg["locations"]:
            t = tally.get((reg["region"], loc["marker"]))
            if not t:
                continue
            rows = []
            for key in sorted(t, key=lambda k: (order.get(k[0], 9), k[1] if len(k) > 1 else "")):
                cnt = t[key]
                if key[0] == "world":
                    rows.append({"label": world_label, "count": cnt,
                                 "rate_key": "world_spawns", "note": ""})
                elif key[0] == "static":
                    rows.append({"label": key[1], "count": cnt,
                                 "rate_key": "static", "note": ""})
                elif key[0] == "nest":
                    rows.append({"label": nest_label, "count": cnt,
                                 "rate_key": "containers", "note": nest_note})
            loc["breakdown"] = rows

            # Name each per-spawn slot after the thing actually standing there —
            # "Deathclaw Nest #2", "Cracked Deathclaw Egg #1" — numbered within its
            # own type so the numbering survives new placements of other types.
            # The renderer falls back to "Spawn N" when a label is blank.
            label_for = {("world",): world_label, ("nest",): nest_label}
            seq = defaultdict(int)
            for sp in loc.get("spawns") or []:
                key = ref_key.get(sp.get("ref", ""))
                if not key:
                    continue
                label = label_for.get(key) or (key[1] if len(key) > 1 else "")
                if not label:
                    continue
                seq[label] += 1
                total_of_type = sum(r["count"] for r in rows if r["label"] == label)
                sp["label"] = f"{label} #{seq[label]}" if total_of_type > 1 else label
                if key[0] == "nest" and nest_note:
                    sp["note"] = nest_note


AUTHORED_PATH = os.path.join(REPO, "data", "junk_spawns", "authored.json")


def _apply_authored(slug, regions_out):
    """Marker directions / photos from data/junk_spawns/authored.json, for a slot the
    previous build did not already fill. {slug: {marker: {image_top, directions, image_bottom}}}"""
    try:
        with open(AUTHORED_PATH, encoding="utf-8") as fh:
            table = json.load(fh).get(slug) or {}
    except FileNotFoundError:
        return
    left = set(table)
    for reg in regions_out:
        for loc in reg["locations"]:
            slots = table.get(loc["marker"])
            if not slots:
                continue
            left.discard(loc["marker"])
            for k, v in slots.items():
                if v and not loc.get(k):
                    loc[k] = v
    if left:
        print(f"  [WARN] {slug}: authored markers not on the page: {sorted(left)}")


GUIDE_EXTRAS = os.path.join(REPO, "data", "farming_guide_extras.json")


def _region_in(name):
    """"the Toxic Valley", "The Mire", "Burning Springs" — as Duchess writes it."""
    return ("the " + name) if name in ("Forest", "Toxic Valley", "Ash Heap",
                                       "Savage Divide", "Cranberry Bog") else name


def _attach_kinds(cfg, tbls, regions_out, cache):
    """cfg["spawn_kinds"]: what each fixed spot gives (Any / Salt / Pepper ...).

    Writes the per-location `breakdown`, the per-region `spawn_counts`,
    `count_lead` and `internal_total`, and returns the page's own counts. A spot
    that matches no kind stops the build, so the kinds always add up to the total."""
    kind = {}
    for k in cfg["spawn_kinds"]:
        rows = list(tbls["lvli_refs"].get(k["list_id"], ()))
        if k.get("formid"):
            rows += list(tbls["alch_refs"].get(k["formid"], ()))
        for rf, _redid, rsig in rows:
            if rsig == "REFR":
                kind[f"{int(rf, 16):06X}"] = k["label"]
    labels = [k["label"] for k in cfg["spawn_kinds"]]

    def _rows(n, noun=""):
        return [{"count": n[x], "label": x + noun} for x in labels if n.get(x)]

    page = {}
    for reg in regions_out:
        rn = {}
        for loc in reg["locations"]:
            ln, inside, outside = {}, {}, {}
            for ref in loc["refs"]:
                if ref not in kind:
                    raise SystemExit(f"{cfg['slug']}: {loc['marker']}: spot {ref} matches no spawn_kinds entry")
                ln[kind[ref]] = ln.get(kind[ref], 0) + 1
                e = cache.get(str(int(ref, 16))) or {}
                side = outside if e.get("space") in (None, internal.APPALACHIA_SPACE) else inside
                side[kind[ref]] = side.get(kind[ref], 0) + 1
            loc["breakdown"] = _rows(ln)
            loc["spot_kinds"] = {ref: kind[ref] for ref in loc["refs"]}   # the maps colour by this
            # Internal = behind a load screen. A place with both is split in two.
            loc["groups"] = [g for g in (
                {"head": "External" if inside else "", "breakdown": _rows(outside)},
                {"head": "Internal", "breakdown": _rows(inside)}) if g["breakdown"]]
            for x, c in ln.items():
                rn[x] = rn.get(x, 0) + c
                page[x] = page.get(x, 0) + c
        reg["spawn_counts"] = _rows(rn, " spawns")
        reg["count_lead"] = f"In {_region_in(reg['region'])}, there are:"
        reg["internal_total"] = internal.internal_total([reg], cache)
    return _rows(page, " spawns")


def _extra_spots(loc, group, counts, cache):
    """Spots the game has in this place that her text doesn't count, each kind split by
    how close it is to a jar her text does cover: "next" (about arm's reach), "close"
    (same room) or "" (somewhere else, so it still needs directions)."""
    pos = {}
    for ref, kind in loc["spot_kinds"].items():
        e = cache.get(str(int(ref, 16))) or {}
        if (e.get("space") not in (None, internal.APPALACHIA_SPACE)) == (group["head"] == "Internal"):
            pos[ref] = (e.get("space"), e.get("x"), e.get("y"), kind)
    out = []
    for b in group["breakdown"]:
        n = b["count"] - counts.get(b["label"], 0)
        if n <= 0:
            continue
        near = []
        for space, x, y, kind in pos.values():
            if kind == b["label"]:
                near.append(min(((((x - q[1]) ** 2 + (y - q[2]) ** 2) ** 0.5, q[3])
                                 for q in pos.values() if q[3] != kind and q[0] == space
                                 and counts.get(q[3])), default=(1e9, "")))
        if counts.get(b["label"]):          # some of this kind are covered: can't tell which
            near = [(1e9, "")] * n
        for d, other in sorted(near):
            how = "next" if d <= 110 else "close" if d <= 550 else ""
            row = next((r for r in out if (r["label"], r["how"], r["near"]) ==
                        (b["label"], how, other if how else "")), None)
            if row:
                row["count"] += 1
            else:
                out.append({"label": b["label"], "count": 1, "how": how, "near": other if how else ""})
    return out


def _apply_walks(cfg, regions_out, cache):
    """Duchess's own step-by-step text and photos, per place, moved over from Wix.

    data/farming_guide_extras.json -> {slug: {"photo_note", "also": {region: [[place,
    region]]}, "walks": {"Region|Marker": {"ft", "sections": [{"head", "notes",
    "counts", "map", "map_caption", "steps": [{"text"} | {"img"}]}]}}}}
    A section goes on the loc["groups"] entry with the same head ("" = the outside
    part, or the only part). Spots the game has that her text doesn't count are
    listed in `extra`, so nothing is silently left out."""
    with open(GUIDE_EXTRAS, encoding="utf-8") as fh:
        ex = json.load(fh).get(cfg["slug"]) or {}
    base, left = cfg.get("map_base") or ex.get("img") or "", set(ex.get("walks") or {})
    for reg in regions_out:
        if (ex.get("also") or {}).get(reg["region"]):
            reg["also"] = [{"place": p, "region": r, "url": cfg["region_index_base"]
                            + r.lower().replace(" ", "-") + "/"} for p, r in ex["also"][reg["region"]]]
        for loc in reg["locations"]:
            w = (ex.get("walks") or {}).get(f"{reg['region']}|{loc['marker']}")
            if not w:
                continue
            left.discard(f"{reg['region']}|{loc['marker']}")
            reg["photo_note"] = ex.get("photo_note") or ""
            if w.get("ft"):
                loc["fast_travel"] = w["ft"]
            for s in w["sections"]:
                g = next((g for g in loc["groups"] if s["head"] and g["head"] == s["head"]), None) \
                    or loc["groups"][0]
                g["notes"] = s.get("notes") or []
                g["map"], g["map_caption"] = base + s["map"], s.get("map_caption") or ""
                g["steps"] = [{"img": base + x["img"]} if x.get("img") else x for x in s["steps"]]
                g["extra"] = _extra_spots(loc, g, s["counts"], cache)
                short = {k: n for k, n in s["counts"].items()
                         if n > next((b["count"] for b in g["breakdown"] if b["label"] == k), 0)}
                if short:
                    print(f"  [WARN] {cfg['slug']}: {loc['marker']}: her guide counts more {short}")
    if left:
        print(f"  [WARN] {cfg['slug']}: walks for places not on the page: {sorted(left)}")


def _apply_guide_extras(cfg, regions_out):
    """Directions, photos and grouped spots from data/farming_guide_extras.json.

    {slug: {"img": folder, "spots": {"Region|Marker": {getting_there, map, item,
    groups: [[ref, ...]], spawns: {ref: {directions, map, item}}}}}}
    Marker names are the ones the page shows. The file always wins, so a page can be
    rebuilt from scratch. A group is several spots in one photo: they become one block,
    "Cream #1 to #4". A spawn can also have "entrance": file (the way in, shown before the
    item), "way": [[file, caption], ...] (more photos of the way there, after the entrance) and "more": [[file, caption], ...] (close-ups, shown after it).
    Returns the slug's entry."""
    try:
        with open(GUIDE_EXTRAS, encoding="utf-8") as fh:
            ex = json.load(fh).get(cfg["slug"]) or {}
    except FileNotFoundError:
        return {}
    base = cfg.get("map_base") or ex.get("img") or ""
    img = lambda f: f if not f or f.startswith("/") else base + f  # "/..." = a photo another page already hosts
    left = set(ex.get("spots") or {})
    for reg in regions_out:
        for loc in reg["locations"]:
            where = f"{reg['region']}|{loc['marker']}"
            t = (ex.get("spots") or {}).get(where)
            if not t:
                continue
            left.discard(where)
            for k, v in (("directions", t.get("getting_there")), ("image_top", img(t.get("map"))),
                         ("image_bottom", img(t.get("item")))):
                if v:
                    loc[k] = v
            own = [s for s in loc["spawns"]
                   if s.get("source_type") in (cfg.get("fixed_sources") or (s.get("source_type"),))]
            nums = {s["ref"]: i for i, s in enumerate(own, 1)}
            for s in own:
                if len(own) > 1 and not s.get("label"):
                    s["label"] = f"{cfg['name']} #{nums[s['ref']]}"
            for ref, s in (t.get("spawns") or {}).items():
                sp = next((x for x in own if x["ref"] == ref), None)
                if not sp:
                    print(f"  [WARN] {cfg['slug']}: {where}: spot {ref} is not in the game data")
                    continue
                for k, v in (("directions", s.get("directions")), ("image_top", img(s.get("map"))),
                             ("image_bottom", img(s.get("item"))),
                             ("image_entrance", img(s.get("entrance"))),
                             ("images_way", [{"url": img(f), "caption": c} for f, c in s.get("way") or []]),
                             ("images_more", [{"url": img(f), "caption": c} for f, c in s.get("more") or []])):
                    if v:
                        sp[k] = v
            for grp in t.get("groups") or []:
                mem = [s for s in own if s["ref"] in grp]
                if len(mem) < 2:
                    continue
                n = sorted(nums[s["ref"]] for s in mem)
                head = next((s for s in mem if s["ref"] == grp[0]), mem[0])
                head["label"] = f"{cfg['name']} #{n[0]} to #{n[-1]}"
                head["refs"] = [s["ref"] for s in mem]
                loc["spawns"] = [s for s in loc["spawns"] if s is head or s not in mem]
    if left:
        print(f"  [WARN] {cfg['slug']}: extras for places not on the page: {sorted(left)}")
    return ex


def _attach_source_labels(cfg, regions_out):
    """cfg["source_labels"] {source_type: [one, many]}: names every spot after what is there
    ("Beehive #3"), writes each place's `breakdown`, and returns the page's own counts.

    cfg["group_within"] {source_type: units}: spots of that type closer together than this
    share one photo block, "Beehive #1 to #7", with every spot in its `refs`. A spot with
    its own photo or directions stays on its own. Runs after _apply_guide_extras, so photo
    groups made by hand are kept."""
    names, page = cfg["source_labels"], {}
    many = lambda k, n: names[k][0 if n == 1 else 1]
    for loc in [l for r in regions_out for l in r["locations"]]:
        blocks = {}
        for s in loc["spawns"]:
            blocks.setdefault(s["source_type"], []).append(s)
        unknown = set(blocks) - set(names)
        if unknown:
            raise SystemExit(f"{cfg['slug']}: {loc['marker']}: no source_labels entry for {sorted(unknown)}")
        out, rows = [], []
        for k in [k for k in names if k in blocks]:
            sps, limit = blocks[k], (cfg.get("group_within") or {}).get(k)
            if limit:
                groups = []
                for s in sps:
                    own = any(s.get(f) for f in ("image_top", "image_bottom", "directions", "refs"))
                    near = [] if own else [g for g in groups if not g[0] and any(
                        ((s["coords"][0] - o["coords"][0]) ** 2
                         + (s["coords"][1] - o["coords"][1]) ** 2) ** 0.5 <= limit for o in g[1])]
                    groups = [g for g in groups if g not in near] + [
                        (own, [o for g in near for o in g[1]] + [s])]
                sps = []
                for _own, g in sorted(groups, key=lambda g: min(o["ref"] for o in g[1])):
                    g.sort(key=lambda o: o["ref"])
                    if len(g) > 1:
                        g[0]["refs"] = [o["ref"] for o in g]
                    sps.append(g[0])
            total, n = sum(len(s.get("refs") or [1]) for s in sps), 0
            for s in sps:
                size = len(s.get("refs") or [1])
                s["label"] = names[k][0] + ("" if total == 1 else f" #{n + 1}" if size == 1
                                            else f" #{n + 1} to #{n + size}")
                if (cfg.get("source_notes") or {}).get(k):
                    s["note"] = cfg["source_notes"][k]
                n += size
            out += sps
            page[k] = page.get(k, 0) + total
            rows.append({"label": many(k, total), "count": total, "rate_key": "static", "note": ""})
        loc["spawns"], loc["breakdown"] = out, rows
    return [{"count": page[k], "label": many(k, page[k])} for k in names if page.get(k)]


def _counts_by_item(cfg, tbls, seen):
    """[{count, label}] per item of a multi-item set, fixed spawns only."""
    _world, static_item = _origin_maps(cfg, tbls)
    n = {}
    for inst, v in seen.items():
        if v[4] == "direct" and v[2] in ALL_REGIONS and inst in static_item:
            n[static_item[inst]] = n.get(static_item[inst], 0) + 1
    return [{"count": n[r["full"]], "label": r["full"] + ("" if n[r["full"]] == 1 else "s")}
            for r in cfg["items"] if n.get(r["full"])]


def _farming_tips(cfg, channel):
    """cfg["farming_tips"] with a `perk_cards` block resolved from game data.

    The config says WHICH perks apply to this item (a food/chem/spoilage call,
    which is ours to make). Everything ABOUT each card — its SPECIAL, min level,
    rank count and per-rank magnitude — belongs to Bethesda and is read from
    PCRD/SPEL at build time; see perk_ranks.py, including why the challenge
    formlists are NOT a second opinion on SPECIAL. The renderer prints what
    arrives here and must not carry a SPECIAL name or a percentage of its own.
    """
    ft = cfg.get("farming_tips")
    if not ft:
        return ft

    slugs = []
    if ft.get("good_with_salt"):
        slugs.append("good_with_salt")
    for key in ("yield_perk", "weight_perk"):
        slug = ft.get(key)
        if slug:
            slugs.append(slug)

    resolved = perk_ranks.cards(slugs, channel) if slugs else {}

    # The Refrigerated backpack mod is not a perk card, but it is the same rule:
    # the page used to say "slows food spoilage while equipped" with no number
    # while the number sat in the ENCH record. Only perishables care.
    refrigerated = perk_ranks.refrigerated_mod(channel) if ft.get("spoils") else None

    if not resolved and not refrigerated:
        return ft

    out = dict(ft)
    if resolved:
        out["perk_cards"] = resolved
    if refrigerated:
        out["refrigerated"] = refrigerated
    return out


def build_one(cfg, tbls, geo, cur, cache, db_ok, generated, dist_dir, channel="live"):
    slug = cfg["slug"]
    path = os.path.join(dist_dir, f"{slug}_spawns.json")
    keep = ebuild.load_existing(path)

    # Marker renames are display-only, but the existing dist saves hand-authored
    # photos/directions under the NEW marker name while group_regions rebuilds
    # markers under Mappalachia's ORIGINAL name. Alias the saved slots back to the
    # original name so preservation (marker-level AND per-spawn, both nested under
    # the marker key) still matches. The visible rename is applied after breakdowns.
    renames = cfg.get("marker_renames") or {}
    if renames:
        new_to_old = {new: old for old, new in renames.items()}
        for (reg, mk), val in list(keep.items()):
            if mk in new_to_old:
                keep.setdefault((reg, new_to_old[mk]), val)

    # A nest is only its own source on a page about what lives in it (the config
    # declares the label). Everywhere else it is an ordinary container whose loot can
    # roll the item — a shared pool, so never a fixed spawn. See make_farming_classify.
    nest_label = ((cfg.get("drop_rates") or {}).get("containers") or {}).get("marker_label")
    classifier = make_farming_classify(nests=bool(nest_label))

    src = esources.get_sources(cfg["items"], tbls, classifier,
                               extra_world_bases=cfg.get("extra_world_bases"),
                               placed_sigs=esources.PLACED_SIGS_FLORA,
                               place_item_bases=cfg.get("place_item_bases", False))
    if cfg.get("fixed_only"):
        # Junk items: a beer bottle can roll in thousands of containers and bodies.
        # Those are the Containers / Creatures rate lists; only the direct and chance
        # points are places, so nothing else is resolved (or cached).
        src["placed_bases"] = {}
    seen, lists_n = ebuild.resolve_placements(src, geo, cur, cache, db_ok)
    _drop_excluded(cfg, tbls, seen)
    # exclude_sources: source types this page shows somewhere else (Honeycomb: the Honey
    # Beasts have their own block, honeycomb_honey_beast.py).
    for inst in [i for i, v in seen.items() if v[4] in (cfg.get("exclude_sources") or ())]:
        del seen[inst]
    # region_overrides: {marker: region} for one page, reason beside it in the config.
    for inst, v in list(seen.items()):
        if v[3] in (cfg.get("region_overrides") or {}):
            seen[inst] = (v[0], v[1], cfg["region_overrides"][v[3]], v[3], v[4])
    # spot_places: {ref: (region, marker)} for one page, reason beside it in the config.
    for ref, (reg_, mk_) in (cfg.get("spot_places") or {}).items():
        v = seen.get(int(ref, 16))
        if v:
            seen[int(ref, 16)] = (v[0], v[1], reg_, mk_, v[4])
    # Marker + per-spawn order follow the written guide's walking route where
    # data/spawn_route_order.tsv declares one; everything else keeps the mechanical
    # A-Z / ref order and falls in behind it.
    route = route_order.load(cfg["slug"])
    regions_out, src_totals, unresolved, total, placements = ebuild.group_regions(
        seen, ALL_REGIONS, keep, route=route)
    # Shared-loot-pool points held back by group_regions — names only (see group_chance).
    chance_spawns = ebuild.group_chance(seen, ALL_REGIONS)
    _apply_authored(cfg["slug"], regions_out)
    _attach_breakdowns(cfg, tbls, seen, regions_out)
    if cfg.get("junk"):
        # Several items on one page: keep each item's slots together, in number order.
        for reg in regions_out:
            for loc in reg["locations"]:
                loc["spawns"].sort(key=lambda s: (s["label"].rpartition(" #")[0] or s["label"],
                                                  int(s["label"].rpartition(" #")[2])
                                                  if " #" in s["label"] else 0))

    # Marker renames (display-only) — applied after breakdowns, which key on the
    # original Mappalachia marker name via `seen`. Re-sort each region so the
    # renamed marker lands in alphabetical order.
    if renames:
        for reg in regions_out:
            for loc in reg["locations"]:
                if loc["marker"] in renames:
                    loc["marker"] = renames[loc["marker"]]
            if not route["markers"].get(reg["region"]):      # a walked route keeps its order
                reg["locations"].sort(key=lambda l: l["marker"].lower())

    extras = _apply_guide_extras(cfg, regions_out)
    source_counts = _attach_source_labels(cfg, regions_out) if cfg.get("source_labels") else None

    # Events & Activities — event/activity reward ROOTS in the closure (§9k):
    # keyword pass + QUEST reward registry, with nested loot-bag sub-lists
    # collapsed into their outer event/activity root (c2p). Raw {list_id, edid,
    # name, type} here; the chained per-root rate is computed later by
    # build_farming_used_for.py (rng76). Empty = renderer shows the empty-state.
    events_activities = eevents.detect(src["lvli_closure"], tbls["parent_edid"],
                                       c2p=tbls["c2p"])
    # Hand-authored extras (e.g. the Liebowitz quest hand-in) have no reward-list
    # edge, so they're typed in the config and appended here. `manual: True`
    # keeps them through resolve_event_rates (build_farming_used_for.py).
    for ex in (cfg.get("events_activities_extra") or []):
        events_activities.append(dict(ex))

    doc = {
        "_meta": {"generated": generated, "source": _source_tag(cfg),
                  "lists_in_closure": lists_n,
                  "source_totals": src_totals,
                  "unresolved": unresolved},
        "set": slug,
        "name": cfg["name"],
        "page_title": cfg["page_title"],
        "blurb": cfg["blurb"],
        "drop_rates": cfg.get("drop_rates"),
        "farming_tips": _farming_tips(cfg, channel),
        "used_for": cfg.get("used_for"),
        "additional_expands": cfg.get("additional_expands"),
        "info_notes": cfg.get("info_notes"),
        "gallery": extras.get("gallery") or cfg.get("gallery"),
        "random_encounters": cfg.get("random_encounters"),
        "events_activities": events_activities,
        "regions": regions_out,
        "chance_spawns": chance_spawns,
    }
    # Per-page display knobs (Sugar Bombs): which source types are fixed spawns,
    # and region page as pinned root. (Walking-route order lives in
    # data/spawn_route_order.tsv.)
    for k in ("fixed_sources", "region_root", "maps_expand"):
        if cfg.get(k):
            doc[k] = cfg[k]
    if extras.get("tips") and doc["farming_tips"]:
        doc["farming_tips"] = dict(doc["farming_tips"], tips=extras["tips"])
    for k in ("fixed_note", "credits"):
        if extras.get(k):
            doc[k] = extras[k]
    if not cfg.get("fixed_sources"):       # the page counts only some spawn types there
        internal.stamp(doc, regions_out, cache)
    if cfg.get("count_by_item"):
        doc["fixed_counts"] = _counts_by_item(cfg, tbls, seen)
    if source_counts:
        doc["fixed_counts"] = source_counts
    if cfg.get("spawn_kinds"):
        doc["fixed_counts"] = _attach_kinds(cfg, tbls, regions_out, cache)
        doc["spawn_kinds_note"] = cfg.get("spawn_kinds_note")
        doc["breakdown_style"] = "list"
        _apply_walks(cfg, regions_out, cache)
    if cfg.get("compact_dense") and placements > ebuild.DENSE_PAGE:
        # Over 250 spawns: one photo / directions slot per location, not per spawn.
        ebuild.compact_spawns(regions_out)
    # Region-map link fields (map_base / map_ext / map_regions / full_map). They are
    # set in the item's config, or stamped later by add_spawn_map_base.py. Either way
    # a rebuild must carry them over — they used to be dropped here on every patch
    # build, which silently removed the "View {Region} spawn map" links from the page.
    prev_top = {}
    try:
        prev_top = json.load(open(path, encoding="utf-8"))
    except Exception:
        pass
    for k in ("map_base", "map_ext", "map_regions", "full_map", "interior_maps"):
        v = cfg.get(k, prev_top.get(k))
        if v:
            doc[k] = v
    os.makedirs(dist_dir, exist_ok=True)
    json.dump(doc, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    extra = f"  [{sum(unresolved.values())} unresolved]" if unresolved else ""
    print(f"  {os.path.basename(path):<46} {total:>4} locations / "
          f"{placements:>5} placements{extra}")
    return path


def run_item(cfg, pts=False):
    """Build one item's spawn JSON. Manages its own geo cache and DB connection."""
    slug = cfg["slug"]
    prefix = _log_prefix(cfg)
    cache_path = _geo_cache_path(slug)

    tsv_root = os.path.join(REPO, "tsv", "pts") if pts else None
    dist_dir = (os.path.join(REPO, "dist", "pts", "farming_spawns") if pts
                else os.path.join(REPO, "dist", "farming_spawns"))

    tbls = esources.load_tables(tsv_root)
    db_ok = os.path.exists(MAPPALACHIA_DB)
    geo = con = cur = None
    cache = ebuild.load_cache(cache_path)

    if db_ok:
        geo = Geo(MAPPALACHIA_DB)
        con = sqlite3.connect(MAPPALACHIA_DB); cur = con.cursor()
        print(f"{prefix} Mappalachia DB found — resolving placements and refreshing geo cache.")
    elif cache:
        print(f"{prefix} No DB — rebuilding from committed geo cache ({len(cache)} placements).")
    else:
        print(f"{prefix} No Mappalachia DB and no geo cache — cannot build. "
              f"Run once locally with MAPPALACHIA_DB set to seed "
              f"data/farming_spawns/geo_cache_{_slug_key(slug)}.json.")
        return

    generated = datetime.date.today().isoformat()
    build_one(cfg, tbls, geo, cur, cache, db_ok, generated, dist_dir,
              channel="pts" if pts else "live")

    if db_ok:
        ebuild.save_cache(cache, cache_path)
        print(f"{prefix} geo cache saved ({len(cache)} placements) for DB-free CI rebuilds.")
    if con:
        con.close()


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Build Farming Spawn Locations JSON (config-driven)")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--item", metavar="SLUG",
                       help="Build one item by slug (e.g. cream, deathclaw-egg)")
    group.add_argument("--all", action="store_true",
                       help="Build every item defined in farming_spawns_config.ALL_SETS")
    parser.add_argument("--pts", action="store_true",
                        help="Build from PTS data (tsv/pts/) into dist/pts/farming_spawns/")
    args = parser.parse_args(argv)

    if args.all:
        for cfg in ALL_SETS:
            run_item(cfg, pts=args.pts)
        # Prune only on --all. run_item() builds a single slug, so pruning inside
        # it would delete every other item on a one-item run.
        dist_dir = os.path.join(REPO, "dist", "pts" if args.pts else "", "farming_spawns")
        # meat-<slug>_spawns.json share this folder but are written by
        # build_meat_guide_docs.py (the meat guide pages), not by this builder —
        # never prune them, or every CI run deletes all 31 meat pages.
        meat_docs = [n for n in os.listdir(os.path.normpath(dist_dir))
                     if n.startswith("meat-") and n.endswith("_spawns.json")] \
            if os.path.isdir(os.path.normpath(dist_dir)) else []
        # Same for the docs other builders write into this folder: the combined plant
        # pages (build_plant_combo_guides.py) and the Pre-War Food page
        # (build_pre_war_food_guide.py). Those builders read their previous doc back to
        # keep hand-authored photos/directions, so deleting it here would lose them.
        if os.path.isdir(os.path.normpath(dist_dir)):
            meat_docs += [n for n in os.listdir(os.path.normpath(dist_dir))
                          if n.endswith("_spawns.json")
                          and (n.startswith("plant-") or n == "pre-war-food_spawns.json")]
            # The enemy pages (build_npc_spawn_guides.py -> npc-*) and the cryptid
            # pages (build_cryptid_guide_docs.py -> cryptid-*) live here too. Leaving
            # them off this list is what wiped all 22 NPC spawn page docs.
            meat_docs += [n for n in os.listdir(os.path.normpath(dist_dir))
                          if n.endswith("_spawns.json")
                          and n.startswith(("npc-", "cryptid-", "nuka-", "insect-"))]
            # Same again for the terminal pages (build_terminal_locations.py ->
            # level-<N>-terminals) and the two written pages (layout "blocks"). The
            # terminal docs were missing here and all four live ones got wiped (23 Dec 2026).
            meat_docs += [n for n in os.listdir(os.path.normpath(dist_dir))
                          if (n.startswith("level-") and n.endswith("-terminals_spawns.json"))
                          or n in ("fossilised-scorched_spawns.json",
                                   "gleaming-depths-reward-cache_spawns.json")]
        # And the one-page-per-food docs (build_pre_war_food_guide.py). Not being here wiped
        # the interior map cards on Blamco, Dandy Boy Apples and Pie (27 Dec 2026).
        if os.path.isdir(os.path.normpath(dist_dir)):
            meat_docs.append("pre_war_food_pages.json")
            for n in os.listdir(os.path.normpath(dist_dir)):
                if n.endswith("_spawns.json") and n not in meat_docs:
                    with open(os.path.join(dist_dir, n), encoding="utf-8") as fh:
                        if '"render_pre_war_food_maps.py"' in fh.read():   # its own_map_renderer
                            meat_docs.append(n)
        prune_outputs(os.path.normpath(dist_dir),
                      [c["slug"] + "_spawns" for c in ALL_SETS],
                      tag="[farming_spawns]", also_keep=tuple(meat_docs))
    else:
        cfg = SETS_BY_SLUG.get(args.item)
        if cfg is None:
            valid = ", ".join(sorted(SETS_BY_SLUG))
            parser.error(f"Unknown item slug '{args.item}'. Valid slugs: {valid}")
        run_item(cfg, pts=args.pts)


if __name__ == "__main__":
    main()
