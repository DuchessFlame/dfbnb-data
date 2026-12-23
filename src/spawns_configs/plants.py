#!/usr/bin/env python3
r"""
spawns_configs.plants — the Farming PLANTS family driver (BNB, /bnb/farming/plants/).

Plants are HARVESTABLE FLORA, not creatures and not an ALCH/LVLI item closure, so this
driver seeds each page from the game's FLOR export (one FLOR record per placeable flora
base) and resolves WHERE that flora grows straight from the Mappalachia DB. It reuses the
shared spawn primitives from spawns_configs.cryptids (geo resolve, _record, group_regions,
label_spawns, attach_breakdowns, used_for) and the two-tier "guaranteed vs weighted"
model — but with a plant-appropriate tiering (see plants_tier):

  Fixed Spawn Locations   — GUARANTEED points: directly-placed flora REFRs (static, always
                            there) + Mappalachia NPC-table flora points whose spawnWeight
                            >= 1.0 AND that are the sole occupant of the point's pool.
  Chance to Spawn Locations — WEIGHTED points: shared/weighted Mappalachia spawn-pool points
                            (real % chance from spawnWeight). NO 100-fixed-spawn cap — every
                            placement the DB returns is resolved (spawn-guide, per request).

Placement resolution runs TWO passes, deduped by instanceFormID:
  1. NPC-name pass (PRIMARY)  — Mappalachia NPC table joined to Position by the flora's
     display name(s) (npcName), carrying spawnWeight + shared-pool tiering.
  2. Static-base pass (FALLBACK) — Position rows whose referenceFormID is one of the flora's
     own FLOR base FormIDs (directly placed flora the NPC table doesn't carry). Guaranteed.

ROSTER IS GENERATIVE. The page list comes from guide_index.tsv (the 43 committed
`bnb-sc-farming-plants-*` sub-cards → slug / title / guide URL), and each plant's flora
records are matched from the FLOR export by EDID/FULL tokens. The ALIASES table below only
carries the handful of editorial names that don't auto-resolve (Glowing Resin = Sap, Lure
Weed = Angler Plant, Prickeye = Slipper Cactus, the *-Blossom wild variants, …). New FLOR
records for an existing plant are picked up automatically.

Naming convention (shared with meat + insects): each plant is a sub-category CARD named by
the plant; the guide PAGE sits under it at /bnb/farming/plants/<slug>/<slug>-guide/, titled
"{name} Location Guide" (both read from guide_index.tsv, never hand-constructed).

Output: dist/plants.json (hub) + dist/plants/<slug>.json per page. Geo caches under
data/plant_spawns/<slug>.json so CI (no Mappalachia DB) reproduces the spawns.

Usage:
    python src/build_spawns.py plants [--pts] [slug ...]
"""

import os, re, csv, sys, sqlite3, datetime
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
REPO = os.path.dirname(SRC)
if SRC not in sys.path:
    sys.path.insert(0, SRC)

import tsv_source
from spawns_engine.geo import Geo
from spawns_engine import build as ebuild
from spawns_engine import route_order
from spawns_configs import cryptids as C
from prune_outputs import prune_outputs

DIST = os.path.join(REPO, "dist")
URL_BASE = "/bnb/farming/plants/"

# Fixed-spawn count gate (per request). A plant with a TOTAL of <= FIXED_SPAWN_FULL_MAX
# fixed spawn placements renders the FULL page; > FIXED_SPAWN_FULL_MAX renders only a
# "Coming soon" card until the breakdown is finalised. Boundary: exactly 100 = full,
# 101 = coming-soon. Stamped into each doc as `render_mode` so DB rebuilds auto-apply
# the same rule and the renderer never has to guess (it also recomputes from
# total_placements as a fallback for older JSON that predates this flag).
FIXED_SPAWN_FULL_MAX = 100
GUIDE_INDEX = os.path.join(REPO, "tsv", "guide_index.tsv")
MAPPALACHIA_DB = os.environ.get("MAPPALACHIA_DB", C.MAPPALACHIA_DB)
APPALACHIA_SPACE = C.APPALACHIA_SPACE
ALL_REGIONS = C.ALL_REGIONS
SOURCE_TAG = ("Game-file exports (FLOR/NPC) + challenges.json + Mappalachia "
              "Position/Entity (cached for CI)")

# ── editorial name → flora aliases ────────────────────────────────────────────
# Only the plants whose site name doesn't auto-match a FLOR EDID/FULL. Each entry:
#   edid        include EDID stems (normalised, digit-agnostic contains-match)
#   exclude     EDID stems to reject (keeps base vs wild/blossom/diseased separate)
#   mappalachia npcName candidate strings for the Mappalachia NPC-table pass
# A plant with no entry uses its singularised title as the EDID token and its title
# as the npcName candidate. FLOR FULL-name exact match is always tried too.
ALIASES = {
    "carrot":               {"edid": ["carrot"], "exclude": ["wildcarrot"]},
    "wild-carrot-flower":    {"edid": ["wildcarrotflower"], "mappalachia": ["Wild Carrot Flower"]},
    "gourd":                {"edid": ["gourd"], "exclude": ["wildgourd"]},
    "gourd-blossom":         {"edid": ["wildgourdvine", "wildgourdflower"],
                              "mappalachia": ["Wild Gourd Blossom", "Gourd Blossom"]},
    "melon":                {"edid": ["melon"], "exclude": ["wildmelon", "gswildmelon"]},
    "melon-blossom":         {"edid": ["wildmelonvine"], "exclude": ["gswild"],
                              "mappalachia": ["Wild Melon Blossom", "Melon Blossom"]},
    "tato":                 {"edid": ["tato"], "exclude": ["wildtato"]},
    "tato-blossom":          {"edid": ["wildtatoplant"],
                              "mappalachia": ["Wild Tato Blossom", "Tato Blossom"]},
    "prickeye":             {"edid": ["slippercactus"], "exclude": ["pepper"],
                              "mappalachia": ["Prickeye"]},
    "snaptail-reed":         {"edid": ["snaptail"], "exclude": ["florarad"],
                              "mappalachia": ["Snaptail"]},
    "starlight-berries":     {"edid": ["starlightcreeper"], "exclude": ["florarad"],
                              "mappalachia": ["Starlight Creeper", "Starlight Berry"]},
    "soot-flower":           {"edid": ["sootflower"], "exclude": ["toxicsoot"]},
    "toxic-soot-flower":     {"edid": ["toxicsootflower"], "mappalachia": ["Toxic Soot Flower"]},
    "cranberries":          {"edid": ["cranberry"], "exclude": ["diseased"]},
    "diseased-cranberries":  {"edid": ["diseased"], "mappalachia": ["Diseased Cranberry"]},
    "blackberries":         {"edid": ["blackberry"], "exclude": ["florarad"]},
    "firecracker-berries":   {"edid": ["firecracker"]},
    "mega-sloth-mushroom":   {"edid": ["fungusmegasloth", "megasloth"]},
    "mutated-fern":          {"edid": ["fern"]},
    "glowing-fungus":        {"edid": ["fungusglowing", "glowingfungus"]},
    "brain-fungus":          {"edid": ["fungusbrain", "brainfungus"]},
    # FloraGutShroom01_1 is the unnamed copy in the eyes of the Cultist Mothman skulls.
    # It gives nothing when picked (no Produce), so those 24 are not spawns.
    "gut-shroom":            {"edid": ["gutshroom"], "exclude": ["floragutshroom011"]},
    "strangler-bloom":       {"edid": ["stranglerbloom"], "mappalachia": ["Strangler Bloom"]},
    "strangler-pod":         {"edid": ["stranglerpod"], "mappalachia": ["Strangler Pod"]},
    "glowing-resin":         {"edid": ["florasap"], "mappalachia": ["Glowing Resin"]},
    "lure-weed":             {"edid": ["anglerplant"], "mappalachia": ["Lure Weed"]},
    "silt-bean":             {"edid": ["siltbean"]},
    # FloraRadGinseng01 (Nuka Root) gives Raw Violet Flux, not Ginseng Root. Two are
    # placed by hand in Arktos Pharma, so it must not seed this page (22 Dec 2026).
    "ginseng-root":          {"edid": ["ginseng"], "exclude": ["nuka", "florarad"]},
    "ash-rose":              {"edid": ["ashrose"], "exclude": ["radrose"]},
    "firecap":               {"edid": ["firecap"], "exclude": ["florarad"]},
}


# FLOR EDID stems that mark a record as NOT a live harvestable node. The game
# places a depleted "…_Harvested" model at (and around) many flora points — it has
# an empty FULL name, yields nothing when interacted with, and is environmental
# dressing, not a spawn the player can pick. Counting its Position REFRs as
# guaranteed fixed spawns is the silt-bean over-count bug: silt bean's only bases
# are UseLPI_FloraSiltBean01/02 + their _Harvested twins, so the harvested
# placements roughly DOUBLE the count (verified generally on the committed caches:
# glowing-fungus 150 -> 100, corn 112 -> 91 once harvested bases are dropped).
# These are Leveled-Placed-Item depleted variants ("the LPI ones"), never true
# FLOR harvest nodes — exclude them from the seed for EVERY plant.
_DEPLETED_STEMS = ("harvested",)


def _is_depleted(edid):
    e = _norm(edid)
    return any(stem in e for stem in _DEPLETED_STEMS)


def _norm(s):
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def _sing(n):
    return re.sub(r"ies$", "y", n) if n.endswith("ies") else re.sub(r"s$", "", n)


# ── roster (from guide_index.tsv — the committed site structure) ──────────────
def load_roster():
    """Return [{slug, name, url}] for every plant sub-card in guide_index.tsv, with
    the child guide page's URL (…/<slug>/<slug>-guide/). Generative: the roster is
    exactly what the site publishes, never a second hand-list to keep in sync."""
    by_id, subs = {}, []
    with open(GUIDE_INDEX, encoding="utf-8") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            by_id[r["id"]] = r
            if r.get("parentId") == "bnb-tc-farming-plants" and r.get("nodeType") == "sub":
                subs.append(r)
    roster = []
    for r in subs:
        slug = r["slug"]
        # the child guide page (nodeType=page) carries the real content URL
        page = next((p for p in by_id.values()
                     if p.get("parentId") == r["id"] and p.get("nodeType") == "page"), None)
        url = (page or {}).get("url") or f"{URL_BASE}{slug}/{slug}-guide/"
        roster.append({"slug": slug, "name": r["title"], "url": url})
    roster.sort(key=lambda p: p["name"].lower())
    return roster


# ── flora resolution (FLOR export) ────────────────────────────────────────────
def load_flor(tsv_root=None):
    root = tsv_root or os.path.join(REPO, "tsv")
    path = tsv_source.newest(os.path.join(root, "FLOR_Export_*.tsv"), required=False)
    rows = []
    if path:
        with open(path, encoding="utf-8", errors="replace") as f:
            rows = list(csv.DictReader(f, delimiter="\t"))
    return rows, path


def resolve_flora(slug, name, flor):
    """Match a plant to its FLOR base records → (flora[list of {form_id,edid,full}],
    mappalachia_names[list]). EDID/FULL token match with per-plant ALIASES."""
    cfg = ALIASES.get(slug, {})
    inc = cfg.get("edid") or [_sing(_norm(name))]
    exc = cfg.get("exclude") or []
    mapp = list(cfg.get("mappalachia") or [name])
    names = {_norm(n) for n in mapp} | {_norm(name)}
    flora = []
    for r in flor:
        edid = r.get("FLOR_EDID", "")
        full = r.get("FLOR_FULL", "")
        if _is_depleted(edid):        # drop "…_Harvested" depleted-state models
            continue
        e, fu = _norm(edid), _norm(full)
        if (any(t in e for t in inc) or (fu and fu in names)) \
                and not any(x in e for x in exc):
            flora.append({"form_id": (r.get("FLOR_FormID") or "").upper(),
                          "edid": edid, "full": full})
    # widen npcName candidates with the clean FULL names we actually matched
    for fr in flora:
        clean = re.sub(r"\b(plant|planter|vine|bush)\b", "", fr["full"], flags=re.I).strip()
        for cand in (fr["full"], clean):
            if cand and cand not in mapp:
                mapp.append(cand)
    return flora, mapp


# ── placement passes ──────────────────────────────────────────────────────────
def _npc_pass(mapp_names, slug, cur, geo, cache, seen, pool_size):
    """PRIMARY: Mappalachia NPC-table flora points (npcName join Position), carrying
    spawnWeight + shared-pool flag for two-tier routing."""
    for nm in mapp_names:
        q = ("SELECT n.instanceFormID, n.spaceFormID, p.x, p.y, n.spawnWeight "
             "FROM NPC n JOIN Position p "
             "ON p.instanceFormID = n.instanceFormID AND p.spaceFormID = n.spaceFormID "
             "WHERE n.npcName = ?")
        for inst, space, x, y, sw in cur.execute(q, (nm,)):
            if inst in seen[slug]:
                continue
            region, marker, _ = geo.resolve(space, x, y)
            shared = (pool_size.get(inst, 1) or 1) > 1
            C._record(cache, seen, slug, inst, space, None, x, y, region, marker,
                      "spawn", weight=sw, shared=shared)


def _static_pass(flora_ids, slug, cur, geo, cache, seen):
    """FALLBACK: directly-placed flora REFRs (Position by FLOR base FormID). These are
    always-there flora → guaranteed static fixed spawns."""
    base_ints = [int(fid, 16) for fid in flora_ids if fid]
    if not base_ints:
        return
    for x, y, z, inst, space, ref in ebuild.pull_by_base(cur, base_ints):
        if inst in seen[slug]:
            continue
        region, marker, _ = geo.resolve(space, x, y)
        C._record(cache, seen, slug, inst, space, ref, x, y, region, marker, "static")


# LVLI editorID (lowercased) -> LVLI FormID, filled from the Mappalachia DB in run().
# Empty in CI, where the cache-only rebuild is used instead.
LPI_INDEX = {}

# LPI_ list FormID (int) -> set of entry FormIDs (8-hex upper), from the LVLI
# Entries export. Filled in run(); empty when the export is missing.
LPI_CONTENTS = {}

# LPI_ list editorID (lowercased) -> FormID from the same export. Stands in for
# LPI_INDEX when there is no Mappalachia DB, so a CI rebuild keeps leveled-placed
# points whose list also holds a nuked or picked version of the plant (Ginseng).
LPI_NAMES = {}


def load_lpi_contents(channel="live"):
    """Every `LPI_` leveled list's entries, read from the LVLI Entries export.

    The name pairing in lpi_edid() is the game's usual contract, but not its only
    one: Thistle is placed through `LPI_TrapFloraThistle`, so `UseLPI_FloraThistle01`
    never finds a list called `LPI_FloraThistle…` and the page shipped with 1 spawn
    instead of 79. A list whose entries are ALL this plant's own flora is dedicated
    to it whatever it is called, so this second index pairs on contents."""
    path = tsv_source.newest("LVLI_Export_*_LVLI_Entries.tsv", channel=channel,
                             required=False)
    out = defaultdict(set)
    if not path:
        return {}
    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
        rd = csv.reader(fh, delimiter="\t")
        head = next(rd, [])
        try:
            i_fid, i_edid, i_ref = (head.index("LVLI_FormID"), head.index("LVLI_EDID"),
                                    head.index("LVLO_Reference"))
        except ValueError:
            return {}
        for row in rd:
            if len(row) <= max(i_fid, i_edid, i_ref):
                continue
            if not row[i_edid].lower().startswith("lpi_"):
                continue
            LPI_NAMES[row[i_edid].lower()] = int(row[i_fid], 16)
            ref = row[i_ref].split(":", 1)[0].strip().upper()
            if ref:
                try:
                    out[int(row[i_fid], 16)].add(ref.zfill(8))
                except ValueError:
                    pass
    return dict(out)


def lpi_by_contents(flora):
    """LPI_ list FormIDs (int) whose every entry is one of `flora`'s own FLORs."""
    own = {str(fr.get("form_id") or "").upper().zfill(8) for fr in flora if fr.get("form_id")}
    if not own:
        return []
    return [fid for fid, refs in LPI_CONTENTS.items() if refs and refs <= own]


def lpi_edid(flor_edid):
    """`UseLPI_FloraBloodLeaf01` -> `lpi_florableedleaf01`-style lookup key.

    A FLOR whose EDID starts with `UseLPI_` is NEVER placed in the world directly.
    The prefix means "this FLOR is used BY a Leveled Placed Item": the world REFR
    points at the LVLI `LPI_<rest>`, whose entries are the plant's own states — the
    normal node, its nuke-zone irradiated twin and the depleted model — chosen by
    condition, not by chance. So the point is always that plant: a guaranteed spawn.

    The pairing is the game's own naming contract, which is why this matches on the
    name instead of guessing from list contents. Case differs in places
    (`UseLPI_FloraFireCap01` pairs with `LPI_FloraFirecap01`), so fold case.
    """
    e = str(flor_edid or "")
    if not e.lower().startswith("uselpi_"):
        return ""
    return ("LPI_" + e[len("UseLPI_"):]).lower()


def load_lpi_index(cur):
    """lowercased LVLI editorID -> LVLI FormID, from Mappalachia's own Entity table.

    Mappalachia indexes the PLACED record, so for UseLPI flora that is the LVLI and
    never the FLOR. Reading the pairing out of Entity keeps this in step with
    whatever DB is on disk and needs no extra export."""
    out = {}
    for fid, edid in cur.execute(
            "SELECT entityFormID, editorID FROM Entity WHERE signature = 'LVLI'"):
        if edid:
            out[str(edid).lower()] = int(fid)
    return out


def _lpi_pass(flora, slug, cur, geo, cache, seen, lpi_index):
    """Flora placed through a Leveled Placed Item (see lpi_edid).

    Without this pass a Position lookup on the FLOR base returns nothing and the
    plant reads as having no spawns AT ALL — which is how 20 of the 43 plant pages
    (bloodleaf, tarberry, firecap, aster, cranberries, prickeye, silt bean, snaptail
    reed …) shipped completely empty while the plants are all over Appalachia. If a
    plant page goes blank again, check here first.

    These are guaranteed points, so they record as `static` exactly like a directly
    placed flora REFR."""
    hits = 0
    # Lists dedicated to this plant by contents, whatever their name (Thistle).
    lvli_ids = list(lpi_by_contents(flora))
    for fr in flora:
        key = lpi_edid(fr.get("edid"))
        if not key or not lpi_index:
            continue
        fid = lpi_index.get(key)
        if fid is not None:
            if fid not in lvli_ids:
                lvli_ids.append(fid)
            continue
        # The numeric suffix does not always survive the pairing: the FLOR is
        # `UseLPI_FloraRhododendron` but the list is `LPI_FloraRhododendron01`. Fall
        # back to a prefix match, which also picks up an 01/02/03 family from a single
        # unnumbered FLOR. Exact is tried first so a numbered FLOR never sweeps in its
        # siblings' lists.
        for k, v in lpi_index.items():
            if k.startswith(key) and v not in lvli_ids:
                lvli_ids.append(v)
    if not lvli_ids:
        return 0
    for x, y, z, inst, space, ref in ebuild.pull_by_base(cur, lvli_ids):
        if inst in seen[slug]:
            continue
        region, marker, _ = geo.resolve(space, x, y)
        C._record(cache, seen, slug, inst, space, ref, x, y, region, marker, "static")
        hits += 1
    return hits


def _rebuild_from_cache(cache, slug, seen, allowed_bases=None):
    """DB absent → reconstruct this plant's placements from the committed geo cache
    (page-scoped keys `<slug>:<inst>`, written by C._record).

    `allowed_bases` (a set of int FLOR FormIDs = the current post-seed flora bases)
    filters out any cached static placement whose base is no longer a valid seed —
    e.g. a `_Harvested` depleted node left in an older committed cache. NPC-pass
    ("spawn") entries carry no base and are always kept."""
    for key, e in cache.items():
        if not isinstance(e, dict) or e.get("page") != slug:
            continue
        base = e.get("base")
        if allowed_bases and base is not None and int(base) not in allowed_bases:
            continue
        inst = key.rsplit(":", 1)[-1]
        if inst.isdigit():
            seen[slug][int(inst)] = (e.get("x"), e.get("y"), e.get("region", ""),
                                     e.get("marker", ""), e.get("source_type", "spawn"))


# ── two-tier split (plant-appropriate) ────────────────────────────────────────
def plants_tier(seen_slug, cache, slug, name):
    """Split placements into GUARANTEED (Fixed Spawn Locations) and WEIGHTED
    (Chance to Spawn Locations). Static flora REFRs are always guaranteed; NPC-table
    points are guaranteed only when spawnWeight >= 1.0 and sole occupant. No cap."""
    guaranteed, weighted = {}, []
    for inst, tup in seen_slug.items():
        x, y, region, marker, stype = tup
        rec = cache.get(f"{slug}:{inst}", {})
        weight = rec.get("weight")
        shared = rec.get("shared", False)
        is_g = (stype in ("static", "direct")) or (
            stype == "spawn" and weight is not None and weight >= 0.999 and not shared)
        if is_g:
            guaranteed[inst] = tup
        else:
            weighted.append({"region": region, "marker": marker, "weight": weight})
    by = {}
    for w in weighted:
        marker = w["marker"] or "Unknown location"
        e = by.setdefault((w["region"], marker),
                          {"region": w["region"], "marker": marker,
                           "weights": [], "count": 0})
        e["count"] += 1
        if w["weight"]:
            e["weights"].append(w["weight"])
    rows = []
    for e in by.values():
        wmax = max(e["weights"]) if e["weights"] else None
        rows.append({"marker": e["marker"], "region": e["region"],
                     "chance_value": round(wmax, 4) if wmax else None,
                     "chance_display": C._pct(wmax) if wmax else "possible",
                     "variants": [name], "count": e["count"]})
    rows.sort(key=lambda r: r["marker"].lower())
    return guaranteed, rows


# ── per-plant build ───────────────────────────────────────────────────────────
# {plant slug: {marker: region}} - a marker whose spots fall over the edge of the wrong
# region polygon. Tycoon Lake is in Burning Springs, west of the river, but 5 of its 21
# Prickeye sit inside the Forest polygon (23 Dec 2026).
REGION_OVERRIDES = {"prickeye": {"Tycoon Lake": "Burning Springs"}}


def build_plant(pg, flor, geo, cur, db_ok, cache_path, generated):
    slug, name = pg["slug"], pg["name"]
    flora, mapp = resolve_flora(slug, name, flor)
    flora_ids = [fr["form_id"] for fr in flora]

    allowed_bases = {int(fid, 16) for fid in flora_ids if fid}
    # The LPI placements' cached `base` is the LVLI, not the FLOR, so it has to be an
    # allowed base as well — otherwise the CI (cache-only) rebuild filters out every
    # leveled-placed point and the page goes empty again with the DB nowhere in sight.
    for fr in flora:
        key = lpi_edid(fr.get("edid"))
        if not key:
            continue
        for k, v in LPI_INDEX.items():
            if k == key or k.startswith(key):
                allowed_bases.add(int(v))
    allowed_bases.update(lpi_by_contents(flora))

    seen = {slug: {}}
    if db_ok:
        # Rebuild this plant's geo cache FRESH from the DB — the two passes below are
        # authoritative, so a stale entry from an earlier run (e.g. a now-excluded
        # `_Harvested` placement) can never linger into the committed cache.
        cache = {}
        pool_size = {}
        for inst, n in cur.execute("SELECT instanceFormID, COUNT(DISTINCT npcName) "
                                   "FROM NPC WHERE spaceFormID = ? GROUP BY instanceFormID",
                                   (APPALACHIA_SPACE,)):
            pool_size[inst] = n
        _npc_pass(mapp, slug, cur, geo, cache, seen, pool_size)   # PRIMARY
        _static_pass(flora_ids, slug, cur, geo, cache, seen)      # FALLBACK
        # Leveled-placed flora. Must run alongside the static pass, not instead of
        # it: a plant like Corn has BOTH directly placed stalks and UseLPI ones.
        _lpi_pass(flora, slug, cur, geo, cache, seen, LPI_INDEX)
        # One place, one count: an instanced "Dungeon" copy of an interior only
        # counts beyond its main cell (spawns_engine.instances). The dropped points
        # leave the cache too, so a CI cache-only rebuild gives the same count.
        before = set(seen[slug])
        C._drop_instance_twins(seen, cache, geo)
        dropped = before - set(seen[slug])
        for inst in dropped:
            cache.pop(f"{slug}:{inst}", None)
        if dropped:
            print(f"[instances] {slug}: {len(dropped)} placement(s) in instanced Dungeon "
                  f"copies counted once with their main cell")
    else:
        cache = ebuild.load_cache(cache_path)
        # prune cache to this plant (page-scoped keys)
        for k in [k for k, v in cache.items()
                  if isinstance(v, dict) and v.get("page") not in (slug,)]:
            cache.pop(k, None)
        _rebuild_from_cache(cache, slug, seen, allowed_bases)

    for inst, t in list(seen[slug].items()):
        reg = REGION_OVERRIDES.get(slug, {}).get(t[3])
        if reg and t[2] != reg:
            seen[slug][inst] = t[:2] + (reg,) + t[3:]
            if f"{slug}:{inst}" in cache:
                cache[f"{slug}:{inst}"]["region"] = reg

    guaranteed, chance_spawns = plants_tier(seen[slug], cache, slug, name)

    keep = _keep_from_doc(os.path.join(OUT_DIR, slug + ".json"))
    # Walking-route order from data/spawn_route_order.tsv (the written guide is the
    # authority on the route); anything it doesn't list keeps the A-Z / ref order.
    regions_out, src_totals, unresolved, total, placements = ebuild.group_regions(
        guaranteed, ALL_REGIONS, keep or {}, route=route_order.load(slug))
    # A dense page renders one marker-level slot, so the blank per-spawn slots below
    # it are invisible weight — Blackberries alone was 13,342 of them / 3.9 MB.
    # Authored photos and directions are always kept; only placeholders go.
    if placements > ebuild.DENSE_PAGE:
        ebuild.compact_spawns(regions_out)
    C.label_spawns(regions_out, name)
    C.attach_breakdowns(regions_out)

    pg_tokens = {"name": name, "tokens": [name.lower()]}
    uf = C.used_for(pg_tokens, pg["url"])

    if db_ok:
        ebuild.save_cache(cache, cache_path)

    doc = {
        "_meta": {"generated": generated, "source": SOURCE_TAG,
                  "source_totals": src_totals, "unresolved": unresolved,
                  "mappalachia_names": mapp},
        "set": "plants", "slug": slug, "name": name,
        "page_title": f"{name} Location Guide", "url": pg["url"],
        "render_mode": "coming_soon" if placements > FIXED_SPAWN_FULL_MAX else "full",
        "blurb": _blurb(name, flora, placements, chance_spawns),
        "flora": flora,
        "used_for": uf,
        "farming_tips": None,
        "events_activities": [],
        "fixed_spawns": {"regions": regions_out, "total_markers": total,
                         "total_placements": placements},
        "chance_spawns": {"locations": chance_spawns, "total": len(chance_spawns),
                          "note": None},
    }
    # Carry the hand-stamped page keys over a rebuild. They are written by
    # add_spawn_map_base.py or by hand, and this builder used to drop them on every
    # run, which silently removed the 4K map and region map links (Thistle, Dec 2026).
    try:
        import json as _json
        prev = _json.load(open(os.path.join(OUT_DIR, slug + ".json"), encoding="utf-8"))
    except Exception:
        prev = {}
    for k in ("map_base", "map_ext", "map_regions", "full_map", "gallery",
              "treasure_maps", "intro"):
        if prev.get(k) and k not in doc:
            doc[k] = prev[k]
    # assertion: spawns[] == count on every guaranteed location
    bad = [(r["region"], l["marker"]) for r in regions_out
           for l in r["locations"]
           if not l.get("spawns_compacted")
           and len(l.get("spawns") or []) != l["count"]]
    if bad:
        raise AssertionError(f"[{slug}] spawns/count mismatch at {bad[:5]}")
    return doc, placements, len(flora), len(chance_spawns)


def _keep_from_doc(path):
    try:
        return ebuild.load_existing(path)
    except Exception:
        return {}


def _blurb(name, flora, placements, chance):
    tail = []
    if placements:
        tail.append(f"{placements} guaranteed spawn point" + ("" if placements == 1 else "s"))
    if chance:
        tail.append(f"{len(chance)} chance-spawn location" + ("" if len(chance) == 1 else "s"))
    head = f"Where {name} grows in Fallout 76"
    return head + (" — " + ", ".join(tail) + "." if tail else ".")


# ── entry point ──────────────────────────────────────────────────────────────
OUT_DIR = os.path.join(DIST, "plants")
HUB_FILE = os.path.join(DIST, "plants.json")
GEO_DIR = os.path.join(REPO, "data", "plant_spawns")


def run(argv=None):
    global OUT_DIR
    import json
    args = [a for a in (argv or []) if a != "plants"]
    pts = "--pts" in args
    slug_filter = {a for a in args if not a.startswith("-")}

    out_dir = os.path.join(DIST, "pts", "plants") if pts else OUT_DIR
    hub_file = os.path.join(DIST, "pts", "plants.json") if pts else HUB_FILE
    geo_dir = os.path.join(GEO_DIR, "pts") if pts else GEO_DIR
    tsv_root = os.path.join(REPO, "tsv", "pts") if pts else os.path.join(REPO, "tsv")
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(geo_dir, exist_ok=True)

    OUT_DIR = out_dir  # so _keep_from_doc reads the right prior docs

    generated = datetime.date.today().isoformat()
    roster = load_roster()
    full_roster = list(roster)
    if slug_filter:
        roster = [p for p in roster if p["slug"] in slug_filter]
    flor, flor_path = load_flor(tsv_root if pts else None)
    print(f"[plants] {len(roster)} plant pages; FLOR export: "
          f"{os.path.basename(flor_path) if flor_path else 'MISSING'}"
          + (" (PTS channel)" if pts else ""))

    global LPI_CONTENTS
    LPI_CONTENTS = load_lpi_contents("pts" if pts else "live")
    print(f"[plants] {len(LPI_CONTENTS)} LPI_ lists read from the LVLI Entries export.")

    global LPI_INDEX
    db_ok = os.path.exists(MAPPALACHIA_DB)
    geo = con = cur = None
    if db_ok:
        geo = Geo(MAPPALACHIA_DB)
        con = sqlite3.connect(MAPPALACHIA_DB); cur = con.cursor()
        LPI_INDEX = load_lpi_index(cur)
        print("[plants] Mappalachia DB found — resolving placements + refreshing geo caches.")
        print(f"[plants] {len(LPI_INDEX)} leveled-placed-item lists indexed.")
    else:
        LPI_INDEX = dict(LPI_NAMES)
        print("[plants] No Mappalachia DB — rebuilding from committed geo caches (CI mode).")

    hub = []
    for pg in roster:
        cache_path = os.path.join(geo_dir, pg["slug"] + ".json")
        doc, placements, n_flora, n_chance = build_plant(
            pg, flor, geo, cur, db_ok, cache_path, generated)
        json.dump(doc, open(os.path.join(out_dir, pg["slug"] + ".json"), "w",
                            encoding="utf-8"), ensure_ascii=False, indent=1)
        print(f"  {pg['slug']:<22} flora:{n_flora:>2} fixed:{placements:>4} "
              f"chance:{n_chance:>3} uf:{len(doc['used_for']):>2}"
              + ("   <-- 0 flora (needs alias)" if n_flora == 0 else ""))
        hub.append({"slug": pg["slug"], "name": pg["name"], "url": pg["url"],
                    "counts": {"flora": n_flora, "fixed_spawns": placements,
                               "chance_spawns": n_chance}})

    hub_doc = {"_meta": {"generated": generated, "source": SOURCE_TAG},
               "name": "Farming - Plants", "page_title": "Farming - Plants", "url": URL_BASE,
               "blurb": ("Every farmable plant in Fallout 76 — where each flora grows, its "
                         "guaranteed spawn points and its chance-to-spawn locations. "
                         "Pick a plant below."),
               "plants": hub}
    # Prune before the hub is written. This roster comes from guide_index.tsv,
    # so the key set moves whenever a plant sub-card is added or removed -- the
    # highest-churn family here, and the one that had 43 orphaned duplicates.
    # `full_roster` is the unfiltered set; prune only on an unfiltered run.
    prune_outputs(out_dir, [pg["slug"] for pg in full_roster],
                  tag="[plants]", skip=bool(slug_filter), also_keep=())

    json.dump(hub_doc, open(hub_file, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"[plants] wrote {hub_file} ({len(hub)} pages) + per-page docs in {out_dir}")
    if con:
        con.close()


def main(argv=None):
    run(argv)


if __name__ == "__main__":
    run(sys.argv)
