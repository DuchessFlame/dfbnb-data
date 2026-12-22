#!/usr/bin/env python3
r"""
spawns_configs.nuka_cola — the Nuka-Cola family driver for the shared spawns engine.

This is the thin, per-family layer: it owns the drink seed map (DRINK_ALCH), the
computed Used For / Farming Tips wiring, the curated coordless special_sources
merge, and the exact output-doc shape for the Nuka "{Type} Locations" pages. All
the heavy lifting (LVLI closure, geo, region grouping, DB/cache) lives in
spawns_engine.

A NEW drink variant = one entry in nuka_cola_spawns_config.VARIANTS + its ALCH
FormID in DRINK_ALCH below. No new code.
"""

import os, sys, json, sqlite3, datetime

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(HERE)
REPO = os.path.dirname(SRC)
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from nuka_cola_spawns_config import VARIANTS, ALL_REGIONS
from spawns_engine.geo import Geo
from spawns_engine import sources as esources
from spawns_engine import build as ebuild
from spawns_engine import events as eevents
from spawns_engine.classify import nuka_classify
import perk_ranks
try:
    from build_farming_used_for import build_consumption, build_modifiers
except Exception:
    build_consumption = None
    build_modifiers = None

# Base drink ALCH FormIDs (8-hex, load order) — seeds for the up-walk, alongside
# each flavour's source_formids in nuka_cola_spawns_config.
DRINK_ALCH = {
    "nuka-cola":            ["0004835D"],
    "nuka-cola-cherry":     ["00048360"],
    "nuka-cola-cranberry":  ["00598DCD"],
    "nuka-cola-dark":       ["00113294"],
    "nuka-cola-grape":      ["00113292"],
    "nuka-cola-orange":     ["00113298"],
    "nuka-cola-quantum":    ["0004835F"],
    "nuka-cola-wild":       ["0011329B"],
    "nuka-cola-twist":      ["00660864"],
    "nukashine":            ["0047BC14", "0047BC08"],           # fresh + vintage
    # Vaccinated / My Blood's In It / Scorched: real drinks (quest recipes + Mystery Crate
    # loot), never placed in the world.
    "nuka-cola-vaccinated": ["005939C9", "005939C8", "005939CA"],
    "sunset-sarsaparilla":  ["00832CA7", "00837E07", "00837E08"],
}


# The empty bottle (MISC NukaColaEmpty). LPI_Drink_NukaCola_Quantum hands out a Quantum
# or an empty bottle and nothing else, so its 96 spots are Quantum spots, not shared
# ones: the empty bottle counts as "nothing there" in the fixed-spawn test. The plain
# LPI_Drink_NukaCola list also rolls Nuka-Cherry, so it stays shared.
EMPTY_BOTTLE = "0004835A"


def dedicated_to(fids, tables):
    """Leveled lists that can only hand out these drinks (or an empty bottle)."""
    seeds = {f.upper() for f in fids}
    closure = esources._closure(seeds, tables["c2p"])
    return esources.dedicated_lists(seeds | {EMPTY_BOTTLE}, closure, tables["p2c"]) - seeds


# A variant's doc/page slug DROPS the "nuka-cola-" prefix on flavours —
# VARIANTS["slug"] is "cherry-locations", so the slug is "cherry" — while
# DRINK_ALCH is keyed by the FULL drink slug ("nuka-cola-cherry"). Indexing the
# dict with the short slug therefore missed every flavour and silently built 8 pages
# with NO item FormID: empty Events & Activities, no drop rates, no treasure maps.
# (Only nuka-cola / nukashine / sunset-sarsaparilla worked, because their slug
# happens to match a key.) Fixed Sept 2026 — always go through this helper, never
# index DRINK_ALCH directly.
def drink_alch(slug):
    """ALCH FormIDs for a variant, accepting the short slug or the full one."""
    if slug in DRINK_ALCH:
        return DRINK_ALCH[slug] or []
    return DRINK_ALCH.get("nuka-cola-" + str(slug), []) or []

MAPPALACHIA_DB = os.environ.get("MAPPALACHIA_DB", r"D:\Mappalachia\data\mappalachia.db")
DIST = os.path.join(REPO, "dist")
TSV = esources.TSV
GEO_CACHE = os.environ.get("NUKA_GEO_CACHE",
                           os.path.join(REPO, "data", "nuka_cola_spawns", "geo_cache.json"))
SPECIAL_SOURCES = os.path.join(REPO, "data", "nuka_cola_spawns", "special_sources.json")
SOURCE_TAG = "Game-file exports (LVLI/ALCH) + Mappalachia Position (cached for CI)"


_SPECIAL_CACHE = None
def load_special():
    """Curated no-coordinate sources (Collectrons, Resource Generators, dedicated/
    instanced Vendors) keyed by variant slug. ATX/CAMP/event items have no world
    coords, so they live in a committed data file. Missing file -> {}."""
    global _SPECIAL_CACHE
    if _SPECIAL_CACHE is None:
        try:
            _SPECIAL_CACHE = json.load(open(SPECIAL_SOURCES, encoding="utf-8"))
        except Exception:
            _SPECIAL_CACHE = {}
    return _SPECIAL_CACHE


def compute_farming_tips(cons):
    """Deterministic Farming Tips for a non-perishable drink (spawn-guide §9g)."""
    if not cons:
        return {}
    w = cons.get("weight") or 0
    obj = cons.get("object_type") or "Drink"
    r2 = lambda x: round(x, 2)
    return {
        "spoils": False,
        "spoil_duration_hours": None,
        "base_weight": w,
        "object_type": obj,
        "yield_perk": None,
        "weight_perk": "traveling_pharmacy" if obj == "Chem" else "thru_hiker",
        "weight_perk_ranks": [
            {"rank": 1, "reduction": "45%", "weight": r2(w * 0.55)},
            {"rank": 2, "reduction": "90%", "weight": r2(w * 0.10)},
        ],
        "backpack_mod": "chemists" if obj == "Chem" else "grocers",
        "backpack_weight": r2(w * 0.10),
        "armour_mod": "thru_hikers",
        "armour_mod_per_piece": 0.20,
        "armour_mod_weights": [
            {"pieces": 1, "reduction": "20%", "weight": r2(w * 0.80)},
            {"pieces": 2, "reduction": "40%", "weight": r2(w * 0.60)},
            {"pieces": 3, "reduction": "60%", "weight": r2(w * 0.40)},
            {"pieces": 4, "reduction": "80%", "weight": r2(w * 0.20)},
            {"pieces": 5, "reduction": "90% cap", "weight": r2(w * 0.10)},
        ],
        "magazines_affect_yield": False,
        "good_with_salt": False,
        # Card facts (SPECIAL, level, rank count) resolved from PCRD/SPEL at
        # build time — see perk_ranks.py. The renderer must not name a SPECIAL
        # of its own: Bethesda moves cards between SPECIALs and the pages said
        # "Thru-Hiker (Agility)" long after it became an Endurance card.
        "perk_cards": perk_ranks.cards(
            ["traveling_pharmacy" if obj == "Chem" else "thru_hiker"]),
    }


def build_used_for(slug, name):
    """(used_for, farming_tips) for a variant, from the farming pipeline's
    build_consumption. Empty dicts when there's no drink ALCH."""
    fids = drink_alch(slug)
    if not fids or build_consumption is None:
        return {}, {}
    cons = None
    for fid in fids:
        cons = build_consumption(fid, TSV, item_name=name)
        if cons:
            break
    if not cons:
        return {}, {}
    # modifiers = the Carnivore/Herbivore + Glowing Gut multipliers the effects
    # table applies (spawn-guide 9h). Without it the renderer silently drops the
    # mutation columns and shows a bare Base table.
    uf = {"consumption": cons}
    if build_modifiers is not None:
        uf["modifiers"] = build_modifiers(TSV)
    return uf, compute_farming_tips(cons)


def build_variant(v, tbls, geo, cur, cache, db_ok, generated, appearance_fn=None):
    slug = v["slug"].replace("-locations", "")
    path = os.path.join(DIST, f"nuka_cola_spawns_{slug}.json")
    keep = ebuild.load_existing(path)

    extra = [f"{int(x):08X}" for x in v.get("source_formids", [])]
    item_records = [{"formid": f, "sig": "ALCH"} for f in drink_alch(slug)]
    src = esources.get_sources(item_records, tbls, nuka_classify,
                               extra_closure_seeds=extra,
                               placed_sigs=esources.PLACED_SIGS_DEFAULT,
                               dedication_seeds={f.upper() for f in drink_alch(slug)} | set(extra) | {EMPTY_BOTTLE})
    seen, lists_n = ebuild.resolve_placements(src, geo, cur, cache, db_ok)
    regions_out, src_totals, unresolved, total, placements = ebuild.group_regions(
        seen, ALL_REGIONS, keep)
    # Shared-loot-pool points held back by group_regions — names only (see group_chance).
    chance_spawns = ebuild.group_chance(seen, ALL_REGIONS)

    # Events & Activities — event/activity reward ROOTS in the closure (§9k):
    # keyword pass + QUEST reward registry, nested loot bags collapsed to their
    # outer root (c2p). Chained per-root rate resolved from rng76 (appearance_fn).
    targets = {f.upper() for f in drink_alch(slug)}
    events_activities = eevents.detect(src["lvli_closure"], tbls["parent_edid"],
                                       c2p=tbls["c2p"])
    eevents.resolve_event_rates(events_activities, targets, appearance_fn)

    _uf, _tips = build_used_for(slug, v["name"])
    doc = {
        "_meta": {"generated": generated, "source": SOURCE_TAG,
                  "source_formids": v.get("source_formids", []),
                  "lists_in_closure": lists_n,
                  "source_totals": src_totals,
                  "unresolved": unresolved},
        "set": slug,
        "name": v["name"],
        "page_title": f"{v['name']} Locations",
        "blurb": v["blurb"],
        "regions": regions_out,
        "chance_spawns": chance_spawns,
        "used_for": _uf,
        "farming_tips": _tips,
        "events_activities": events_activities,
        "special_sources": load_special().get(slug, {}),
    }
    os.makedirs(DIST, exist_ok=True)
    json.dump(doc, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    return {"set": slug, "name": v["name"], "slug": v["slug"], "file": os.path.basename(path),
            "locations": total, "placements": placements,
            "unresolved": sum(unresolved.values()), "has_source": bool(seen)}


def run(argv):
    wanted = {a.replace("-locations", "") for a in argv[1:]}
    variants = [v for v in VARIANTS if not wanted or v["slug"].replace("-locations", "") in wanted]

    tbls = esources.load_tables()
    db_ok = os.path.exists(MAPPALACHIA_DB)
    geo = con = cur = None
    cache = ebuild.load_cache(GEO_CACHE)

    # rng76 for the Events & Activities chained rates (loaded once). Optional — if
    # it can't load, events still list (rate shows a dash) rather than failing.
    appearance_fn = None
    try:
        import rng76
        _res = rng76.Rng76Data.from_tsv_root(TSV).resolver
        appearance_fn = lambda list_id, targets: _res.appearance_prob(list_id, targets)
        print("[nuka-cola] rng76 loaded — Events & Activities rates will be computed.")
    except Exception as e:
        print(f"[nuka-cola] [warn] rng76 unavailable ({e}); Events & Activities rates blank.")

    if db_ok:
        geo = Geo(MAPPALACHIA_DB)
        con = sqlite3.connect(MAPPALACHIA_DB); cur = con.cursor()
        print("[nuka-cola] Mappalachia DB found — resolving placements and refreshing geo cache.")
    elif cache:
        print(f"[nuka-cola] No DB — rebuilding from committed geo cache ({len(cache)} placements).")
    else:
        print("[nuka-cola] No Mappalachia DB and no geo cache — cannot build. "
              "Run once locally with MAPPALACHIA_DB set to seed data/nuka_cola_spawns/geo_cache.json.")
        return

    generated = datetime.date.today().isoformat()
    manifest = []
    for v in variants:
        info = build_variant(v, tbls, geo, cur, cache, db_ok, generated, appearance_fn)
        manifest.append(info)
        extra = f"  [{info['unresolved']} unresolved]" if info["unresolved"] else ""
        flag = "" if info["has_source"] else "  (no world source)"
        print(f"  {info['file']:<46} {info['locations']:>4} locations / "
              f"{info['placements']:>5} placements{extra}{flag}")

    if db_ok:
        ebuild.save_cache(cache, GEO_CACHE)
        print(f"[nuka-cola] geo cache saved ({len(cache)} placements) for DB-free CI rebuilds.")

    if not wanted:
        mpath = os.path.join(DIST, "nuka_cola_spawns_manifest.json")
        json.dump({"_meta": {"generated": generated},
                   "sets": [{k: m[k] for k in ("set", "name", "slug", "file",
                                               "locations", "unresolved", "has_source")}
                            for m in manifest]},
                  open(mpath, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print(f"  manifest -> {os.path.basename(mpath)} ({len(manifest)} variants)")

    if con:
        con.close()


if __name__ == "__main__":
    run(sys.argv)
