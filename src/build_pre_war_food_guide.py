#!/usr/bin/env python3
r"""
build_pre_war_food_guide.py — one location guide PER pre-war food (Oct 2026).

    /bnb/farming/non-perishable/<food>/<food>-guide/

Until 11 Oct 2026 every pre-war food sat on one page
(/bnb/farming/non-perishable/pre-war-food-location-guide/). Duchess did not like
it, so each food now gets its own page, drawn by the Deathclaw Egg renderer
(df-bnb-farming-non-perishable-guide.js), the baseline for every farming page.
The URL shape is the normal non-perishable one (same as Canned Coffee), so the
renderer finds <food>_spawns.json with no special case.

ONE PAGE PER FOOD — the sharing rules (all read off the game data)
  1. A rad-free copy ("<Food> (no rads)", same name, no radiation) goes on the
     same page as its food.
  2. A *_PreWar_Clean copy under a DIFFERENT name goes on the page of the food
     whose EDID it extends (InstaMash_PreWar_Clean "Preserved InstaMash" ->
     InstaMash). Duchess, 11 Oct 2026.
  3. Every food carrying a SHARED_PAGE_KEYWORDS keyword shares one page
     (ObjectTypeBubblegum: Bubblegum + the five Perk Bubblegums -> /bubblegum/).
     Duchess, 11 Oct 2026. A food that already has its own guide (Perfect
     Bubblegum) still keeps it.
  The page is named after the member whose name every other member contains
  ("Bubblegum", "InstaMash"); that food comes first, the rest A-Z.
  Shared pages use the multi-item shape (sub_items[] + fixed_items[], one
  sub-expand per food). Every other page is a plain single-item farming doc.
  EXCLUDED_PAGES drops a page Duchess has removed (Fasnacht Donut).
  A food that already has its own guide (Canned Coffee, Sugar Bombs, ...) gets
  no page here; nor does its "(no rads)" copy (it belongs on that page).

  out: dist/farming_spawns/<food>_spawns.json            (default = live)
       dist/pts/farming_spawns/<food>_spawns.json         (--pts)
       dist/farming_spawns/pre_war_food_pages.json        the page list (slug,
                                                          name, url, foods) —
                                                          read by the map script
  geo: data/farming_spawns/geo_cache_pre_war_food.json   (seeded locally with
       the Mappalachia DB; CI rebuilds from it with no DB)

MAPS (render_pre_war_food_maps.py)
  site:  guide-images/farming-non-perishable/<food>/            fixed-spawn maps
                                                                (one combined
                                                                map per page —
                                                                every food on it)
         guide-images/farming-non-perishable/pre-war-food/      the mixed-list
                                                                chance maps — ONE
                                                                set, shared by
                                                                every page
  Docs carry `own_map_renderer`, so add_spawn_map_base.py and render_all_maps.py
  leave them alone.

WHICH ITEMS — Bethesda's own list, nothing typed
  The "Eat Pre-war Food" / "Collect Pre-war Food" challenges (CHAL) test
  `HasKeyword <kw> "Pre-war Food"`. That keyword (MealTypePackaged [0013485D] as
  of Oct 2026) is read off the CHAL export, and every named ALCH carrying it is a
  pre-war food. A new pre-war food joins the page on the next build with no edit.
  Records with the same name AND the same effects (the Lucky Strike copies of Gum
  Drops / Cotton Candy Bites) are one food on the page. Same name but different
  effects (the *_PreWar_Clean copies have no radiation) are shown apart, the
  rad-free one marked "(no rads)".

PAGE SHAPE
  Single food: the normal farming doc — used_for, farming_tips, drop_rates,
                vendor_list, events_activities, treasure_maps, regions (fixed
                spawns: the item's own placed base, or a leveled list that can
                ONLY hand out that food — spawn-guide 9k dedication rule).
  Food + (no rads): sub_items[] (one full farming doc per version, rendered as a
                sub-expand in every section) and fixed_items[] (one Fixed Spawn
                sub-expand per version, each with its own map folder).
  chance_spawns (both shapes) the MIXED pre-war food lists — a world-placed
                leveled list whose every leaf is a pre-war food but which can roll
                more than one (LPI_Food_Packaged as of Oct 2026). `pools[].contents`
                holds only THIS page's food(s), with the chance per spot (rng76).
                Names only by region, with the shared chance maps (show_maps).

Hand-authored photos / directions are kept across rebuilds by food + ref.

  python src/build_pre_war_food_guide.py            # live
  python src/build_pre_war_food_guide.py --pts      # PTS
  python src/build_pre_war_food_guide.py --only perfectly-preserved-pie   # one page

A full run resolves ~40 foods through rng76 and takes about half an hour. To do a
local run in chunks (each chunk under a time limit):
  python src/build_pre_war_food_guide.py --state pwf_state.json --budget-seconds 120
  ...repeat until it stops exiting with code 3.
The state file only holds the slow part (the source sections); Used For and
Farming Tips are worked out fresh every run.
"""
import collections
import csv
import datetime
import json
import os
import re
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_farming_used_for as B
import perk_ranks
import rng76
import tsv_source
from farming_spawns_config import ALL_SETS, ALL_REGIONS
from spawns_engine import sources as esources
from spawns_engine import build as ebuild
from spawns_engine import route_order
from spawns_engine import internal
from spawns_engine.classify import make_farming_classify
from spawns_configs.farming import _apply_guide_extras

csv.field_size_limit(10 ** 9)

SLUG = "pre-war-food"
NAME = "Pre-War Food"
NOTES = os.path.join(REPO, "data", "pre_war_food_notes.json")
MAPPALACHIA_DB = os.environ.get("MAPPALACHIA_DB", r"D:\Mappalachia\data\mappalachia.db")
GEO_CACHE = os.path.join(REPO, "data", "farming_spawns", "geo_cache_pre_war_food.json")
UPLOADS = "/wp-content/uploads/guide-images/farming-non-perishable/"
# Each page's fixed-spawn maps: UPLOADS<page-slug>/ — one combined map with
# every food on the page. The mixed-list chance maps are the same for every
# page, so there is ONE set, in the old pre-war-food folder.
CHANCE_MAP_BASE = UPLOADS + "pre-war-food/"
NO_RADS = " (no rads)"
PAGE_URL = "/bnb/farming/non-perishable/{slug}/{slug}-guide/"
MANIFEST = "pre_war_food_pages.json"
# Fallback only — used if the CHAL export carries no "Pre-war Food" keyword test.
FALLBACK_KEYWORD = "MealTypePackaged"
FIXED_TYPES = ("direct", "static", "machine")
# Pages whose maps (interior ones included) are all in the Maps root expand. Add a page
# once its maps have been redrawn and uploaded.
MAPS_EXPAND_PAGES = {"blamco-brand-mac-and-cheese", "dandy-boy-apples"}

# Pages where Fixed Spawn = ALWAYS there (100%) and a spot that only sometimes has the food
# (25%) goes under Chance to Spawn, photos and all (Duchess, 28 Dec 2026). Trial on this page.
FIXED_100_PAGES = {"blamco-brand-mac-and-cheese"}

# Machine pages only: interiors whose own name would not tell a reader where to go.
# (Other foods keep the old names, their saved photos are filed under them.)
MARKER_RENAMES = {
    "Enclave Research Facility": "Transmission Station 1AT-U03 (Enclave Research Facility)",
    "Highway Town Interior": "Highway Town",
    "Mezzanine Level": "Top of the World (Mezzanine Level)",
    "Atrium Upper Level": "Dark Hollow Manor (Vault 63 > Atrium Upper Level)",
}
# Bump when item_doc() changes, so a saved --state file is not reused.
# 3 (11 Oct 2026): the state holds item_doc() WITHOUT used_for / farming_tips.
STATE_VERSION = 3
RAD_EFFECT = "DamageRadiationEating"


def r2(x):
    return round(x, 2)


def slugify(s):
    # apostrophes just go ("Rudy's" -> "rudys", not "rudy-s")
    s = re.sub(r"['\u2019]", "", str(s or "").lower())
    return re.sub(r"-+$", "", re.sub(r"[^a-z0-9]+", "-", s).lstrip("-"))


# ── Items: CHAL keyword -> ALCH ──────────────────────────────────────────────
_KW_RE = re.compile(r'HasKeyword\|[^|]*\|[^|]*\|(\w+) "Pre-war Food" \[KYWD:([0-9A-Fa-f]{8})\]')


def prewar_keywords(tsv):
    """{EDID: FormID} of every keyword the challenges call "Pre-war Food"."""
    path = tsv_source.newest(os.path.join(tsv, "CHAL_Export_*.tsv"), required=False)
    out = {}
    if path:
        with open(path, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                for edid, fid in _KW_RE.findall(line):
                    out[edid] = fid.upper()
    if not out:
        print(f"  [warn] no 'Pre-war Food' keyword found in CHAL — falling back to {FALLBACK_KEYWORD}")
        out[FALLBACK_KEYWORD] = ""
    return out


def _effects(tsv):
    """ALCH FormID -> [MGEF EDID, ...] from the Effects export."""
    path = B._resolve_alch(tsv, effects=True)
    out = collections.defaultdict(list)
    for r in (B._read_tsv(path) if path else []):
        out[(r.get("ALCH_FormID") or "").upper()].append(
            ((r.get("MGEF_EDID") or "").strip(), (r.get("EFIT_Magnitude") or "").strip(),
             (r.get("EFIT_Duration") or "").strip()))
    return out


def discover_items(tsv):
    """[{key, name, full, form_ids, edids, weight}] — one entry per pre-war food."""
    kws = prewar_keywords(tsv)
    path = B._resolve_alch(tsv, effects=False)
    rows = [r for r in (B._read_tsv(path) if path else [])
            if (r.get("FULL") or "").strip()
            and any(f"{k}[" in (r.get("Keywords_Flat") or "") for k in kws)]
    effects = _effects(tsv)

    groups = collections.OrderedDict()
    for r in rows:
        fid = (r.get("ALCH_FormID") or "").upper()
        full = r["FULL"].strip()
        sig = tuple(sorted(effects.get(fid, [])))
        k = (full.lower(), sig, (r.get("Weight") or "").strip())
        g = groups.setdefault(k, {"full": full, "form_ids": [], "edids": [],
                                  "weight": B._safe_num(r.get("Weight")),
                                  "rads": any(e[0] == RAD_EFFECT for e in sig),
                                  "kw": r.get("Keywords_Flat") or ""})
        g["form_ids"].append(fid)
        g["edids"].append(r.get("ALCH_EDID") or "")

    # Same name, different food: name the rad-free one.
    by_name = collections.defaultdict(list)
    for g in groups.values():
        by_name[g["full"].lower()].append(g)
    items = []
    for g in groups.values():
        name = g["full"]
        twins = by_name[name.lower()]
        if len(twins) > 1 and not g["rads"] and any(t["rads"] for t in twins):
            name += " (no rads)"
        g["name"] = name
        items.append(g)
    seen = collections.Counter()
    for g in items:
        seen[g["name"].lower()] += 1
        if seen[g["name"].lower()] > 1:                      # still a clash: number it
            g["name"] += f" ({seen[g['name'].lower()]})"
        g["key"] = slugify(g["name"])
    items.sort(key=lambda g: g["name"].lower())
    print(f"  pre-war food keyword(s): {', '.join(f'{k} [{v}]' for k, v in kws.items())}"
          f" -> {len(rows)} records, {len(items)} foods")
    return items


# ── Foods that already have their own guide ─────────────────────────────────
def own_pages():
    """{ALCH FormID: guide URL} for every farming page that is about ONE item.

    Driven by farming_spawns_config.ALL_SETS + tsv/guide_index.tsv, so a food
    that gets its own page later is linked here with no edit."""
    urls = {}
    path = os.path.join(REPO, "tsv", "guide_index.tsv")
    rows = []
    if os.path.exists(path):
        with open(path, newline="", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh, delimiter="\t"))
    out = {}
    for cfg in ALL_SETS:
        if cfg.get("multi_item") or len(cfg.get("items") or []) != 1:
            continue
        slug = cfg["slug"]
        url = next((r.get("url") for r in rows
                    if f"/{slug}/" in (r.get("url") or "")
                    and (r.get("url") or "").rstrip("/").endswith("-guide")
                    and (r.get("status") or "published") == "published"), None)
        if url:
            out[cfg["items"][0]["formid"].upper()] = url
    return out


# ── Farming tips ────────────────────────────────────────────────────────────
def farming_tips(item, cons, can_do, has_fixed, channel):
    if not cons:
        return None
    w = cons.get("weight") if cons.get("weight") is not None else (item["weight"] or 0)
    obj = cons.get("object_type") or "Food"
    weight_perk = "traveling_pharmacy" if obj == "Chem" else "thru_hiker"
    slugs = [weight_perk] + (["can_do"] if can_do else [])
    ft = collections.OrderedDict()
    if not has_fixed:
        ft["spawn_note"] = f"{item['name']} has no fixed world spawns."
    ft.update([
        ("spoils", False),                       # no pre-war food has a spoiled form
        ("spoil_duration_hours", None),
        ("base_weight", w),
        ("object_type", obj),
        ("yield_perk", "can_do" if can_do else None),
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
        ("good_with_salt", False),
        ("perk_cards", perk_ranks.cards(slugs, channel)),
    ])
    return ft


def can_do_items(tables):
    """FormIDs the Can Do! perk can find — the leaves of LL_Perk_CanDo_Items."""
    lid = next((fid for fid, ed in tables["parent_edid"].items()
                if ed.lower() == "ll_perk_cando_items"), None)
    return esources._leaves(lid, tables["p2c"], {}) if lid else set()


# ── One food's sections ─────────────────────────────────────────────────────
def shared_challenges(ctx):
    """The challenges that count EVERY pre-war food ("Eat Pre-war Food" ...),
    matched by the keyword FormID in challenges.json."""
    if "_shared_chal" not in ctx:
        out, keys = [], set()
        for fid in prewar_keywords(ctx["tsv"]).values():
            for c in (B.build_challenges(fid, ctx["dist"]) if fid else []):
                k = c.get("edid") or c.get("name")
                if k not in keys:
                    keys.add(k)
                    out.append(c)
        ctx["_shared_chal"] = out
    return ctx["_shared_chal"]


def uses_and_tips(item, ctx, has_fixed):
    """(used_for, farming_tips) for one food. Cheap, so never cached in --state."""
    fids = item["form_ids"]
    cons = B.build_consumption(fids[0], ctx["tsv"], item["full"])
    if cons:
        # Mystery Candy / Nuka-Cola Candy: the effect casts ONE spell at random.
        effs = ctx.setdefault("_alch_effects", _effects(ctx["tsv"]))
        rb = random_spell_buffs([e[0] for e in effs.get(fids[0], [])], ctx["tsv"])
        if rb:
            cons["random_buffs"] = rb
            # the script effect's own line is just its name ("Mystery Treat")
            cons["effects"] = [e for e in cons.get("effects") or []
                               if re.search(r"\d", e.get("display") or "")]
    chal, seen = [], set()
    for c in shared_challenges(ctx) + [c for f in fids for c in B.build_challenges(f, ctx["dist"])]:
        k = c.get("edid") or c.get("name")
        if k not in seen:
            seen.add(k)
            chal.append(c)
    used_for = collections.OrderedDict([
        ("consumption", cons),
        ("modifiers", ctx["modifiers"]),
        ("challenges", chal),
        ("recipes", B.build_recipes(item["full"], ctx["recipe_guide"], ctx["bench_cat"],
                                    ctx["tsv"], ctx["guide_urls"])),
    ])
    tips = farming_tips(item, cons, bool(set(fids) & ctx["can_do"]), has_fixed, ctx["channel"])
    return used_for, tips


def item_doc(item, ctx, has_fixed):
    """The slow part of a food's doc — every source section (rng76). Used For and
    Farming Tips are added by the caller (uses_and_tips), so a --state file can
    hold this and still get fresh recipes / challenges."""
    fids = item["form_ids"]
    targets = set(fids)
    recs = [{"formid": f, "sig": "ALCH"} for f in fids]
    closure = esources.get_sources(recs, ctx["tables"], ctx["classify"])["lvli_closure"]
    # LL_Perk_CanDo / LL_Perk_CanDo_Items are the EXTRA roll a container makes only
    # when you have the Can Do! perk (HasPerk CanDo01 + Luck bands on every entry).
    # Every food in it is pre-war, so left in it reads as "Cooler 100%" for the whole
    # page. It is a perk bonus, not the container's loot — Farming Tips covers it.
    closure = {L for L in closure
               if not ctx["tables"]["parent_edid"].get(L, "").lower().startswith("ll_perk_cando")}

    doc = collections.OrderedDict()
    doc["name"] = item["name"]
    doc["form_ids"] = fids
    doc["drop_rates"] = collections.OrderedDict([
        ("creatures", None), ("collectrons", None), ("resource_generators", None)])
    B._patch_camp_producers(doc, targets, ctx["dist"], ctx["rates"], data_dir=ctx["tsv"])
    B._patch_containers(doc, closure, targets, ctx["rates"], ctx["cont_names"], ctx["tables"],
                        placed_bases=ctx["cont_bases"], corpse_bodies=True,
                        npc_dir=ctx["tsv"])
    cont = doc["drop_rates"].get("containers")
    if isinstance(cont, dict) and isinstance(cont.get("types"), list):
        cont["types"] = [t for t in cont["types"]
                         if not re.match(r"(?i)^(test|qa|debug)\b", t.get("name") or "")
                         # FlipCardSignManager's hidden counter box — not lootable
                         and not re.search(r"(?i)\bcounts items\b", t.get("name") or "")]
    B._patch_creatures(doc, {"creatures_per_type": True}, closure, targets,
                       ctx["rates"], ctx["tables"], ctx["tsv"])
    doc["vendor_list"] = B.build_vendor_list(
        [], {"items": recs, "name": item["name"]},
        item_closure={f.upper() for f in closure},
        vendor_master=ctx["vendors"], rates=ctx["rates"])
    doc["events_activities"] = []
    B._patch_events_activities(doc, ctx["rates"], targets,
                               closure_lists=closure, tables=ctx["tables"])
    ev_seen, evs = set(), []
    for e in doc["events_activities"]:
        if e.get("rate_value") is not None and e["rate_value"] <= 0:
            continue
        k = (e.get("name"), e.get("type"), e.get("rate_display"))
        if k not in ev_seen:
            ev_seen.add(k)
            evs.append(e)
    doc["events_activities"] = evs
    B._patch_treasure_maps(doc, ctx["rates"], targets, ctx["dist"])
    doc.setdefault("treasure_maps", {"maps": []})
    return doc


# ── Hand-authored slots from the previous build ─────────────────────────────
def _keep_regions(regions):
    keep = {}
    for reg in regions or []:
        for loc in reg.get("locations") or []:
            sp = {}
            for s in loc.get("spawns") or []:
                saved = {k: s.get(k) for k in ("image_top", "directions", "image_bottom")
                         if s.get(k)}
                if s.get("ref") and saved:
                    sp[s["ref"]] = saved
            keep[(reg.get("region", ""), loc.get("marker", ""))] = {
                "image_top": loc.get("image_top", ""),
                "directions": loc.get("directions", ""),
                "image_bottom": loc.get("image_bottom", ""),
                "spawns": sp}
    return keep


def load_keep(paths):
    """{food key: {(region, marker): {...marker slots, 'spawns': {ref: slots}}}}

    Reads every page doc from the last build, plus the old all-in-one
    pre-war-food_spawns.json, so photos / directions follow a food to its page.
    A page's own doc wins over the old one."""
    out = {}
    for path in paths:
        try:
            old = json.load(open(path, encoding="utf-8"))
        except Exception:
            continue
        found = {}
        for fi in (old.get("fixed_items") or []) + (old.get("chance_items") or []):
            have = found.setdefault(fi.get("key"), {})
            for where, slots in _keep_regions(fi.get("regions")).items():
                if where in have:           # a place with a fixed AND a chance spot
                    have[where]["spawns"].update(slots["spawns"])
                else:
                    have[where] = slots
        if old.get("food_key") and not old.get("fixed_items"):
            found[old["food_key"]] = _keep_regions(old.get("regions"))
        for k, v in found.items():
            if k and k not in out:          # paths come page docs first
                out[k] = v
    return out


# ── Machines that hand a food out (Port-A-Diner -> Perfectly Preserved Pie) ──
# An activator whose script holds the food as a property. Placed in the world it is
# a fixed spot (spawn-guide 9k: the machine is always there, the food is a roll);
# never placed, it is a C.A.M.P. item (West Virginia Slot Machine, jackpot prize).
def dispensers(tsv, fids):
    """[{fid, edid, name, prop, luck, placed}] — read off the ACTI export."""
    path = tsv_source.newest(os.path.join(tsv, "ACTI_Export_*_ACTI.tsv"), required=False)
    refs = tsv_source.newest(os.path.join(tsv, "ACTI_Export_*_Refs.tsv"), required=False)
    if not path or not refs:
        return []
    want = re.compile(r"::(\w+)=(?:%s):" % "|".join(fids))
    out = []
    for r in B._read_tsv(path):
        m = want.search(r.get("VMAD_Scripts") or "")
        if m and (r.get("ACTI_FULL") or "").strip():
            out.append({"fid": r["ACTI_FormID"].upper(), "edid": r.get("ACTI_EDID") or "",
                        "name": r["ACTI_FULL"].strip(), "prop": m.group(1),
                        "luck": ":Luck:AVIF" in r["VMAD_Scripts"], "placed": False})
    by_fid = {d["fid"]: d for d in out}
    if by_fid:
        with open(refs, encoding="utf-8", errors="replace") as fh:
            for line in fh:                       # thousands of columns wide: no DictReader
                d = by_fid.get(line[:8].upper())
                if d:
                    d["placed"] = "REFR" in line
    return out


# The West Virginia Slot Machine's script lists nine results: 0 = loss, 1-2 = win,
# 3-8 = jackpot (three of a kind). The game's three-reel odds table has the same nine
# steps, each a running total, and the script says the result index matches the
# server's thresholds. So jackpot = 1 - the step before the first jackpot result.
SLOT_CURVE, FIRST_JACKPOT = "XPD_AC_SlotChances_ThreeTumbler", 3


def slot_jackpot(tsv):
    path = tsv_source.newest(os.path.join(tsv, "CURV_Export_*_POINTS.tsv"), required=False)
    pts = {}
    for r in (B._read_tsv(path) if path else []):
        if r.get("EDID") == SLOT_CURVE:
            pts[int(float(r["X"]))] = float(r["Y"])
    return 1 - pts[FIRST_JACKPOT - 1] if len(pts) == 9 else None


# Machines in cells Mappalachia leaves out, once Duchess confirms players can get
# there. No coordinates on purpose: there is no map picture to draw them on.
EXTRA_MACHINES = os.path.join(REPO, "data", "farming_spawns", "machines_not_in_mappalachia.tsv")


def extra_machines(bases, seen):
    if not os.path.exists(EXTRA_MACHINES):
        return {}
    with open(EXTRA_MACHINES, encoding="utf-8", newline="") as fh:
        rows = [r for r in csv.DictReader(fh, delimiter="\t") if r["base"].upper() in bases]
    return {int(r["ref"], 16): (None, None, r["region"], r["marker"], "machine")
            for r in rows if int(r["ref"], 16) not in seen}


# Fallout 4's Port-A-Diner formula (fallout.wiki / Fallout Wiki): percent =
# (Luck x 4 + failed tries) / 20. The Fallout 76 roll runs on Bethesda's servers —
# the client script is a stub that only carries Luck and the pie — so the page says
# the numbers are Fallout 4's. Checked 22 Dec 2026: no GMST/GLOB/CURV/exe setting.
def luck_pct(luck, failed):
    return min(100.0, (luck * 4 + failed) / 20.0)


def tries_for(luck, chance):
    miss, n = 1.0, 0
    while 1 - miss < chance:
        miss *= 1 - luck_pct(luck, n) / 100
        n += 1
    return n


def luck_tip(machine, food):
    pct = lambda v: f"{v:.2f}".rstrip("0").rstrip(".") + "%"
    return collections.OrderedDict([
        ("heading", f"Luck and the {machine}"),
        ("text", f"The {machine} uses your Luck when it tries to grab the {food}. How much each "
                 "point helps is worked out on Bethesda's servers, so the Fallout 76 numbers are "
                 "not in the game files. The table uses the Fallout 4 formula, which the Fallout "
                 "Wiki also lists for Fallout 76: (Luck x 4 + failed tries) / 20. Treat it as a "
                 "guide, not a confirmed Fallout 76 rate."),
        ("table", collections.OrderedDict([
            ("title", "Chance of a pie by Luck (1 to 100)" if "Pie" in food
                      else f"Chance of a {food} by Luck (1 to 100)"),
            ("note", "Fallout 4 formula, not confirmed for Fallout 76. The chance goes up a little "
                     "with every failed try. The last column is how many tries it takes to have an "
                     "even (50%) chance of having had one by then."),
            ("heads", ["Luck", "First try", "After 10 failed tries", "After 50 failed tries",
                       "Tries for a 50% chance"]),
            ("rows", [[str(n), pct(luck_pct(n, 0)), pct(luck_pct(n, 10)), pct(luck_pct(n, 50)),
                       str(tries_for(n, 0.5))] for n in range(1, 101)]),
        ])),
    ])


def add_machines(doc, food, regions, ctx):
    """Counts, notes and the Luck table for a page whose food comes out of a machine."""
    disp = dispensers(ctx["tsv"], food["form_ids"])
    spots = [(reg, loc, sp) for reg in regions for loc in reg["locations"] for sp in loc["spawns"]]
    mach = [s for s in spots if s[2]["source_type"] == "machine"]
    camp = [d for d in disp if not d["placed"]]
    if camp and isinstance(doc.get("drop_rates"), dict):
        jp = slot_jackpot(ctx["tsv"])
        odds = (f"Going by the game's odds table for three-reel slot machines, a jackpot is a "
                f"{B._fmt_rate(jp)} chance per spin." if jp else
                "The chance of a jackpot is not in the game files.")
        doc["drop_rates"]["resource_generators"] = {"note": " ".join(
            f"The {d['name']} C.A.M.P. item gives a {food['name']} as its jackpot prize. "
            f"{odds}" if "jackpot" in d["prop"].lower()
            else f"The {d['name']} C.A.M.P. item can give a {food['name']}." for d in camp)}
    if not mach:
        return
    name = next(d["name"] for d in disp if d["placed"])
    loose = [s for s in spots if s[2]["source_type"] != "machine"]
    doc["breakdown_lead"] = "Spawns here:"
    doc["fixed_counts"] = [{"count": len(mach), "label": f"{name}s"}]
    if loose:
        doc["fixed_counts"].append({"count": len(loose), "label":
                                    f"{food['name']} you can pick up"})
        part = sorted({s[2]["chance"] for s in loose if s[2].get("chance", 1) < 0.9999})
        if part:
            doc["drop_rates"]["world_spawns"] = {
                "rate": part[0], "rate_display": B._fmt_rate(part[0]), "marker_label": food["name"],
                "banner_label": f"{food['name']} you can pick up"}
    luck = any(d["placed"] and d["luck"] for d in disp)
    doc["fixed_note"] = [f"The {name} is always there, but getting a {food['name']} out of it is a "
                         "roll." + (" The chance goes up with your Luck: see the table in Farming "
                                    "Tips and Tricks." if luck else "")]
    ft = doc.get("farming_tips")
    if ft:
        where = " and ".join(sorted({s[1]["marker"] for s in loose}))
        ft["spawn_note"] = (f"Most {food['name']} locations are {name}s. Activate the machine and it "
                            f"tries to grab the {food['name']} for you." +
                            (f" The only one lying in the world is at {where}." if loose else ""))
        if luck:
            ft["tips"] = [luck_tip(name, food["name"])]


def add_notes(doc, food):
    """Hand-written lines for one food (data/pre_war_food_notes.json): how the CAMP candy
    bowls work, when vendors stock it, and other things no loot list says."""
    try:
        with open(NOTES, encoding="utf-8") as fh:
            n = json.load(fh).get(food["name"]) or {}
    except FileNotFoundError:
        return
    if n.get("resource_note") and isinstance(doc.get("drop_rates"), dict):
        node = doc["drop_rates"].get("resource_generators") or collections.OrderedDict()
        node["note"] = n["resource_note"]
        doc["drop_rates"]["resource_generators"] = node
    if n.get("vendors_note"):
        doc["vendors_note"] = n["vendors_note"]
    if n.get("tips") and doc.get("farming_tips"):
        doc["farming_tips"]["tips"] = (doc["farming_tips"].get("tips") or []) + n["tips"]


def interior_maps(page, slug, base, prev):
    """Cards for the interior maps drawn by render_pre_war_food_maps.py. CI has no
    Guides folder, so it keeps the last build's list."""
    root = os.environ.get("GUIDES_ROOT") or ""
    path = os.path.join(root, ".Farming - Non Perishable", page, "04 Interior Maps",
                        "interior_cells.csv")
    if not root or not os.path.exists(path):
        return prev or []
    out = []
    with open(path, encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("file"):
                n = int(r.get("total_spawns") or 0)
                nm = MARKER_RENAMES.get(r["display_name"], r["display_name"])
                out.append({"name": nm, "url": base + r["file"],
                            "desc": f"{n} spawn{'' if n == 1 else 's'} inside ({r['region']})"})
    return sorted(out, key=lambda m: m["name"].lower())


# ── Fixed spawns, one food at a time ────────────────────────────────────────
def spot_chance(sp, item, src, ctx):
    """The chance this one spot has anything on it (rng76). The food itself placed in
    the world is 1; a leveled list dedicated to the food keeps the list's own chance.
    A spot can sit in two lists' references, so go by the dedicated one (`via`)."""
    ref = src["direct_refrs"].get(sp["ref"].zfill(8)) or {}
    edid = ctx["tables"]["parent_edid"]
    lst = [L for L in sorted(src["lvli_closure"]) if ref.get("dedicated") and edid.get(L) == ref["via"]]
    if not lst:                                # `via` is an EDID: the food's own = placed as is
        return 1
    p = ctx["rates"].appearance(lst[:1], set(item["form_ids"]))
    if not p:
        raise ValueError(f"{item['name']}: {ref['via']} works out at 0%, so the lookup is wrong")
    return round(p, 6)


def spot_breakdown(item, loc, src, ctx):
    """One breakdown row per chance: "7x Cram (25% each)", "1x Cram (100% each)"."""
    by = collections.Counter()
    for sp in loc["spawns"]:
        p = spot_chance(sp, item, src, ctx)
        if p < 0.9999:
            sp["chance"] = p
        by[1 if p >= 0.9999 else p] += 1
    return [{"label": item["name"], "count": n, "rate_key": "static" if p == 1 else "",
             "rate_display": B._fmt_rate(p), "note": ""}
            for p, n in sorted(by.items(), key=lambda kv: (-kv[1], -kv[0]))]


def split_by_chance(doc, cache):
    """FIXED_100_PAGES: move every spot under 100% from doc["fixed_items"] to
    doc["chance_items"] (same shape). A place with both kinds is listed in both, each
    with its own spots. Runs last, so photos and grouped spots are already on."""
    chance_items = []
    for f in doc["fixed_items"]:
        halves = {False: [], True: []}
        for reg in f["regions"]:
            for low, out in halves.items():
                locs = []
                for loc in reg["locations"]:
                    sps = [s for s in loc["spawns"] if (s.get("chance", 1) < 0.9999) == low]
                    if len(sps) == len(loc["spawns"]):
                        locs.append(loc)
                    elif sps:
                        locs.append(_part_of(loc, sps, low, f["name"]))
                out.append({**reg, "locations": locs})
        ch = collections.OrderedDict(f)
        ch["regions"] = halves[True]
        ch["full_map"] = f["full_map"].replace(".jpg", "-chance-map.jpg")
        ch["chances"] = sorted({b["rate_display"] for r in halves[True] for l in r["locations"]
                                for b in l["breakdown"]})
        f["regions"] = halves[False]
        for x in (f, ch):
            x["total"] = sum(l["count"] for r in x["regions"] for l in r["locations"])
            internal.stamp(x, x["regions"], cache)
        # Chance spots: names and region maps only, no photos (Duchess, 28 Dec 2026). A
        # written direction stays, and so does an interior map (Atlantic City, The Pitt).
        for loc in [l for r in ch["regions"] for l in r["locations"]]:
            for x in [loc] + loc["spawns"]:
                for k in ("image_bottom", "image_entrance", "images_more"):
                    x.pop(k, None)
                if not (x.get("image_top") or "").endswith("-cell-map.jpg"):
                    x["image_top"] = ""
        if ch["total"]:
            chance_items.append(ch)
    doc["chance_items"] = chance_items


def _part_of(loc, sps, low, name):
    """One place's fixed (or chance) spots only, renumbered from #1."""
    part = collections.OrderedDict(loc)
    refs = [s.get("refs") or [s["ref"]] for s in sps]
    part["refs"] = [r for rs in refs for r in rs]
    part["count"] = len(part["refs"])
    part["sources"] = {}
    part["spawns"], n = [], 0
    for s, rs in zip(sps, refs):
        k = s["source_type"]
        part["sources"][k] = part["sources"].get(k, 0) + len(rs)
        num = f" #{n + 1}" + (f" to #{n + len(rs)}" if len(rs) > 1 else "")
        part["spawns"].append({**s, "label": name + (num if part["count"] > 1 else "")})
        n += len(rs)
    part["coords"] = sps[0]["coords"]
    part["breakdown"] = [b for b in loc["breakdown"] if (b["rate_key"] != "static") == low]
    return part


def label_machine_spots(item, loc, machine, src, ctx):
    """Labels + breakdown for one marker on a page with machines. A loose spawn keeps
    its list's own chance (rng76), so a 50% spot never reads as 100%."""
    kinds = collections.OrderedDict()
    for sp in loc["spawns"]:
        kinds.setdefault(sp["source_type"] == "machine", []).append(sp)
    loc["breakdown"] = []
    for is_machine, sps in kinds.items():
        name = machine if is_machine else item["name"]
        for i, sp in enumerate(sps, 1):
            sp["label"] = f"{name} #{i}" if len(sps) > 1 else name
        key = ""
        if not is_machine:
            key = "static"
            for sp in sps:
                p = spot_chance(sp, item, src, ctx)
                if p < 0.9999:
                    sp["chance"], key = p, "world_spawns"
        loc["breakdown"].append({"label": name, "count": len(sps), "rate_key": key, "note": ""})


def fixed_spawns(item, ctx, keep):
    """(regions, total) — only the points that can ONLY ever be this food."""
    recs = [{"formid": f, "sig": "ALCH", "edid": e, "world_source_type": "static"}
            for f, e in zip(item["form_ids"], item["edids"])]
    src = esources.get_sources(recs, ctx["tables"], ctx["classify"], place_item_bases=True)
    only = {
        "lvli_closure": src["lvli_closure"],
        # the food's own base placed straight into the world
        "placed_bases": {f.upper(): {"sig": "ALCH", "edid": "", "source_type": "static",
                                     "via": "item-base"} for f in item["form_ids"]},
        # REFRs of the food itself, or of a leveled list dedicated to it
        "direct_refrs": {k: v for k, v in src["direct_refrs"].items() if v.get("dedicated")},
    }
    machines = [d for d in dispensers(ctx["tsv"], item["form_ids"]) if d["placed"]]
    for d in machines:
        only["placed_bases"][d["fid"]] = {"sig": "ACTI", "edid": d["edid"],
                                          "source_type": "machine", "via": "script"}
    seen, _n = ebuild.resolve_placements(only, ctx["geo"], ctx["cur"], ctx["cache"], ctx["db_ok"])
    seen.update(extra_machines({d["fid"] for d in machines}, seen))
    names = MARKER_RENAMES if machines else {}
    seen = {k: v[:3] + (names.get(v[3], v[3]),) + v[4:]
            for k, v in seen.items() if v[4] in FIXED_TYPES}
    route = route_order.load(f"{SLUG}:{item['key']}")
    regions, _st, unresolved, _total, placements = ebuild.group_regions(
        seen, ALL_REGIONS, keep, route=route)
    for reg in regions:
        for loc in reg["locations"]:
            if machines:                       # machines and loose food named apart
                label_machine_spots(item, loc, machines[0]["name"], src, ctx)
                continue
            n = len(loc["spawns"])
            for i, sp in enumerate(loc["spawns"], 1):
                sp["label"] = f"{item['name']} #{i}" if n > 1 else item["name"]
            loc["breakdown"] = spot_breakdown(item, loc, src, ctx)
    if unresolved:
        print(f"    {item['name']}: {sum(unresolved.values())} unresolved placement(s)")
    return regions, placements


# ── Mixed pre-war food lists (Chance to Spawn) ──────────────────────────────
def mixed_lists(items, ctx):
    """World-placed leveled lists whose every leaf is a pre-war food, but which
    can hand out more than one food. -> [(list FormID, [item, ...])]"""
    t = ctx["tables"]
    by_fid = {f: it for it in items for f in it["form_ids"]}
    allf = set(by_fid)
    closure = esources._closure(allf, t["c2p"])
    cache, out = {}, []
    for lv in sorted(closure):
        if not any(s == "REFR" for _rf, _e, s in t["lvli_refs"].get(lv, ())):
            continue
        leaves = esources._leaves(lv, t["p2c"], cache)
        if not leaves or not leaves <= allf:
            continue
        foods = []
        for f in sorted(leaves):
            if by_fid[f] not in foods:
                foods.append(by_fid[f])
        if len(foods) >= 2:
            out.append((lv, foods))
    return out


def mixed_data(items, ctx, page_urls):
    """Every mixed list once: [{lv, seen, rates: {food name: (p, url)}}]."""
    out = []
    for lv, foods in mixed_lists(items, ctx):
        refrs = {rf: {"edid": e, "dedicated": False, "via": lv}
                 for rf, e, s in ctx["tables"]["lvli_refs"].get(lv, ()) if s == "REFR"}
        seen, _n = ebuild.resolve_placements(
            {"lvli_closure": {lv}, "placed_bases": {}, "direct_refrs": refrs},
            ctx["geo"], ctx["cur"], ctx["cache"], ctx["db_ok"])
        rates = collections.OrderedDict()
        for it in foods:
            p = ctx["rates"].appearance([lv], set(it["form_ids"]))
            if p > 0:
                url = next((page_urls[f] for f in it["form_ids"] if f in page_urls), "")
                rates[it["name"]] = (p, url)
        out.append({"lv": lv, "seen": seen, "rates": rates})
        print(f"    mixed list {ctx['tables']['parent_edid'].get(lv, lv)}: "
              f"{len(seen)} points, {len(rates)} foods")
    return out


def chance_spawns(page_items, mixed):
    """Chance to Spawn for ONE page: the mixed lists that can give this page's
    food(s), with only those foods in the table. The region maps are the shared
    set in CHANCE_MAP_BASE (as of Oct 2026 there is one mixed list, so every
    page's chance spots are the same spots)."""
    names = [it["name"] for it in page_items]
    use = [m for m in mixed if any(n in m["rates"] for n in names)]
    pools, seen_all = [], {}
    for i, m in enumerate(use, 1):
        seen_all.update(m["seen"])
        block = ebuild.group_chance(m["seen"], ALL_REGIONS)
        contents = []
        for n in names:
            if n in m["rates"]:
                p, _url = m["rates"][n]
                contents.append(collections.OrderedDict([
                    ("name", n), ("rate", round(p, 6)), ("rate_display", B._fmt_rate(p))]))
        pools.append(collections.OrderedDict([
            ("name", "Mixed pre-war food spawn" + (f" {i}" if len(use) > 1 else "")),
            ("list_id", m["lv"]),
            ("total_markers", block["total_markers"]),
            ("total", block["total"]),
            ("contents", contents),
        ]))
    cs = ebuild.group_chance(seen_all, ALL_REGIONS)
    out = collections.OrderedDict()
    out["pools"] = pools
    out["regions"] = cs["regions"]
    out["total_markers"] = cs["total_markers"]
    out["total"] = cs["total"]
    out["show_maps"] = True
    out["map_base"] = CHANCE_MAP_BASE
    if cs["total_markers"]:
        what = " or ".join(names)
        out["lead"] = (f"These {cs['total_markers']} locations have mixed pre-war food "
                       f"spots. Each spot gives one pre-war food, or nothing. The table "
                       f"shows the chance per spot that it is {what}. The locations are "
                       f"listed by name only — open a region map to see where they are.")
    return out



# ── Script effects that cast a random spell (Mystery Candy) ─────────────────
# Spooky_MysteryTreat's only effect is HalloweenCandyRandomEffect ("Mystery Treat"),
# a SCRIPT effect: its Papyrus script casts one of several SPELs. Which spells is a
# script property, so it is read from the MGEF export's VMAD_Scripts column
# (!!!Wordpress - ExportMGEFToTSV.pas, Oct 2026). Until the MGEF export is re-run
# with that column, fall back to the spells named after the effect
# (HalloweenCandyRandomEffect -> HalloweenCandy_*). The pick is made in the script,
# so the game files carry no odds — the page lists the outcomes, no percentages.
_REF_RE = re.compile(r"([0-9A-Fa-f]{8}):([^:|#]*):SPEL")


def _spell_tables(tsv):
    head = tsv_source.newest(os.path.join(tsv, "SPEL_Export_*_HEADER.tsv"), required=False)
    eff = tsv_source.newest(os.path.join(tsv, "SPEL_Export_*_EFFECTS.tsv"), required=False)
    spells = collections.OrderedDict()
    for r in (B._read_tsv(head) if head else []):
        spells[(r.get("SPEL_FormID") or "").upper()] = {
            "edid": r.get("SPEL_EDID") or "", "name": (r.get("SPEL_FULL") or "").strip(),
            "effects": []}
    for r in (B._read_tsv(eff) if eff else []):
        sp = spells.get((r.get("SPEL_FormID") or "").upper())
        if sp is not None:
            sp["effects"].append((r.get("EFID_MGEF_EDID") or "", (r.get("EFID_MGEF_FULL") or "").strip(),
                                  B._safe_num(r.get("EFIT_Magnitude")) or 0,
                                  B._safe_num(r.get("EFIT_Duration")) or 0))
    return spells


def _mgef_vmad(tsv):
    path = tsv_source.newest(os.path.join(tsv, "MGEF_Export_*.tsv"), required=False)
    out = {}
    for r in (B._read_tsv(path) if path else []):
        v = r.get("VMAD_Scripts")
        if v is None:
            return None                    # export predates the VMAD column
        out[(r.get("EDID") or "")] = v
    return out


def _effect_text(full, mag, dur):
    label = re.sub(r"^(Fortify|Restore)\s+", "", full)
    label = re.sub(r"\s+Food$", "", label)
    m = re.match(r"^(Reduce|Damage)\s+(.+)$", label)
    txt = label
    if mag:
        txt = (f"-{mag:g} {m.group(2)}" if m else f"+{mag:g} {label}")
    t = B._fmt_minutes(dur) if dur and dur >= 60 else (f"{dur:g}s" if dur and mag else None)
    return txt + (f" ({t})" if t else "")


def random_spell_buffs(mgef_edids, tsv, cache={}):
    """[{name, effects:[text]}] for a food whose effect casts a random spell."""
    if "spells" not in cache:
        cache["spells"] = _spell_tables(tsv)
        cache["vmad"] = _mgef_vmad(tsv)
    spells, vmad = cache["spells"], cache["vmad"]
    picked = []
    for ed in mgef_edids:
        if vmad is not None and vmad.get(ed):
            fids = [m.group(1).upper() for m in _REF_RE.finditer(vmad[ed])]
            picked += [spells[f] for f in fids if f in spells]
        elif vmad is None and ed.endswith("RandomEffect"):
            stem = ed[:-len("RandomEffect")].lower() + "_"
            picked += [sp for sp in spells.values() if sp["edid"].lower().startswith(stem)]
    out, seen = [], set()
    for sp in picked:
        # a spell made only of a "Duration" helper (the blackout timer) is not an outcome
        if not sp["effects"] or all("duration" in e[0].lower() for e in sp["effects"]):
            continue
        if sp["edid"] in seen:
            continue
        seen.add(sp["edid"])
        out.append(collections.OrderedDict([
            ("name", sp["name"]),
            ("effects", [_effect_text(e[1], e[2], e[3]) for e in sp["effects"]])]))
    return out

# ── The pages ───────────────────────────────────────────────────────────────
def _load_state(path):
    try:
        return json.load(open(path, encoding="utf-8"), object_pairs_hook=collections.OrderedDict)
    except Exception:
        return {}


def base_name(name):
    return name[:-len(NO_RADS)] if name.endswith(NO_RADS) else name


# Every food carrying one of these keywords shares ONE page (rule 3 above).
SHARED_PAGE_KEYWORDS = ("ObjectTypeBubblegum",)
# A *_PreWar_Clean record whose base EDID is another food joins that food (rule 2).
CLEAN_SUFFIX = re.compile(r"_PreWar_Clean$", re.I)
# Pages Duchess has taken off the site: page slug -> why. No doc is written.
EXCLUDED_PAGES = {
    "fasnacht-donut": "removed by Duchess, 11 Oct 2026",
}


def _page_key(it, by_edid):
    """The group a food belongs to: a shared-keyword page, its base food's page,
    or its own (rad-free twins share a name, so they land together here)."""
    for kw in SHARED_PAGE_KEYWORDS:
        if f"{kw}[" in (it.get("kw") or ""):
            return "kw:" + kw
    for e in it["edids"]:
        base = CLEAN_SUFFIX.sub("", e or "")
        other = by_edid.get(base.lower()) if base != e else None
        if other is not None and other is not it:
            return "name:" + base_name(other["name"]).lower()
    return "name:" + base_name(it["name"]).lower()


def _page_name(foods):
    """The member name every other member contains, else the first A-Z."""
    names = [base_name(it["name"]) for it in foods]
    for n in sorted(names, key=len):
        if all(n.lower() in m.lower() for m in names):
            return n
    return sorted(names, key=str.lower)[0]


def page_groups(items, page_urls):
    """-> ([(page slug, page name, [item, ...])], [skipped item names])

    One page per food, except the sharing rules in the module docstring. A food
    that already has its own guide keeps it and drops out of its group; a group
    left with nothing gets no page."""
    by_edid = {e.lower(): it for it in items for e in it["edids"] if e}
    groups = collections.OrderedDict()
    for it in items:
        groups.setdefault(_page_key(it, by_edid), []).append(it)
    pages, skipped = [], []
    for foods in groups.values():
        own = [it for it in foods if any(f in page_urls for f in it["form_ids"])]
        rest = [it for it in foods if it not in own]
        if own and all(base_name(it["name"]).lower() ==
                       base_name(own[0]["name"]).lower() for it in foods):
            # a food with its own guide takes its rad-free twin with it
            skipped += [it["name"] for it in rest]
            continue
        if not rest:
            continue
        name = _page_name(rest)
        rest.sort(key=lambda it: (base_name(it["name"]).lower() != name.lower(),
                                  it["name"].endswith(NO_RADS), it["name"].lower()))
        slug = slugify(name)
        if slug in EXCLUDED_PAGES:
            print(f"  no page for {name}: {EXCLUDED_PAGES[slug]}")
            continue
        pages.append((slug, name, rest))
    return pages, skipped


def food_folder(base, foods, it):
    """Site map folder for a food: always its page's folder. Every food on a
    shared page is drawn on ONE combined map (Duchess, 11 Oct 2026) — no
    no-rads/ or per-food sub-folders any more."""
    return base


def _covers_blurb(name, foods):
    names = [it["name"] for it in foods]
    if all(base_name(n) == name for n in names):
        return (f"Every {name} spawn in Fallout 76, with and without radiation: where "
                f"each spawns, what it does, and where else you can get it.")
    listed = ", ".join(names[:-1]) + " and " + names[-1]
    return (f"This guide covers {listed}. Each one has its own entry in every "
            f"section: where it spawns, what it does, and where else you can get it.")


def _clean_sub(s):
    """Trim a food's source sections (also for docs read back from --state)."""
    for m in (s.get("treasure_maps") or {}).get("maps") or []:
        m.pop("sources", None)          # audit trail, never rendered
    cont = (s.get("drop_rates") or {}).get("containers")
    if isinstance(cont, dict) and isinstance(cont.get("types"), list):
        cont["types"] = [t for t in cont["types"]
                         if not re.match(r"(?i)^(test|qa|debug)\b", t.get("name") or "")
                         and not re.search(r"(?i)\bcounts items\b", t.get("name") or "")]
    return s


def _rejoin_producers(s, fids, ctx, page_name):
    """Collectron / generator cards are cheap, so re-joined every build instead of
    read back from a --state file (toggle notes / workshop names came later)."""
    if not fids or not isinstance(s.get("drop_rates"), dict):
        return
    for k in ("collectrons", "resource_generators"):
        node = s["drop_rates"].get(k)
        if isinstance(node, dict):
            node.pop("entries", None)
    B._patch_camp_producers(s, set(fids), ctx["dist"], ctx["rates"], data_dir=ctx["tsv"])
    # card rows use the in-game FULL name; use the page's name so a rad-free copy
    # reads "Salisbury Steak (no rads)", matching the rest of the page
    for k in ("collectrons", "resource_generators"):
        for e in ((s["drop_rates"].get(k) or {}).get("entries") or []):
            for row in e.get("items") or []:
                row["name"] = page_name.get(row.get("form_id"), row.get("name"))


def build(ctx, state_path=None, budget=None, only=None):
    """`state_path` + `budget` (seconds) let a slow local run be done in chunks:
    each food's source sections are saved to the state file as they finish, and a
    run that hits the budget stops and exits 3 so it can simply be run again. CI
    passes neither and builds the lot in one go."""
    t0 = time.time()
    out_dir = ctx["out_dir"]
    items = discover_items(ctx["tsv"])
    page_urls = own_pages()
    pages, skipped = page_groups(items, page_urls)
    if only:                                   # --only <page slug>: one page, the rest left alone
        pages = [p for p in pages if p[0] == only]
        if not pages:
            sys.exit(f"[{SLUG}] no page called {only}")
    old_paths = [os.path.join(out_dir, f"{slug}_spawns.json") for slug, _n, _f in pages]
    # pages merged away (or removed) since the last build still hold any photos
    # and directions for their food — read them after the live pages
    try:
        prev = json.load(open(os.path.join(out_dir, MANIFEST), encoding="utf-8"))["pages"]
        old_paths += [os.path.join(out_dir, f"{p['slug']}_spawns.json") for p in prev
                      if os.path.join(out_dir, f"{p['slug']}_spawns.json") not in old_paths]
    except Exception:
        pass
    keep_all = load_keep(old_paths + [os.path.join(out_dir, f"{SLUG}_spawns.json")])
    state = _load_state(state_path) if state_path else {}
    page_name = {f: it["name"] for it in items for f in it["form_ids"]}

    # Pass 1 — every food's fixed spawns and source sections (the slow part).
    food = {}
    for slug, _name, foods in pages:
        for it in foods:
            regions, n = fixed_spawns(it, ctx, keep_all.get(it["key"], {}))
            sig = ",".join(it["form_ids"]) + f"|{bool(n)}|{STATE_VERSION}"
            hit = state.get(it["key"])
            if hit and hit.get("sig") == sig:
                sub = hit["doc"]
            else:
                if budget and time.time() - t0 > budget:
                    print(f"[{SLUG}] time budget reached — run again to carry on "
                          f"({len(state)} foods saved in {state_path}).")
                    return None
                sub = item_doc(it, ctx, bool(n))
                if state_path:
                    state[it["key"]] = {"sig": sig, "doc": sub}
                    with open(state_path, "w", encoding="utf-8") as fh:
                        json.dump(state, fh, ensure_ascii=False)
            sub = _clean_sub(collections.OrderedDict(sub))
            _rejoin_producers(sub, it["form_ids"], ctx, page_name)
            used_for, tips = uses_and_tips(it, ctx, bool(n))
            food[it["key"]] = (sub, used_for, tips, regions, n)
            print(f"  {it['name']:<38} fixed:{n:>4}  -> {slug}")

    mixed = mixed_data(items, ctx, page_urls)
    os.makedirs(out_dir, exist_ok=True)
    meta = {"generated": datetime.date.today().isoformat(),
            "source": "CHAL 'Pre-war Food' keyword -> ALCH; LVLI + Mappalachia "
                      "Position (cached for CI) — src/build_pre_war_food_guide.py"}
    manifest = []
    for slug, name, foods in pages:
        base = UPLOADS + slug + "/"
        doc = collections.OrderedDict()
        doc["_meta"] = meta
        doc["set"] = slug
        doc["slug"] = slug
        doc["name"] = name
        doc["page_title"] = f"{name} Location Guide"
        if len(foods) == 1:
            it = foods[0]
            sub, used_for, tips, regions, n = food[it["key"]]
            doc["blurb"] = (f"Every {name} spawn in Fallout 76: where it spawns, what it "
                            f"does, and where else you can get it.")
            doc["food_key"] = it["key"]
            doc["form_ids"] = it["form_ids"]
            doc["used_for"] = used_for
            if tips:
                doc["farming_tips"] = tips
            for k, v in sub.items():
                if k not in ("name", "form_ids"):
                    doc[k] = v
            doc["regions"] = regions
            doc["total"] = n
            internal.stamp(doc, regions, ctx["cache"])
            add_machines(doc, it, regions, ctx)
            add_notes(doc, it)
            if not n and not chance_spawns(foods, mixed)["total"]:
                doc["blurb"] = (f"{name} doesn't spawn in the world. This page covers where to "
                                f"get it in Fallout 76 and what it does.")
        else:
            doc["blurb"] = _covers_blurb(name, foods)
            subs, fixed = [], []
            for it in foods:
                sub, used_for, tips, regions, n = food[it["key"]]
                s = collections.OrderedDict([("name", it["name"]), ("form_ids", it["form_ids"]),
                                             ("used_for", used_for)])
                if tips:
                    s["farming_tips"] = tips
                for k, v in sub.items():
                    if k not in ("name", "form_ids"):
                        s[k] = v
                subs.append(s)
                if n:
                    fbase = food_folder(base, foods, it)
                    fixed.append(collections.OrderedDict([
                        ("name", it["name"]), ("key", it["key"]), ("form_ids", it["form_ids"]),
                        ("total", n), ("map_base", fbase),
                        ("full_map", base + slug + ".jpg"), ("regions", regions)]))
                    internal.stamp(fixed[-1], regions, ctx["cache"])
            doc["items"] = [collections.OrderedDict(
                [("name", it["name"]), ("form_ids", it["form_ids"])]) for it in foods]
            doc["sub_items"] = subs
            doc["fixed_items"] = fixed
            doc["regions"] = [{"region": r, "locations": []} for r in ALL_REGIONS]
        doc["map_base"] = base
        doc["map_ext"] = ".jpg"
        if len(foods) == 1 and doc["total"]:
            doc["full_map"] = base + foods[0]["key"] + ".jpg"
        # render_pre_war_food_maps.py draws these; add_spawn_map_base.py and
        # render_all_maps.py skip any doc that names its own renderer.
        doc["own_map_renderer"] = "render_pre_war_food_maps.py"
        doc["chance_spawns"] = chance_spawns(foods, mixed)
        path = os.path.join(out_dir, f"{slug}_spawns.json")
        # Machine pages, and the pages named in MAPS_EXPAND_PAGES, use the Maps root expand
        if doc.get("fixed_counts") or slug in MAPS_EXPAND_PAGES:
            doc["maps_expand"] = True
            try:
                prev_ints = json.load(open(path, encoding="utf-8")).get("interior_maps")
            except Exception:
                prev_ints = []
            doc["interior_maps"] = interior_maps(name, slug, base, prev_ints)
            # An indoor spot shows its interior map in the Map location slot (as the
            # NPC spawn pages do). A photo Duchess has added there always wins.
            # A map left in the folder for a place no longer on the page (an instanced copy
            # counted with its main building, like Watoga Raider Arena) gets no card.
            here = {MARKER_RENAMES.get(l["marker"], l["marker"]) for r in doc["regions"]
                    + [r for f in doc.get("fixed_items") or [] for r in f["regions"]] for l in r["locations"]}
            for m in [m for m in doc["interior_maps"] if m["name"] not in here]:
                print(f"    {name}: no spawns at {m['name']}, map card left off")
            doc["interior_maps"] = [m for m in doc["interior_maps"] if m["name"] in here]
            ints = {m["name"]: m["url"] for m in doc["interior_maps"]}
            for reg in doc["regions"] + [r for f in doc.get("fixed_items") or []
                                         for r in f["regions"]]:
                for loc in reg["locations"]:
                    # An outdoor spot can share its interior's name (Highway Town).
                    if internal.internal_total([{"locations": [loc]}], ctx["cache"]) == 0:
                        continue
                    top = loc.get("image_top") or ""
                    if not top or top.endswith("-cell-map.jpg"):
                        loc["image_top"] = ints.get(
                            MARKER_RENAMES.get(loc["marker"], loc["marker"]), "")
        # Duchess's own photos, notes and grouped spots (data/farming_guide_extras.json,
        # keyed by food). After the interior maps, so her map shot wins over a cell map.
        for it in foods:
            fi = next((f for f in doc.get("fixed_items") or [] if f["key"] == it["key"]), None)
            if fi or not doc.get("fixed_items"):
                _apply_guide_extras({"slug": it["key"], "name": it["name"]},
                                    fi["regions"] if fi else doc["regions"])
        if slug in FIXED_100_PAGES:
            split_by_chance(doc, ctx["cache"])
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False, indent=1)
        manifest.append(collections.OrderedDict([
            ("slug", slug), ("name", name), ("url", PAGE_URL.format(slug=slug)),
            ("foods", [collections.OrderedDict([
                ("name", it["name"]), ("key", it["key"]), ("form_ids", it["form_ids"]),
                ("fixed", food[it["key"]][4]),
                ("map_base", food_folder(base, foods, it))])
                for it in foods])]))

    if only:
        old = json.load(open(os.path.join(out_dir, MANIFEST), encoding="utf-8"),
                        object_pairs_hook=collections.OrderedDict)
        meta, new = old["_meta"], {p["slug"]: p for p in manifest}
        manifest = [new.get(p["slug"], p) for p in old["pages"]]
    with open(os.path.join(out_dir, MANIFEST), "w", encoding="utf-8") as fh:
        json.dump({"_meta": meta, "chance_map_base": CHANCE_MAP_BASE, "pages": manifest},
                  fh, ensure_ascii=False, indent=1)
    if skipped:
        print(f"  no page (their food already has its own guide): {', '.join(skipped)}")
    print(f"[{SLUG}] {len(items)} foods -> {len(pages)} pages "
          f"({sum(1 for p in pages if len(p[2]) > 1)} shared) in "
          f"{os.path.relpath(out_dir, REPO)}")
    return out_dir


def load_ctx(pts):
    channel = "pts" if pts else "live"
    dist = os.path.join(REPO, "dist", "pts") if pts else os.path.join(REPO, "dist")
    tsv = os.path.join(REPO, "tsv", "pts") if pts else os.path.join(REPO, "tsv")
    data = rng76.Rng76Data.from_tsv_root(tsv)

    def dist_file(name):
        p = os.path.join(dist, name)
        return p if os.path.exists(p) else os.path.join(REPO, "dist", name)

    tables = esources.load_tables(tsv)
    db_ok = os.path.exists(MAPPALACHIA_DB)
    geo = cur = None
    if db_ok:
        from spawns_engine.geo import Geo
        geo = Geo(MAPPALACHIA_DB)
        cur = sqlite3.connect(MAPPALACHIA_DB).cursor()
    cache = ebuild.load_cache(GEO_CACHE)
    if not db_ok and not cache:
        sys.exit(f"[{SLUG}] No Mappalachia DB and no geo cache — run once locally with "
                 f"MAPPALACHIA_DB set to seed {os.path.relpath(GEO_CACHE, REPO)}.")
    print(f"[{SLUG}] {'Mappalachia DB found' if db_ok else 'no DB — using the committed geo cache'}"
          f" ({channel})")
    return {
        "channel": channel, "dist": dist, "tsv": tsv,
        "out_dir": os.path.join(dist, "farming_spawns"),
        "recipe_guide": json.load(open(dist_file("recipe_guide.json"), encoding="utf-8")),
        "bench_cat": B._bench_category_map(dist_file("cobj-recipes.json")),
        "guide_urls": B._load_guide_urls(),
        "modifiers": B.build_modifiers(tsv),
        "tables": tables,
        "classify": make_farming_classify(nests=False),
        "rates": B.VendorRates(data),
        "cont_names": B._load_cont_names(tsv),
        "cont_bases": B.live_cont_bases(tsv),
        "vendors": B._load_vendor_master(dist),
        "can_do": can_do_items(tables),
        "db_ok": db_ok, "geo": geo, "cur": cur, "cache": cache,
    }


def _arg(argv, name):
    if name in argv:
        i = argv.index(name)
        return argv[i + 1] if i + 1 < len(argv) else None
    return None


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    state_path = _arg(argv, "--state")
    budget = _arg(argv, "--budget-seconds")
    ctx = load_ctx("--pts" in argv)
    done = build(ctx, state_path, float(budget) if budget else None,
                 _arg(argv, "--only"))
    if ctx["db_ok"]:
        ebuild.save_cache(ctx["cache"], GEO_CACHE)
        print(f"[{SLUG}] geo cache saved ({len(ctx['cache'])} placements) for DB-free CI rebuilds.")
    if done is None:
        sys.exit(3)


if __name__ == "__main__":
    main()
