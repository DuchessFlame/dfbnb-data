#!/usr/bin/env python3
"""
build_legendary_mods_json.py
============================
Builds dist/legendary_mods.json  (Legendary Mod Checklist page)
   and dist/murmrgh_legendary_mods.json  (Murmrgh's Legendary Mod List page)

Sources
-------
1. dist/legendary_mod_drop_chances.json  - curated per-star / per-type pools
   (name, star, itemType, formId, weaponCompat, description). Standard + Bounty.
2. src/build_legendary_mod_drop_chances_json.py::EFFECT_DESCRIPTIONS - curated effect text.
3. tsv/OMOD_Export_*.tsv (newest, live) - to fold in the newest effects
   not yet in the curated May set, plus EDIDs for the Technical block.
4. dist/unique_weapons/unique_weapons.json - customMods -> Unique Legendary Mods
   (effect-bearing custom mods baked onto unique named weapons; cosmetics excluded).

Output model (legendary_mods.json)
----------------------------------
{
  version, generated, count,
  groups: [ { id, title, star, tierName, note, mods: [ mod, ... ] }, ... ]
}
mod = { id, name, star, types[], effect, edid, formid, weaponCompat,
        howToObtain, sourceWeapon(optional, unique only) }

Usage:
  python build_legendary_mods_json.py
  python build_legendary_mods_json.py --tsv-root tsv --outdir dist
"""

import argparse
import csv
import glob
import importlib.util
import json
import os
import re
from datetime import date
import tsv_source          # one resolver for every export selection
import plan_sources        # the one site-wide cut test

# ── tier display names (from the retired star pages) ──────────────
TIER_NAME = {1: "Prefix", 2: "Major", 3: "Minor", 4: "Minor Extra"}
GROUP_TITLE = {
    1: "1 Star Legendary Mods (Prefix)",
    2: "2 Star Legendary Mods (Major)",
    3: "3 Star Legendary Mods (Minor)",
    4: "4 Star Legendary Mods (Minor Extra)",
    5: "5 Star Legendary Mods",
    "unique": "Unique Legendary Mods",
}

STAR_TXT = {
    "Legendary Mod ¬": 1,
    "Legendary Mod ¬¬": 2,
    "Legendary Mod ¬¬¬": 3,
    "Legendary Mod ¬¬¬¬": 4,
    "Legendary Mod ¬¬¬¬¬": 5,
}

POOL_RX = re.compile(
    r"Item Pool|Random Legendary|Bounty Legendary|<Prefix>|"
    r"Legendary Melee Mod$|Legendary RangedMod$|Legendary Armor Mod$|"
    r"Power Armor Legendary Mod$"
)

# cosmetic custom-mod suffixes to drop from the Unique list
COSMETIC_RX = re.compile(r"_(Appearance|Paint|Skin|CustomName)$", re.I)

# properties that mark a custom mod as a REAL unique effect (a distinct legendary
# effect), not just the weapon's naming/stat/paint mod. Deliberately excludes bare
# ActorValues / Value / Keywords / Weight, which are the weapon-named naming mods
# (All Rise, Civil Unrest, The Fixer, etc.) the checklist should NOT list.
GAMEPLAY_PROPS = {"Enchantments", "Perk", "Ability", "OverrideProjectile",
                  "AmmoCapacity", "ReloadSpeed", "DamageBonusMult",
                  "DamageTypeValues", "Damage Type Value", "AttackDamage",
                  "DamageResist", "SpeedMult"}

# obtain-route copy (data-grounded: infestation guide says 4* are Infestation-exclusive;
# Head Hunt awards bounty-pool items; 1-3* standard come from world drops + Murmrgh)
ROUTES = {
    "In-Game Legendary Drops": "Learned by scrapping legendary items that drop from "
        "enemies, events and daily activities, then crafting the mod with Legendary "
        "Modules and a Legendary Core.",
    "Purveyor Murmrgh": "Buy legendary items with Legendary Scrip from Purveyor Murmrgh "
        "at the Rusty Pick, then scrap them for a chance to learn the mod.",
    "Head Hunt Bosses": "Earn bounty (3-star) legendary items from Head Hunt public "
        "events, then scrap them to learn the mod.",
    "Infestations": "4-star legendary mods are exclusive to Infestation events.",
}

# supplemental effect text for craftable mods missing a curated description
SUPPLEMENTAL_DESC = {
    "Punishing": "Reflects a portion of melee damage back at the attacker.",
}

# curated / hand-verified effect text for unique weapon mods
UNIQUE_DESC = {
    "Meadow Breeze Sprayer": "Sprays Meadow Breeze - applies a fire damage-over-time.",
    "Prototype ABX03": "Sprays Meadow Breeze - applies a fire damage-over-time.",
    "Cosmic Knife": "Deals bonus cryo/energy damage on hit.",
    "Head Hunter": "Attacks cause bleeding (damage over time).",
    "Ice Breaker": "Adds cryo damage to attacks.",
    "Incendiary": "Rounds are incendiary, adding fire damage over time.",
    "Piercing Love": "Adds poison damage that ignores a portion of resistance.",
    "The Gutter": "Adds poison damage over time on hit.",
    "Poison": "Adds poison damage on hit.",
}

# derive a short effect from an enchantment EDID when nothing else is known
ENCH_KEYWORDS = [
    ("cryo", "Adds cryo damage."), ("fire", "Adds fire damage over time."),
    ("flamer", "Adds fire damage over time."), ("burn", "Adds fire damage over time."),
    ("poison", "Adds poison damage."), ("bleed", "Causes bleeding (damage over time)."),
    ("shock", "Adds electrical damage."), ("rad", "Adds radiation damage."),
    ("circuit", "+15% Reload Speed."),
]


def slugify(s):
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


def clean_name(name):
    """Strip the ' Legendary Mod' display suffix some FULL names carry."""
    return re.sub(r"\s+Legendary Mod$", "", name).strip()


def load_drop_chance_module(src_dir):
    """Import the sibling drop-chances builder so we can call build_pools()
    in-process (generative) instead of depending on its committed dist JSON
    or on workflow step ordering."""
    path = os.path.join(src_dir, "build_legendary_mod_drop_chances_json.py")
    spec = importlib.util.spec_from_file_location("_dc", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def cat_of(edid):
    if "PowerArmor" in edid:
        return "Power Armour"
    if "Weapon" in edid:
        return "Weapon"
    if "Armor" in edid:
        return "Armour"
    return "Other"


def read_omod_live(path):
    """Return dict: (star,name) -> {types:set, desc, edid, formids:{type:fid}}"""
    out = {}
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        r = csv.reader(f, delimiter="\t")
        h = next(r)
        ix = {k: i for i, k in enumerate(h)}
        E, FID, FU, DE, AP = (ix["OMOD_EDID"], ix["OMOD_FormID"], ix["FULL"],
                              ix["DESC"], ix["AttachPoint_Name"])
        for row in r:
            def g(i):
                return row[i] if len(row) > i else ""
            edid = g(E)
            # only standard craftable legendary mods here; uniques handled separately
            if not re.search(r"Legendary_(Weapon|Armor|PowerArmor)", edid):
                continue
            if edid.startswith(("zzz_", "ZZZ_", "TEST_", "DEL_")):
                continue
            if "Custom" in edid or "CircuitBreaker" in edid:
                continue
            star = STAR_TXT.get(g(AP))
            name = clean_name(g(FU).strip())
            if not star or not name or POOL_RX.search(name):
                continue
            typ = cat_of(edid)
            key = (star, name)
            e = out.setdefault(key, {"types": set(), "desc": "", "edid": edid,
                                     "formids": {}})
            if typ != "Other":
                e["types"].add(typ)
                e["formids"].setdefault(typ, g(FID))
            if not e["desc"] and g(DE).strip():
                e["desc"] = g(DE).strip()
            if "Weapon" in edid:  # prefer a weapon EDID as representative
                e["edid"] = edid
    return out


def read_omod_edid_names(path):
    """EDID -> clean FULL name for every mod_Legendary_* OMOD (channel-accurate,
    so live vs PTS renames like Warming/Cryologist's resolve correctly)."""
    out = {}
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        r = csv.reader(f, delimiter="\t")
        h = next(r)
        ix = {k: i for i, k in enumerate(h)}
        E, FU = ix["OMOD_EDID"], ix["FULL"]
        for row in r:
            if len(row) <= max(E, FU):
                continue
            edid = row[E]
            if edid.startswith("mod_Legendary_"):
                out[edid] = clean_name(row[FU].strip())
    return out


# Purveyor Murmrgh's own rank generators (base LegendaryItems_*; excludes the
# RA_/HTO_/LTT_/RD01_/BOUNTY_ copies used by other sources). She carries Rank 1-3.
LGDI_MURM_RX = re.compile(
    r"^LegendaryItems_(Armor|Weapons_Melee|Weapons_Ranged|PowerArmor)_Rank[123]$")
# a legendary-effect mod EDID inside a ModPool_Refs cell; tier digit is captured
MODEDID_RX = re.compile(r"mod_Legendary_(?:Armor|Weapon|PowerArmor)([123])_\w+")


def read_murmrgh_pools_from_lgdi(tsv_dir, edid2name):
    """Authoritative per-star name sets for what Murmrgh can roll, taken from the
    LGDI export's ModPool_Refs (LGDI -> modcol -> mod_Legendary_* pool).
    Returns (lgdi_mods_path, {star:set(names)}) or None if no LGDI export in this
    channel (caller then falls back to the generic standard pool)."""
    cands = glob.glob(os.path.join(tsv_dir, "LGDI_Export_*_Mods.tsv"))
    if not cands:
        return None
    path = max(cands, key=tsv_source.export_key)
    stars = {1: set(), 2: set(), 3: set()}
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        r = csv.reader(f, delimiter="\t")
        h = next(r)
        ix = {k: i for i, k in enumerate(h)}
        if "LGDI_EDID" not in ix or "ModPool_Refs" not in ix:
            return None  # older LGDI export without the pool column
        LE, PR = ix["LGDI_EDID"], ix["ModPool_Refs"]
        for row in r:
            if len(row) <= max(LE, PR):
                continue
            if not LGDI_MURM_RX.match(row[LE]):
                continue
            for m in MODEDID_RX.finditer(row[PR]):
                name = edid2name.get(m.group(0))
                if name:
                    stars[int(m.group(1))].add(name)
    if not any(stars.values()):
        return None
    return path, stars


def route_list(names):
    """Turn ordered route names into [{route, note}] dicts."""
    return [{"route": n, "note": ROUTES.get(n, "")} for n in names]


def routes_for(star, in_standard, in_bounty):
    """Data-grounded obtain routes for a craftable mod."""
    if star == 4:
        return ["Infestations"]
    names = []
    if in_standard:
        names += ["In-Game Legendary Drops", "Purveyor Murmrgh"]
    if in_bounty:
        names += ["Head Hunt Bosses"]
    if not names:                       # safety net for any 1-3* not in a pool
        names = ["In-Game Legendary Drops"]
    return names


def build_master(pools, descs, live):
    """Merge curated pools + live OMOD into per-(star,name) mods."""
    master = {}  # (star,name) -> mod dict
    standard_keys, bounty_keys = set(), set()

    for pool in pools.values():
        star = pool["star"]
        typ = pool["itemType"]
        ptype = pool.get("poolType")
        for m in pool["mods"]:
            name = clean_name(m["name"].strip())
            key = (star, name)
            if ptype == "bounty":
                bounty_keys.add(key)
            else:
                standard_keys.add(key)
            d = master.setdefault(key, {
                "name": name, "star": star, "types": set(),
                "effect": "", "edid": "", "formid": "", "weaponCompat": None,
            })
            d["types"].add(typ)
            if not d["formid"] and m.get("formId"):
                d["formid"] = m["formId"]
            if not d["effect"]:
                d["effect"] = (m.get("description") or descs.get(name, "")
                               or SUPPLEMENTAL_DESC.get(name, ""))
            if typ == "Weapon":
                d["weaponCompat"] = m.get("weaponCompat")

    for (star, name), info in live.items():
        key = (star, name)
        d = master.get(key)
        if d is None:
            d = master[key] = {
                "name": name, "star": star, "types": set(),
                "effect": "", "edid": "", "formid": "", "weaponCompat": None,
            }
        d["types"].update(info["types"])
        if not d["effect"]:
            d["effect"] = (info["desc"] or descs.get(name, "")
                           or SUPPLEMENTAL_DESC.get(name, ""))
        if not d["edid"]:
            d["edid"] = info["edid"]
        if not d["formid"]:
            for fid in info["formids"].values():
                if fid:
                    d["formid"] = fid
                    break

    out = []
    type_order = ["Weapon", "Armour", "Power Armour"]
    for (star, name), d in master.items():
        types = [t for t in type_order if t in d["types"]]
        rnames = routes_for(star, (star, name) in standard_keys,
                            (star, name) in bounty_keys)
        out.append({
            "id": f"star{star}-{slugify(name)}",
            "name": name,
            "star": star,
            "types": types,
            "effect": (d["effect"] or "").strip(),
            "edid": d["edid"],
            "formid": d["formid"],
            "weaponCompat": d["weaponCompat"],
            "obtainRoutes": route_list(rnames),
        })
    return out


# fallback effect text derived from the gameplay property when nothing else is known
PROP_EFFECT = [
    ("AmmoCapacity", "Increased ammo capacity."),
    ("ReloadSpeed", "Faster reload speed."),
    ("DamageBonusMult", "Deals bonus weapon damage."),
    ("AttackDamage", "Increased attack damage."),
    ("DamageTypeValues", "Adds bonus elemental damage."),
    ("OverrideProjectile", "Alters the weapon's projectile."),
]


def _ench_effect(cm):
    """Derive a short effect string from the mod's enchantment EDID, then property."""
    for e in (cm.get("effects") or []):
        if e.get("property") in ("Enchantments", "Perk", "Ability"):
            val = (e.get("value") or "").lower()
            for kw, txt in ENCH_KEYWORDS:
                if kw in val:
                    return txt
    props = {e.get("property", "") for e in (cm.get("effects") or [])}
    for p, txt in PROP_EFFECT:
        if p in props:
            return txt
    return ""


def build_unique(uw_path, descs):
    data = json.load(open(uw_path, encoding="utf-8"))
    weapons = data.get("weapons", [])
    by_name = {}
    for w in weapons:
        wname = (w.get("name") or "").strip()
        wobtain = (w.get("howToObtain") or "").strip()
        for cm in (w.get("customMods") or []):
            edid = (cm.get("edid") or "").strip()
            name = (cm.get("name") or "").strip()
            if not edid or COSMETIC_RX.search(edid):
                continue  # skip cosmetics (paint / appearance / skin / custom name)
            props = {e.get("property", "") for e in (cm.get("effects") or [])}
            cur_desc = ((cm.get("description") or "").strip()
                        or UNIQUE_DESC.get(name, "") or descs.get(name, ""))
            # keep only genuine effects: a real gameplay property OR a known description
            if not (props & GAMEPLAY_PROPS) and not cur_desc:
                continue
            if not name or name == edid:
                name = re.sub(r"^.*?mod_[Cc]ustom_", "", edid)
                name = re.sub(r"_(Effect|SpecialEffect)$", "", name)
                name = re.sub(r"(?<!^)(?=[A-Z])", " ", name).strip()
            name = re.sub(r"\s+(Custom Mod|Special Effect|Custom Name)$", "", name).strip()
            effect = cur_desc or UNIQUE_DESC.get(name, "") or _ench_effect(cm)
            rec = by_name.get(name)
            if rec is None:
                rec = by_name[name] = {
                    "id": "uniq-" + slugify(name),
                    "name": name, "star": None, "types": ["Weapon"],
                    "effect": effect, "edid": edid,
                    "formid": (cm.get("formId") or "").strip(),
                    "weaponCompat": None, "sourceWeapons": {},
                    "obtainRoutes": [],
                }
            if not rec["effect"] and effect:
                rec["effect"] = effect
            if wname:
                rec["sourceWeapons"][wname] = wobtain
    out = []
    for name, rec in by_name.items():
        srcmap = rec.pop("sourceWeapons", {})  # {weaponName: howToObtain}
        # keep the mod name as the title; the weapon + quest/event acquisition
        # text belongs in How to Obtain (per request).
        routes = []
        for wn in sorted(srcmap):
            obt = (srcmap.get(wn) or "").strip()
            lead = f"{obt}. " if obt and not obt.endswith(".") else (obt + " " if obt else "")
            routes.append({
                "route": wn,                       # source weapon (shown in How to Obtain)
                "note": (lead + f"Pre-installed on {wn} - this effect cannot be "
                         "crafted, rerolled onto other gear, or removed.").strip()
            })
        rec["obtainRoutes"] = routes or [{
            "route": "Unique Weapon Effect",
            "note": "Pre-installed on a named weapon; cannot be crafted or rerolled."
        }]
        out.append(rec)
    return out



# ── star groups from the N★ star pages (game-file mod box list) ─────────────
# Duchess, 5 Nov 2026: the checklist and the N★ pages must list the same mods,
# and cut content drops off by itself. dist/legendary_star_pages/<N>-star.json
# (build_legendary_star_pages_json.py) is built from the mod box records, with
# plan_sources.is_cut_content already applied, so the checklist reads it.
STAR_PAGE_URL = "/bnb/legendary-mods/legendary-mods-unlocked-checklist/"  # one page for all stars since 29 Nov 2026; .format(n=n) still works
APPLIES = {"Weapons": "Weapon", "Armour": "Armour", "Power Armour": "Power Armour"}


def _edid_fid(s):
    m = re.match(r"^\s*(\S+)\s*\[\w+:([0-9A-Fa-f]{8})\]", s or "")
    return (m.group(1), m.group(2).upper()) if m else ((s or "").strip(), "")


def _pool_words(text):
    """Roll-pool line in plain words (same wording as the N-star pages)."""
    t = re.sub(r":\s*1 in \d+\s*$", "", text or "")
    t = re.sub(r" from the standard pool", " (legendary enemies, vendors, quest and event rewards)", t, flags=re.I)
    return re.sub(r" from the Bounty pool", " (Bounty Hunting rewards)", t, flags=re.I)


def _top(lines, n=3):
    lines = sorted(lines, key=lambda x: -(x.get("rate") or 0))
    return " · ".join(f"{x['label']} ({x['rateText']})" for x in lines[:n] if x.get("rateText"))


def star_page_routes(it):
    """Short How to Obtain lines for one star-page item (rates from rng76 via the star page)."""
    o, n, nm = it.get("obtain") or {}, it["star"], it["name"]
    out = []
    lr = o.get("learn") or {}
    if "scrap" in (lr.get("method") or "").lower():
        out.append({"route": "Scrap to Learn",
                    "note": f"Scrap a legendary item that has {nm} as its {n}\u2605 effect: "
                            f"{lr.get('chanceText') or '?'} chance per scrap. Once learned, "
                            f"make its mod box at a Tinker's Workbench."})
    elif lr.get("method"):
        out.append({"route": "Scrap to Learn",
                    "note": f"Not learned by scrapping (the recipe is set to \"{lr['method']}\")."})
    pv = o.get("purveyor") or []
    if pv:
        best = max(pv, key=lambda p: p.get("rate") or 0)
        out.append({"route": "Purveyor Murmrgh",
                    "note": f"Buy legendary gear at The Rusty Pick and scrap it: up to {best.get('rateText')} "
                            f"per item that its {n}\u2605 effect is {nm}."})
    rr = o.get("randomRoll") or []
    if rr:
        out.append({"route": "Random legendary items",
                    "note": "Rolls on: " + _top([{"label": _pool_words(r.get("text")),
                                                 "rate": r.get("rate"), "rateText": r.get("rateText")} for r in rr], 4)})
    bd = o.get("boxDrops") or []
    if bd:
        out.append({"route": "Mod box drops",
                    "note": f"{len(bd)} source{'s' if len(bd) != 1 else ''}, best: " +
                            _top([{"label": d.get("source"), "rate": d.get("rate"), "rateText": d.get("rateText")} for d in bd])})
    fx = o.get("fixedOn") or []
    if fx:
        out.append({"route": "Comes fixed on", "note": ", ".join(f["name"] for f in fx)})
    out.append({"route": "Every source and drop rate", "note": f"{n}\u2605 Legendary Mods page",
                "url": STAR_PAGE_URL.format(n=n)})
    return out


def star_page_mods(dist_dir, master):
    """{star: [mods]} from dist(/pts)/legendary_star_pages, or None when missing."""
    compat = {(m["star"], m["name"].lower()): m.get("weaponCompat") for m in master}
    res = {}
    for n in (1, 2, 3, 4):
        p = os.path.join(dist_dir, "legendary_star_pages", f"{n}-star.json")
        if not os.path.exists(p):
            return None
        doc = json.load(open(p, encoding="utf-8"))
        mods = []
        for it in doc.get("items", []):
            ed, fid = _edid_fid(((it.get("technical") or {}).get("mods") or [""])[0])
            mods.append({
                "id": f"star{it['id']}", "name": it["name"], "star": n,
                "types": [APPLIES.get(t, t) for t in (it.get("appliesTo") or [])],
                "effect": it.get("headline") or "", "edid": ed, "formid": fid,
                "weaponCompat": compat.get((n, it["name"].lower())),
                "obtainRoutes": star_page_routes(it),
            })
        res[n] = sorted(mods, key=lambda m: m["name"].lower())
    return res


def build_channel(channel, base, tsv_dir, dist_dir):
    """Build legendary_mods.json + murmrgh_legendary_mods.json for one channel."""
    src_dir = os.path.join(base, "src")
    os.makedirs(dist_dir, exist_ok=True)
    print(f"  Building legendary mods -- channel: {channel}")

    # curated pools computed in-process (generative; no dist / step-order dependency)
    dc = load_drop_chance_module(src_dir)
    pools = dc.build_pools()
    descs = dict(dc.EFFECT_DESCRIPTIONS)

    cands = [f for f in glob.glob(os.path.join(tsv_dir, "OMOD_Export_*.tsv"))
             if "Properties" not in f]
    if not cands:
        print(f"  [warn] no OMOD_Export_*.tsv in {tsv_dir}; skipping {channel}")
        return
    omod_path = max(cands, key=tsv_source.export_key)
    live = read_omod_live(omod_path)

    master = build_master(pools, descs, live)

    uw_path = os.path.join(dist_dir, "unique_weapons", "unique_weapons.json")
    if os.path.exists(uw_path):
        unique = build_unique(uw_path, descs)
    else:
        print(f"  [warn] {uw_path} not found; Unique group will be empty this run")
        unique = []

    # star groups: the N★ pages' game-file list when built, else the old pools
    sp = star_page_mods(dist_dir, master)
    listed = {m["id"] for v in (sp or {}).values() for m in v}
    # cut mods (site-wide test) -> dist/cut_legendary_mods.json for Cut Content;
    # never on this page. Generative: a mod whose own records are cut content.
    cut = [m for m in master if m.get("edid") and plan_sources.is_cut_content(m["edid"])
           and m["id"] not in listed]
    with open(os.path.join(dist_dir, "cut_legendary_mods.json"), "w", encoding="utf-8") as f:
        json.dump({"generated": str(date.today()), "items": [
            {"name": m["name"], "star": m["star"], "types": m["types"], "edid": m["edid"],
             "formid": m["formid"]} for m in sorted(cut, key=lambda m: (m["star"], m["name"].lower()))]},
            f, indent=2, ensure_ascii=False)
    if sp is None:
        print("  [warn] legendary_star_pages missing; star groups from the curated pools this run")
    else:
        dropped = sorted(m["id"] for m in master if m["id"] not in listed)
        print(f"  star groups from legendary_star_pages; {len(cut)} cut, not listed: {', '.join(dropped)}")
    groups = []
    for star in (1, 2, 3, 4):
        if sp is not None:
            mods = sp[star]
        else:
            mods = sorted([m for m in master if m["star"] == star and m not in cut],
                          key=lambda m: m["name"].lower())
        groups.append({
            "id": f"star{star}", "title": GROUP_TITLE[star], "star": star,
            "tierName": TIER_NAME[star], "note": None, "mods": mods,
        })
    groups.append({
        "id": "star5", "title": GROUP_TITLE[5], "star": 5, "tierName": None,
        "note": "There are currently no 5 star mods in the game.", "mods": [],
    })
    for m in unique:
        m["trackable"] = False   # fixed on its unique item: no recipe teaches or makes it
    groups.append({
        "id": "unique", "title": GROUP_TITLE["unique"], "star": None,
        "tierName": None,
        "note": "These effects come fixed on their unique item. No recipe in the game files "
                "teaches or makes them, so they can't be learned, crafted or put on other gear. "
                "Listed for reference only and not counted in your progress.",
        "mods": sorted(unique, key=lambda m: m["name"].lower()),
    })

    total = sum(1 for g in groups for m in g["mods"] if m.get("trackable", True))
    out = {
        "version": 1, "generated": str(date.today()),
        "source_files": [os.path.basename(omod_path),
                         "legendary_mod_drop_chances.json",
                         "unique_weapons/unique_weapons.json"],
        "count": total, "groups": groups,
    }
    out_path = os.path.join(dist_dir, "legendary_mods.json")
    json.dump(out, open(out_path, "w", encoding="utf-8"), indent=2, ensure_ascii=False)
    print(f"[legendary_mods] wrote {out_path}  ({total} mods, {len(groups)} groups)")
    for g in groups:
        print(f"    {g['title']:36s} {len(g['mods'])}")

    # ── Murmrgh's list: her ACTUAL vendor pool from the LGDI export ──
    # (LGDI LegendaryItems_*_Rank1-3 -> modcol -> mod_Legendary_* pools). Falls
    # back to the generic standard craftable pool only if no LGDI export exists
    # in this channel yet.
    edid2name = read_omod_edid_names(omod_path)
    lgdi = read_murmrgh_pools_from_lgdi(tsv_dir, edid2name)
    if lgdi:
        murm_src_path, std_names = lgdi
        murm_source = os.path.basename(murm_src_path)
        print(f"  [murmrgh] vendor pools from LGDI export: {murm_source}")
    else:
        std_names = {}
        for pool in pools.values():
            if pool.get("poolType") != "standard":
                continue
            std_names.setdefault(pool["star"], set())
            for m in pool["mods"]:
                std_names[pool["star"]].add(clean_name(m["name"].strip()))
        murm_source = "legendary_mod_drop_chances (fallback - no LGDI export in channel)"
        print("  [murmrgh] no LGDI export found; FALLBACK to generic standard pool")
    master_by_key = {(m["star"], m["name"]): m for m in master}
    murm_groups = []
    for star in (1, 2, 3):  # Murmrgh's leveled list only carries 1-3 star mods
        names = sorted(std_names.get(star, set()), key=str.lower)
        mods = [master_by_key[(star, n)] for n in names if (star, n) in master_by_key]
        murm_groups.append({
            "id": f"star{star}",
            "title": f"{star} Star Legendary Mods ({TIER_NAME[star]})",
            "star": star, "mods": mods,
        })
    murm = {
        "version": 1, "generated": str(date.today()), "vendor": "Purveyor Murmrgh",
        "note": ("Legendary effects that can appear on the legendary gear Purveyor "
                 "Murmrgh sells for Legendary Scrip. Grouped by star, A-Z."),
        "source_file": murm_source,
        "count": sum(len(g["mods"]) for g in murm_groups), "groups": murm_groups,
    }
    murm_path = os.path.join(dist_dir, "murmrgh_legendary_mods.json")
    json.dump(murm, open(murm_path, "w", encoding="utf-8"), indent=2, ensure_ascii=False)
    print(f"[murmrgh] wrote {murm_path}  ({murm['count']} mods)")


def main():
    ap = argparse.ArgumentParser(
        description="Build legendary_mods.json + murmrgh_legendary_mods.json "
                    "(live and/or PTS channels).")
    ap.add_argument("--channel", choices=["live", "pts", "both"], default="live",
                    help="Which channel to build (default: live). The PTS workflow "
                         "normalises tsv/pts -> tsv and relocates dist -> dist/pts, "
                         "so it calls this with the default 'live'.")
    args = ap.parse_args()

    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tsv_dir = os.path.join(base, "tsv")
    dist_dir = os.path.join(base, "dist")

    if args.channel in ("live", "both"):
        build_channel("live", base, tsv_dir, dist_dir)
    if args.channel in ("pts", "both"):
        pts_tsv = os.path.join(tsv_dir, "pts")
        if os.path.isdir(pts_tsv):
            build_channel("pts", base, pts_tsv, os.path.join(dist_dir, "pts"))
        else:
            print(f"  PTS: skipping -- {pts_tsv} does not exist.")


if __name__ == "__main__":
    main()
