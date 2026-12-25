#!/usr/bin/env python3
"""Build legendary_crafting_planner.json from COBJ + OMOD + CURV TSV exports.

Generates the JSON consumed by df-bnb-legendary-crafting-planner.js.
Reads shard-crafting and random-roll COBJ recipes, resolves ingredient
quantities via CURV_POINTS, and reads every ingredient's name and
shopping-list group from its own record (CMPO/ALCH/MISC/FLST).

Usage (local):   python src/build_legendary_crafting_planner_json.py
Usage (CI):      python src/build_legendary_crafting_planner_json.py --tsv-dir tsv --out-dir dist
"""

import argparse
import csv
import glob
import json
import os
import re
from datetime import date
from pathlib import Path
import tsv_source          # one resolver for every export selection
import plan_sources        # the one site-wide cut test

# ── CLI ────────────────────────────────────────────────────────────────────────
parser = argparse.ArgumentParser(
    description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
)
parser.add_argument("--tsv-dir", default="tsv", help="Folder containing TSV exports")
parser.add_argument("--out-dir", default="dist", help="Output folder for JSON files")
args = parser.parse_args()

TSV_DIR = Path(args.tsv_dir)
OUT_DIR = Path(args.out_dir)
OUT_DIR.mkdir(parents=True, exist_ok=True)


# ── Helpers ────────────────────────────────────────────────────────────────────

def newest(pattern):
    """Return the newest file matching *pattern* under TSV_DIR.

    Delegates fully to tsv_source. max() with a date-only key returns the FIRST
    maximal element, so a tie between OMOD_Export_July_2026.tsv and
    ..._Properties.tsv (or ALCH ... and ..._Effects.tsv) resolved to whichever
    the filesystem happened to yield first. tsv_source ranks base files above
    their same-date companions.
    """
    return tsv_source.newest(str(TSV_DIR / pattern), required=False)


def read_tsv(path):
    """Read a tab-separated file into a list of dicts."""
    if not path or not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def safe_int(val, default=None):
    try:
        return int(str(val).strip())
    except (ValueError, TypeError):
        return default


def pick(row, *keys, default=""):
    """Return the first non-empty value for the given keys."""
    for k in keys:
        v = row.get(k)
        if v not in (None, ""):
            return str(v).strip()
    return default


# ── Curve Resolution ──────────────────────────────────────────────────────────

def build_curve_lookup(curv_rows):
    """Build {curve_edid: {int(x): int(y)}} from the CURV_POINTS TSV."""
    curves = {}
    for r in curv_rows:
        edid = r.get("EDID", "").strip()
        x = safe_int(r.get("X"))
        y = safe_int(r.get("Y"))
        if edid and x is not None and y is not None:
            curves.setdefault(edid, {})[x] = y
    return curves


def resolve_qty(base_qty, curve_name, curves):
    """Look up the resolved quantity via the curve table; fall back to base."""
    if not curve_name or curve_name not in curves:
        return base_qty
    return curves[curve_name].get(base_qty, base_qty)


# ── Ingredient Name Resolution ────────────────────────────────────────────────

# 22 Dec 2026: nothing is typed in by hand any more. Every ingredient's name AND
# its shopping-list group come from its own game record, so a new ingredient in a
# patch lands in the right place without touching this file or the page JS.
#   CMPO  crafting components (c_Steel, flux, modules)
#   ALCH  chems, serums, bobbleheads, food, drink - sorted by keyword
#   MISC  loose items (creature parts, scrap)
#   FLST  form list entries: carries signature + name for every other record type
#         (ammo, repair kits) that has no export of its own

G_MODULE = "Legendary Modules"
G_FLUX = "Flux"
G_BOBBLE = "Bobbleheads"
G_CHEM = "Aid & Chems"
G_FOOD = "Food & Drink"
G_AMMO = "Ammo"
G_MISC = "Creature Parts & Misc"
G_JUNK = "Junk & Components"
GROUP_ORDER = [G_MODULE, G_FLUX, G_BOBBLE, G_CHEM, G_FOOD, G_AMMO, G_MISC, G_JUNK]


def _alch_group(keywords):
    """Shopping-list group for an ALCH record, from its keywords.
    Serums are chems (Duchess, 22 Dec 2026)."""
    kw = keywords or ""
    if "BobbleheadKeyword" in kw:
        return G_BOBBLE
    if "ObjectTypeSerum" in kw or "ObjectTypeChem" in kw or "ChemType" in kw:
        return G_CHEM
    if "ObjectTypeFood" in kw or "ObjectTypeDrink" in kw:
        return G_FOOD
    return G_CHEM


# Record type -> group, for records only known through a form list.
_SIG_GROUP = {"AMMO": G_AMMO, "ALCH": G_CHEM, "UTIL": G_MISC, "MISC": G_MISC}


def _humanize_edid(edid):
    """Best-effort EDID → display name: strip c_, split on camelCase."""
    name = edid
    if name.startswith("c_"):
        name = name[2:]
    name = name.replace("_", " ")
    name = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", name)
    return name.strip()


def build_ingredient_lookup(cmpo_rows, alch_rows, misc_rows, flst_rows):
    """{EDID: (display name, group)} from the game records. First source wins."""
    lookup = {}
    scrap = set()
    for r in cmpo_rows:
        edid, full = pick(r, "CMPO_EDID"), pick(r, "FULL")
        scrap.add(pick(r, "ScrapItem_EDID"))
        if edid and full:
            group = (G_MODULE if edid == "c_LegendaryModule"
                     else G_FLUX if edid.startswith("c_NukeFlora_")
                     else G_JUNK)
            lookup.setdefault(edid, (full, group))
    for r in alch_rows:
        edid, full = pick(r, "ALCH_EDID"), pick(r, "FULL")
        if edid and full:
            lookup.setdefault(edid, (full, _alch_group(pick(r, "Keywords_Flat"))))
    for r in misc_rows:
        edid, full = pick(r, "EDID"), pick(r, "FULL")
        if edid and full:
            lookup.setdefault(edid, (full, G_JUNK if edid in scrap else G_MISC))
    for r in flst_rows:
        edid, full = pick(r, "Entry_EDID"), pick(r, "Entry_FULL")
        if edid and full:
            lookup.setdefault(edid, (full, _SIG_GROUP.get(pick(r, "Entry_Sig"), G_MISC)))
    return lookup


_UNRESOLVED = set()


def resolve_ingredient(edid, lookup):
    """(name, group) for an ingredient EDID; reported at the end if unknown."""
    if edid in lookup:
        return lookup[edid]
    _UNRESOLVED.add(edid)
    return _humanize_edid(edid), G_MISC


# ── Shard & Random-Roll Parsing ───────────────────────────────────────────────

# Matches CNAM_EDID: [Prefix_]LegendaryShard_{Type}{Star}_{Effect}
_SHARD_CNAM_RE = re.compile(
    r"^(?:HTO_|RA_|P62_|SDOW_|BOUNTY_)?"
    r"LegendaryShard_(Armors?|Weapons?|Shared|PowerArmor)(\d)_(.+)$"
)

# Matches random-roll COBJ_EDID: co_mod_Legendary_Crafting_{Type}{Star}
_RANDOM_RE = re.compile(
    r"^co_mod_Legendary_Crafting_(Armor|Weapon|PowerArmor)(\d)$"
)

# Filter: shard-crafting COBJ_EDID
_SHARD_COBJ_RE = re.compile(
    r"^(?:HTO_|RA_|P62_|SDOW_|BOUNTY_)?co_LegendaryShard_"
)

# Strip star symbols ★☆ and replacement chars � from CNAM_FULL
# "¬" is how the export spells the in-game star glyph (U+00AC) - 5 Nov 2026
_STARS_PREFIX_RE = re.compile(r"^[★☆�¬\s]+")


def _is_disabled(cobj_edid, *more):
    """True if the record is disabled / deleted, or cut content by the one
    site-wide test (plan_sources.is_cut_content: zzz / CUT / DEL records and
    confirmed cut families such as the Drifter's P62_ mod boxes)."""
    return plan_sources.is_cut_content(cobj_edid, *more)


def _detect_source(cobj_edid):
    """Derive the source tag from the COBJ_EDID prefix."""
    if "HTO_" in cobj_edid:
        return "HTO"
    if "BOUNTY_" in cobj_edid:
        return "Bounty"
    if cobj_edid.startswith("RA_"):
        return "Raid"
    # P62_, SDOW_, and unprefixed are all "Base"
    return "Base"


def _normalise_slot(raw):
    """Normalise shard type string → canonical slotType."""
    low = raw.lower()
    if low.startswith("armor"):
        return "Armor"
    if low.startswith("weapon"):
        return "Weapon"
    return raw  # Shared, PowerArmor


def _load_fits():
    """{(star, name): ["ranged", "melee", "armour", "power"]} - what each mod box
    really attaches to, from the star pages (their appliesTo is read off the OMOD
    targets). The word in the box's EditorID can be out of date: Glowing says Armor
    but only fits weapons. Run build_legendary_star_pages_json.py first."""
    want = {"Weapons": ["ranged", "melee"], "Ranged weapons": ["ranged"], "Melee weapons": ["melee"],
            "Armour": ["armour"], "Power Armour": ["power"]}
    out = {}
    for p in sorted((OUT_DIR / "legendary_star_pages").glob("?-star.json")):
        with open(p, encoding="utf-8") as fh:
            for it in json.load(fh).get("items", []):
                got = set()
                for a in it.get("appliesTo") or []:
                    if a not in want:
                        print(f"::warning::Legendary Crafting Planner: unknown appliesTo {a!r} on {it['name']}")
                    got.update(want.get(a, []))
                out[(it["star"], it["name"].lower())] = [k for k in ("ranged", "melee", "armour", "power") if k in got]
    return out


def _slot_from_fits(fits):
    weapon, armour = bool({"ranged", "melee"} & set(fits)), bool({"armour", "power"} & set(fits))
    return "Shared" if weapon and armour else "Weapon" if weapon else "Armor"


def _build_category(slot_type, stars, source, is_random=False):
    """Build the category string shown in the planner UI.

    5 Nov 2026: one dash style (an em dash, as the page has always shown) and no
    separate "HTO / Raid Exclusive" groups - the page folded those into the
    normal star group anyway, under a "--" spelling that split every 4-Star
    group in two. Where a mod comes from stays in `source`."""
    if is_random:
        if slot_type == "PowerArmor":
            return "Random Roll \u2014 Power Armor"
        return f"Random Roll \u2014 {slot_type}"
    if slot_type == "Shared":
        return f"Shared (Armor & Weapon) \u2014 {stars}-Star"
    if slot_type == "PowerArmor":
        return f"Armor \u2014 {stars}-Star"
    return f"{slot_type} \u2014 {stars}-Star"


def _parse_fvpa(fvpa_str, curves, name_lookup):
    """Parse the FVPA pipe-delimited ingredient list.

    Format per segment: ComponentEDID:qty[:CurveTable]
    Segments separated by |.
    """
    if not fvpa_str or fvpa_str.strip() in ("", "0"):
        return []
    ingredients = []
    for part in fvpa_str.split("|"):
        part = part.strip()
        if not part:
            continue
        fields = part.split(":")
        if len(fields) < 2:
            continue
        ing_edid = fields[0].strip()
        if not ing_edid:
            continue
        raw_qty = safe_int(fields[1], 1)
        curve = fields[2].strip() if len(fields) > 2 else ""
        resolved_qty = resolve_qty(raw_qty, curve, curves) if curve else raw_qty
        ing_name, ing_group = resolve_ingredient(ing_edid, name_lookup)
        ingredients.append({
            "edid": ing_edid,
            "qty": resolved_qty,
            "curve": curve,
            "name": ing_name,
            "group": ing_group,
        })
    return ingredients


# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    # --- Locate TSVs ---
    cobj_path = newest("COBJ_Export_*.tsv")
    if not cobj_path:
        print("ERROR: No COBJ_Export TSV found in", TSV_DIR)
        return

    curv_path = newest("CURV_Export_*_POINTS.tsv") or newest("CURV_POINTS.tsv")
    omod_path = newest("OMOD_Export_*.tsv")
    alch_path = newest("ALCH_Export_*.tsv")
    misc_path = newest("MISC_Export_*.tsv")
    cmpo_path = newest("CMPO_Export_*.tsv")
    flst_path = newest("FLST_Export_*_Entries.tsv")

    for label, p in [
        ("COBJ", cobj_path), ("CURV_PTS", curv_path), ("OMOD", omod_path),
        ("ALCH", alch_path), ("MISC", misc_path), ("CMPO", cmpo_path),
        ("FLST", flst_path),
    ]:
        print(f"  {label:12s} {p or '(not found)'}")

    # --- Load TSVs ---
    cobj_rows  = read_tsv(cobj_path)
    curves     = build_curve_lookup(read_tsv(curv_path))
    name_lookup = build_ingredient_lookup(
        read_tsv(cmpo_path), read_tsv(alch_path), read_tsv(misc_path),
        read_tsv(flst_path)
    )

    # OMOD EDID → FULL lookup for effect-name fallback
    omod_name = {}
    for r in read_tsv(omod_path):
        edid = pick(r, "OMOD_EDID")
        full = pick(r, "FULL")
        if edid and full:
            omod_name[edid] = full

    # --- Process COBJ rows ---
    items = []
    seen = set()
    all_fits, no_fits = _load_fits(), []

    for row in cobj_rows:
        cobj_edid = pick(row, "COBJ_EDID")
        if not cobj_edid or _is_disabled(cobj_edid):
            continue

        # ---- Shard-crafting recipe ----
        if _SHARD_COBJ_RE.match(cobj_edid):
            cnam_edid = pick(row, "CNAM_EDID")
            cnam_full = pick(row, "CNAM_FULL")

            m = _SHARD_CNAM_RE.match(cnam_edid)
            if not m or _is_disabled(cobj_edid, cnam_edid):
                continue

            slot_raw   = m.group(1)
            stars      = safe_int(m.group(2), 1)
            effect     = m.group(3)
            slot_type  = _normalise_slot(slot_raw)
            source     = _detect_source(cobj_edid)

            # Display name: strip star-prefix from CNAM_FULL, fall back to OMOD
            name = _STARS_PREFIX_RE.sub("", cnam_full).strip() if cnam_full else ""
            if not name:
                omod_edid = f"mod_Legendary_{slot_raw}{m.group(2)}_{effect}"
                name = omod_name.get(omod_edid, _humanize_edid(effect))

            fits = all_fits.get((stars, name.lower()))
            if fits:
                slot_type = _slot_from_fits(fits)
            else:
                no_fits.append(f"{stars}-star {name}")
                fits = ([] if slot_type in ("Armor", "PowerArmor") else ["ranged", "melee"]) + ([] if slot_type == "Weapon" else ["armour", "power"])
            category = _build_category(slot_type, stars, source)
            ingredients = _parse_fvpa(pick(row, "FVPA"), curves, name_lookup)

            if cobj_edid not in seen:
                seen.add(cobj_edid)
                items.append({
                    "edid": cobj_edid,
                    "name": name,
                    "stars": stars,
                    "category": category,
                    "slotType": slot_type,
                    "fits": fits,
                    "source": source,
                    "ingredients": ingredients,
                })

        # ---- Random-roll recipe ----
        elif _RANDOM_RE.match(cobj_edid):
            m = _RANDOM_RE.match(cobj_edid)
            slot_type = m.group(1)
            stars     = safe_int(m.group(2), 1)
            name      = f"Random ({stars}-star)"
            category  = _build_category(slot_type, stars, "Base", is_random=True)
            ingredients = _parse_fvpa(pick(row, "FVPA"), curves, name_lookup)

            if cobj_edid not in seen:
                seen.add(cobj_edid)
                items.append({
                    "edid": cobj_edid,
                    "name": name,
                    "stars": stars,
                    "category": category,
                    "slotType": slot_type,
                    "source": "Base",
                    "ingredients": ingredients,
                })

    # Stable sort: category then name
    items.sort(key=lambda x: (x["category"], x["name"]))

    # Unique category list
    categories = sorted({item["category"] for item in items})

    used_groups = {g["group"] for it in items for g in it["ingredients"]}
    if _UNRESOLVED:
        print("::warning::Legendary Crafting Planner: no game record found for "
              + ", ".join(sorted(_UNRESOLVED)))

    if no_fits:
        print("::warning::Legendary Crafting Planner: not on the star pages, so what it fits is taken from its EditorID: " + ", ".join(no_fits))

    # --- Write JSON ---
    source_file = os.path.basename(cobj_path)
    output = {
        "_meta": {
            "generated": date.today().isoformat(),
            "source": source_file,
            "description": (
                "Legendary mod crafting recipes for the "
                "Legendary Crafting Cost Planner"
            ),
            "totalItems": len(items),
        },
        "categories": categories,
        "ingredientGroups": [g for g in GROUP_ORDER if g in used_groups],
        "items": items,
    }

    out_path = OUT_DIR / "legendary_crafting_planner.json"
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(output, fh, separators=(",", ":"), ensure_ascii=False)

    print(f"\nWrote {len(items)} items ({len(categories)} categories) "
          f"to {out_path}")


if __name__ == "__main__":
    main()
