#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
build_activities_rewards_json.py

Builds:
  dist/activities/activities_rewards.json
  dist/activities/activities_rewards_by_page.json

baseRewards schema (new):
  {
    "tiers": [
      {
        "tier":          ""           # "" | "gold" | "silver" | "bronze" | "mutated"
        "xp":            471,         # XP at level 50, or null
        "xpFormID":      "...",
        "caps":          320,         # caps value from GLOB, or null
        "capsFormID":    "...",
        "legendaryRank": 1,           # int or null
        "lvliFormID":    "...",
        "poolTypes":     [{"type":"caps","label":"Caps"}, ...],
        "titles":        [{"title":"Shepherd","kind":"player","isPrefix":true,"isSuffix":true}]
      }
    ]
  }
"""

import csv, glob, json, os, re, sys
from collections import defaultdict
from pathlib import Path

from by_page_slices import write_by_page_slices

# ---------------------------------------------------------------------------
# Import shared drop-rate engine (rng76.py in same directory)
# ---------------------------------------------------------------------------
_this_dir = Path(__file__).resolve().parent
for _p in [_this_dir, _this_dir / "src", _this_dir.parent / "src"]:
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from rng76 import (
    Rng76Resolver, LvliIndex, GlobIndex, CurvIndex, ItemNameIndex,
    safe_float, safe_int,
    parse_lvlf_flags, parse_randompercent_multiplier,
    humanize_edid, glob_formid_from_lvli_field,
    fmt_pct, REGION_BY_SUBLVLI_EDID,
)
import tsv_source          # one resolver for every export selection
import plan_sources        # site-wide cut test (is_cut_content)
import reward_variants     # which named version a reward list drops

# Resolve paths relative to the repo root (one level up from src/) so the
# script produces correct output regardless of which directory it's run from.
_REPO_ROOT   = Path(__file__).resolve().parent.parent
DIST_DIR     = _REPO_ROOT / "dist" / "activities"

# --------------------------------------------------
# Helpers
# --------------------------------------------------

_MONTH_ORDER = {
    "jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3, "march": 3,
    "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6, "jul": 7, "july": 7,
    "aug": 8, "august": 8, "sep": 9, "sept": 9, "september": 9, "oct": 10,
    "october": 10, "nov": 11, "november": 11, "dec": 12, "december": 12,
}

def _filename_date_key(path):
    """Chronological sort key for an export filename.

    Delegates to tsv_source so all 22 copies of this helper agree, and so PTS
    filenames (ACTI_Export_PTS_2026-08-22_0925.tsv) stop scoring as "undated".
    """
    return tsv_source.export_key(path)

def newest(pattern, exclude_substrings=None):
    """Pick the most recent file matching *pattern*.
    Primary sort: parsed year+month from filename (reliable on GitHub Actions
    where git checkout mtimes vary by checkout order, not commit date).
    Tiebreaker: file mtime (useful on local machines).

    *exclude_substrings* is an optional iterable of substrings; any file
    whose basename contains one of them is dropped before sorting. Used to
    keep the CURV records glob ("CURV_Export_*.tsv") from accidentally
    matching the POINTS file ("CURV_Export_<month>_<year>_POINTS.tsv").
    """
    full_pattern = str(_REPO_ROOT / pattern)
    files = glob.glob(full_pattern)
    if exclude_substrings:
        files = [f for f in files
                 if not any(s in os.path.basename(f) for s in exclude_substrings)]
    if not files: raise FileNotFoundError(pattern)
    files.sort(key=lambda x: (_filename_date_key(x), os.path.basename(x)))
    return files[-1]

# xEdit writes one "RefN" back-reference column per referencing record. The GLOB
# export carries 5,577 of them against 5 real columns, so reading it whole costs
# ~1.6 GB for data nothing here looks at. Dropping them on the way in is the
# difference between the build running and being OOM-killed. Note the underscore:
# the COBJ/BOOK exports use "Ref_1".."Ref_37" and those ARE read, so only the
# unsuffixed "RefN" form is dropped.
_RE_BACKREF_COL = re.compile(r"^Ref\d+$")


def _rows_without_backrefs(handle, keep_backrefs=False):
    reader = csv.reader(handle, delimiter="\t")
    try:
        header = next(reader)
    except StopIteration:
        return []
    idx = [(i, name) for i, name in enumerate(header)
           if keep_backrefs or not _RE_BACKREF_COL.match(name)]
    return [{name: (row[i] if i < len(row) else "") for i, name in idx}
            for row in reader]


def read_tsv(path, keep_backrefs=False):
    # keep_backrefs=True is ONLY for the small GMRW export, whose Ref1..RefN
    # back-references are the authoritative quest linkage (ParentQuestLink is
    # wrong on some records and empty on others). NEVER set it for the LVLI
    # exports - their RefN columns are the ~1.6 GB that gets the build
    # OOM-killed, which is the whole reason they are dropped on the way in.
    try:
        with open(path, encoding="utf-8-sig", newline="") as f:
            return _rows_without_backrefs(f, keep_backrefs)
    except UnicodeDecodeError:
        with open(path, encoding="cp1252", errors="replace", newline="") as f:
            return _rows_without_backrefs(f, keep_backrefs)

# 4 Dec 2026 (Kat, from Dario's check): the game's own descriptions carry text-replacement tags
# that it fills in at run time, e.g. "Use the lure at <Alias=ParentLocation> to trap a
# Scorchbeast" (It's a Trap) or "<Alias=PowerPlantShortNameLocation> has failed" (Powering Up
# Power Station). The page showed them raw. Swap each tag for plain words.
_ALIAS_RE = re.compile(r"<Alias=([^>]*)>")
def clean_alias_text(text, has_locations=True):
    if not text or "<Alias=" not in text:
        return text
    def words(m):
        name = m.group(1).lower()
        if "powerplant" in name:
            return "the power plant"
        if "location" in name:
            return "one of the locations below" if has_locations else "the event location"
        return ""                      # anything else (e.g. a difficulty word): just drop it
    out = _ALIAS_RE.sub(words, text)
    out = re.sub(r"\s{2,}", " ", out).replace(" ,", ",").replace(" .", ".").strip()
    # capital letter at the start of each sentence (the tag often opened one)
    out = re.sub(r"(^|[.!?]\s+)([a-z])", lambda m: m.group(1) + m.group(2).upper(), out)
    return out


def pick(row, *keys, default=""):
    for k in keys:
        if k in row:
            v = row.get(k)
            if v is not None and str(v).strip() != "":
                return v
    return default

def pct(x):
    return round(max(0.0, float(x)) * 100, 6)

def norm_name(s):
    s = (s or "").lower()
    s = re.sub(r"\(.*?\)", "", s)
    s = re.sub(r"<.*?>", "", s)
    s = re.sub(r"[^a-z0-9]+", "", s)
    return s.strip()

def strip_trailing_slash(p):
    p = (p or "").strip()
    if p != "/" and p.endswith("/"): p = p[:-1]
    return p

def parse_ref(ref):
    s = (ref or "").strip()
    if not s: return ("", "")
    if ":" in s:
        parts = s.split(":")
        return (parts[0].strip(), parts[-1].strip())
    return (s, "")

def title_case_words(s):
    return " ".join(w.capitalize() if w else w for w in s.split())

LVLI_LABEL_OVERRIDES = {
    # key: EXACT lowercase EDID match → display label
    # NOTE: weapon-specific LVLIs are handled by the LL_Weapon_ pattern below
    # so they route to Unique Activity Rewards via the JS transform.
}

# Fallback items for LVLIs whose entries have empty references in the xEdit export.
# Keyed by LVLI FormID → list of (item_formid, sig, display_name).
# Marine armor sub-lists are a known export gap: the LVLI entries exist but
# their LVLO_Reference fields are blank in all TSV generations.
EMPTY_LVLI_ITEM_FALLBACKS = {
    "001109F1": [("001107AA", "ARMO", "Armor_DLC03_Marine_ArmLeft")],      # LL_Armor_Marine_ArmLeft
    "001109F2": [("001107AB", "ARMO", "Armor_DLC03_Marine_ArmRight")],     # LL_Armor_Marine_ArmRight
    "001109F4": [("001107AD", "ARMO", "Armor_DLC03_Marine_LegLeft")],      # LL_Armor_Marine_LegLeft
    "001109F5": [("001107AE", "ARMO", "Armor_DLC03_Marine_LegRight")],     # LL_Armor_Marine_LegRight
    "001109F6": [("001107AF", "ARMO", "Armor_DLC03_Marine_Torso")],        # LL_Armor_Marine_Torso
}

# List-level conditions: built dynamically from LVLI_List TSV ListCond1..N columns.
# Populated after TSV loading (see LVLI indexing section below).
LVLI_LIST_CONDITIONS = {}  # FormID → list of raw condition strings

def _detect_armor_weight(edid):
    """Detect armor weight class from LVLI EDID suffix (e.g. _Light, _Medium, _Heavy)."""
    e = (edid or "").strip()
    if re.search(r'_Light$', e, re.IGNORECASE):
        return "Light"
    if re.search(r'_Medium$', e, re.IGNORECASE):
        return "Sturdy"
    if re.search(r'_Heavy$', e, re.IGNORECASE):
        return "Heavy"
    return None

# Pattern-based label rules: (regex, replacement_func_or_string)
# Applied in order; first match wins.
LVLI_LABEL_PATTERNS = [
    # Exact well-known EDIDs
    (r"^RA_LL_Rewards_Activities$",           "Activity Rewards"),
    (r"^RA_LL_Rewards_EnclaveActivities$",    "Enclave Activity Rewards"),
    # Slasher (Shadows of the Dead of Winter) map pools — activities + public events
    (r"(?i)_SlasherMaps$",                    "Pint-Sized Phantoms' Maps"),
    # Enclave Urban Scout Armour (raw EDIDs contain ScoutUniform / ScoutArmor)
    (r"(?i)scout_?uniform|scout_?armor",      "Enclave Urban Scout Armour"),
    # Enclave Plasma Gun mod boxes
    (r"(?i)enclave.*plasmagun|plasmagun.*all", "Enclave Plasma Gun Mod Boxes"),
    # Legendary items: generative star-count labels from Rank/Star suffixes
    # e.g. RA_LL_Rewards_LegendaryItems_Rank1 → "1★ Legendary Items"
    (r"(?i)LegendaryItems.*?_Rank(\d+)$",
     lambda m: f"{m.group(1)}\u2605 Legendary Items"),
    # e.g. LLS_Loot_Legendary1Star → "1★ Legendary Items"
    (r"(?i)Legendary(\d+)Star$",
     lambda m: f"{m.group(1)}\u2605 Legendary Items"),
    # Legendary sub-pools: armour, power armour, weapons
    (r"(?i)LegendaryItems_LL_Armor_All",       "Legendary Armour"),
    (r"(?i)LegendaryItems_LL_PowerArmor_All",  "Legendary Power Armour"),
    (r"(?i)LegendaryItems_LL_Weapons_Any",     "Legendary Weapons (All Types)"),
    (r"(?i)LegendaryItems_LL_Weapons_Melee",   "Legendary Melee Weapons"),
    (r"(?i)LegendaryItems_LL_Weapons_Ranged",  "Legendary Ranged Weapons"),
    # Power Armour recipe pools — public-facing names for the shared PA recipe
    # LVLIs (appear on every event that awards regional PA plans, ~26 pages).
    # These MUST precede the generic all_regions rule below, and the "Mods"
    # variant MUST precede the plain plans variant.
    (r"(?i)^LLS?_Loot_Recipes_PowerArmor_All$",    "Power Armour Plans"),
    (r"(?i)_Recipes_Mods_PowerArmor_AllRegions",   "Regional Power Armour Mod Plans Pool"),
    (r"(?i)_Recipes_PowerArmor_AllRegions",        "Regional Power Armour Plans Pool"),
    # Region reward pools (public-facing names, not data-miner jargon)
    (r"(?i)progression_?items",               "Regional Loot"),
    (r"(?i)allregions_?grabbag|all_?regions",  "Regional Loot Pool"),
    (r"(?i)forest_?grabbag|forest_?grab_?bag", "Forest Rewards"),
    (r"(?i)toxicvalley_?grabbag|toxic_?valley_?grab", "Toxic Valley Rewards"),
    (r"(?i)savagedivide_?grabbag|savage_?divide_?grab", "Savage Divide Rewards"),
    (r"(?i)ashheap_?grabbag|ash_?heap_?grab",  "Ash Heap Rewards"),
    (r"(?i)mire_?grabbag|mire_?grab_?bag",     "The Mire Rewards"),
    (r"(?i)cranberrybog_?grabbag|cranberry_?bog_?grab", "Cranberry Bog Rewards"),
    (r"(?i)skylinevalley_?grabbag|skyline_?valley_?grab", "Skyline Valley Rewards"),
    (r"(?i)burningsprings_?grabbag|burning_?springs_?grab", "Burning Springs Rewards"),
    # Regional schematics
    (r"(?i)regional_?schematics",             "Regional Plans"),
    # Corpse Flower Seeds
    (r"(?i)corpseflower.*seeds",              "Corpse Flower Seeds"),
    # U-Mine-It Maps
    (r"(?i)umineit|u_?mine_?it",             "U-Mine-It Maps"),
    # Stimpak
    (r"(?i)chems_stimpak$",                   "Stimpak"),
    # Underarmour plan LVLIs (e.g. LLS_Recipe_Mod_UnderArmor_Marine_Mk5_Chance)
    (r"(?i)underarmou?r",                     "Underarmour Plan"),
    # Scrap reward LVLIs (e.g. LLS_Scrap_Screws, LLS_Reward_Scrap) → Scrap Rewards
    # Catches any EDID where "scrap" appears at the start or after an underscore.
    (r"(?i)(?:^|_)scrap",                     "Junk & Scrap"),
    # Weapon-specific LVLIs that are direct GMRW rewards (not Legendary pools).
    # Legendary weapon pools are caught by the LegendaryItems patterns above.
    # "Weapon Rewards" ends in "Rewards" → JS transformLabel → "Unique Activity Rewards".
    (r"(?i)^(?:[A-Za-z0-9]+_)*LL_Weapon_",   "Weapon Rewards"),
]

def prettify_lvli_label(edid):
    """Convert an LVLI EDID to a human-readable label for tree display."""
    t = (edid or "").strip()
    if not t: return ""

    # Check exact overrides first
    if t.lower() in LVLI_LABEL_OVERRIDES:
        return LVLI_LABEL_OVERRIDES[t.lower()]

    # Check pattern rules (label can be a string or a callable(match) → string)
    for pat, label in LVLI_LABEL_PATTERNS:
        m = re.search(pat, t)
        if m:
            return label(m) if callable(label) else label

    # Generic cleanup: strip LVLI naming prefixes (order matters — longest first)
    t = re.sub(r"^(RA_LLS?_Rewards_Activities|RA_LLS?_Rewards|RA_LLS?|RA_LL_Rewards|RA_LL|LLS?_Rewards|LLS?|RA|LL|QuestReward|Quest_Reward|Rewards)_+", "", t, flags=re.IGNORECASE)
    t = re.sub(r"^LL_", "", t, flags=re.IGNORECASE)
    t = re.sub(r"^FF\d+_(?:Reward_)?", "", t, flags=re.IGNORECASE)

    # Strip quest/event ID prefixes (may be nested): E01b_, Ffz17_, Mtns04_, Bo_, Bs02_, Burn_, etc.
    # Only strip tokens that look like quest IDs (contain digits, or are known short codes).
    # Don't strip regular English words like "Tea", "Wheel", "Love", "Robots".
    for _ in range(3):
        # Tokens with digits are always quest IDs: E01b_, Ffz17_, Mtns04_, Bs02_, Cbz13_, Sr01_, etc.
        t = re.sub(r"^[A-Za-z]+\d+[A-Za-z]?_", "", t)
        # Known short non-numeric quest ID prefixes (2-4 chars, known codes only)
        t = re.sub(r"^(?:Bo|EN|Burn|Gwws)_", "", t, flags=re.IGNORECASE)
        t = re.sub(r"^LLS?_", "", t, flags=re.IGNORECASE)
        t = re.sub(r"^LL_", "", t, flags=re.IGNORECASE)

    # Split on underscores and CamelCase
    t = t.replace("__", "_").replace("_", " ")
    t = re.sub(r"([a-z])([A-Z])", r"\1 \2", t)
    t = re.sub(r"\s+", " ", t).strip()

    # Remove stray "LL" / "LLS" words left mid-label
    t = re.sub(r"\bLLS?\b\s*", "", t)
    t = re.sub(r"\s+", " ", t).strip()

    # Semantic replacements
    t = re.sub(r"\bPublic Events\b", "Public Event Rewards", t, flags=re.IGNORECASE)
    t = re.sub(r"\bPublic Event Rewards Rewards\b", "Public Event Rewards", t, flags=re.IGNORECASE)
    t = re.sub(r"(?i)\bUmine\s*It\b", "U-Mine-It", t)

    t = title_case_words(t)
    return t.strip()

def simplify_condition(cond_str):
    """Convert verbose xEdit condition strings to human-readable summaries."""
    s = (cond_str or "").strip()
    if not s:
        return ""

    # Extract quest name from patterns like: EN02_MQ_Us "One of Us" [QUST:000293A3]
    quest_match = re.search(r'"([^"]+)"\s*\[QUST:', s)
    quest_name = quest_match.group(1) if quest_match else ""

    # GetQuestCompleted → "Requires: <Quest Name>"
    if "GetQuestCompleted" in s and quest_name:
        return f"Requires: {quest_name}"

    # HasLearnedRecipe → check comparison value (= 1 means MUST know, = 0 means must NOT know)
    # and resolve the COBJ reference to a human-readable recipe/plan name.
    if "HasLearnedRecipe" in s:
        # Extract COBJ FormID from e.g. "co_Weapon_Ranged_GatlingPlasma [COBJ:00311432]"
        cobj_match = re.search(r'\[COBJ:([0-9A-Fa-f]+)\]', s)
        # Extract COBJ EDID as fallback
        cobj_edid_match = re.search(r'HasLearnedRecipe\([^,]*,\s*[^,]*,\s*(\w+)', s)
        # Extract comparison value (last number in the raw string, e.g. "10000000 1.000000")
        comp_match = re.search(r'(\d+\.\d+)\s*$', s)
        comp_val = float(comp_match.group(1)) if comp_match else 1.0
        # The operator matters, not just the value. xEdit exports the CTDA type
        # as 8 flag chars; the first three are Equal / Greater / Less, so
        # "10000000 1.0" is == 1 (must know) but "00000000 1.0" is != 1 (must
        # NOT know). Reading only the value turned every != 1 into "Requires
        # ... to be learned" - the opposite of what the game does.
        op_match = re.search(r'\)\s+([01]{3})[01]{5}\s+\d+\.\d+\s*$', s)
        eq, gt, lt = (op_match.group(1) if op_match else "100")
        if eq == "1" and gt == "0" and lt == "0":      # ==
            _must_know = comp_val >= 1.0
        elif eq == "0" and gt == "0" and lt == "0":    # !=
            _must_know = comp_val < 1.0
        elif gt == "1":                                # > / >=
            _must_know = True
        else:                                          # < / <=
            _must_know = False

        # Resolve recipe name from COBJ
        recipe_name = ""
        if cobj_match:
            cobj_fid = cobj_match.group(1)
            cobj_entry = cobj_by_formid.get(cobj_fid)
            if cobj_entry:
                recipe_name = cobj_entry.get("created_name", "")
        if not recipe_name and cobj_edid_match:
            cobj_edid = cobj_edid_match.group(1)
            cobj_entry = cobj_by_edid.get(cobj_edid)
            if cobj_entry:
                recipe_name = cobj_entry.get("created_name", "")
        if not recipe_name and cobj_edid_match:
            # Humanize COBJ EDID as last resort (specialized for COBJ naming patterns)
            recipe_name = humanize_cobj_edid(cobj_edid_match.group(1))

        # Strip "Plan: " / "Recipe: " prefix if present (GNAM_FULL often has it)
        if recipe_name.startswith(("Plan: ", "Recipe: ")):
            recipe_name = recipe_name.split(": ", 1)[1]
        # Strip "Player Title: " / "Camp Title: " prefix and rephrase
        is_title = recipe_name.startswith(("Player Title:", "Camp Title:"))

        if _must_know:
            # player MUST have learned the recipe
            if recipe_name:
                return f"Requires Plan: {recipe_name} to be learned"
            return "Requires the base plan to be learned"
        else:
            # = 0 means player must NOT have learned it yet
            if is_title:
                return f"Won\u2019t drop if you\u2019ve already learned {recipe_name}"
            if recipe_name:
                return f"Won\u2019t drop if you\u2019ve already learned Plan: {recipe_name}"
            return "Won\u2019t drop if you\u2019ve already learned this recipe"

    # GetRandomPercent → handled by entryRate and pill display, omit from conditions
    if "GetRandomPercent" in s:
        return ""

    # Comparison operator, read the way rng76/plan_conditions read it: the
    # first three TYPE bits low-bit-first -> 0 !=, 1 ==, 2 >, 3 >=, 4 <, 5 <=.
    _opm = re.search(r'\)\s+([01]{8})\s+(-?\d+(?:\.\d+)?)\s*$', s)
    _op = None
    _num = None
    if _opm:
        _b = _opm.group(1)
        _op = int(_b[0]) + 2 * int(_b[1]) + 4 * int(_b[2])
        _num = float(_opm.group(2))

    def _yes():
        """Does a yes/no condition mean YES? None when it can't be read."""
        if _op is None:
            return None
        if _op == 1:
            return _num != 0
        if _op == 0:
            return _num == 0
        if _op in (2, 3):
            return True
        return False

    _full_name = re.search(r'"([^"]+)"\s*\[[A-Z_]{4}:', s)
    _full_name = _full_name.group(1) if _full_name else ""

    # HasEntitlement → Atom Shop ownership. "== 0" = only while you do NOT own it.
    if "HasEntitlement" in s:
        if _full_name and _yes() is False:
            return f"Won\u2019t drop if you already own {_full_name} from the Atom Shop"
        if _full_name and _yes() is True:
            return f"Only if you own {_full_name} from the Atom Shop"
        return ""

    # GetValue(PioneerScoutRank) → Pioneer Scout rank gate (Campfire Tales badges)
    if "GetValue" in s and "PioneerScoutRank" in s and _op is not None:
        _rank = int(_num)
        _rank_names = {1: "Tadpole", 2: "Possum"}
        _rn = _rank_names.get(_rank)
        _lbl = f"{_rank} ({_rn})" if _rn else f"{_rank}"
        if _op == 3:
            return f"Requires Pioneer Scout rank {_lbl} or higher"
        if _op == 2:
            return f"Requires Pioneer Scout rank higher than {_lbl}"
        if _op == 1:
            return f"Only while your Pioneer Scout rank is {_lbl}"
        if _op == 4:
            return f"Only while your Pioneer Scout rank is below {_lbl}"
        if _op == 5:
            return f"Only while your Pioneer Scout rank is {_lbl} or lower"
        return ""

    # GetNumTimesCompletedQuest → "completed the quest at least once"
    if "GetNumTimesCompletedQuest" in s and quest_name and _op is not None:
        if _yes():
            return f"Requires the quest \u201c{quest_name}\u201d to be completed"
        return f"Only before completing the quest \u201c{quest_name}\u201d"

    # GetItemCount on the reward itself → "only while you don't already have one"
    if "GetItemCount" in s and _op is not None and _num is not None:
        _item = _full_name
        if (_op == 4 and _num <= 1) or (_op == 1 and _num == 0) or (_op == 5 and _num == 0):
            if _item:
                return f"Won\u2019t drop if {_item} is already in your inventory"
            return "Won\u2019t drop if you already have one in your inventory"
        if _item and _op in (2, 3):
            return f"Requires {_item} in your inventory"
        return ""

    # GetLevel → a player-level gate. The OPERATOR decides the wording: the
    # activity/public-event Stimpak entry is written "10100000 55", which is
    # GetLevel <= 55 (same bits as the verified GetRandomPercent <= 20 on the
    # legendary list) -- it only drops UP TO level 55. Reading the value alone
    # printed "Requires player level 55+", the opposite of what the game does.
    # The comparison value can also be a GLOB (bit 5 set).
    if "GetLevel" in s:
        _lop, _lvl = _op, _num
        if _lvl is None:
            _gm = re.search(r'\)\s+([01]{8})\s+\w+\s*\[GLOB:([0-9A-Fa-f]{8})\]\s*$', s)
            if _gm and _gm.group(2).upper() in glob_vals:
                _b = _gm.group(1)
                _lop = int(_b[0]) + 2 * int(_b[1]) + 4 * int(_b[2])
                _lvl = float(glob_vals[_gm.group(2).upper()])
        if _lvl is None or _lop is None:
            return ""
        _lvl = int(round(_lvl))
        if _lop == 3:                       # >=
            return f"Requires player level {_lvl}+" if _lvl > 1 else ""
        if _lop == 2:                       # >
            return f"Requires player level {_lvl + 1}+"
        if _lop == 5:                       # <=
            return f"Only drops up to player level {_lvl}"
        if _lop == 4:                       # <
            return f"Only drops up to player level {_lvl - 1}"
        if _lop == 1:                       # ==
            return f"Only at player level {_lvl}"
        return ""

    # GetGlobalValue → extract GLOB name and make readable
    if "GetGlobalValue" in s:
        # Hide Drifter (P62) cut content GLOBs
        if "P62" in s or "TheDrifter" in s or "Drifter" in s:
            return ""
        glob_match = re.search(r'(\w+)\s*\[GLOB:', s)
        if glob_match:
            glob_edid = glob_match.group(1)
            # Prettify: LTT_RA_Rewards_Activities_DoubleLegendaryItem_Toggle
            pretty = re.sub(r"^(LTT_|RA_|Rewards_|Activities_)+", "", glob_edid)
            # Strip quest/internal prefixes: P62_LCP_TheDrifter_ etc.
            pretty = re.sub(r"^[A-Za-z]+\d+_(?:LCP_)?(?:TheDrifter_)?", "", pretty)
            pretty = re.sub(r"^Gold_Treasury_Note_Loot_", "Treasury Note Loot ", pretty)
            pretty = pretty.replace("_", " ").strip()
            # Split CamelCase
            pretty = re.sub(r"([a-z])([A-Z])", r"\1 \2", pretty)
            pretty = re.sub(r"\s+", " ", pretty)
            pretty = title_case_words(pretty)
            pretty = re.sub(r"(?i)\bUmine\s*It\s*Map\b", "U-Mine-It Map", pretty)
            pretty = re.sub(r"(?i)\bU-mine-it\b", "U-Mine-It", pretty)
            # Clean up "Toggle" / "Enabled" suffix if redundant
            pretty = re.sub(r"\s+Toggle$", "", pretty, flags=re.IGNORECASE)
            pretty = re.sub(r"\s+Enabled$", "", pretty, flags=re.IGNORECASE)
            # "== 0" (or "< 1") means the reward only drops while the switch
            # is OFF (Bratsnacht, Fasnacht boss masks, "not during Fasnacht").
            if _yes() is False:
                return f"Toggle: {pretty} (off)"
            return f"Toggle: {pretty}"
        return ""

    # GetIsPlayerGhoul → Ghoul / Human character restriction
    if "GetIsPlayerGhoul" in s:
        if re.search(r'0\.0+\s*$', s):
            return "Human character only"
        return "Ghoul character only"

    # HasEntitlement → internal Atom Shop ownership check; hide
    if "HasEntitlement" in s:
        return ""

    # GetPublicEventHasMutation → event mutation check
    if "GetPublicEventHasMutation" in s:
        # "= 1" means event IS mutated; "= 0" means event is NOT mutated
        if re.search(r'(?:10000000\s+)?1\.0+\s*$', s):
            return "Only during Mutated Public Events"
        if re.search(r'(?:10000000\s+)?0\.0+\s*$', s):
            return "Only during non-mutated Public Events"
        # With SPEL reference → specific mutation check (too granular, hide)
        return ""

    # IsPlayerFO1Member → Fallout 1st check. On the Mutated Events lists it is
    # run on "Active Players" against MutatedEvents_LCP_Fallout1stRewardsThreshold
    # (3): ">= GLOB" picks the Fallout 1st reward list, "< GLOB" the standard
    # one. Both used to print "Requires Fallout 1st membership", so the
    # standard list claimed the opposite of what it does.
    if "IsPlayerFO1Member" in s:
        _fm = re.search(r'\s([01]{8})\s+(?:(-?\d+(?:\.\d+)?)|\w+\s*\[GLOB:([0-9A-Fa-f]{8})\])\s*$', s)
        if _fm:
            _b = _fm.group(1)
            _fop = int(_b[0]) + 2 * int(_b[1]) + 4 * int(_b[2])
            _fv = (float(_fm.group(2)) if _fm.group(2) is not None
                   else glob_vals.get((_fm.group(3) or "").upper()))
            if "Active Players" in s and _fv is not None:
                _n = int(round(_fv))
                if _fop == 3:
                    return f"Only when {_n} or more players taking part have Fallout 1st"
                if _fop == 2:
                    return f"Only when more than {_n} players taking part have Fallout 1st"
                if _fop == 4:
                    return f"Only when fewer than {_n} players taking part have Fallout 1st"
                if _fop == 5:
                    return f"Only when {_n} or fewer players taking part have Fallout 1st"
            if _fv is not None and _fop in (1, 0):
                _member = (_fv != 0) if _fop == 1 else (_fv == 0)
                return ("Requires Fallout 1st membership" if _member
                        else "Only for players without Fallout 1st")
        return "Requires Fallout 1st membership"

    # SDOW map-hunt (Shadows of the Dead of Winter): GetValue(MapsAcquired) and
    # GetStageDone(stage 600) are hidden as internal noise below, but for the
    # Pint-Sized Phantoms' Map hunt they meaningfully gate the drop. Surface them
    # as one friendly line (both return the same text, deduped by simplify_conditions).
    if "SDOW_MQ02_MapsAcquired" in s or ("GetStageDone" in s and "SDOW_MQ02_Graves" in s):
        _cap = re.search(r'SDOW_MQ02_MapsAcquired[^)]*\)\s*[01]{8}\s*(\d+)\.\d+', s)
        _n = _cap.group(1) if _cap else "4"
        return f"Can only drop if you have less than {_n} Pint-Sized Phantoms’ Maps in your Pip-Boy inventory"

    # PlayerHasQuest → quest active check; extract quest display name if present
    if "PlayerHasQuest" in s:
        quest_match = re.search(r'"([^"]+)"\s*\[QUST:', s)
        if quest_match:
            qname = quest_match.group(1)
            if re.search(r'0\.0+\s*$', s):
                return f"Only available when \u201c{qname}\u201d quest is not active"
            return f"Requires \u201c{qname}\u201d quest to be active"
        return ""

    # GetInCurrentLocation / GetInCell / LocationAliasIsLocation → internal location checks; hide
    if "GetInCurrentLocation" in s or "GetInCell" in s or "LocationAliasIsLocation" in s:
        return ""

    # GetIsAliasRef → internal alias reference; hide
    if "GetIsAliasRef" in s:
        return ""

    # GetExpeditionsInstanceNumOptbjectivesCompleted → expedition objectives
    if "GetExpeditionsInstanceNum" in s:
        obj_match = re.search(r'(\d+)\.\d+\s*$', s)
        if obj_match:
            n = int(obj_match.group(1))
            if n <= 0:
                return ""  # 0+ is no requirement
            return f"Requires {n}+ expedition objectives completed"
        return ""

    # GetRemainingQuestTimeSeconds → internal timer; hide
    if "GetRemainingQuestTimeSeconds" in s:
        return ""

    # GetVMQuestVariableUnique → internal quest variable; hide
    if "GetVMQuestVariableUnique" in s:
        return ""

    # Internal function-based conditions — hide (too vague to be useful to players)
    for _fn in ("GetItemCount", "GetValue", "GetNumTimesCompletedQuest",
                "IsActivePlayer", "GetVMQuestVariable", "GetStageDone",
                "GetStageDoneCurrentInstance", "GetStageDoneUniqueQuest",
                "HasKeyword", "GetRandomPercent", "GetRemainingQuestTimeSeconds",
                "HasLearnedRecipe"):
        if _fn in s:
            return ""

    # Raw GLOB references (e.g. "00331BD3:MTNM04_RewardPointsMin:GLOB") → hide
    if re.match(r'^[0-9A-Fa-f]{8}:', s) and ":GLOB" in s:
        return ""

    # GetGlobalValue without a matched GLOB → hide
    if "GetGlobalValue" in s:
        return ""

    # Fallback: strip raw numeric flags at end and clean up
    s = re.sub(r'\s+[01]{8}\s+[\d.]+$', '', s)
    s = re.sub(r'\s+[01]{8}\s+\S+\s*$', '', s)
    # Strip "Subject." prefix and parameter noise
    s = re.sub(r'^Subject\.', '', s)
    s = re.sub(r'\(00 00 00.*?\)', '()', s)
    return s.strip() if s.strip() else ""

def extract_region_conditions(raw_conditions):
    """Extract 'Region: <name>' from raw GetInCurrentLocation conditions.
    Used by resolve_lvli_items_deep to surface region info on plan rewards
    without affecting the global simplify_condition output."""
    regions = []
    for c in (raw_conditions or []):
        if "GetInCurrentLocation" in c:
            loc_match = re.search(r'"([^"]+)"\s*\[LCTN:', c)
            if loc_match:
                region = f"Region: {loc_match.group(1)}"
                if region not in regions:
                    regions.append(region)
    return regions


def simplify_conditions(conditions):
    """Simplify a list of condition strings, removing empty results."""
    result = []
    for c in (conditions or []):
        # Some conditions are comma-separated multi-conditions in a single string
        # e.g. 'GetExpeditionsInstance... 3.0,"GetValue 10000000 0.0"'
        # Split on ',"' pattern and process each sub-condition
        sub_conds = re.split(r'","?|",', c) if '","' in c or '",' in c else [c]
        for sc in sub_conds:
            sc = sc.strip().strip('"')
            s = simplify_condition(sc)
            if s and s not in result:
                result.append(s)
    return result

# parse_randompercent_multiplier → imported from rng76

# --------------------------------------------------
# Load TSVs
# --------------------------------------------------

QUEST        = read_tsv(newest("tsv/QUEST_Export_*.tsv"))
GMRW         = read_tsv(newest("tsv/GMRW_Export_*.tsv"), keep_backrefs=True)
LVLI_LIST    = read_tsv(newest("tsv/LVLI_Export_*_LVLI_List.tsv"))
LVLI_ENTRIES = read_tsv(newest("tsv/LVLI_Export_*_LVLI_Entries.tsv"))
LVLI_MATH    = read_tsv(newest("tsv/LVLI_Export_*_LVLI_Math.tsv"))
# BOOK: exclude Locations sub-export (has no FULL column)
_book_files = [f for f in glob.glob(str(_REPO_ROOT / "tsv/BOOK_Export_*.tsv"))
               if "_Locations" not in f]
if not _book_files:
    raise FileNotFoundError("tsv/BOOK_Export_*.tsv (non-Locations)")
_book_files.sort(key=tsv_source.export_key)
BOOK         = read_tsv(_book_files[-1])
# ARMO: exclude SLOTS and ObjectTemplate sub-exports (no ARMO_FULL column)
_armo_files = [f for f in glob.glob(str(_REPO_ROOT / "tsv/ARMO_Export_*.tsv"))
               if "_SLOTS" not in f and "_ObjectTemplate" not in f]
if not _armo_files:
    raise FileNotFoundError("tsv/ARMO_Export_*.tsv (non-SLOTS)")
_armo_files.sort(key=tsv_source.export_key)
ARMO         = read_tsv(_armo_files[-1])
GLOB         = read_tsv(newest("tsv/GLOB_Export_*.tsv"))
GUIDE        = read_tsv(newest("tsv/guide_index.tsv"))

try:    MISC = read_tsv(newest("tsv/MISC_Export_*.tsv"))
except FileNotFoundError: MISC = []
try:    WEAP = read_tsv(newest("tsv/WEAP_Export_*.tsv"))
except FileNotFoundError: WEAP = []
try:    ALCH = read_tsv(newest("tsv/ALCH_Export_*.tsv", exclude_substrings=("_Effects",)))
except FileNotFoundError: ALCH = []
try:    AMMO = read_tsv(newest("tsv/AMMO_Export_*.tsv"))
except FileNotFoundError: AMMO = []
try:    CREA = read_tsv(newest("tsv/CREA_Export_*.tsv"))
except FileNotFoundError: CREA = []
try:    CURV = read_tsv(newest("tsv/CURV_Export_*.tsv", exclude_substrings=("_POINTS", "CurvePoints")))
except FileNotFoundError: CURV = []
try:    CURV_POINTS = read_tsv(newest("tsv/CURV_Export_*_POINTS.tsv"))
except FileNotFoundError: CURV_POINTS = []
try:    PLYT = read_tsv(newest("tsv/PLYT_Export_*.tsv"))
except FileNotFoundError: PLYT = []
try:    CMPT = read_tsv(newest("tsv/CMPT_Export_*.tsv"))
except FileNotFoundError: CMPT = []
try:    WEAP_OT = read_tsv(newest("tsv/WEAP_Export_*_ObjectTemplate.tsv"))
except FileNotFoundError: WEAP_OT = []
try:    ARMO_OT = read_tsv(newest("tsv/ARMO_Export_*_ObjectTemplate.tsv"))
except FileNotFoundError: ARMO_OT = []
try:    MGEF_DATA = read_tsv(newest("tsv/MGEF_Export_*March*.tsv"))
except FileNotFoundError:
    try:    MGEF_DATA = read_tsv(newest("tsv/MGEF_Export_*.tsv"))
    except FileNotFoundError: MGEF_DATA = []
# Load ALL OMOD exports and merge — different exports may have different DESC fields
OMOD_DATA = []
for _omod_f in tsv_source.all_matching(str(_REPO_ROOT / "tsv/OMOD_Export_*.tsv")):
    try:    OMOD_DATA.extend(read_tsv(_omod_f))
    except Exception: pass
try:    COBJ = read_tsv(newest("tsv/COBJ_Export_*.tsv"))
except FileNotFoundError: COBJ = []

# --------------------------------------------------
# Index: ARMO keyword flags — NonPlayerTradable and UnsellableObject
# NonPlayerTradable [KYWD:00499F7A] → item cannot be traded with other players
# UnsellableObject  [KYWD:003D4327] → item cannot be sold to NPC vendors
# --------------------------------------------------
_NON_PLAYER_TRADABLE_KW = "00499f7a"
_UNSELLABLE_OBJECT_KW   = "003d4327"
_armo_non_tradable_fids  = set()  # ARMO FormIDs with NonPlayerTradable keyword
_armo_unsellable_fids    = set()  # ARMO FormIDs with UnsellableObject keyword
_book_non_tradable_fids  = set()  # BOOK FormIDs with NonPlayerTradable keyword
_book_unsellable_fids    = set()  # BOOK FormIDs with UnsellableObject keyword
try:
    _kywd_refs = read_tsv(newest("tsv/KYWD_Export_*_Refs.tsv"))
    for _kr in _kywd_refs:
        kw_fid = (_kr.get("KeywordFormID") or "").strip().lower()
        ref_sig = (_kr.get("RefSignature") or "").strip().upper()
        ref_fid = (_kr.get("RefFormID") or "").strip().lower()
        if not ref_fid:
            continue
        if ref_sig == "ARMO":
            if kw_fid == _NON_PLAYER_TRADABLE_KW:
                _armo_non_tradable_fids.add(ref_fid)
            elif kw_fid == _UNSELLABLE_OBJECT_KW:
                _armo_unsellable_fids.add(ref_fid)
        elif ref_sig == "BOOK":
            if kw_fid == _NON_PLAYER_TRADABLE_KW:
                _book_non_tradable_fids.add(ref_fid)
            elif kw_fid == _UNSELLABLE_OBJECT_KW:
                _book_unsellable_fids.add(ref_fid)
except FileNotFoundError:
    pass

# --------------------------------------------------
# Index: WEAP Object Template (mod slots for named/unique weapons)
# --------------------------------------------------

# Map weapon FormID → list of mod slot dicts [{label, value, includeIndex}]
# Used to display weapon breakdowns like:
#   Appearance: Lawbringer | 1★ Adrenal | 2★ Rapid | 3★ Swift
#   Receiver: Standard | Grip: Standard | Sights: Iron Sights | Barrel: Long

# Slot labels inferred from OMOD EDID keywords or attach point index
_MOD_SLOT_LABELS = {
    "appearance": "Appearance",
    "paint":      "Appearance",
    "weapon_paint": "Appearance",
    "legendary1":   "1★ Legendary",
    "legendary_weapon1": "1★ Legendary",
    "legendary2":   "2★ Legendary",
    "legendary_weapon2": "2★ Legendary",
    "legendary3":   "3★ Legendary",
    "legendary_weapon3": "3★ Legendary",
    "legendary4":   "4★ Legendary",
    "legendary_weapon4": "4★ Legendary",
    "legendary5":   "5★ Legendary",
    "legendary_weapon5": "5★ Legendary",
    "custom":    "Unique",
    "receiver":  "Receiver",
    "grip":      "Grip",
    "scope":     "Sights",
    "ironsights": "Sights",
    "sights":    "Sights",
    "barrel":    "Barrel",
    "magazine":  "Magazine",
    "muzzle":    "Muzzle",
    "stock":     "Stock",
}

def _classify_mod_slot(mod_ref_str):
    """Classify a mod OMOD reference string into a human-readable slot label + value + OMOD FormID."""
    if not mod_ref_str:
        return None, None, ""
    # mod_ref_str looks like: ATX_mod_44_Weapon_Paint_Lawbringer "Lawbringer" [OMOD:008599F7]
    # or: mod_Legendary_Weapon1_Adrenal "Adrenal" [OMOD:0080F549]
    parts = mod_ref_str.strip()
    # Extract quoted display name
    display_name = ""
    m = re.search(r'"([^"]+)"', parts)
    if m:
        display_name = m.group(1)
    # Extract OMOD FormID
    omod_fid = ""
    m2 = re.search(r'\[OMOD:([0-9A-Fa-f]+)\]', parts)
    if m2:
        omod_fid = m2.group(1).upper()
    # Extract EDID (everything before the first quote or bracket)
    edid = re.split(r'["\[]', parts)[0].strip()
    edid_lower = edid.lower()

    # Match slot label from EDID keywords
    label = None
    # A rolled star (modcol_Legendary_Crafting_Weapon2 "Random Legendary Mod")
    # sits on the legendary attach point named by its trailing digit
    # (ap_Legendary1/2/3 in the OMOD export), so it is labelled with that
    # star, not as a loose "Mod". See style-guide -> Legendary Stat Block.
    _rs = re.search(r"legendary_crafting_(?:weapon|armor|powerarmor)(\d)", edid_lower)
    if _rs:
        label = "{}\u2605 Legendary".format(_rs.group(1))
    for keyword, slot_label in (_MOD_SLOT_LABELS.items() if not label else ()):
        if keyword in edid_lower:
            label = slot_label
            break
    if not label:
        label = "Mod"

    if display_name:
        value = display_name
    else:
        # Humanize raw EDID: strip mod_ prefix and common boilerplate, title-case
        h = re.sub(r"^mod_", "", edid, flags=re.IGNORECASE)
        h = re.sub(r"\s*\[OMOD:[0-9A-Fa-f]+\]", "", h)
        h = h.replace("_", " ").strip()
        value = h if h else edid
    return label, value, omod_fid

def _fixed_leg(slot):
    """True for a legendary star the item ships with. Rolled stars
    ("Random Legendary Mod") are labelled with their star but never
    count when choosing a weapon's preset, so the preset picked is the
    same one the page always used."""
    return "Legendary" in (slot.get("label") or "") and slot.get("value") != "Random Legendary Mod"

def _mod_slot_sort_key(slot):
    """Sort mod slots: Legendary stars first, then Unique/Custom, then everything else."""
    label = slot.get("label", "")
    if "Legendary" in label:
        # Extract star number for sub-sorting (1★ before 2★ etc.)
        m = re.search(r"(\d)", label)
        return (0, int(m.group(1)) if m else 0)
    if label.lower() in ("unique", "custom"):
        return (1, 0)
    # Everything else (Lining, Receiver, Material, Appearance, etc.) by includeIndex
    return (2, slot.get("includeIndex", 0))


# --------------------------------------------------
# Junk mod filtering + custom name prettification
# --------------------------------------------------

# Mod display values that are engine defaults / placeholders — not real mods.
# Matched case-insensitively after stripping whitespace.
_JUNK_MOD_VALUES = {
    "no upgrade",
    "default appearance",
    "no muzzle",
    "no customization",
    "no sights",
    "no custom",
    "standard ironsights",
}

# Regex patterns for junk mods that vary slightly in wording
_JUNK_MOD_PATTERNS = re.compile(
    r"(?i)"
    r"(?:range\s*offset\s*for\s*.+)"             # "Range offset for Shotguns", "Range offset for boltaction weapons"
    r"|(?:.*dummynoeffect.*)"                    # anything containing "DummyNoEffect"
    r"|(?:modcol\s*.+)"                            # "modcol 10mmSMG FrontSights" — raw EDID reference
    r"|(?:\w+\s+\w+\s+nozzle)"                   # "Flamer HolyFire Nozzle" — weapon-specific internal mods
)

def _is_junk_mod(value):
    """Return True if a mod display value is engine junk / placeholder."""
    if not value:
        return True
    v = value.strip().lower()
    if v in _JUNK_MOD_VALUES:
        return True
    if _JUNK_MOD_PATTERNS.fullmatch(v):
        return True
    return False


# Map messy Custom mod display names to clean names for prepending to weapon/armor.
# Keys are lowercased raw display names; values are the clean form.
_CUSTOM_NAME_CLEANUP = {
    "black diamond":                "Black Diamond",
    "perfect storm":                "Perfect Storm",
    "civil unrest":                 "Civil Unrest",
    "all rise":                     "All Rise",
    "voice of set":                 "Voice of Set",
    "slug buster":                  "Slug Buster",
    "anti scorchbeast training pistol": "Anti-Scorchbeast Training Pistol",
    "makeshift ronin blade":        "Makeshift Ronin Blade",
    "blade of bastet":              "Blade of Bastet",
    "grant's saber":                "Grant's Saber",
    "sword of surrender":           "Sword of Surrender",
    "burrows' bane":                "Burrows' Bane",
    "frigid blaze":                 "Frigid Blaze",
    "hellstorm":                    "Hellstorm",
    "kingfisher":                   "Kingfisher",
    "mind over matter":             "Mind Over Matter",
    "motherlode":                   "Motherlode",
    "mechanic's best friend":       "Mechanic's Best Friend",
    "mechanic friend":              "Mechanic's Best Friend",
    "fancy shotgun":                "Fancy Shotgun",
    "fancy revolver":               "Fancy Revolver",
    "the guarantee":                "The Guarantee",
    "whistle in the dark":          "Whistle in the Dark",
    "commander's charge":           "Commander's Charge",
    "final word":                   "Final Word",
    "last bastion":                 "Last Bastion",
    "sole survivor":                "Sole Survivor",
    "cursed":                       None,           # "Cursed" prefix not useful alone
    # Messy EDID-derived names → clean display names
    "melee knife dmgvscryptid":     "Cryptid Slayer",
    "ranged flamer cursed":         "Cursed",
    "boiling point name":           "Boiling Point",
    "ranged lasergun cursed":       "Cursed",
    "ranged 10mmsmg cursed":        "Cursed",
    "melee pickaxe cursed":         "Cursed",
    "melee shovel cursed":          "Cursed",
    # Display names from the OMOD that don't match the actual weapon name
    "incendiary":                   "Perfect Storm",
    "head hunter":                  "Head Hunter",
    "dangerous":                    "Ogua Gauntlet",
    "red terror":                   "Red Terror",
    "crimson sky":                  "Crimson Sky",
    "luca's switchblade":           "Luca's Switchblade",
    "elder's mark":                 "Elder's Mark",
    "cultist piercer":              "Cultist Piercer",
    "holy fire":                    "Holy Fire",
    "cursed harpoon gun":           "Cursed Harpoon Gun",
    "cursed shovel":                "Cursed Shovel",
    "cursed pickaxe":               "Cursed Pickaxe",
    "love tap":                     "Love Tap",
    "love-tap":                     "Love Tap",
    "whackersmacker":               "Whacker Smacker",
    "whacker smacker":              "Whacker Smacker",
    "rat bat":                      "Rat Bat",
    "molerat bat":                  "Rat Bat",
    "tillberg's tornado":           "Tillberg's Tornado",
}

# Static fallback descriptions for custom mods whose OMOD DESC is empty or missing.
# Keys are lowercased customModName values; values are player-readable descriptions.
_CUSTOM_MOD_DESC_OVERRIDES = {
    "black diamond":       "Splits base damage into ~96 Physical + ~96 Cryo per hit (L50). No DoT \u2014 all cryo is direct on-hit.",
    "perfect storm":       "Deals ~21 Fire Damage on impact + Burning DoT (17 dmg \u00d7 3 ticks). Burns stack per bullet.",
    "civil unrest":        "+50 AP",
    "all rise":            "+50 HP",
}


def _clean_custom_name(raw_value):
    """
    Clean up a Custom/Unique mod display value into a human-readable weapon prefix.
    Returns the cleaned name, or None if the value shouldn't be used as a prefix.
    """
    if not raw_value:
        return None
    v = raw_value.strip()
    # A mod with no in-game name arrives as its humanised EDID
    # ("custom HolyFire Effect" from mod_custom_HolyFire_Effect). That is a
    # developer label, never the item's name.
    if re.match(r"^custom\s", v):
        return None
    # Strip common suffixes: "Custom Mod", "Custom Name", "Special Effect", "Paint"
    v = re.sub(r"(?i)\s*(?:custom\s*mod|custom\s*name|special\s*effect|paint)$", "", v).strip()
    if not v:
        return None
    key = v.lower()
    # Check explicit mapping first
    if key in _CUSTOM_NAME_CLEANUP:
        return _CUSTOM_NAME_CLEANUP[key]
    # If it already looks clean (only letters, spaces, apostrophes, hyphens, digits), keep as-is
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 '\-]+", v):
        return v
    # Try to humanize EDID-style names: strip common prefixes, underscores
    h = re.sub(r"(?i)^(?:melee|ranged|custom|weapon|armor|armour)[_ ]*", "", v)
    h = re.sub(r"(?i)[_ ]?(?:name|cursed|dmgvs\w+)$", "", h)
    h = h.replace("_", " ").strip()
    if h and len(h) > 2:
        return h.title()
    return None


def _apply_custom_prefix(cur_name, custom_prefix):
    """Build the final display name from base name and custom prefix, avoiding redundancy."""
    if not custom_prefix or not cur_name:
        return custom_prefix or cur_name or ""
    # Normalize for comparison (ignore hyphens, spaces, case)
    norm_prefix = re.sub(r"[\s\-]", "", custom_prefix.lower())
    norm_name = re.sub(r"[\s\-]", "", cur_name.lower())
    if norm_prefix in norm_name:
        return cur_name  # prefix already present in name
    if norm_name in norm_prefix:
        return custom_prefix  # name is substring of prefix (e.g. "Shovel" in "Cursed Shovel")
    # Already renamed by an earlier pass with a shorter form of the same custom
    # name: "Cryptid Jawbone Combat Knife" + "Cryptid Jawbone Knife" must not
    # become "Cryptid Jawbone Knife Cryptid Jawbone Combat Knife".
    _pw = re.findall(r"[a-z0-9']+", custom_prefix.lower())
    _nw = re.findall(r"[a-z0-9']+", cur_name.lower())
    if len(_pw) >= 2 and _nw[:len(_pw) - 1] == _pw[:-1]:
        return cur_name
    return f"{custom_prefix} {cur_name}"

def _refine_custom_prefix(prefix, candidates, slots, item_name, had_nameless):
    """Second pass on the picked custom-mod name.

    When the only custom mod had no in-game name (mod_custom_HolyFire_Effect,
    mod_custom_OguaGauntlet_Effect) the variant is still named by its custom
    paint: "Holy Fire Paint" -> "Holy Fire".
    """
    if prefix:
        return prefix
    if had_nameless:
        for s in slots:
            v = str(s.get("value") or "").strip()
            if str(s.get("label") or "").lower() == "appearance" and re.search(r"(?i)\spaint$", v):
                name = re.sub(r"(?i)\s*paint$", "", v).strip()
                if name:
                    return name
    return None


_JUNK_OMOD_DESCS = {"no customization", ""}

def _filter_and_clean_modslots(slots, item_name=None):
    """
    Filter junk mods from a modSlots list and optionally extract the custom name.
    Returns (cleaned_slots, custom_prefix_or_None, custom_description_or_None).
    If item_name is provided, the caller can use custom_prefix to build
    "{custom_prefix} {item_name}".
    custom_description comes from the OMOD DESC field for the custom mod(s).
    """
    cleaned = []
    had_nameless = False
    custom_slots = []            # (cleaned_name, raw_value, original_slot) triples
    custom_omod_fids = []        # collect OMOD FormIDs for description lookup
    for s in slots:
        label = s.get("label", "")
        value = s.get("value", "")
        # Skip junk mods
        if _is_junk_mod(value):
            continue
        # Extract custom/unique name for weapon/armor rename
        if label.lower() in ("unique", "custom"):
            cname = _clean_custom_name(value)
            if cname:
                custom_slots.append((cname, value, s))
            elif re.match(r"^custom\s", str(value).strip()):
                had_nameless = True
            # Collect OMOD FormID for description lookup
            ofid = s.get("omod_fid", "")
            if ofid:
                custom_omod_fids.append(ofid)
            # Don't add to cleaned yet — we'll decide which ones to keep below
            continue
        cleaned.append(s)
    # Prefer the shortest clean custom name (avoids EDID-style names like "Cursed")
    # but if only "Cursed" etc. remain, use those.
    # Among candidates with the same cleaned name, prefer the one whose raw value
    # contains "Custom Mod" / "Custom Name" — that's the NAME OMOD.  The other(s)
    # are EFFECT OMODs (like "Incendiary") and should stay visible as mod rows.
    custom_prefix = None
    chosen_idx = None            # index into custom_slots for the winner
    _NAME_SUFFIXES = re.compile(r"(?i)\s*(?:custom\s*mod|custom\s*name)\s*$")
    if custom_slots:
        names_only = [c[0] for c in custom_slots]
        # Filter out generic "Cursed" if there's a better name
        good_idxs = [i for i, (c, r, s) in enumerate(custom_slots) if c.lower() != "cursed"]
        if not good_idxs:
            good_idxs = list(range(len(custom_slots)))
        # Among candidates, prefer the one whose RAW value has a "Custom Mod"/"Custom Name"
        # suffix — that's clearly the weapon-naming OMOD, not the effect OMOD.
        def _name_score(idx):
            c, raw, s = custom_slots[idx]
            has_name_suffix = 1 if _NAME_SUFFIXES.search(raw) else 0
            return (-has_name_suffix, len(c))   # prefer name suffix, then shortest
        best_idx = min(good_idxs, key=_name_score)
        custom_prefix = custom_slots[best_idx][0]
        chosen_idx = best_idx
        _refined = _refine_custom_prefix(custom_prefix, [c[0] for c in custom_slots], slots, item_name, had_nameless)
        if _refined and _refined != custom_prefix:
            custom_prefix = _refined
            chosen_idx = next((k for k, c in enumerate(custom_slots) if c[0] == _refined), chosen_idx)
        # Keep effect OMODs (all custom slots EXCEPT the chosen name) as visible rows.
        # Strip "Special Effect" / "Custom Mod" suffixes for clean display values.
        _EFFECT_STRIP = re.compile(r"(?i)\s*(?:special\s*effect|custom\s*mod|custom\s*name|paint)\s*$")
        for i, (cname, raw_val, slot) in enumerate(custom_slots):
            if i == chosen_idx:
                continue
            display = _EFFECT_STRIP.sub("", raw_val).strip() or raw_val.strip()
            # Skip if display value is same as weapon name (redundant)
            if custom_prefix and (display.lower() == custom_prefix.lower()
                                  or custom_prefix.lower().startswith(display.lower() + " ")):
                continue
            cleaned.append({"label": "Custom", "value": display,
                            "omod_fid": slot.get("omod_fid", "")})

    if not custom_prefix:
        custom_prefix = _refine_custom_prefix(None, [], cleaned, item_name, had_nameless)

    # Look up OMOD descriptions for the custom mod(s)
    # Pick the longest non-junk description (most informative)
    custom_desc = None
    for ofid in custom_omod_fids:
        d = omod_desc_by_formid.get(ofid, "")
        if d and d.strip().lower() not in _JUNK_OMOD_DESCS:
            if custom_desc is None or len(d) > len(custom_desc):
                custom_desc = d
    # Fallback: try MGEF description by custom prefix name
    if not custom_desc and custom_prefix:
        custom_desc = mgef_desc_by_name.get(custom_prefix.lower())

    return cleaned, custom_prefix, custom_desc


# Group OT rows by (FormID, CombinationIndex), storing slots + combo metadata.
# We keep ALL named/unique combos per weapon, keyed by identifiers extracted from
# the Combination_FULL name and mod_Custom_ EDIDs.  This lets us match the right
# combo when an LVLI like LL_Weapon_Ranged_10mmSMG_PerfectStorm references a
# specific variant of a base weapon.
_weap_combos = defaultdict(lambda: defaultdict(list))  # {fid: {combo_idx: [slots]}}
_weap_combo_names = defaultdict(dict)  # {fid: {combo_idx: combo_full_name}}
_weap_combo_keywords = defaultdict(lambda: defaultdict(set))  # {fid: {combo_idx: {keyword_fragments}}}
for r in WEAP_OT:
    fid = pick(r, "WEAP_FormID", "FormID")
    mod_ref = pick(r, "Include_Mod", "Mod")
    if not fid or not mod_ref:
        continue
    label, value, omod_fid = _classify_mod_slot(mod_ref)
    if label and value:
        combo_idx = int(pick(r, "CombinationIndex", default="0") or 0)
        inc_idx = int(pick(r, "IncludeIndex", default="0") or 0)
        _weap_combos[fid][combo_idx].append({
            "label": label,
            "value": value,
            "includeIndex": inc_idx,
            "omod_fid": omod_fid,
        })
    # Collect combo name from Combination_FULL
    combo_idx = int(pick(r, "CombinationIndex", default="0") or 0)
    combo_full = (pick(r, "Combination_FULL", default="") or "").strip()
    if combo_full:
        _weap_combo_names[fid][combo_idx] = combo_full
    # Extract custom mod keywords (e.g. mod_Custom_PerfectStorm → "perfectstorm")
    mod_edid = re.split(r'["\[]', (mod_ref or ""))[0].strip().lower()
    m = re.match(r"mod_custom_(\w+)", mod_edid)
    if m:
        kw = re.sub(r"_", "", m.group(1)).lower()
        _weap_combo_keywords[fid][combo_idx].add(kw)

# Build per-weapon dict: {fid: {variant_key: sorted_slots}}
# variant_key is derived from Combination_FULL name or custom mod keywords.
# Also keep a "best" fallback for backward compat.
weap_mod_slots_by_formid = {}       # fid → best combo slots (fallback)
weap_mod_slots_by_variant = {}      # fid → {variant_key_lower: slots}

for fid, combos in _weap_combos.items():
    variants = {}
    best_combo_idx = None
    best_legendary_count = -1
    for ci, slots in combos.items():
        has_legendary = any(_fixed_leg(s) for s in slots)
        if not has_legendary:
            continue
        legendary_count = sum(1 for s in slots if _fixed_leg(s))
        sorted_slots = sorted(slots, key=_mod_slot_sort_key)

        # Derive variant keys from combo name and custom mod keywords
        keys = set()
        cname = _weap_combo_names.get(fid, {}).get(ci, "")
        if cname:
            keys.add(re.sub(r"[^a-z0-9]", "", cname.lower()))
        for kw in _weap_combo_keywords.get(fid, {}).get(ci, set()):
            keys.add(kw)
        for k in keys:
            variants[k] = sorted_slots

        # Track best for fallback (highest combo index among tied legendary counts,
        # to match old behaviour but only as last resort)
        if legendary_count > best_legendary_count or (
            legendary_count == best_legendary_count and (best_combo_idx is None or ci > best_combo_idx)
        ):
            best_legendary_count = legendary_count
            best_combo_idx = ci

    if best_combo_idx is not None:
        best_slots = sorted(combos[best_combo_idx], key=_mod_slot_sort_key)
        weap_mod_slots_by_formid[fid] = best_slots
    if variants:
        weap_mod_slots_by_variant[fid] = variants

# --------------------------------------------------
# Index: ARMO Object Template (mod slots for named/unique armour)
# --------------------------------------------------

# Armour slot labels — same pattern as weapons but armour-specific keywords
_ARMOR_MOD_SLOT_LABELS = {
    "legendary_armor1": "1★ Legendary",
    "legendary_armor2": "2★ Legendary",
    "legendary_armor3": "3★ Legendary",
    "legendary_armor4": "4★ Legendary",
    "legendary_armor5": "5★ Legendary",
    "legendary1":       "1★ Legendary",
    "legendary2":       "2★ Legendary",
    "legendary3":       "3★ Legendary",
    "legendary4":       "4★ Legendary",
    "legendary5":       "5★ Legendary",
    "paint":      "Appearance",
    "material_paint": "Appearance",
    "lining":     "Lining",
    "material_0": "Material",
    "material_1": "Material",
    "material_2": "Material",
    "material_3": "Material",
    "material_4": "Material",
    "size_a":     "Weight Class",
    "size_b":     "Weight Class",
    "size_c":     "Weight Class",
    "custom":     "Unique",
}

def _classify_armor_mod_slot(mod_ref_str):
    """Classify an armour OMOD reference string into a human-readable slot label + value + OMOD FormID."""
    if not mod_ref_str:
        return None, None, ""
    parts = mod_ref_str.strip()
    display_name = ""
    m = re.search(r'"([^"]+)"', parts)
    if m:
        display_name = m.group(1)
    edid = re.split(r'["\[]', parts)[0].strip()
    edid_lower = edid.lower()

    label = None
    # A rolled star (modcol_Legendary_Crafting_Weapon2 "Random Legendary Mod")
    # sits on the legendary attach point named by its trailing digit
    # (ap_Legendary1/2/3 in the OMOD export), so it is labelled with that
    # star, not as a loose "Mod". See style-guide -> Legendary Stat Block.
    _rs = re.search(r"legendary_crafting_(?:weapon|armor|powerarmor)(\d)", edid_lower)
    if _rs:
        label = "{}\u2605 Legendary".format(_rs.group(1))
    for keyword, slot_label in (_ARMOR_MOD_SLOT_LABELS.items() if not label else ()):
        if keyword in edid_lower:
            label = slot_label
            break
    if not label:
        # Fallback: Null/No Misc linings → skip, otherwise generic "Mod"
        if "lining_null" in edid_lower or "no misc" in (display_name or "").lower():
            return None, None, ""
        label = "Mod"

    # Extract OMOD FormID
    omod_fid = ""
    m2 = re.search(r'\[OMOD:([0-9A-Fa-f]+)\]', parts)
    if m2:
        omod_fid = m2.group(1).upper()

    if display_name:
        value = display_name
    else:
        h = re.sub(r"^mod_", "", edid, flags=re.IGNORECASE)
        h = re.sub(r"\s*\[OMOD:[0-9A-Fa-f]+\]", "", h)
        h = h.replace("_", " ").strip()
        value = h if h else edid
    return label, value, omod_fid

_armo_combos = defaultdict(lambda: defaultdict(list))
_armo_combo_names = defaultdict(dict)
_armo_combo_keywords = defaultdict(lambda: defaultdict(set))
for r in ARMO_OT:
    fid = pick(r, "ARMO_FormID", "FormID")
    mod_ref = pick(r, "Include_Mod", "Mod")
    if not fid or not mod_ref:
        continue
    label, value, omod_fid = _classify_armor_mod_slot(mod_ref)
    if label and value:
        combo_idx = int(pick(r, "CombinationIndex", default="0") or 0)
        inc_idx = int(pick(r, "IncludeIndex", default="0") or 0)
        _armo_combos[fid][combo_idx].append({
            "label": label,
            "value": value,
            "includeIndex": inc_idx,
            "omod_fid": omod_fid,
        })
    combo_idx = int(pick(r, "CombinationIndex", default="0") or 0)
    combo_full = (pick(r, "Combination_FULL", default="") or "").strip()
    if combo_full:
        _armo_combo_names[fid][combo_idx] = combo_full
    mod_edid = re.split(r'["\[]', (mod_ref or ""))[0].strip().lower()
    m = re.match(r"mod_custom_(\w+)", mod_edid)
    if m:
        kw = re.sub(r"_", "", m.group(1)).lower()
        _armo_combo_keywords[fid][combo_idx].add(kw)

armo_mod_slots_by_formid = {}
armo_mod_slots_by_variant = {}

for fid, combos in _armo_combos.items():
    variants = {}
    best_combo_idx = None
    best_legendary_count = -1
    for ci, slots in combos.items():
        has_legendary = any(_fixed_leg(s) for s in slots)
        if not has_legendary:
            continue
        legendary_count = sum(1 for s in slots if _fixed_leg(s))
        sorted_slots = sorted(slots, key=_mod_slot_sort_key)
        keys = set()
        cname = _armo_combo_names.get(fid, {}).get(ci, "")
        if cname:
            keys.add(re.sub(r"[^a-z0-9]", "", cname.lower()))
        for kw in _armo_combo_keywords.get(fid, {}).get(ci, set()):
            keys.add(kw)
        for k in keys:
            variants[k] = sorted_slots
        if legendary_count > best_legendary_count or (
            legendary_count == best_legendary_count and (best_combo_idx is None or ci > best_combo_idx)
        ):
            best_legendary_count = legendary_count
            best_combo_idx = ci
    if best_combo_idx is not None:
        best_slots = sorted(combos[best_combo_idx], key=_mod_slot_sort_key)
        armo_mod_slots_by_formid[fid] = best_slots
    if variants:
        armo_mod_slots_by_variant[fid] = variants

# --------------------------------------------------
# Index: GLOB
# --------------------------------------------------

# Fallback values for GLOBs that xEdit exports with Resolved=0 (runtime-only values).
# These are applied FIRST; the GLOB TSV overrides them if it has a real non-zero value.
# Add entries here whenever a GLOB is confirmed by inspecting the live game or exports.
KNOWN_GLOB_VALS = {
    # QuestRewardChanceNone — used on quest reward weapon/armour LVLI wrappers.
    # 75% ChanceNone = 25% actual drop rate. Confirmed by Duchess (March 2026).
    "0043B770": 75.0,
    # SpawnChance_Cnone_ActivityCampTitle — ChanceNone for activity camp/player title drops.
    # 75% ChanceNone = 25% actual drop rate. Confirmed by Duchess (March 2026).
    "0089EA90": 75.0,
    # Recipe ChanceNone tier GLOBs — FLTV values confirmed from GLOB TSV (March 2026).
    "00307CA7": 25.0,   # Recipe_VeryLow_ChanceNone_Tier  → 75% drop
    "00307FF3": 10.0,   # Recipe_High_ChanceNone_Tier      → 90% drop
    "00307FE9":  5.0,   # Recipe_VeryHigh_ChanceNone_Tier  → 95% drop
    "00307FE7": 20.0,   # Recipe_Low_ChanceNone_Tier       → 80% drop
    "00307FE8": 15.0,   # Recipe_Medium_ChanceNone_Tier    → 85% drop
}

glob_vals = dict(KNOWN_GLOB_VALS)  # seed with known values; TSV entries override below
for r in GLOB:
    fid  = pick(r, "GLOB_FormID", "FormID")
    fltv = pick(r, "GLOB_FLTV", "FLTV")
    if fid and fltv:
        try:
            v = float(fltv)
            if v != 0.0 or fid not in glob_vals:  # TSV wins unless it exports 0 for a known GLOB
                glob_vals[fid] = v
        except ValueError: pass


# --------------------------------------------------
# Index: COBJ (constructible objects / recipes)
# Maps COBJ FormID → {edid, created_name, created_formid}
# Used to resolve HasLearnedRecipe conditions to human-readable names
# --------------------------------------------------

cobj_by_formid = {}
cobj_by_edid = {}
for r in COBJ:
    fid  = pick(r, "COBJ_FormID", "FormID")
    edid = pick(r, "COBJ_EDID", "EDID")
    cnam_full = pick(r, "CNAM_FULL", "FULL")
    cnam_fid  = pick(r, "CNAM_FormID")
    # GNAM_FULL is the plan/recipe BOOK display name (e.g. "Plan: Pre-War Floor Safe").
    # CNAM_FULL is the Created Object name (often empty for condition proxy COBJs).
    # Prefer GNAM_FULL for display, fall back to CNAM_FULL.
    gnam_full = pick(r, "GNAM_FULL")
    display_name = gnam_full or cnam_full or ""
    if fid:
        entry = {"edid": edid or "", "created_name": display_name, "created_formid": cnam_fid or ""}
        cobj_by_formid[fid] = entry
        if edid:
            cobj_by_edid[edid] = entry

# --------------------------------------------------
# Index: OMOD descriptions for custom mod display
# Keyed by OMOD FormID → DESC text (from OMOD export TSV)
# --------------------------------------------------

omod_desc_by_formid = {}
for r in OMOD_DATA:
    fid = pick(r, "OMOD_FormID", "FormID")
    desc = pick(r, "DESC")
    if fid and desc:
        fid_s = fid.strip()
        desc_s = desc.strip()
        # Keep the longest description per FormID (different exports may vary)
        if fid_s not in omod_desc_by_formid or len(desc_s) > len(omod_desc_by_formid[fid_s]):
            omod_desc_by_formid[fid_s] = desc_s

# Fallback: MGEF descriptions keyed by FULL name (lowercased)
mgef_desc_by_name = {}
for r in MGEF_DATA:
    full = pick(r, "FULL")
    dnam = pick(r, "DNAM_MagicItemDescription")
    if full and dnam:
        mgef_desc_by_name[full.strip().lower()] = dnam.strip()

# --------------------------------------------------
# Index: item names
# --------------------------------------------------

book_names = {}
for r in BOOK:
    fid = pick(r, "BOOK_FormID", "FormID")
    full = pick(r, "BOOK_FULL", "FULL")
    if fid and full: book_names[fid] = full

armo_names = {}
for r in ARMO:
    fid = pick(r, "ARMO_FormID", "FormID")
    full = pick(r, "ARMO_FULL", "FULL")
    if fid and full: armo_names[fid] = full

misc_names = {}
for r in MISC:
    # MISC TSVs use various column name conventions across exports
    fid  = pick(r, "MISC_FormID", "FormID", "FormId")
    full = pick(r, "MISC_FULL", "FULL - Name", "FULL", "Name")
    if fid and full: misc_names[fid] = full

weap_names = {}
for r in WEAP:
    fid  = pick(r, "WEAP_FormID", "FormID")
    full = pick(r, "WEAP_FULL", "FULL - Name", "FULL")
    if fid and full: weap_names[fid] = full

alch_names = {}
for r in ALCH:
    fid  = pick(r, "ALCH_FormID", "FormID")
    full = pick(r, "ALCH_FULL", "FULL - Name", "FULL")
    if fid and full: alch_names[fid] = full

ammo_names = {}
for r in AMMO:
    fid  = pick(r, "AMMO_FormID", "FormID")
    full = pick(r, "AMMO_FULL", "FULL - Name", "FULL")
    if fid and full: ammo_names[fid] = full

# There is no AMMO export in tsv/, so every ammo reward used to print its raw
# EditorID ("Ammo44", "Ammo556"). The WEAP DNAM export names each weapon's
# ammo in full -- Ammo44 ".44 Round" [AMMO:0009221C] -- which covers every
# ammo type a player can be handed. An AMMO export, when one is added, wins.
_AMMO_REF_RE = re.compile(r'(\w+)\s+"([^"]+)"\s*\[AMMO:([0-9A-Fa-f]{8})\]')
ammo_edid_names = {}
try:
    _weap_dnam = read_tsv(newest("tsv/WEAP_Export_*_DNAM.tsv"))
except FileNotFoundError:
    _weap_dnam = []
for r in _weap_dnam:
    m = _AMMO_REF_RE.search(r.get("DNAM_Ammo") or "")
    if not m:
        continue
    _a_edid, _a_full, _a_fid = m.group(1), m.group(2).strip(), m.group(3).upper()
    if not _a_full or _a_edid.lower().startswith("zzz"):
        continue
    ammo_names.setdefault(_a_fid, _a_full)
    ammo_edid_names.setdefault(_a_edid, _a_full)

crea_names = {}
for r in CREA:
    fid  = pick(r, "CREA_FormID", "FormID")
    full = pick(r, "CREA_FULL", "FULL")
    if fid and full: crea_names[fid] = full

# Friendly display names for hardcoded known FormIDs
KNOWN_FID_NAMES = {
    "0000000F": "Caps",
    "005652F9": "Legendary Module",
    "005A5443": "Treasury Note",
    "007FDC33": "Improved Bait",
    "003F7410": "Legendary Scrip",
    "0072D4FC": "Bobblehead Crate",
    # Base weapons whose WEAP FULL is truncated (game appends the weapon-type
    # word at runtime via the receiver mod, so the raw FULL is just the prefix).
    # Fixing the base name here also corrects variant names built as
    # "{custom_prefix} {base_name}" (e.g. "V63-OLGA Laser Gun").
    "0009983B": "Laser Gun",          # LaserGun (FULL = "Laser")
    "00100AE9": "Plasma Gun",         # PlasmaGun (FULL = "Plasma")
    "002FD97A": "Plasma Gun",         # Enclave_PlasmaGun (FULL = "Plasma") -> "Enclave Plasma Gun"
    "0010F0EC": "Tesla Rifle",        # DLC01LightningGun (FULL = "Tesla")
    "00110D41": "Radium Rifle",       # RadiumRifle (FULL = "Radium")
}

# humanize_edid → imported from rng76

def humanize_cobj_edid(edid):
    """Convert a COBJ EDID to a clean plan/recipe name for HasLearnedRecipe conditions.
    Handles patterns like:
      co_CondProxy_Clothes_Headwear_GladiatorMask
      co_Weapon_Melee_BearArm
      co_mod_PowerArmor_Material_Paint_Inferno_Mk_1
      co_mod_BackPack_Bottle_Flair1
      co_mod_UnderArmor_style_Casual
      co_Armor_Botsmith_ArmLeft
      workshop_co_CondProxy_Container_StashBox_Supply_Crate_Large
      workshop_co_CondProxy_Taxidermy_ScorchedBeastQueen
      workshop_co_CondProxy_WorkshopDeconArch01
      workshop_co_Displays_BeerSteins_Aluminum
      SFS09_PlayerTitle_co_CondProxy_Suffix_Manager
      Storm_E01_PlayerTitle_co_CondProxy_Prefix_Charged
      TWZ05_PlayerTitle_co_CondProxy_Suffix_Suitor
    """
    if not edid:
        return edid
    s = edid

    # Check for Player Title / Camp Title patterns first
    # Handles: PlayerTitle_co_CondProxy_Suffix_Manager, CAMPTitle_co_CondProxy_Both_Forge,
    # PlayerTitle_co_CondProxy_Prefix_Suffix_Herd (combined prefix+suffix)
    title_match = re.search(r'(Player|CAMP)Title_co_CondProxy_(?:(?:Prefix|Suffix|Both)_)+(\w+)', s, re.IGNORECASE)
    if title_match:
        title_type = "Camp" if title_match.group(1).upper() == "CAMP" else "Player"
        name = title_match.group(2)
        name = re.sub(r"([a-z])([A-Z])", r"\1 \2", name)
        return f"{title_type} Title: {name}"

    # Strip leading quest IDs, "ATX_", and "workshop_" prefix
    s = re.sub(r"^ATX_", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^workshop_", "", s, flags=re.IGNORECASE)
    # Strip co_ / co_CondProxy_ prefix
    s = re.sub(r"^co_(?:CondProxy_)?", "", s, flags=re.IGNORECASE)

    # Known category mappings for cleaner output
    # Weapons
    s = re.sub(r"^Weapon_(?:Melee|Ranged)_", "", s, flags=re.IGNORECASE)
    # Armor
    s = re.sub(r"^Armor_", "", s, flags=re.IGNORECASE)
    # Mods (paint, material, etc.)
    is_mod = bool(re.match(r"^mod_", s, flags=re.IGNORECASE))
    s = re.sub(r"^mod_", "", s, flags=re.IGNORECASE)
    # Power Armor mods
    s = re.sub(r"^PowerArmor_", "Power Armor ", s, flags=re.IGNORECASE)
    # Under Armor
    s = re.sub(r"^UnderArmou?r_style_", "Underarmour Lining: ", s, flags=re.IGNORECASE)
    s = re.sub(r"^UnderArmou?r_", "Underarmour ", s, flags=re.IGNORECASE)
    # Backpack
    s = re.sub(r"^BackPack_", "Backpack ", s, flags=re.IGNORECASE)
    # Displays / Taxidermy / Container / Workshop items
    s = re.sub(r"^Displays?_", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^Taxidermy_", "Mounted ", s, flags=re.IGNORECASE)
    s = re.sub(r"^Container_", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^Workshop", "", s, flags=re.IGNORECASE)
    # Clothes / Headwear
    s = re.sub(r"^Clothes_Headwear_", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^Clothes_", "", s, flags=re.IGNORECASE)

    # Strip "Material_Paint_" / "Material_" for paint plans
    s = re.sub(r"Material_Paint_", "", s, flags=re.IGNORECASE)
    s = re.sub(r"Material_", "", s, flags=re.IGNORECASE)

    # Strip weapon type prefixes for weapon paint/mod plans
    s = re.sub(r"^(?:weapon_)?(?:10mm|LaserGun|Minigun|MissileLauncher|GatlingPlasma|CombatShotgun|HandMadeGun)_",
               lambda m: m.group(0).replace("_", " ").replace("weapon ", "").strip() + " ",
               s, flags=re.IGNORECASE)

    # Strip T-51 etc. torso/limb parts for PA paints
    s = re.sub(r"\b(t\d+)_Torso_", r"\1 ", s, flags=re.IGNORECASE)

    # Clean Flair suffixes: "Bottle_Flair1" → "Bottle Flair"
    s = re.sub(r"_Flair\d*", " Flair", s)

    # Strip quest ID prefixes that may remain
    s = re.sub(r"^[A-Za-z]+\d+[A-Za-z]?_", "", s)

    # Convert underscores and CamelCase to spaces
    s = s.replace("_", " ")
    s = re.sub(r"([a-z])([A-Z])", r"\1 \2", s)

    # Clean up Mk numbers: "Mk 1" → "Mk1"
    s = re.sub(r"\bMk\s+(\d)", r"Mk\1", s)

    # Clean up stray prefixes
    s = re.sub(r"^\s*Cond\s*Proxy\s*", "", s, flags=re.IGNORECASE)

    s = re.sub(r"\s+", " ", s).strip()

    # Add context hint for mods
    if is_mod and s and not s.lower().startswith(("power armor", "underarmour", "backpack")):
        s = f"{s} (mod)"

    return s if s else edid

# Build EDID-to-name index from all loaded TSVs (for items without FULL names)
edid_to_name = {}
for r in BOOK:
    edid = pick(r, "BOOK_EDID", "EDID")
    full = pick(r, "BOOK_FULL", "FULL")
    if edid and full:
        edid_to_name[edid] = full
for r in ARMO:
    edid = pick(r, "ARMO_EDID", "EDID")
    full = pick(r, "ARMO_FULL", "FULL")
    if edid and full:
        edid_to_name[edid] = full
for r in MISC:
    edid = pick(r, "MISC_EDID", "EDID")
    full = pick(r, "MISC_FULL", "FULL - Name", "FULL", "Name")
    if edid and full:
        edid_to_name[edid] = full
for r in WEAP:
    edid = pick(r, "WEAP_EDID", "EDID")
    full = pick(r, "WEAP_FULL", "FULL - Name", "FULL")
    if edid and full:
        edid_to_name[edid] = full
for r in ALCH:
    edid = pick(r, "ALCH_EDID", "EDID")
    full = pick(r, "ALCH_FULL", "FULL - Name", "FULL")
    if edid and full:
        edid_to_name[edid] = full
for r in AMMO:
    edid = pick(r, "AMMO_EDID", "EDID")
    full = pick(r, "AMMO_FULL", "FULL - Name", "FULL")
    if edid and full:
        edid_to_name[edid] = full

def resolve_name_for_formid(formid, edid=None):
    if not formid: return formid
    name = (KNOWN_FID_NAMES.get(formid)
         or book_names.get(formid)
         or armo_names.get(formid)
         or misc_names.get(formid)
         or weap_names.get(formid)
         or alch_names.get(formid)
         or ammo_names.get(formid)
         or crea_names.get(formid))
    if name:
        return name
    # Try EDID-based lookup
    if edid:
        name = edid_to_name.get(edid) or ammo_edid_names.get(edid)
        if name:
            return name
        # Humanize EDID as last resort
        return humanize_edid(edid)
    return formid

# --------------------------------------------------
# Index: LVLI
# --------------------------------------------------

lvli_edid_by_formid = {}
lvli_list_by_formid = {}
for r in LVLI_LIST:
    fid = pick(r, "LVLI_FormID", "FormID")
    edid = pick(r, "LVLI_EDID", "EDID")
    if fid:
        lvli_list_by_formid[fid] = r
        if edid: lvli_edid_by_formid[fid] = edid

lvli_math_by_entry = {}
for r in LVLI_MATH:
    try: key = (r["LVLI_FormID"], r["EntryIndex"])
    except KeyError: continue
    lvli_math_by_entry[key] = r

lvli_entries_by_list = defaultdict(list)
for r in LVLI_ENTRIES:
    if "LVLI_FormID" in r:
        lvli_entries_by_list[r["LVLI_FormID"]].append(r)

# Build LVLI_LIST_CONDITIONS from TSV ListCond1..N columns (populated by xEdit export).
# Falls back to empty if the TSV doesn't have these columns yet.
for _r in LVLI_LIST:
    _fid = pick(_r, "LVLI_FormID", "FormID")
    if not _fid:
        continue
    _lcc = (_r.get("ListCondCount") or "").strip()
    if not _lcc or _lcc == "0":
        continue
    _conds = []
    for _ci in range(1, 26):  # up to ListCond25
        _cv = (_r.get(f"ListCond{_ci}") or "").strip()
        if _cv:
            _conds.append(_cv)
    if _conds:
        LVLI_LIST_CONDITIONS[_fid] = _conds

def _interp_curve(pts, x):
    """Linearly interpolate Y at X from a list of (x, y) curve points."""
    if not pts:
        return None
    sp = sorted(pts, key=lambda p: p[0])
    if x <= sp[0][0]:
        return sp[0][1]
    if x >= sp[-1][0]:
        return sp[-1][1]
    for i in range(len(sp) - 1):
        x0, y0 = sp[i]
        x1, y1 = sp[i + 1]
        if x0 <= x <= x1:
            t = (x - x0) / (x1 - x0) if x1 != x0 else 0
            return y0 + t * (y1 - y0)
    return sp[-1][1]

def _resolve_chance_none(math_row, field_prefix="Entry"):
    """Thin wrapper → Rng76Resolver.resolve_chance_none (centralised GLOB/CURV math)."""
    return _get_resolver().resolve_chance_none(math_row, field_prefix)


def _resolve_max_count(list_id):
    """
    Resolve the UseAll max_count for a list (rng-76 rules).

    0  → no limit, each entry fires independently
    1  → waterfall cascading
    >1 → combinatorial (approximated as independent)

    Resolution: LVMT curve(LVMG) > LVMG global > LVMV static > 0.
    """
    list_row = lvli_list_by_formid.get(list_id)
    if not list_row:
        return 0

    max_val = float(list_row.get("LVMV_MaxValue") or 0)
    max_glob_ref = (list_row.get("LVMG_MaxGlobal") or "").strip()
    max_curv_ref = (list_row.get("LVMT_MaxCurve") or "").strip()

    # Resolve GLOB value
    glob_fltv = None
    if max_glob_ref:
        gfid = max_glob_ref.split(":")[0] if ":" in max_glob_ref else max_glob_ref
        if gfid in glob_vals:
            glob_fltv = glob_vals[gfid]

    # Try curve-based resolution (GLOB as X into curve)
    if max_curv_ref and glob_fltv is not None:
        cfid = max_curv_ref.split(":")[0] if ":" in max_curv_ref else max_curv_ref
        curv_pts = _curv_pts.get(cfid)
        if curv_pts:
            y = _interp_curve(curv_pts, glob_fltv)
            if y is not None:
                return int(round(y))

    # GLOB value directly
    if glob_fltv is not None:
        return int(round(glob_fltv))

    # Static value
    return int(round(max_val))


_lvli_cache = {}

def compute_lvli(list_id):
    if not list_id: return {}
    if list_id in _lvli_cache: return _lvli_cache[list_id]

    # Determine if this list is Use All (each entry fires independently).
    # For pick-one lists xEdit exports apriori=1.0 for every equal-weight entry,
    # so we must normalise the raw pick weights BEFORE applying per-entry ChanceNone.
    # Folding entry_none into the weight before normalisation inflates entries
    # with zero ChanceNone and silently absorbs the "nothing" probability.
    list_row   = lvli_list_by_formid.get(list_id)
    list_flags = parse_lvlf_flags(pick(list_row, "LVLF_Flags", default="") if list_row else "")
    is_use_all = list_flags.get("use_all", False)

    # --- Pass 1: collect raw pick-weights (without entry_none) ---
    raw_entries = []  # (sub, raw_weight, entry_none, entry_row)
    for e in lvli_entries_by_list.get(list_id, []):
        idx = e.get("EntryIndex")
        if idx is None: continue
        math = lvli_math_by_entry.get((list_id, idx))
        if not math: continue
        sub        = (math.get("SubLVLI_FormID") or "").strip()
        list_none  = _resolve_chance_none(math, "List") / 100.0
        _ecn_glob  = (math.get("EntryChanceNoneGlobal") or "")
        _is_minlvl = "MinLvl" in _ecn_glob
        entry_pres = 1.0 if _is_minlvl else float(math.get("EntryPresenceChance") or 1)
        entry_none = _resolve_chance_none(math, "Entry") / 100.0
        cond_rand  = float(math.get("EntryCondChance_RandomPercent") or 1)
        apriori    = 1.0 if _is_minlvl else float(math.get("EntryAprioriChance_NoSublist") or 1)
        raw_weight = (1 - list_none) * entry_pres * cond_rand * apriori
        raw_entries.append((sub, raw_weight, entry_none, e))

    if not raw_entries:
        _lvli_cache[list_id] = {}
        return {}

    # --- Pass 2: compute per-entry drop rates (rng-76 rules) ---
    # UseAll + max=0 → each entry fires independently
    # UseAll + max=1 → waterfall (cascading probability)
    # Pick-one (non-UseAll) → 100% / N items
    total_raw = sum(w for _, w, _, _ in raw_entries)
    max_count = _resolve_max_count(list_id) if is_use_all else 0
    results = {}

    if is_use_all and max_count == 1:
        # Waterfall: entries checked in order, first that passes wins —
        # resolved once per world-state context (see _waterfall_rates_for).
        _wf = _waterfall_rates_for(
            [rw * (1 - en) for _, rw, en, _ in raw_entries],
            [_conds_of(e) for _, _, _, e in raw_entries],
        )
        waterfall_chances = [
            (sub, _wf[i], e)
            for i, (sub, _rw, _en, e) in enumerate(raw_entries)
        ]
        for sub, chance, e in waterfall_chances:
            if sub:
                for k, v in compute_lvli(sub).items():
                    results[k] = results.get(k, 0) + v * chance
            else:
                ref = (e.get("LVLO_Reference") or "").strip()
                if ":" in ref:
                    fid = ref.split(":")[0]
                    results[fid] = results.get(fid, 0) + chance
        _lvli_cache[list_id] = results
        return results

    for sub, raw_weight, entry_none, e in raw_entries:
        if is_use_all or total_raw <= 0:
            chance = raw_weight * (1 - entry_none)
        else:
            # Normalise to get true pick probability, then apply entry_none
            pick_prob = raw_weight / total_raw
            chance = pick_prob * (1 - entry_none)

        if sub:
            for k, v in compute_lvli(sub).items():
                results[k] = results.get(k, 0) + v * chance
        else:
            ref = (e.get("LVLO_Reference") or "").strip()
            qty_raw = (e.get("LVLO_Count") or e.get("Count") or "1").strip()
            try: qty = int(float(qty_raw))
            except (ValueError, TypeError): qty = 1
            if ":" in ref:
                fid = ref.split(":")[0]
                results[fid] = results.get(fid, 0) + chance

    _lvli_cache[list_id] = results
    return results

def compute_lvli_with_region(list_id, depth=0, seen=None, inherited_region=None):
    """
    Like compute_lvli but returns a list of dicts with {formid, chance, region, lctn}
    so that items in regional schematic pools can be tagged with their source region.
    Only resolves one level of sub-LVLI for region detection; deeper levels fall back
    to standard compute_lvli for performance.
    """
    if seen is None: seen = set()
    if list_id in seen or depth > 8: return []
    seen = seen | {list_id}
    results = []
    for e in lvli_entries_by_list.get(list_id, []):
        idx = e.get("EntryIndex")
        if idx is None: continue
        math = lvli_math_by_entry.get((list_id, idx))
        if not math: continue
        sub        = (math.get("SubLVLI_FormID") or "").strip()
        list_none  = _resolve_chance_none(math, "List") / 100.0
        _ecn_glob  = (math.get("EntryChanceNoneGlobal") or "")
        _is_minlvl = "MinLvl" in _ecn_glob
        entry_pres = 1.0 if _is_minlvl else float(math.get("EntryPresenceChance") or 1)
        entry_none = _resolve_chance_none(math, "Entry") / 100.0
        cond_rand  = float(math.get("EntryCondChance_RandomPercent") or 1)
        apriori    = 1.0 if _is_minlvl else float(math.get("EntryAprioriChance_NoSublist") or 1)
        chance = (1 - list_none) * entry_pres * (1 - entry_none) * cond_rand * apriori
        if sub:
            # Detect region from sub-LVLI EDID
            sub_edid = lvli_edid_by_formid.get(sub, "").lower()
            region = inherited_region
            for substr, rname in REGION_BY_SUBLVLI_EDID.items():
                if substr in sub_edid:
                    region = rname
                    break
            for item in compute_lvli_with_region(sub, depth + 1, seen, region):
                results.append({
                    "formid": item["formid"],
                    "chance": item["chance"] * chance,
                    "region": item["region"] or inherited_region,
                    "lctn":   item["lctn"],
                })
        else:
            ref = (e.get("LVLO_Reference") or "").strip()
            if ":" in ref:
                fid = ref.split(":")[0]
                results.append({
                    "formid": fid,
                    "chance": chance,
                    "region": inherited_region,
                    "lctn":   None,
                })
    return results

# --------------------------------------------------
# Activity Events: Helper functions
# --------------------------------------------------

# parse_lvlf_flags → imported from rng76

def _extract_grp_threshold(raw_conds):
    """Thin wrapper → Rng76Resolver.extract_grp_threshold (centralised GRP math)."""
    return _get_resolver().extract_grp_threshold(raw_conds)


def _extract_grp_chance(raw_conds):
    """Probability (0-1) that an entry's GetRandomPercent gate passes.

    Operator-aware — ``<= 40`` is a 40% gate but ``>= 40`` is a 60% gate. Use
    this, never the bare threshold, whenever a condition becomes a RATE.
    """
    return _get_resolver().extract_grp_chance(raw_conds)


def _first_match_rates_for(cond_lists):
    """Thin wrapper → Rng76Resolver.first_match_rates (centralised GRP math)."""
    return _get_resolver().first_match_rates(cond_lists)


def _conds_of(entry):
    """Cond1..Cond10 from an LVLI entry row, blanks dropped."""
    return [
        _cv for _ci in range(1, 11)
        for _cv in [(entry.get(f"Cond{_ci}") or "").strip()] if _cv
    ]


def _waterfall_rates_for(drops, cond_lists=None):
    """Thin wrapper → Rng76Resolver.waterfall_rates (centralised cascade).

    Passing the per-entry conditions matters: a UseAll+max_count=1 list whose
    entries are each gated on world state (location theme, carried ammo type)
    must cascade once per context, or it collapses to whichever branch is
    listed first.
    """
    return _get_resolver().waterfall_rates(drops, cond_lists)


def _module_pick_rates(list_id):
    """{qty: chance} for a pick-one list that only holds Legendary Modules and whose
    entries carry their own GetRandomPercent (RESTRICTED_LL_LegendaryModule_2-4), else {}.

    An entry that fails its own check is not in the draw, so this is not an even split:
    drop-rate-engine 3e, exact formula. Kept to the module lists (Duchess, 24 Dec 2026);
    rng76 and every other list still use the 1/N shortcut.
    """
    row = lvli_list_by_formid.get(list_id)
    fl = parse_lvlf_flags(pick(row, "LVLF_Flags", default="") if row else "")
    ents = lvli_entries_by_list.get(list_id, [])
    if fl["use_all"] or fl["first_match"] or fl.get("weighted") or not 2 <= len(ents) <= 8:
        return {}
    if any(not (e.get("LVLO_Reference") or "").startswith("005652F9") for e in ents):
        return {}
    chance = [_get_resolver().extract_grp_chance(_conds_of(e)) for e in ents]
    if all(c is None for c in chance):
        return {}
    chance = [1.0 if c is None else c for c in chance]
    out = {}
    for bits in range(1, 1 << len(ents)):
        p = 1.0
        for i, c in enumerate(chance):
            p *= c if bits >> i & 1 else 1.0 - c
        for i, e in enumerate(ents):
            if bits >> i & 1:
                q = int(float(e.get("LVIV_Quantity") or 1))
                out[q] = out.get(q, 0.0) + p / bin(bits).count("1")
    return out


def resolve_lvli_items_deep(list_id, depth=0, seen=None):
    """
    Resolve an LVLI to leaf items with full quantity/probability tracking.
    Returns list of dicts: {formid, name, qty, dropRate, edid, sig, conditions}
    Recurses deeply (max 50 levels) and preserves individual entry probabilities.
    Applies normalization for pick-one lists where xEdit apriori values are 1.0.
    """
    if seen is None:
        seen = set()
    if list_id in seen or depth > 50:
        return []
    seen = seen | {list_id}

    # Check if this list is Use All (each entry fires independently)
    list_row = lvli_list_by_formid.get(list_id)
    flags = parse_lvlf_flags(pick(list_row, "LVLF_Flags", default="") if list_row else "")
    is_use_all = flags["use_all"]
    is_first_match = flags["first_match"]

    # Pre-scan for first_match cascading probabilities:
    # "Use first object that matches" checks entries IN ORDER, picking the first
    # whose GetRandomPercent condition passes.  xEdit can't calculate the net
    # probability per entry, so we do it here.
    first_match_rates = {}  # EntryIndex -> net probability (0-1)
    if is_first_match:
        all_entries = lvli_entries_by_list.get(list_id, [])
        _idxs = []
        _cond_lists = []
        for _e in all_entries:
            _idx = _e.get("EntryIndex")
            if _idx is None:
                continue
            _conds = []
            for _ci in range(1, 11):
                _cv = (_e.get(f"Cond{_ci}") or "").strip()
                if _cv:
                    _conds.append(_cv)
            _idxs.append(_idx)
            _cond_lists.append(_conds)
        _fm = _first_match_rates_for(_cond_lists)
        if _fm is not None:
            for _idx, _rate in zip(_idxs, _fm):
                first_match_rates[_idx] = _rate

    # Pre-scan for UseAll waterfall (rng-76 rules):
    # Only applies when UseAll AND max_count == 1.
    # max=0 → independent, max=1 → waterfall, max>1 → combinatorial (approx independent).
    useall_waterfall_rates = {}  # EntryIndex -> waterfall rate (0-1)
    if is_use_all and not is_first_match:
        _max_count = _resolve_max_count(list_id)
        if _max_count == 1:
            _all_entries = lvli_entries_by_list.get(list_id, [])
            _raw_drops = []
            _raw_conds = []
            for _e in _all_entries:
                _idx = _e.get("EntryIndex")
                if _idx is None:
                    continue
                _math = lvli_math_by_entry.get((list_id, _idx))
                if not _math:
                    continue
                _list_none = _resolve_chance_none(_math, "List") / 100.0
                _ecn_glob = (_math.get("EntryChanceNoneGlobal") or "")
                _is_ml = "MinLvl" in _ecn_glob
                _entry_pres = 1.0 if _is_ml else float(_math.get("EntryPresenceChance") or 1)
                _entry_none = _resolve_chance_none(_math, "Entry") / 100.0
                _cond_rand = float(_math.get("EntryCondChance_RandomPercent") or 1)
                _drop = (1 - _list_none) * _entry_pres * (1 - _entry_none) * _cond_rand
                _raw_drops.append((_idx, _drop))
                _raw_conds.append(_conds_of(_e))
            _wf = _waterfall_rates_for(
                [_d for _, _d in _raw_drops], _raw_conds,
            )
            for _n, (_idx, _drop) in enumerate(_raw_drops):
                useall_waterfall_rates[_idx] = _wf[_n]

    # Collect list-level conditions from TSV (LVLI record-level CTDA)
    list_level_conds = simplify_conditions(LVLI_LIST_CONDITIONS.get(list_id, []))

    items = []
    for entry in lvli_entries_by_list.get(list_id, []):
        idx = entry.get("EntryIndex")
        if idx is None:
            continue

        math = lvli_math_by_entry.get((list_id, idx))
        if not math:
            continue

        # Extract probability components (resolve GLOBs when xEdit left them unresolved).
        # We compute the drop rate from individual components using our curve-aware
        # _resolve_chance_none(), NOT from xEdit's pre-computed apriori which may use
        # wrong Resolved values (e.g. T-60 PA where Resolved=40 from MinLvl GLOB
        # instead of the correct curve-based ChanceNone=70).
        #
        # MinLvl GLOBs in EntryChanceNoneGlobal also contaminate
        # EntryPresenceChance (xEdit computes 1-MinLvl/100 as if the
        # level were a ChanceNone percentage).  Override to 1.0.
        list_none  = _resolve_chance_none(math, "List") / 100.0
        entry_cn_glob = (math.get("EntryChanceNoneGlobal") or "")
        is_minlvl = "MinLvl" in entry_cn_glob
        entry_pres = 1.0 if is_minlvl else float(math.get("EntryPresenceChance") or 1)
        entry_none = _resolve_chance_none(math, "Entry") / 100.0
        cond_rand  = float(math.get("EntryCondChance_RandomPercent") or 1)

        drop_rate = (1 - list_none) * entry_pres * (1 - entry_none) * cond_rand

        # Override with cascading probability for first_match lists
        if idx in first_match_rates:
            drop_rate = first_match_rates[idx]

        # Override with waterfall rate for UseAll lists with ChanceNone
        if idx in useall_waterfall_rates:
            drop_rate = useall_waterfall_rates[idx]

        # Get quantity (try multiple columns)
        qty = 1
        qty_raw = entry.get("LVIV_Quantity") or entry.get("LVLO_Count") or entry.get("Count") or "1"
        try:
            qty = int(float(qty_raw))
        except (ValueError, TypeError):
            qty = 1

        # Check for quantity global override
        qty_glob_ref = (entry.get("LVIG_QuantityGlobal") or "").strip()
        if qty_glob_ref:
            glob_fid = qty_glob_ref.split(":")[0] if ":" in qty_glob_ref else qty_glob_ref
            if glob_fid in glob_vals:
                qty = int(glob_vals[glob_fid])

        # Collect conditions from Cond1-Cond10
        conditions = []
        for i in range(1, 11):
            cond_key = f"Cond{i}"
            if cond_key in entry:
                cond_val = (entry.get(cond_key) or "").strip()
                if cond_val:
                    conditions.append(cond_val)

        # Extract minimum level requirement as a display condition (skip trivial level 1).
        # Same rule as _entry_min_level() below, which build_lvli_tree_node uses.
        # Priority: GLOB+CURV (curve-interpolated) > GLOB only > static LVLV value.
        # Also checks LVOG_ChanceNoneGlobal for misplaced MinLvl GLOBs (xEdit bug
        # where PowerArmor MinLvl GLOBs appear in the ChanceNone column).
        min_lvl = 0
        _ml_glob_ref = (entry.get("LVLG_MinimumLevelGlobal") or "").strip()
        _ml_curv_ref = (entry.get("LVLT_MinimumLevelCurve") or "").strip()
        _ml_glob_fltv = None
        if _ml_glob_ref:
            _ml_gfid = _ml_glob_ref.split(":")[0] if ":" in _ml_glob_ref else _ml_glob_ref
            if _ml_gfid in glob_vals:
                _ml_glob_fltv = glob_vals[_ml_gfid]
        if _ml_curv_ref and _ml_glob_fltv is not None:
            _ml_cfid = _ml_curv_ref.split(":")[0] if ":" in _ml_curv_ref else _ml_curv_ref
            _ml_curv_pts = _curv_pts.get(_ml_cfid)
            if _ml_curv_pts:
                _ml_y = _interp_curve(_ml_curv_pts, _ml_glob_fltv)
                if _ml_y is not None:
                    min_lvl = int(round(_ml_y))
        if min_lvl == 0 and _ml_glob_fltv is not None:
            # GLOB FLTV is the direct minimum level (e.g. PowerArmor MinLvl GLOBs)
            min_lvl = int(round(_ml_glob_fltv))
        # Fallback: check ChanceNone column for misplaced MinLvl GLOBs (xEdit bug).
        # Power Armour entries often have MinLvl_PowerArmor_* in LVOG_ChanceNoneGlobal.
        if min_lvl == 0:
            _cn_glob_ref = (entry.get("LVOG_ChanceNoneGlobal") or "").strip()
            if _cn_glob_ref and "MinLvl_" in _cn_glob_ref:
                _cn_gfid = _cn_glob_ref.split(":")[0] if ":" in _cn_glob_ref else _cn_glob_ref
                if _cn_gfid in glob_vals:
                    min_lvl = int(round(glob_vals[_cn_gfid]))
        if min_lvl == 0:
            # Fall back to static value
            min_lvl_raw = (entry.get("LVLV_MinimumLevel") or "").strip()
            try:
                min_lvl = int(float(min_lvl_raw)) if min_lvl_raw else 0
            except (ValueError, TypeError):
                min_lvl = 0
        if min_lvl > 1:
            conditions.append(f"Requires player level {min_lvl}+")

        sub_lvli = (math.get("SubLVLI_FormID") or "").strip()
        ref = (entry.get("LVLO_Reference") or "").strip()
        ref_sig = ref.split(":")[-1].upper() if ref.count(":") >= 2 else ""

        # Simplify conditions for display
        display_conds = simplify_conditions(conditions)
        # Extract region conditions from raw data (not included in display_conds)
        region_conds = extract_region_conditions(conditions)

        if sub_lvli:
            # Recurse into sub-LVLI and apply parent drop rate.
            #
            # Per drop-rate-engine §3g: regardless of the sub-LVLI's For
            # Each flag, parent_qty multiplies through into child item
            # quantities for "items received per drop". For Each affects
            # the rate-side cascade (rolled N times), not the total qty
            # received. Without this, Treasury Note inside Gold_Treasury_-
            # Note_QuestReward_Medium (outer qty=3 via GLOB, inner qty=1)
            # displays as ×1 instead of ×3.
            #
            # Mirror of the same fix in rng76.py resolve_deep().
            _parent_qty = qty if qty > 0 else 1
            sub_items = resolve_lvli_items_deep(sub_lvli, depth + 1, seen)
            for sub_item in sub_items:
                _out_qty = sub_item["qty"] * _parent_qty
                propagated = {
                    "formid": sub_item["formid"],
                    "name": sub_item["name"],
                    "qty": _out_qty,
                    "dropRate": sub_item["dropRate"] * drop_rate,
                    "edid": sub_item["edid"],
                    "sig": sub_item.get("sig", ""),
                    "conditions": list_level_conds + display_conds + region_conds + (sub_item.get("conditions") or []),
                }
                # Propagate keyword flags from sub-item
                if "tradeable" in sub_item:
                    propagated["tradeable"] = sub_item["tradeable"]
                if "unsellable" in sub_item:
                    propagated["unsellable"] = sub_item["unsellable"]
                items.append(propagated)
        else:
            # Leaf item
            if ":" in ref:
                fid = ref.split(":")[0]
                edid = ref.split(":")[1] if len(ref.split(":")) > 1 else ""
                # Skip cut/Drifter content items
                if _is_cut(edid):
                    continue
                name = resolve_name_for_formid(fid, edid)
                item_data = {
                    "formid": fid,
                    "name": name,
                    "qty": qty,
                    "dropRate": drop_rate,
                    "edid": edid,
                    "sig": ref_sig,
                    "conditions": list_level_conds + display_conds + region_conds,
                }
                # Tag ARMO and BOOK items with tradeable/unsellable flags from keyword data
                _sig_u = ref_sig.upper()
                _fid_l = fid.strip().lower()
                if _sig_u == "ARMO":
                    if _fid_l in _armo_non_tradable_fids:
                        item_data["tradeable"] = False
                    if _fid_l in _armo_unsellable_fids:
                        item_data["unsellable"] = True
                elif _sig_u == "BOOK":
                    if _fid_l in _book_non_tradable_fids:
                        item_data["tradeable"] = False
                    if _fid_l in _book_unsellable_fids:
                        item_data["unsellable"] = True
                items.append(item_data)

    # Normalize for pick-one lists.
    # Only normalise UPWARD (total > 1) — xEdit exports apriori=1.0 for every entry
    # in an equal-weight pick-one list, so raw total = entry count, not 1.0.
    # Do NOT normalise downward (total < 1): that reflects real entry-level ChanceNone.
    if not is_use_all and not is_first_match and items:
        total_rate = sum(item["dropRate"] for item in items)
        if total_rate > 1.0001:
            for item in items:
                item["dropRate"] = item["dropRate"] / total_rate
        _mod_rates = _module_pick_rates(list_id)
        for item in items:
            if item.get("qty") in _mod_rates:
                item["dropRate"] = _mod_rates[item["qty"]]

    # Merge entries that resolve to the same item (same formid + qty).
    # This collapses level-gated duplicates (e.g. Light/Medium/Heavy sub-LVLIs
    # all pointing to the same ARMO FormID) into a single row with the summed rate.
    merged = {}
    for item in items:
        key = (item["formid"], item.get("qty", 1))
        if key in merged:
            merged[key]["dropRate"] += item["dropRate"]
            existing_conds = set(merged[key].get("conditions") or [])
            for c in (item.get("conditions") or []):
                if c not in existing_conds:
                    merged[key].setdefault("conditions", []).append(c)
        else:
            merged[key] = dict(item)
    items = list(merged.values())

    return items

# Build a set of unique/named item identifiers from Object Template custom mods.
# These are used to detect LVLIs that drop named/legendary item variants
# (e.g. "LL_Armor_EnclaveScoutUniform_Torso_Urban_LastBastion" → "LastBastion").
_unique_ot_names = set()
for fid, slots in armo_mod_slots_by_formid.items():
    for slot in slots:
        if (slot["label"] or "").lower() in ("unique", "custom"):
            # Extract the identifier from the value (e.g. "Last Bastion" → "lastbastion")
            raw = (slot["value"] or "").replace(" ", "").lower()
            if raw and len(raw) > 3:
                _unique_ot_names.add(raw)
for fid, slots in weap_mod_slots_by_formid.items():
    for slot in slots:
        if (slot["label"] or "").lower() in ("unique", "custom"):
            raw = (slot["value"] or "").replace(" ", "").lower()
            if raw and len(raw) > 3:
                _unique_ot_names.add(raw)

def _is_unique_lvli(lvli_edid):
    """Check if an LVLI EDID matches a known unique/named item variant."""
    edid_lower = (lvli_edid or "").replace("_", "").lower()
    return any(name in edid_lower for name in _unique_ot_names)


def _resolve_variant_modslots(item_fid, item_sig, lvli_edid, fallback=True):
    """
    Resolve the correct ObjectTemplate combo for an item inside an LVLI.
    Uses the LVLI EDID to match against variant keys derived from
    Combination_FULL names and mod_Custom_ keywords.
    If fallback=True, returns the generic 'best' combo when no variant matches.
    If fallback=False, returns None when no variant matches (use this for
    generic base-weapon LVLIs that should NOT show named variant breakdowns).
    Returns a list of mod slot dicts, or None.
    """
    sig = (item_sig or "").upper()
    edid_norm = re.sub(r"[^a-z0-9]", "", (lvli_edid or "").lower())

    if sig == "WEAP":
        variants = weap_mod_slots_by_variant.get(item_fid, {})
        fb = weap_mod_slots_by_formid.get(item_fid)
    elif sig == "ARMO":
        variants = armo_mod_slots_by_variant.get(item_fid, {})
        fb = armo_mod_slots_by_formid.get(item_fid)
    else:
        return None

    # Try matching variant keys against LVLI EDID
    if variants and edid_norm:
        for vkey, slots in variants.items():
            if vkey in edid_norm:
                return slots
    # Fallback to generic best (only if requested)
    return fb if fallback else None


# Named versions (mod_Custom_* combinations) per record, identified by their
# unique mod and if_tmp_* keyword - see src/reward_variants.py for why
# Combination_FULL alone can't be trusted (the Alien Blaster's is off by one).
WEAP_NAMED = reward_variants.named_combos(WEAP_OT, "WEAP_FormID")
ARMO_NAMED = reward_variants.named_combos(ARMO_OT, "ARMO_FormID")


def _named_version_slots(root_fid, item_fid, base_name=""):
    """(slots, display name) of the one named version the reward list's holder
    lists name (LL_Weapon_Ranged_AlienBlaster_TheVATSUnknown -> The V.A.T.S.
    Unknown), else None - the caller then keeps its old behaviour."""
    if not root_fid or not item_fid:
        return None
    holders = None
    for named, combos in ((WEAP_NAMED, _weap_combos), (ARMO_NAMED, _armo_combos)):
        variants = reward_variants.variants_for(named, item_fid)
        if not variants:
            continue
        if holders is None:
            holders = reward_variants.holder_edids(
                root_fid, item_fid, lvli_entries_by_list,
                lambda f: pick(lvli_list_by_formid.get(f) or {}, "LVLI_EDID", "EDID") or "")
        hit = reward_variants.pick(holders, variants, base_name)
        if hit:
            ci, label = hit
            slots = (combos.get(item_fid) or {}).get(ci)
            if slots:
                return sorted(slots, key=_mod_slot_sort_key), label
    return None


# Regex to skip cut/Drifter content LVLIs and items
_CUT_LVLI_RE = re.compile(r'(?:^|[_\-])(?:CUT|DEL|ZZZ|POST|P62|TheDrifter|Drifter)(?:[_\-]|$)', re.IGNORECASE)


# HIDE_ / HIDE<Name> records are upcoming Hideouts content, NOT cut (Duchess,
# 4 Nov 2026). On the PTS the old Drifter lists were renamed to HIDE_..._Drifter_...,
# so the "Drifter" word above must never retire them. Also matches "formid:HIDE_...".
_HIDEOUTS_RE = re.compile(r'(?:^|:)HIDE')


def _is_cut(edid):
    """This builder's old cut words OR the site-wide test
    (plan_sources.is_cut_content: confirmed cut families such as the Drifter,
    Milepost Zero, Quickplay PvP, plus zzz/CUT/DEL records). New cut families
    go into plan_sources.CONFIRMED_CUT_SOURCE_PATTERNS, never into a regex here.
    HIDE_ (upcoming Hideouts content) is never cut."""
    if _HIDEOUTS_RE.search(edid or ""):
        return False
    return bool(_CUT_LVLI_RE.search(edid or "")) or plan_sources.is_cut_content(edid)

def _entry_min_level(entry):
    """Minimum player level for one LVLI entry, or 0 when there is none.

    Same order as resolve_lvli_items_deep: GLOB+CURV (curve-interpolated) >
    GLOB only > misplaced MinLvl GLOB in the ChanceNone column (xEdit bug) >
    static LVLV value. The reward TREE never read this, so a plan or weapon
    that only drops from level 25 up showed no condition in the tree even
    though the flat planRewards bucket said "Requires player level 25+".
    """
    min_lvl = 0
    _g = (entry.get("LVLG_MinimumLevelGlobal") or "").strip()
    _c = (entry.get("LVLT_MinimumLevelCurve") or "").strip()
    _gv = None
    if _g:
        _gfid = _g.split(":")[0]
        if _gfid in glob_vals:
            _gv = glob_vals[_gfid]
    if _c and _gv is not None:
        _pts = _curv_pts.get(_c.split(":")[0])
        if _pts:
            _y = _interp_curve(_pts, _gv)
            if _y is not None:
                min_lvl = int(round(_y))
    if min_lvl == 0 and _gv is not None:
        min_lvl = int(round(_gv))
    if min_lvl == 0:
        _cn = (entry.get("LVOG_ChanceNoneGlobal") or "").strip()
        if _cn and "MinLvl" in _cn:
            _cfid = _cn.split(":")[0]
            if _cfid in glob_vals:
                min_lvl = int(round(glob_vals[_cfid]))
    if min_lvl == 0:
        try:
            min_lvl = int(float((entry.get("LVLV_MinimumLevel") or "").strip() or 0))
        except (ValueError, TypeError):
            min_lvl = 0
    return min_lvl if min_lvl > 1 else 0


def build_lvli_tree_node(list_id, depth=0, seen=None):
    """
    Builds a hierarchical tree representation of an LVLI for rendering as expandable sections.
    Returns a nested dict structure with type, formid, edid, label, useAll, children[], items[].
    Max recursion depth: 15. Tracks visited LVLIs via seen set to prevent cycles.
    """
    if seen is None:
        seen = set()
    if list_id in seen or depth > 15:
        return None
    seen = seen | {list_id}

    # Look up list metadata
    list_row = lvli_list_by_formid.get(list_id)
    if not list_row:
        return None

    flags = parse_lvlf_flags(pick(list_row, "LVLF_Flags", default=""))
    is_use_all = flags["use_all"]
    is_first_match = flags["first_match"]
    is_for_each = flags["for_each"]

    edid = lvli_edid_by_formid.get(list_id, "")

    # Skip cut/Drifter content LVLIs
    if _is_cut(edid):
        return None

    label = prettify_lvli_label(edid)

    children = []
    items = []

    # Collect raw (0-1) probabilities for all entries first, then normalize
    raw_entries = []  # list of (type, raw_rate, data_dict, raw_conditions)
    _entry_cns = []   # parallel: actual entry-level ChanceNone per entry (for waterfall)

    # Process each entry
    for entry in lvli_entries_by_list.get(list_id, []):
        idx = entry.get("EntryIndex")
        if idx is None:
            continue

        math = lvli_math_by_entry.get((list_id, idx))
        if not math:
            continue

        # Compute pick_weight and glob_correction from apriori and curve-resolved CN.
        #
        # xEdit's EntryAprioriChance_NoSublist = (1-listCN_resolved/100)
        #   × presenceChance × (1-entryCN_resolved/100) × condChance.
        # The Resolved values are often WRONG (e.g. T-60 PA: Resolved=40 from
        # MinLvl GLOB instead of 80 from curve).
        #
        # Strategy: strip ChanceNone out of apriori to get pure pick weight,
        # then apply correct curve-resolved ChanceNone as glob_correction.
        # This ensures normalisation for pick-one lists uses ChanceNone-free
        # weights, and the correct ChanceNone is applied AFTER normalisation.
        #
        # MinLvl GLOBs in EntryChanceNoneGlobal contaminate apriori and
        # resolved values — override to clean values when detected.
        _ecn_glob  = (math.get("EntryChanceNoneGlobal") or "")
        _is_minlvl = "MinLvl" in _ecn_glob
        apriori = 1.0 if _is_minlvl else float(math.get("EntryAprioriChance_NoSublist") or 0)
        resolved_list_cn  = float(math.get("ListChanceNoneResolved") or 0)
        resolved_entry_cn = 0.0 if _is_minlvl else float(math.get("EntryChanceNoneResolved") or 0)
        actual_list_cn    = _resolve_chance_none(math, "List")
        actual_entry_cn   = _resolve_chance_none(math, "Entry")

        # Strip resolved ChanceNone out of apriori to get pure pick weight
        pick_weight = apriori
        if resolved_list_cn > 0 and resolved_list_cn < 100:
            pick_weight /= (1.0 - resolved_list_cn / 100.0)
        if resolved_entry_cn > 0 and resolved_entry_cn < 100:
            pick_weight /= (1.0 - resolved_entry_cn / 100.0)

        # Apply correct curve-resolved ChanceNone
        glob_correction = (1.0 - actual_list_cn / 100.0) * (1.0 - actual_entry_cn / 100.0)
        entry_drop_rate = pick_weight * glob_correction

        # Get quantity
        qty = 1
        qty_raw = entry.get("LVIV_Quantity") or entry.get("LVLO_Count") or entry.get("Count") or "1"
        try:
            qty = int(float(qty_raw))
        except (ValueError, TypeError):
            qty = 1

        # Check for quantity global override
        qty_glob_ref = (entry.get("LVIG_QuantityGlobal") or "").strip()
        if qty_glob_ref:
            glob_fid = qty_glob_ref.split(":")[0] if ":" in qty_glob_ref else qty_glob_ref
            if glob_fid in glob_vals:
                qty = int(glob_vals[glob_fid])

        # Collect conditions from Cond1-Cond10
        conditions = []
        for i in range(1, 11):
            cond_key = f"Cond{i}"
            if cond_key in entry:
                cond_val = (entry.get(cond_key) or "").strip()
                if cond_val:
                    conditions.append(cond_val)

        # Minimum player level for this entry -- LVLV / LVLG+LVLT, or a MinLvl
        # GLOB sitting in the ChanceNone slot (xEdit bug). Surfaced as a drop
        # condition so the page can say "Requires player level X+".
        _min_lvl = _entry_min_level(entry)
        if _min_lvl:
            conditions.append(f"Requires player level {_min_lvl}+")

        # For UseAll lists, if entry has a GetRandomPercent condition (with a GLOB
        # or literal threshold), use that as the effective entry rate.  xEdit can't
        # resolve GLOB-referenced conditions, leaving apriori=1.0 (100%).
        if is_use_all and conditions:
            grp_chance = _extract_grp_chance(conditions)
            if grp_chance is not None:
                entry_drop_rate = grp_chance

        sub_lvli = (math.get("SubLVLI_FormID") or "").strip()
        ref = (entry.get("LVLO_Reference") or "").strip()
        ref_sig = ref.split(":")[-1].upper() if ref.count(":") >= 2 else ""

        # Simplify conditions for display
        display_conditions = simplify_conditions(conditions)

        # Add a visible note when GLOB-based ChanceNone significantly reduces drop chance.
        # This helps players understand WHY an item has a low drop rate.
        if sub_lvli:
            # Recurse into sub-LVLI
            sub_node = build_lvli_tree_node(sub_lvli, depth + 1, seen)
            if sub_node and (sub_node.get("children") or sub_node.get("items")):
                if display_conditions:
                    sub_node["conditions"] = display_conditions
                # Propagate parent LVIV_Quantity as rollCount on the child node.
                # When a UseAll parent references a sub-LVLI with qty > 1, the game
                # rolls that sub-list qty times independently. The JS renderer uses
                # rollCount to generate accurate "List rolls N times" blurbs.
                if qty > 1:
                    sub_node["rollCount"] = qty
                raw_entries.append(("child", entry_drop_rate, sub_node, conditions, pick_weight, glob_correction))
                _entry_cns.append(actual_entry_cn)
        else:
            # Leaf item
            if ":" in ref:
                fid = ref.split(":")[0]
                ref_edid = ref.split(":")[1] if len(ref.split(":")) > 1 else ""
                name = resolve_name_for_formid(fid, ref_edid)
                # Detect armor weight from parent LVLI EDID and append to name
                armor_weight = _detect_armor_weight(edid)
                if armor_weight and name and ref_sig.upper() == "ARMO":
                    name = f"{name} ({armor_weight})"
                item_data = {
                    "formid": fid,
                    "edid": ref_edid,
                    "name": name,
                    "qty": qty,
                    "sig": ref_sig,
                }
                if display_conditions:
                    item_data["conditions"] = display_conditions
                # Tag ARMO and BOOK items with tradeable/unsellable flags from keyword data.
                # NonPlayerTradable [KYWD:00499F7A] → cannot be traded with other players.
                # UnsellableObject  [KYWD:003D4327] → cannot be sold to NPC vendors.
                _sig_upper = ref_sig.upper()
                fid_lower = fid.strip().lower()
                if _sig_upper == "ARMO":
                    if fid_lower in _armo_non_tradable_fids:
                        item_data["tradeable"] = False
                    if fid_lower in _armo_unsellable_fids:
                        item_data["unsellable"] = True
                elif _sig_upper == "BOOK":
                    if fid_lower in _book_non_tradable_fids:
                        item_data["tradeable"] = False
                    if fid_lower in _book_unsellable_fids:
                        item_data["unsellable"] = True
                # Attach modSlots if this LVLI is a named/unique variant.
                # Uses variant-aware resolver to pick the correct OT combination
                # based on LVLI EDID (e.g. PerfectStorm, Splinter, LastBastion).
                if _is_unique_lvli(edid):
                    resolved = _resolve_variant_modslots(fid, ref_sig, edid)
                    if resolved:
                        raw_slots = [{"label": s["label"], "value": s["value"], "omod_fid": s.get("omod_fid", "")} for s in resolved]
                        cleaned, custom_prefix, custom_desc = _filter_and_clean_modslots(raw_slots, item_data.get("name"))
                        if cleaned:
                            item_data["modSlots"] = cleaned
                        if custom_prefix:
                            item_data["name"] = _apply_custom_prefix(item_data.get("name", ""), custom_prefix)
                            item_data["customModName"] = custom_prefix
                            desc = custom_desc or _CUSTOM_MOD_DESC_OVERRIDES.get(custom_prefix.lower())
                            if desc:
                                item_data["customModDescription"] = desc
                raw_entries.append(("item", entry_drop_rate, item_data, conditions, pick_weight, glob_correction))
                _entry_cns.append(actual_entry_cn)

    # ── First-match cascading probability ──
    # When a list has the "Use first object that matches all conditions" flag,
    # entries are checked IN ORDER. Each entry may have a GetRandomPercent
    # condition. The game rolls ONE random number (1-100) and picks the FIRST
    # entry whose condition matches, so each entry claims the slice of the roll
    # range no earlier entry already took:
    #   Entry 1 (<= 20): net 20%
    #   Entry 2 (<= 38): net 18% (38 - 20, since <=20 already consumed)
    #   Entry 3 (none):  net 62% (100 - 38, catches everything else)
    # The comparison direction matters — a descending ">=" list (the collectron
    # produce lists) carves the same range from the top down. rng76's
    # first_match_rates() handles both, and mixes of the two.
    # xEdit can't calculate this, so it gives all entries apriori=1.  We fix it here.
    if is_first_match and raw_entries:
        _fm = _first_match_rates_for([raw_conds for (_, _, _, raw_conds, _, _) in raw_entries])
        # Only apply cascading logic if at least one entry has a GetRandomPercent condition
        if _fm is not None:
            new_entries = []
            for i, (etype, rate, data, raw_conds, pw, gc) in enumerate(raw_entries):
                new_entries.append((etype, _fm[i], data, raw_conds, pw, gc))
            raw_entries = new_entries

    # ── UseAll waterfall (rng-76: UseAll + max_count == 1) ──
    # max=0 → independent (each entry fires on its own), rates already correct.
    # max=1 → waterfall: entries checked in order, first that passes wins.
    # max>1 → combinatorial (approximated as independent).
    if is_use_all and not is_first_match and raw_entries:
        _max_count = _resolve_max_count(list_id)
        if _max_count == 1:
            _wf = _waterfall_rates_for(
                [pw * gc for (_, _, _, _, pw, gc) in raw_entries],
                [raw_conds for (_, _, _, raw_conds, _, _) in raw_entries],
            )
            new_entries = []
            for i, (etype, rate, data, raw_conds, pw, gc) in enumerate(raw_entries):
                new_entries.append((etype, _wf[i], data, raw_conds, pw, gc))
            raw_entries = new_entries

    # ── Pick-one normalisation (non-UseAll, non-FirstMatch) ──
    # For pick-one lists the game picks ONE entry at uniform random (1/N).
    # Normalise pick weights so they sum to 1.0, then multiply by cn_factor
    # (ChanceNone) to get the effective drop rate.
    #
    # The for_each flag (bit 1) only affects condition pruning order, NOT
    # whether entries roll independently.  All non-UseAll lists use pick-one.
    total_pick = sum(pw for (_, _, _, _, pw, _) in raw_entries)
    if not is_use_all and not is_first_match and raw_entries and total_pick > 0:
        for i, (etype, rate, data, raw_conds, pw, gc) in enumerate(raw_entries):
            normalised_pick = pw / total_pick
            effective_rate = normalised_pick * gc  # apply ChanceNone after normalisation
            raw_entries[i] = (etype, effective_rate, data, raw_conds, normalised_pick, gc)
        _mod_rates = _module_pick_rates(list_id)
        if _mod_rates:
            raw_entries = [(etype, _mod_rates.get(data.get("qty"), rate), data, raw_conds, pw, gc)
                           for (etype, rate, data, raw_conds, pw, gc) in raw_entries]

    # Convert to final output with percentages
    for etype, rate, data, _raw_conds, _pw, _gc in raw_entries:
        rate_pct = round(rate * 100, 6)
        if etype == "child":
            data["entryRate"] = rate_pct
            children.append(data)
        else:
            data["dropRate"] = rate_pct
            items.append(data)

    # Fallback for LVLIs with empty TSV entries (e.g. Marine armor sub-lists).
    # If we got no items and no children from the normal parse, check the
    # EMPTY_LVLI_ITEM_FALLBACKS map for hardcoded item references.
    if not items and not children and list_id in EMPTY_LVLI_ITEM_FALLBACKS:
        for fb_fid, fb_sig, fb_edid in EMPTY_LVLI_ITEM_FALLBACKS[list_id]:
            fb_name = resolve_name_for_formid(fb_fid, fb_edid)
            fb_item = {
                "formid": fb_fid,
                "edid": fb_edid,
                "name": fb_name or fb_edid,
                "qty": 1,
                "sig": fb_sig,
                "dropRate": 100.0,
            }
            # Tag fallback items with tradeable/unsellable flags
            _fb_sig_u = fb_sig.upper()
            _fb_fid_l = fb_fid.strip().lower()
            if _fb_sig_u == "ARMO":
                if _fb_fid_l in _armo_non_tradable_fids:
                    fb_item["tradeable"] = False
                if _fb_fid_l in _armo_unsellable_fids:
                    fb_item["unsellable"] = True
            elif _fb_sig_u == "BOOK":
                if _fb_fid_l in _book_non_tradable_fids:
                    fb_item["tradeable"] = False
                if _fb_fid_l in _book_unsellable_fids:
                    fb_item["unsellable"] = True
            items.append(fb_item)

    result = {
        "type": "lvli",
        "formid": list_id,
        "edid": edid,
        "label": label,
        "useAll": is_use_all,
    }
    if is_for_each:
        result["forEach"] = True
    if children:
        result["children"] = children
    if items:
        result["items"] = items

    # Attach list-level conditions (from TSV ListCond columns)
    if list_id in LVLI_LIST_CONDITIONS:
        result["conditions"] = simplify_conditions(LVLI_LIST_CONDITIONS[list_id])

    # Detect duplicate child sub-LVLIs (e.g. Light armour appearing twice in a
    # body-part list).  When found, attach a short note so JS can display it.
    if children:
        child_fids = [c.get("formid", "") for c in children if c.get("formid")]
        seen_fids = set()
        dupe_fids = set()
        for fid in child_fids:
            if fid in seen_fids:
                dupe_fids.add(fid)
            seen_fids.add(fid)
        if dupe_fids:
            result["duplicateRollNote"] = (
                "Rewards marked with a \u2020 roll twice, giving a better chance to drop"
            )
            result["duplicateRollFids"] = sorted(dupe_fids)

    # Flag region-based nodes so JS can adjust display (no fake 12.5%, add note)
    edid_lower = (edid or "").lower()
    if "allregions" in edid_lower or "grabbag" in edid_lower:
        result["isRegionPool"] = True
    if "progressionitems" in edid_lower:
        result["isRegionLoot"] = True

    return result

def decompose_activities_lvli(formid):
    """
    Takes the RA_LL_Rewards_Activities LVLI (Use All list) and routes each sub-entry
    to the correct bucket based on EDID patterns.
    Returns dict of reward buckets.
    """
    buckets = {
        "caps": {"items": [], "dropRate": 0.0, "qty": 0},
        "legendary_items": {"items": [], "dropRate": 0.0},
        "scrip": {"items": []},
        "u_mine_it_maps": {"items": [], "dropRate": 0.0},
        "regional_schematics": None,
        "progression_items": None,
        "chems": [],
    }

    entries = lvli_entries_by_list.get(formid, [])
    for entry in entries:
        idx = entry.get("EntryIndex")
        if idx is None:
            continue

        math = lvli_math_by_entry.get((formid, idx))
        if not math:
            continue

        # Get the sub-LVLI reference
        ref = (entry.get("LVLO_Reference") or "").strip()
        if not ":" in ref:
            continue

        ref_fid = ref.split(":")[0]
        ref_edid = ref.split(":")[1] if len(ref.split(":")) > 1 else ""
        ref_edid_lower = ref_edid.lower()

        # Collect parent-level conditions (Cond1-Cond10 on the Activities entry)
        _raw_parent_conditions = []
        for i in range(1, 11):
            cond_key = f"Cond{i}"
            cond_val = (entry.get(cond_key) or "").strip()
            if cond_val:
                _raw_parent_conditions.append(cond_val)
        parent_conditions = simplify_conditions(_raw_parent_conditions)

        # Collect parent-level ChanceNone GLOB/Curve
        chance_none_glob = (entry.get("LVOC_ChanceNoneCurve") or "").strip()
        if not chance_none_glob:
            chance_none_glob = (entry.get("LVOG_ChanceNoneGlobal") or "").strip()

        # Route based on EDID pattern
        if "_caps" in ref_edid_lower:
            # Caps bucket
            sub_items = resolve_lvli_items_deep(ref_fid)
            if sub_items:
                for item in sub_items:
                    buckets["caps"]["items"].append(item)
                    buckets["caps"]["qty"] = item.get("qty", 0)
                    buckets["caps"]["dropRate"] = item.get("dropRate", 0.0)

        elif "_legendaryitems" in ref_edid_lower:
            # Legendary items bucket
            sub_items = resolve_lvli_items_deep(ref_fid)
            for item in sub_items:
                buckets["legendary_items"]["items"].append(item)
                if not buckets["legendary_items"]["dropRate"]:
                    buckets["legendary_items"]["dropRate"] = item.get("dropRate", 0.0)

        elif "_scrip" in ref_edid_lower:
            # Scrip bucket
            sub_items = resolve_lvli_items_deep(ref_fid)
            for item in sub_items:
                buckets["scrip"]["items"].append(item)

        elif "_umineitmap" in ref_edid_lower or "_umineitmaps" in ref_edid_lower:
            # U-Mine-It Maps bucket — capture parent conditions + ChanceNone GLOB
            sub_items = resolve_lvli_items_deep(ref_fid)
            for item in sub_items:
                buckets["u_mine_it_maps"]["items"].append(item)
                if not buckets["u_mine_it_maps"]["dropRate"]:
                    buckets["u_mine_it_maps"]["dropRate"] = item.get("dropRate", 0.0)
            buckets["u_mine_it_maps"]["conditions"] = parent_conditions
            if chance_none_glob:
                buckets["u_mine_it_maps"]["chanceNoneGlob"] = chance_none_glob

        elif "_regionalschematics" in ref_edid_lower:
            # Regional Schematics bucket
            if buckets["regional_schematics"] is None:
                buckets["regional_schematics"] = {"items": []}
            sub_items = resolve_lvli_items_deep(ref_fid)
            buckets["regional_schematics"]["items"].extend(sub_items)

        elif "_progressionitems" in ref_edid_lower:
            # Progression Items bucket (GrabBag)
            if buckets["progression_items"] is None:
                buckets["progression_items"] = {"items": []}
            sub_items = resolve_lvli_items_deep(ref_fid)
            buckets["progression_items"]["items"].extend(sub_items)

        elif "ll_chems_stimpak" in ref_edid_lower or "_chems_" in ref_edid_lower:
            # Chems bucket
            sub_items = resolve_lvli_items_deep(ref_fid)
            if sub_items:
                for item in sub_items:
                    item["conditions"] = parent_conditions + (item.get("conditions") or [])
                buckets["chems"].extend(sub_items)
            else:
                # Fallback: LL_Chems_Stimpak has empty ref in TSV (xEdit export gap)
                # The actual item is Stimpak (ALCH 00023736)
                buckets["chems"].append({
                    "formid": "00023736", "name": "Stimpak",
                    "qty": 1, "dropRate": 1.0, "edid": "Stimpak",
                    "sig": "ALCH", "conditions": parent_conditions,
                })

    return buckets

def resolve_region_grabbag(grabbag_formid, activity_region_names):
    """
    Resolve QuestReward_LLS_AllRegions_GrabBag into per-region item lists.
    activity_region_names: list of display names like ["The Mire", "Ash Heap"]
    Returns {"availableRegions": [...], "byRegion": {...}}
    """
    # Map EDID substrings → display name
    region_map = {
        "forest":        "Forest",
        "toxicvalley":   "Toxic Valley",
        "savagedivide":  "Savage Divide",
        "ashheap":       "Ash Heap",
        "mire":          "The Mire",
        "cranberrybog":  "Cranberry Bog",
        "skylinevalley": "Skyline Valley",
        "burningsprings":"Burning Springs",
    }

    # Build a normalised set for matching: "themire" → "The Mire", "ashheap" → "Ash Heap"
    norm_to_display = {}
    for display_name in activity_region_names:
        norm = display_name.lower().replace(" ", "").replace("the", "")
        norm_to_display[norm] = display_name
    # Also add un-stripped versions
    for display_name in activity_region_names:
        norm_to_display[display_name.lower().replace(" ", "")] = display_name

    by_region = {}
    available = []

    entries = lvli_entries_by_list.get(grabbag_formid, [])
    for entry in entries:
        ref = (entry.get("LVLO_Reference") or "").strip()
        if ":" not in ref:
            continue

        ref_fid = ref.split(":")[0]
        ref_edid = ref.split(":")[1] if len(ref.split(":")) > 1 else ""
        ref_edid_lower = ref_edid.lower()

        # Detect region from EDID
        detected_display = None
        for edid_key, display_name in region_map.items():
            if edid_key in ref_edid_lower:
                # Check if this region is in our activity regions
                norm_key = display_name.lower().replace(" ", "").replace("the", "")
                norm_key2 = display_name.lower().replace(" ", "")
                if norm_key in norm_to_display or norm_key2 in norm_to_display:
                    detected_display = display_name
                break

        if detected_display:
            if detected_display not in available:
                available.append(detected_display)
            # Resolve the region GrabBag entries
            region_entries = lvli_entries_by_list.get(ref_fid, [])
            region_items = []
            # Count entries per sub-LVLI for weighting
            ref_counts = defaultdict(int)
            for re_entry in region_entries:
                re_ref = (re_entry.get("LVLO_Reference") or "").strip()
                if re_ref:
                    ref_counts[re_ref] += 1

            total_entries = len(region_entries)
            seen_refs = set()
            for re_entry in region_entries:
                re_ref = (re_entry.get("LVLO_Reference") or "").strip()
                if not re_ref or ":" not in re_ref:
                    continue
                re_fid = re_ref.split(":")[0]
                re_edid = re_ref.split(":")[1] if len(re_ref.split(":")) > 1 else ""
                re_sig = re_ref.split(":")[-1] if re_ref.count(":") >= 2 else ""

                # Determine category from actual item signature first, then EDID
                re_edid_lower = re_edid.lower()
                re_sig_upper = re_sig.upper() if re_sig else ""
                if re_sig_upper == "AMMO":
                    category = "Ammo"
                elif re_sig_upper == "WEAP":
                    category = "Weapon"
                elif re_sig_upper in ("ARMO",):
                    category = "Armor"
                elif re_sig_upper == "BOOK":
                    category = "Schematic"
                elif "weapon" in re_edid_lower:
                    category = "Weapon"
                elif "armor" in re_edid_lower or "armour" in re_edid_lower:
                    category = "Armor"
                elif "schematic" in re_edid_lower or "recipe" in re_edid_lower:
                    category = "Schematic"
                else:
                    category = "Other"

                # Weight = count of this ref / total entries (duplicate entries = weighting)
                weight = ref_counts[re_ref] / total_entries if total_entries > 0 else 0

                # Only add once per unique ref (weight captures duplicates)
                if re_ref in seen_refs:
                    continue
                seen_refs.add(re_ref)

                if re_sig.upper() == "LVLI":
                    # Resolve sub-LVLI to leaf items
                    sub_items = resolve_lvli_items_deep(re_fid)
                    for si in sub_items:
                        # Determine category from actual leaf item signature
                        si_sig = si.get("sig", "").upper()
                        if si_sig == "AMMO":
                            si_cat = "Ammo"
                        elif si_sig == "WEAP":
                            si_cat = "Weapon"
                        elif si_sig in ("ARMO",):
                            si_cat = "Armor"
                        elif si_sig == "BOOK":
                            si_cat = "Schematic"
                        else:
                            si_cat = category  # fallback to parent EDID-based category
                        region_items.append({
                            "name": si.get("name", ""),
                            "formid": si.get("formid", ""),
                            "edid": si.get("edid", ""),
                            "dropRate": round(weight * 100, 2),
                            "qty": si.get("qty", 1),
                            "category": si_cat,
                            "conditions": si.get("conditions", []),
                        })
                else:
                    # Direct item reference
                    name = resolve_name_for_formid(re_fid)
                    region_items.append({
                        "name": name,
                        "formid": re_fid,
                        "edid": re_edid,
                        "dropRate": round(weight * 100, 2),
                        "qty": 1,
                        "category": category,
                        "conditions": [],
                    })

            by_region[detected_display] = region_items

    return {
        "availableRegions": available,
        "byRegion": by_region,
    }

def build_activity_data(gmrw_rows, event_key, region_locations):
    """
    Main function to build activityData JSON for an activity event.
    Processes GMRW rows and builds structured reward data.
    """
    activity_data = {
        "baseRewards": {
            "xp": None,
            "xpFormID": None,
            "caps": None,
            "capsFormID": None,
            "legendaryItems": {"rank": None, "dropRate": 0.0, "conditions": []},
            "legendaryModules": None,
            "legendaryScrip": {"items": [], "expectedValue": 0.0},
            "treasuryNotes": None,
            "uMineItMaps": {"dropRate": None, "conditions": []},
        },
        "chemRewards": [],
        "uniqueEventRewards": [],
        "regionRewards": {"availableRegions": [], "byRegion": {}},
        "planRewards": [],
    }

    # Extract region display names from region_locations (e.g., "The Mire", "Ash Heap")
    activity_region_names = list(dict.fromkeys(
        loc.get("region", "").strip()
        for loc in region_locations
        if loc.get("region", "").strip()
    ))

    # ── Early Monster Mash detection (needed for candy-leak guard below) ──
    _quest_edid_early = ""
    if gmrw_rows:
        _qp = (gmrw_rows[0].get("ParentQuestLink") or "").strip()
        _quest_edid_early = _qp.split(":")[1] if ":" in _qp else ""
    _is_monster_mash = "CB02_MonsterMash" in _quest_edid_early

    # ── Deduplicate location-variant RewardIndex tiers ────────────────────────
    # Some activities (e.g. Powering Up) have multiple RewardIndex tiers that
    # award the same set of items but are conditioned on different locations
    # (LocationAliasIsLocation).  Without dedup, every item gets added N× per
    # location variant.  Collapse by grouping RIs whose RewardedItem sets are
    # identical, keeping one representative per group.
    #
    # Also extracts per-tier XP info for xpBreakdown display (e.g. "Minimal XP"
    # vs "Full XP" from GLOB EDIDs like XPPowerPlantMinimal / XPPowerPlantFull).
    _by_ri = defaultdict(list)
    for rr in gmrw_rows:
        ri = int(rr.get("RewardIndex") or 0)
        _by_ri[ri].append(rr)

    # Defaults for variables set inside the dedup block
    _has_tier_split = False
    _did_location_dedup = False
    _kept_ris = set()
    _ri_to_tier_label = {}

    if len(_by_ri) > 1:
        # Build a signature per RI: frozenset of RewardedItem FormIDs
        _ri_sig = {}
        _ri_xp  = {}   # ri → (xp_val, label, fid, scales_with_level)
        _ri_caps = {}   # ri → (caps_val, label)
        for ri, rows in sorted(_by_ri.items()):
            _ri_sig[ri] = frozenset(
                (r.get("RewardedItem") or "").split(":")[0]
                for r in rows if (r.get("RewardedItem") or "").strip()
            )
            # XP info from first row of this RI
            first = rows[0]
            xpct     = (first.get("XPCT_XPCurveTable") or "").strip()
            xp_glob  = (first.get("NAM7_XPGlobal") or "").strip()
            xp_val   = None
            xp_label = None
            xp_fid   = None
            scales   = False

            # Parse a human-readable label from the GLOB EDID
            # e.g. "XPPowerPlantMinimal" → "Power Plant Minimal Repair"
            # e.g. "XPPowerPlantFull"    → "Power Plant Full Repair"
            def _label_from_xp_glob(glob_ref, keep_ordinals=False):
                edid = glob_ref.split(":")[1] if ":" in glob_ref else glob_ref
                # Strip "XP_", "XP", or "Caps_" prefix
                edid = re.sub(r'^(XP|Caps)_?', '', edid)
                # Strip quest/event prefixes (E05_Caravan_, CB02_MonsterMash_, etc.)
                edid = re.sub(r'^[A-Z]\d+_[A-Za-z]+_', '', edid)
                # Strip trailing _XP or XP suffix
                edid = re.sub(r'_?XP$', '', edid)
                # Strip ordinal numbers in Found_N_Package → Found_Package (unless keeping them)
                if not keep_ordinals:
                    edid = re.sub(r'_\d+_', '_', edid)
                # Split underscores into words, then CamelCase
                parts = re.sub(r'_', ' ', edid).strip()
                parts = re.sub(r'([a-z])([A-Z])', r'\1 \2', parts)
                words = parts.split()
                if not words:
                    return None
                label = " ".join(w.capitalize() if w.islower() else w for w in words)
                # Append "Repair" if the label ends with a tier word
                # (e.g. "Power Plant Minimal" → "Power Plant Minimal Repair")
                tier_words = {"Minimal", "Full", "Partial", "Complete", "Failed", "Success"}
                if words[-1] in tier_words:
                    label += " Repair"
                return label

            if xpct:
                xp_val = xp_at_level(xpct)
                xp_fid = xpct.split(":")[0]
                scales = True
                if xp_glob:
                    xp_label = _label_from_xp_glob(xp_glob)
            elif xp_glob:
                nam7_fid = xp_glob.split(":")[0]
                if nam7_fid in glob_vals:
                    xp_val = int(glob_vals[nam7_fid])
                    xp_fid = nam7_fid
                xp_label = _label_from_xp_glob(xp_glob)

            _ri_xp[ri] = (xp_val, xp_label, xp_fid, scales)

            # Caps info from first row
            caps_ref = (first.get("NAM8_CapsGlobal") or "").strip()
            if caps_ref:
                caps_fid = caps_ref.split(":")[0]
                if caps_fid in glob_vals:
                    caps_label = _label_from_xp_glob(caps_ref, keep_ordinals=True) or f"Tier {ri}"
                    _ri_caps[ri] = (int(glob_vals[caps_fid]), caps_label)

        # Group RIs with identical item signatures → keep first RI per group
        _sig_groups = defaultdict(list)
        for ri in sorted(_ri_sig):
            _sig_groups[_ri_sig[ri]].append(ri)

        _kept_ris = set()
        _ri_to_tier_label = {}   # RI number → tier label (e.g. "Power Plant Minimal Repair")
        for sig, ris in _sig_groups.items():
            rep = ris[0]
            _kept_ris.add(rep)
            xp_val, xp_label, xp_fid, scales = _ri_xp[rep]
            tier_label = xp_label or f"Tier {rep}"
            _ri_to_tier_label[rep] = tier_label

        # XP breakdown: collect from ALL RIs (not just deduped ones),
        # because each RI with XP represents a separate bonus objective
        # (e.g. each found package in Riding Shotgun).
        # Use GLOB EDID labels with ordinals preserved.
        _xp_tiers = []
        for ri in sorted(_ri_xp):
            xp_val, xp_label, xp_fid, scales = _ri_xp[ri]
            if xp_val and xp_val > 0:
                label = _label_from_xp_glob(
                    _by_ri[ri][0].get("NAM7_XPGlobal", "") or "",
                    keep_ordinals=True
                ) if _by_ri.get(ri) and _by_ri[ri][0].get("NAM7_XPGlobal") else xp_label
                if not label:
                    label = xp_label or f"Tier {ri}"
                _entry = {
                    "label": label,
                    "xp": xp_val,
                    "xpFormID": xp_fid,
                    "scalesWithLevel": scales,
                }
                # Mark non-base RIs as conditional (bonus objectives) so the JS
                # renderer can append "(bonus)" to match the Caps breakdown style.
                if ri > min(_ri_xp.keys()):
                    _entry["condition"] = True
                _xp_tiers.append(_entry)

        # Dedup location-variant XP entries: when the same XP reward
        # (same FormID) appears under multiple location-conditioned RIs,
        # keep only the first occurrence.
        _xp_seen_fids = set()
        _xp_deduped = []
        for t in _xp_tiers:
            fid = t.get("xpFormID")
            if fid and fid in _xp_seen_fids:
                continue
            if fid:
                _xp_seen_fids.add(fid)
            _xp_deduped.append(t)
        _xp_tiers = _xp_deduped

        # Remove flat NAM7 bonus entries from xpBreakdown when a curve-based
        # entry with the SAME label already exists.  The flat NAM7 value is
        # a duplicate bonus captured separately via xpBonus and should not
        # be double-counted in the breakdown.
        # (e.g. Powering Up: NAM7 "XPPowerPlantMinimal" = 450 duplicates
        #  the XPCT curve entry "Power Plant Minimal Repair" = 170.)
        # This does NOT remove legitimate non-curve entries with unique labels
        # (e.g. "Mutated Events" 500 XP on Lode Baring / Moonshine Jamboree).
        _curve_labels = {t["label"] for t in _xp_tiers if t.get("scalesWithLevel")}
        if _curve_labels:
            _xp_tiers = [
                t for t in _xp_tiers
                if t.get("scalesWithLevel") or t["label"] not in _curve_labels
            ]

        # Caps breakdown: collect from ALL RIs (not just deduped ones),
        # because each RI with caps represents a separate bonus objective.
        # Use the caps GLOB EDID for labels (preserves package numbers).
        _caps_tiers = []
        for ri in sorted(_ri_caps):
            caps_val, caps_label = _ri_caps[ri]
            if caps_val and caps_val > 0:
                _caps_tiers.append({
                    "label": caps_label,
                    "caps": caps_val,
                    "condition": True,
                })

        # Dedup location-variant Caps entries (same label + value = same reward)
        _caps_seen = set()
        _caps_deduped = []
        for t in _caps_tiers:
            key = (t.get("label"), t.get("caps"))
            if key in _caps_seen:
                continue
            _caps_seen.add(key)
            _caps_deduped.append(t)
        _caps_tiers = _caps_deduped

        # Only apply dedup if we actually collapsed something
        _did_location_dedup = len(_kept_ris) < len(_by_ri)
        if _did_location_dedup:
            gmrw_rows = [
                rr for rr in gmrw_rows
                if int(rr.get("RewardIndex") or 0) in _kept_ris
            ]

        # Emit xpBreakdown when there are 2+ tiers with different XP values.
        # Also emit if there are entries with duplicate values but different labels
        # (e.g. Riding Shotgun's 4 package entries each awarding 50 XP).
        _has_tier_split = False
        if len(_xp_tiers) > 1:
            _unique_xp = set(t["xp"] for t in _xp_tiers)
            _unique_labels = set(t["label"] for t in _xp_tiers)
            if len(_unique_xp) > 1 or len(_unique_labels) > len(_unique_xp):
                _xp_tiers.sort(key=lambda t: t["xp"])
                activity_data["baseRewards"]["xpBreakdown"] = _xp_tiers
                # Set baseRewards.xp to the total (all tiers are awarded)
                activity_data["baseRewards"]["xp"] = sum(t["xp"] for t in _xp_tiers)
                _has_tier_split = True

        # Emit capsBreakdown when there are 2+ tiers with caps
        # (unlike XP, show all caps entries even if they have the same value,
        #  since each represents a separate bonus objective)
        if len(_caps_tiers) > 1:
            _caps_tiers.sort(key=lambda t: t["caps"])
            activity_data["baseRewards"]["capsBreakdown"] = _caps_tiers

    # ── Collect XP by stage ───────────────────────────────────────────────────
    # Each unique GMRW FormID is one checkpoint/stage. Extract the stage number
    # from the EDID (e.g. QuestReward_RS02_Beat_Stage600_01 → 600), resolve XP,
    # and note whether that stage also yields item rewards (LVLI / BOOK etc).
    #
    # XP sources:
    #   XPCT_XPCurveTable  – curve-based, scales with player level (success/stages)
    #   NAM7_XPGlobal      – flat GLOB value, often used for failure rewards
    #                         (identified by "Failure" / "fail" in the GLOB EDID)
    _stage_re = re.compile(r'Stage(\d+)', re.IGNORECASE)
    _cut_re   = re.compile(r'(?:^|[_\-])(?:CUT|DEL|ZZZ|DVCT|DVDT|DVPT|P62|TheDrifter|Drifter)(?:[_\-]|$)', re.IGNORECASE)
    _seen_gmrw_stage = {}   # gmrw_formid → {stage, xp, xpFormID, hasRewards, isFailure}

    for rr in gmrw_rows:
        gmrw_fid = (rr.get("FormID") or "").strip()
        if not gmrw_fid:
            continue
        rewarded_ref = (rr.get("RewardedItem") or "").strip()
        has_rewards = bool(rewarded_ref)
        has_main_lvli = "rewards_activities" in rewarded_ref.lower() or "ra_ll_rewards" in rewarded_ref.lower()
        if gmrw_fid in _seen_gmrw_stage:
            if _seen_gmrw_stage[gmrw_fid] is not None:
                if has_rewards:
                    _seen_gmrw_stage[gmrw_fid]["hasRewards"] = True
                if has_main_lvli:
                    _seen_gmrw_stage[gmrw_fid]["hasMainLvli"] = True
            continue
        edid = (rr.get("EDID") or "").strip()

        # Skip cut / deprecated / removed GMRW records
        if not _HIDEOUTS_RE.search(edid) and (_cut_re.search(edid) or plan_sources.is_cut_content(edid)):
            _seen_gmrw_stage[gmrw_fid] = None   # mark seen so we don't re-check
            continue

        m = _stage_re.search(edid)
        stage_num = int(m.group(1)) if m else None

        # Skip Stage 0 — typically debug/dev stages, not used in-game
        if stage_num == 0:
            _seen_gmrw_stage[gmrw_fid] = None
            continue

        # Resolve XP: prefer XPCT curve, fall back to NAM7 GLOB
        xpct = (rr.get("XPCT_XPCurveTable") or "").strip()
        xp_glob = (rr.get("NAM7_XPGlobal") or "").strip()
        xp_val = None
        xp_fid = None
        xp_bonus = None          # flat NAM7 bonus when XPCT is also present
        xp_bonus_label = None

        if xpct:
            xp_val = xp_at_level(xpct)
            xp_fid = xpct.split(":")[0]
            # When both XPCT and NAM7 exist, the game awards BOTH.
            # Capture the NAM7 flat bonus separately so the JS can display it.
            if xp_glob:
                _b_fid = xp_glob.split(":")[0]
                _b_edid = xp_glob.split(":")[1] if ":" in xp_glob else xp_glob
                if _b_fid in glob_vals and "IgnoreMe" not in _b_edid and "XPNone" not in _b_edid:
                    _b_val = int(glob_vals[_b_fid])
                    if _b_val > 0:
                        xp_bonus = _b_val
                        # Derive label: "XPCranberryBogSmaller" → "Cranberry Bog XP Bonus"
                        # Manual overrides for EDIDs that don't derive clean labels
                        _XP_LABEL_OVERRIDES = {
                            "XP_CB15_Reward":                          "Scorched Earth XP Bonus",
                            "XP_E09D_GWWS_Base":                       "Most Wanted XP Bonus",
                            "XP_Storm_Dangerous":                      "Dangerous Pastimes XP Bonus",
                            "XP_Storm_Boss":                           "Region Boss XP Bonus",
                            "XP_E05_Caravan_FrontBrahmin_Survived":    "Riding Shotgun XP Bonus",
                            "XPPowerPlantMinimal":                     "Power Plant XP Bonus",
                            "XPPowerPlantFull":                        "Power Plant XP Bonus",
                        }
                        if _b_edid in _XP_LABEL_OVERRIDES:
                            xp_bonus_label = _XP_LABEL_OVERRIDES[_b_edid]
                        else:
                            _lbl = re.sub(r'^XP_?', '', _b_edid)
                            _lbl = re.sub(r'^([A-Za-z]*\d[A-Za-z0-9]*_)+', '', _lbl)  # FormID prefixes (CB15_, E09D_)
                            _lbl = re.sub(r'^(Storm|Vault|Expedition)_', '', _lbl)     # DLC system prefixes
                            _lbl = re.sub(r'^[A-Z]{2,5}_', '', _lbl)                  # short code prefixes (GWWS_, MQ_)
                            _lbl = re.sub(r'^[A-Z]\d+_[A-Za-z]+_', '', _lbl)          # legacy quest prefixes
                            _lbl = re.sub(r'_?XP$', '', _lbl)
                            _lbl = re.sub(r'(Smaller|Bigger|Repeated)$', '', _lbl)
                            _lbl = re.sub(r'_', ' ', _lbl).strip()
                            _lbl = re.sub(r'([a-z])([A-Z])', r'\1 \2', _lbl)
                            xp_bonus_label = f"{_lbl} XP Bonus" if _lbl else "XP Bonus"
                        # Suppress region-based XP bonuses — not useful on activity pages
                        _SUPPRESS_XP_LABELS = ["Cranberry Bog", "Mountaintop Removal", "Forest", "Global", "Toxic Valley"]
                        if any(s in xp_bonus_label for s in _SUPPRESS_XP_LABELS):
                            xp_bonus = None
                            xp_bonus_label = None
        elif xp_glob:
            # NAM7 is a flat GLOB value (not curve-based)
            nam7_fid = xp_glob.split(":")[0]
            if nam7_fid in glob_vals:
                xp_val = int(glob_vals[nam7_fid])
                xp_fid = nam7_fid

        is_failure = bool(re.search(r'fail', edid, re.IGNORECASE) or re.search(r'fail', xp_glob, re.IGNORECASE))
        _seen_gmrw_stage[gmrw_fid] = {
            "stage":       stage_num,
            "edid":        edid,
            "xp":          xp_val,
            "xpFormID":    xp_fid,
            "xpBonus":     xp_bonus,
            "xpBonusLabel": xp_bonus_label,
            "scalesWithLevel": bool(xpct),
            "hasRewards":  has_rewards,
            "hasMainLvli": has_main_lvli,
            "isFailure":   is_failure,
        }

    # Sort by stage number (entries without a stage number sort last)
    # Filter out None entries (cut content) and 0-XP entries (XPNone:GLOB)
    _stages_with_xp = sorted(
        [v for v in _seen_gmrw_stage.values() if v is not None and v["xp"] is not None and v["xp"] > 0],
        key=lambda x: (x["stage"] is None, x["stage"] or 0)
    )

    # Completion = the stage containing RA_LL_Rewards_Activities (the main
    # activity reward LVLI).  Fall back to: highest-stage with items, then
    # highest stage overall.
    _with_main = [s for s in _stages_with_xp if s.get("hasMainLvli")]
    _with_rewards = [s for s in _stages_with_xp if s["hasRewards"]]
    if _with_main:
        _completion = _with_main[-1]          # highest stage with main LVLI
    elif _with_rewards:
        _completion = _with_rewards[-1]       # highest stage with any items
    elif _stages_with_xp:
        _completion = _stages_with_xp[-1]
    else:
        _completion = None

    # Set baseRewards.xp from completion stage (backward compat for JS renderer)
    # Skip if xpBreakdown already set it to the tier total (e.g. Minimal + Full).
    if _completion and not activity_data["baseRewards"].get("xpBreakdown"):
        activity_data["baseRewards"]["xp"]       = _completion["xp"]
        activity_data["baseRewards"]["xpFormID"]  = _completion["xpFormID"]
        if _completion.get("scalesWithLevel"):
            activity_data["baseRewards"]["scalesWithLevel"] = True

    # When the completion stage has both XPCT (curve) and NAM7 (flat bonus),
    # output the bonus separately so the website can show it as an extra line.
    # Skip when xpBreakdown already exists — the bonus is already accounted for
    # (or intentionally excluded as a duplicate tier entry).
    if _completion and _completion.get("xpBonus") and not activity_data["baseRewards"].get("xpBreakdown"):
        activity_data["baseRewards"]["xpBonus"] = {
            "value": _completion["xpBonus"],
            "label": _completion["xpBonusLabel"],
        }

    # Emit xpByStage only when there are 2+ distinct stages
    # Order: checkpoints (by stage number) → failure → completion (always last)
    if len(_stages_with_xp) > 1:
        _checkpoints = [s for s in _stages_with_xp if s is not _completion and not s.get("isFailure")]
        _failures    = [s for s in _stages_with_xp if s.get("isFailure")]
        _ordered     = _checkpoints + _failures + ([_completion] if _completion else [])

        # Notes for specific checkpoint stages (keyed by GMRW EDID substring)
        _CHECKPOINT_NOTES = {
            "BoSZ03_Stage200":          "Awarded when using artillery to destroy targets",
            "FFZ16_Swatter_Stage1500":  "Awarded if the Vertibot escapes before being destroyed",
            "FFZ11_Pack_Stage1500":     "Awarded if the wolf packs are not eliminated in time",
            "TW043_Stage60":            "Awarded when a defense section is cleared",
            "TW043_Stage170":           "Awarded when a defense section is cleared",
        }

        _num_checkpoints = len(_checkpoints)
        _xp_by_stage = []
        _cp_counter = 1
        for _s in _ordered:
            _is_comp = (_s is _completion)
            if _is_comp:
                _label = "Event Completion XP"
            elif _s.get("isFailure"):
                _label = "Event Failure XP"
            elif _num_checkpoints == 1:
                _label = "Checkpoint XP"
                _cp_counter += 1
            else:
                _label = f"Checkpoint {_cp_counter} XP"
                _cp_counter += 1
            _entry = {
                "stage":        _s["stage"],
                "label":        _label,
                "xp":           _s["xp"],
                "xpFormID":     _s["xpFormID"],
                "isCompletion": _is_comp,
            }
            # Attach note if EDID matches a known pattern
            _s_edid = _s.get("edid", "")
            for _nk, _nv in _CHECKPOINT_NOTES.items():
                if _nk in _s_edid:
                    _entry["note"] = _nv
                    break
            _xp_by_stage.append(_entry)
        activity_data["baseRewards"]["xpByStage"] = _xp_by_stage

    # Set xpFailed / xpSuccess for the simple success+failure JS render path
    # (renderXpExpand uses these when xpByStage is absent or has ≤1 entry)
    _failure_stages = [s for s in _stages_with_xp if s.get("isFailure")]
    _success_stages = [s for s in _stages_with_xp if not s.get("isFailure")]
    if _failure_stages:
        activity_data["baseRewards"]["xpFailed"] = _failure_stages[0]["xp"]
    if _failure_stages and len(_success_stages) == 1:
        activity_data["baseRewards"]["xpSuccess"] = _success_stages[0]["xp"]

    # Process GMRW rows (caps, legendary rank, LVLI rewards)
    _seen_plan_fids = set()
    _seen_decomposed_lvli = set()   # dedup: avoid re-processing same LVLI from different kept RIs
    for rr in gmrw_rows:
        # Caps
        caps_ref = (rr.get("NAM8_CapsGlobal") or "").strip()
        if caps_ref and not activity_data["baseRewards"]["caps"]:
            caps_fid = caps_ref.split(":")[0]
            if caps_fid in glob_vals:
                activity_data["baseRewards"]["caps"] = int(glob_vals[caps_fid])
                activity_data["baseRewards"]["capsFormID"] = caps_fid

        # Legendary Rank
        qrlr = (rr.get("QRLR_LegendaryItemRewardRank") or "").strip()
        if qrlr and qrlr not in ("0", ""):
            activity_data["baseRewards"]["legendaryItems"]["rank"] = int(qrlr)

        # RewardedItem LVLI
        rewarded = (rr.get("RewardedItem") or "").strip()
        if not rewarded:
            continue

        formid, kind = parse_ref(rewarded)
        if kind.upper() != "LVLI":
            continue

        lvli_edid = lvli_edid_by_formid.get(formid, "")
        lvli_edid_lower = lvli_edid.lower()

        # Decompose activities list (skip if already processed from another RI)
        if "rewards_activities" in lvli_edid_lower or "ra_ll_rewards" in lvli_edid_lower:
            if formid in _seen_decomposed_lvli:
                continue
            _seen_decomposed_lvli.add(formid)
            buckets = decompose_activities_lvli(formid)

            # Process caps
            if buckets["caps"]["items"]:
                for item in buckets["caps"]["items"]:
                    activity_data["baseRewards"]["caps"] = item.get("qty", 0)

            # Process legendary items — the LVLI drop rate is structural, not the actual
            # chance. Legendary items are always awarded at the rank from GMRW.
            # Don't override rank set from GMRW QRLR field.
            if buckets["legendary_items"]["items"]:
                # If GMRW didn't set rank, try to infer from the entry structure
                if not activity_data["baseRewards"]["legendaryItems"]["rank"]:
                    activity_data["baseRewards"]["legendaryItems"]["rank"] = 1
                # Legendary items are always awarded — dropRate is not from LVLI
                activity_data["baseRewards"]["legendaryItems"]["dropRate"] = None

            # Process scrip
            if buckets["scrip"]["items"]:
                qty_counts = defaultdict(float)
                for item in buckets["scrip"]["items"]:
                    qty_counts[item.get("qty", 0)] += item.get("dropRate", 0.0)

                for qty, drop_rate in sorted(qty_counts.items()):
                    activity_data["baseRewards"]["legendaryScrip"]["items"].append({
                        "qty": qty,
                        "dropRate": pct(drop_rate),
                    })

            # Process U-Mine-It Maps
            if buckets["u_mine_it_maps"]["items"]:
                for item in buckets["u_mine_it_maps"]["items"]:
                    activity_data["baseRewards"]["uMineItMaps"]["dropRate"] = pct(item.get("dropRate", 0.0))
                # Use parent-level conditions from the activities entry
                umap_conds = buckets["u_mine_it_maps"].get("conditions", [])
                if umap_conds:
                    activity_data["baseRewards"]["uMineItMaps"]["conditions"] = umap_conds
                # Include ChanceNone GLOB reference if present
                umap_glob = buckets["u_mine_it_maps"].get("chanceNoneGlob", "")
                if umap_glob:
                    activity_data["baseRewards"]["uMineItMaps"]["chanceNoneGlob"] = umap_glob

            # Calculate scrip expected value
            scrip_items = activity_data["baseRewards"]["legendaryScrip"]["items"]
            if scrip_items:
                ev = sum(s["qty"] * s["dropRate"] / 100 for s in scrip_items)
                activity_data["baseRewards"]["legendaryScrip"]["expectedValue"] = round(ev, 2)

            # Process chems
            for item in buckets["chems"]:
                activity_data["chemRewards"].append({
                    "name": item.get("name", ""),
                    "formid": item.get("formid", ""),
                    "dropRate": pct(item.get("dropRate", 0.0)),
                    "qty": item.get("qty", 1),
                    "conditions": item.get("conditions", []),
                })

            # Process regional schematics → Plan Rewards
            # Only include BOOK items (plans/recipes), not weapons/armor from deeper resolution
            if buckets["regional_schematics"] and buckets["regional_schematics"]["items"]:
                seen_plans = set()
                for item in buckets["regional_schematics"]["items"]:
                    sig = item.get("sig", "").upper()
                    name = item.get("name", "")
                    edid = item.get("edid", "")
                    # Filter: only BOOKs, or items whose EDID/name indicates a plan/recipe
                    is_book = sig == "BOOK"
                    is_plan_edid = any(kw in edid.lower() for kw in ["recipe", "plan", "schematic"]) if edid else False
                    is_plan_name = name.startswith(("Plan:", "Recipe:"))
                    if not (is_book or is_plan_edid or is_plan_name):
                        continue
                    # Dedup by formid (within regional_schematics AND globally)
                    fid = item.get("formid", "")
                    if fid in seen_plans or fid in _seen_plan_fids:
                        continue
                    seen_plans.add(fid)
                    _seen_plan_fids.add(fid)
                    activity_data["planRewards"].append({
                        "name": name,
                        "formid": fid,
                        "edid": edid,
                        "dropRate": pct(item.get("dropRate", 0.0)),
                        "qty": item.get("qty", 1),
                        "isPlan": True,
                        "conditions": simplify_conditions(item.get("conditions", [])),
                    })

            # Process progression items → Region Rewards
            if buckets["progression_items"] and buckets["progression_items"]["items"]:
                # The progression items chain goes: ProgressionItems → AllRegions_GrabBag
                # Find the GrabBag LVLI by looking at sub-entries
                prog_formid = None
                for pe in lvli_entries_by_list.get(formid, []):
                    pe_ref = (pe.get("LVLO_Reference") or "").strip()
                    if "_progressionitems" in pe_ref.lower():
                        prog_fid = pe_ref.split(":")[0]
                        # Now find the GrabBag inside the ProgressionItems LVLI
                        for sub_e in lvli_entries_by_list.get(prog_fid, []):
                            sub_ref = (sub_e.get("LVLO_Reference") or "").strip()
                            if "grabbag" in sub_ref.lower() or "allregions" in sub_ref.lower():
                                prog_formid = sub_ref.split(":")[0]
                                break
                        break

                if prog_formid:
                    region_data = resolve_region_grabbag(prog_formid, activity_region_names)
                    activity_data["regionRewards"] = region_data

        # Handle quest rewards (titles/books)
        elif "_questrewards" in lvli_edid_lower or "_ll_quest" in lvli_edid_lower:
            # Skip Monster Mash candy rank LVLIs — these are handled by the
            # dedicated Halloween Candy section and should not leak into UER.
            # Rank LVLIs (CB02_LL_Quest_Reward_Rank1_High etc.) contain the
            # candy sub-lists, so we skip both _candy and _rank patterns.
            if _is_monster_mash and ("_candy" in lvli_edid_lower or "_reward_rank" in lvli_edid_lower):
                continue
            sub_items = resolve_lvli_items_deep(formid)
            for item in sub_items:
                edid_str = item.get("edid", "")
                sig_str = item.get("sig", "").upper()
                # Try title lookup (BOOK → PLYT/CMPT)
                title_result = book_edid_to_title(edid_str) if edid_str else None
                if title_result:
                    kind_str, td = title_result
                    display_name = td.get("title", "")
                    kind_type = "player_title" if kind_str == "player" else "camp_title"
                    kind_prefix = "Player Title" if kind_str == "player" else "Camp Title"
                    # Get ChanceNone GLOB if present on the entry
                    chance_glob = (
                        lvli_entries_by_list.get(formid, [{}])[0].get("LVOG_ChanceNoneGlobal") or ""
                    ).strip()
                    chance_conds = simplify_conditions(list(item.get("conditions", [])))
                    if chance_glob:
                        glob_edid = chance_glob.split(":")[1] if ":" in chance_glob else chance_glob
                        chance_conds.append(f"ChanceNone GLOB: {glob_edid}")
                    activity_data["uniqueEventRewards"].append({
                        "name": f"{kind_prefix}: {display_name}" if display_name else item.get("name", ""),
                        "formid": item.get("formid", ""),
                        "edid": edid_str,
                        "dropRate": pct(item.get("dropRate", 0.0)) if item.get("dropRate", 0.0) < 1.0 else None,
                        "qty": item.get("qty", 1),
                        "kind": kind_type,
                        "conditions": chance_conds,
                    })
                elif sig_str == "BOOK" or "recipe" in edid_str.lower():
                    # Non-title BOOK quest reward (plan) → UER
                    activity_data["uniqueEventRewards"].append({
                        "name": item.get("name", ""),
                        "formid": item.get("formid", ""),
                        "edid": edid_str,
                        "dropRate": pct(item.get("dropRate", 0.0)) if item.get("dropRate", 0.0) < 1.0 else None,
                        "qty": item.get("qty", 1),
                        "kind": "plan",
                        "conditions": simplify_conditions(item.get("conditions", [])),
                    })
                else:
                    # Other quest reward → UER
                    activity_data["uniqueEventRewards"].append({
                        "name": item.get("name", ""),
                        "formid": item.get("formid", ""),
                        "edid": edid_str,
                        "dropRate": pct(item.get("dropRate", 0.0)) if item.get("dropRate", 0.0) < 1.0 else None,
                        "qty": item.get("qty", 1),
                        "kind": None,
                        "conditions": simplify_conditions(item.get("conditions", [])),
                        "_root": formid,  # reward_variants: which named version
                    })

        # All other LVLI - resolve to unique event rewards
        else:
            # Skip Monster Mash candy/rank LVLIs in the catch-all too
            if _is_monster_mash and ("_candy" in lvli_edid_lower or "_reward_rank" in lvli_edid_lower):
                continue
            sub_items = resolve_lvli_items_deep(formid)
            for item in sub_items:
                dr = item.get("dropRate", 0.0)
                item_name = item.get("name", "")
                # Skip items with zero/negligible drop rate
                if dr <= 0.0:
                    continue
                # Skip items whose name didn't resolve (still raw FormID hex)
                if re.fullmatch(r"[0-9A-Fa-f]{8}", item_name):
                    continue
                is_plan = item_name.startswith(("Plan:", "Recipe:"))
                activity_data["uniqueEventRewards"].append({
                    "name": item_name,
                    "formid": item.get("formid", ""),
                    "edid": item.get("edid", ""),
                    "dropRate": pct(dr) if dr < 1.0 else None,
                    "qty": item.get("qty", 1),
                    "kind": "plan" if is_plan else None,
                    "conditions": simplify_conditions(item.get("conditions", [])),
                    "_root": formid,  # reward_variants: which named version
                })
                if is_plan:
                    plan_fid = item.get("formid", "")
                    if plan_fid not in _seen_plan_fids:
                        _seen_plan_fids.add(plan_fid)
                        activity_data["planRewards"].append({
                            "name": item_name,
                            "formid": plan_fid,
                            "edid": item.get("edid", ""),
                            "dropRate": pct(dr) if dr < 1.0 else None,
                            "qty": item.get("qty", 1),
                            "isPlan": True,
                            "conditions": simplify_conditions(item.get("conditions", [])),
                        })

    # ── Build reward tree for xEdit-style display ──
    # Helper: build a tree node from a GMRW row
    def _build_tree_node_from_row(rr, seen_fids):
        """Build a reward tree node from a single GMRW row.
        Returns (node_or_None, is_scrap_bool, scrap_data_or_None)."""
        rewarded = (rr.get("RewardedItem") or "").strip()
        if not rewarded:
            return None, False, None
        formid, kind = parse_ref(rewarded)

        cond_text = (rr.get("Conditions") or "").strip()
        tier_func = (rr.get("TierConditionFunc") or "").strip()
        tier_val = (rr.get("TierConditionValue") or "").strip()

        if tier_func.lower() == "getrandompercent" and tier_val:
            try:
                gmrw_mult = max(0.0, min(1.0, float(tier_val) / 100.0))
            except (ValueError, TypeError):
                gmrw_mult = 1.0
            # GetRandomPercent is handled by the tier fields, but the Conditions
            # text may contain OTHER conditions (e.g. HasLearnedRecipe) that still
            # need to be surfaced.  Split on comma-quote boundary and process each
            # sub-condition individually, skipping GetRandomPercent.
            gmrw_conds = []
            if cond_text:
                parts = re.split(r',(?=")', cond_text)
                for part in parts:
                    part = part.strip().strip('"')
                    if not part or "GetRandomPercent" in part:
                        continue
                    result = simplify_condition(part)
                    if result and result not in gmrw_conds:
                        gmrw_conds.append(result)
        else:
            gmrw_mult = parse_randompercent_multiplier(cond_text)
            gmrw_conds = simplify_conditions([cond_text]) if cond_text else []
        gmrw_cond_display = gmrw_conds[0] if gmrw_conds else ""

        if kind.upper() == "LVLI":
            if formid in seen_fids:
                return None, False, None
            seen_fids.add(formid)
            tree_node = build_lvli_tree_node(formid)
            if tree_node and (tree_node.get("children") or tree_node.get("items")):
                tree_node["gmrwDropRate"] = round(gmrw_mult * 100, 6)
                if gmrw_conds:
                    # The renderer only reads `conditions`, so a GMRW gate such
                    # as "Only during Mutated Public Events" never reached the
                    # page. Carry it on the node itself, first in the list.
                    tree_node["gmrwConditions"] = list(gmrw_conds)
                    tree_node["conditions"] = gmrw_conds + [
                        c for c in (tree_node.get("conditions") or [])
                        if c not in gmrw_conds]
                roll_count_raw = (rr.get("RewardedItemCount") or "1").strip()
                try:
                    roll_count = int(float(roll_count_raw))
                except (ValueError, TypeError):
                    roll_count = 1
                if roll_count > 1:
                    tree_node["rollCount"] = roll_count
                # Attach the human-readable tier label (e.g. "Front Brahmin Survived")
                # derived from the XP GLOB name for this reward index.  Used by the
                # JS lvliCategoryBlurb to append condition notes to Legendary blurbs.
                ri = int(rr.get("RewardIndex") or 0)
                tier_lbl = _ri_to_tier_label.get(ri)
                if tier_lbl:
                    tree_node["tierLabel"] = tier_lbl
                return tree_node, False, None
        else:
            item_edid = rewarded.split(":")[1] if rewarded.count(":") >= 2 else ""
            is_loose_scrap = (
                "_scrap" in item_edid.lower()
                or item_edid.lower().startswith("bulk_")
            )
            name = resolve_name_for_formid(formid)
            qty_raw = (rr.get("RewardedItemCount") or "1").strip()
            try:
                qty = int(float(qty_raw))
            except (ValueError, TypeError):
                qty = 1

            node_data = {
                "formid": formid,
                "name": name or formid,
                "qty": qty,
                "dropRate": round(gmrw_mult * 100, 6),
                "conditions": list(gmrw_conds),
                "edid": item_edid,
                "sig": kind.upper(),
            }
            # Tag ARMO and BOOK items with tradeable/unsellable flags from keyword data
            _kind_upper = kind.upper()
            _fid_lower = formid.strip().lower()
            if _kind_upper == "ARMO":
                if _fid_lower in _armo_non_tradable_fids:
                    node_data["tradeable"] = False
                if _fid_lower in _armo_unsellable_fids:
                    node_data["unsellable"] = True
            elif _kind_upper == "BOOK":
                if _fid_lower in _book_non_tradable_fids:
                    node_data["tradeable"] = False
                if _fid_lower in _book_unsellable_fids:
                    node_data["unsellable"] = True
            if is_loose_scrap:
                return None, True, node_data
            else:
                node_data["type"] = "leaf"
                return node_data, False, None
        return None, False, None

    reward_tree = []
    _loose_scrap_items = []

    # ── Tier-split tree building ──
    # When we have 2+ reward tiers (e.g. Minimal vs Full), build separate
    # tree node lists per tier. Standard nodes (Activity Rewards etc.) stay
    # top-level; unique nodes get wrapped in tier sub-expands.
    # Only create tier wrappers for contribution-level splits (e.g. Minimal/Full),
    # NOT for generic sequential stage tiers (Tier 0, Tier 1, ...).
    # Detect contribution-level tiers by checking if ANY tier label contains
    # a meaningful contribution word (from _label_from_xp_glob output).
    _CONTRIBUTION_WORDS = {"Minimal", "Full", "Partial", "Complete", "Failed", "Success"}
    _is_contribution_split = _has_tier_split and _did_location_dedup and any(
        any(w in label for w in _CONTRIBUTION_WORDS)
        for label in _ri_to_tier_label.values()
    )
    if _is_contribution_split and len(_kept_ris) > 1:
        # Build per-tier: each tier gets its OWN seen_fids so shared LVLIs
        # (like Schematics) appear in each tier that awards them.
        _tier_trees = {}   # ri → [nodes]
        _tier_scrap = {}   # ri → [scrap_items]
        _standard_nodes = []
        _standard_seen = set()
        _standard_scrap = []

        for ri in sorted(_kept_ris):
            tier_rows = [rr for rr in gmrw_rows if int(rr.get("RewardIndex") or 0) == ri]
            tier_seen = set()
            tier_nodes = []
            tier_scrap_items = []

            for rr in tier_rows:
                node, is_scrap, scrap_data = _build_tree_node_from_row(rr, tier_seen)
                if node:
                    tier_nodes.append(node)
                elif is_scrap and scrap_data:
                    key = (scrap_data["formid"], scrap_data["qty"])
                    existing = next((x for x in tier_scrap_items if (x["formid"], x["qty"]) == key), None)
                    if existing:
                        existing["dropRate"] = round(existing["dropRate"] + scrap_data["dropRate"], 6)
                    else:
                        tier_scrap_items.append(scrap_data)

            _tier_trees[ri] = tier_nodes
            _tier_scrap[ri] = tier_scrap_items

        # Classify standard vs unique nodes per tier, then wrap unique ones.
        # Standard regex (same as below, defined here for reuse)
        _STD_RE = re.compile(
            r'(?xi)'
            r'  ^Activity\s+Rewards?$'
            r'| ^Enclave\s+Activity\s+Rewards?$'
            r'| ^Junk\s+&\s+Scrap\s+Rewards?$'
            r'| ^Legendary'
            r'| ^Enclave\s+Urban\s+Scout'
            r'| ^Enclave\s+Plasma\s+Gun'
            r'| ^Mutated\s+Events?\s+Rewards?$'
            r'| ^Public\s+Event\s+Rewards?$'
            r'| ^U-Mine-It'
        )

        # -- Lift LVLIs shared across ALL tiers out as sibling unique rewards --
        # When a leveled list is awarded by every contribution-level tier
        # (e.g. the Power Plant Schematic LVLI rolled in both Minimal and Full),
        # it does not belong inside any single tier wrapper - it should sit
        # alongside the tiers as a shared unique reward so the page renders
        # it once instead of duplicating it under each tier.
        _lvli_tier_membership = {}   # formid -> set(ri) of tiers containing it as a unique LVLI
        for _ri in _kept_ris:
            for _n in _tier_trees.get(_ri, []):
                if _n.get("type") == "leaf":
                    continue
                _label_chk = _n.get("label", "")
                if bool(_STD_RE.search(_label_chk)):
                    continue
                _fid_chk = _n.get("formid") or ""
                if _fid_chk:
                    _lvli_tier_membership.setdefault(_fid_chk, set()).add(_ri)

        _kept_ri_set = set(_kept_ris)
        _shared_lvli_fids = {
            _fid for _fid, _ris in _lvli_tier_membership.items()
            if len(_ris) >= 2 and _ris == _kept_ri_set
        }

        _shared_unique_nodes = []
        _shared_lifted = set()
        for _fid in sorted(_shared_lvli_fids):
            for _ri in sorted(_kept_ris):
                if _fid in _shared_lifted:
                    break
                for _n in _tier_trees.get(_ri, []):
                    if _n.get("formid") == _fid:
                        _n["isUniqueReward"] = True
                        _shared_unique_nodes.append(_n)
                        _shared_lifted.add(_fid)
                        break
            for _ri in _kept_ris:
                _tier_trees[_ri] = [
                    _n for _n in _tier_trees.get(_ri, [])
                    if _n.get("formid") != _fid
                ]

        if _shared_unique_nodes:
            reward_tree.extend(_shared_unique_nodes)

        for ri in sorted(_kept_ris):
            tier_label = _ri_to_tier_label.get(ri, f"Tier {ri}")
            unique_children = []
            for node in _tier_trees[ri]:
                label = node.get("label", "")
                is_standard = bool(_STD_RE.search(label)) if node.get("type") != "leaf" else False
                if is_standard:
                    # Add standard nodes to top-level (dedup across tiers)
                    fid = node.get("formid", "")
                    if fid and fid not in _standard_seen:
                        _standard_seen.add(fid)
                        _standard_nodes.append(node)
                else:
                    node["isUniqueReward"] = True
                    unique_children.append(node)

            # Add tier scrap as grouped node inside unique children
            if _tier_scrap[ri]:
                unique_children.append({
                    "type": "lvli",
                    "formid": "",
                    "edid": f"_synthetic_scrap_rewards_tier{ri}",
                    "label": "Junk & Scrap",
                    "useAll": True,
                    "items": _tier_scrap[ri],
                    "entryRate": 100.0,
                    "conditions": [],
                })

            # Create tier wrapper node
            if unique_children:
                tier_wrapper = {
                    "type": "lvli",
                    "formid": "",
                    "edid": f"_synthetic_tier_{ri}",
                    "label": f"{tier_label} Rewards",
                    "useAll": True,
                    "isTierWrapper": True,
                    "isUniqueReward": True,
                    "children": unique_children,
                    "items": [],
                    "entryRate": 100.0,
                    "conditions": [],
                }
                reward_tree.append(tier_wrapper)

        # Add standard nodes at top level
        reward_tree.extend(_standard_nodes)

        # Merge standard scrap across tiers (shouldn't happen often, but be safe)
        for ri in sorted(_kept_ris):
            for scrap in _tier_scrap.get(ri, []):
                # Standard scrap already handled inside tier wrappers
                pass

    else:
        # ── Normal (single-tier) tree building ──
        seen_lvli_tree = set()
        for rr in gmrw_rows:
            node, is_scrap, scrap_data = _build_tree_node_from_row(rr, seen_lvli_tree)
            if node:
                reward_tree.append(node)
            elif is_scrap and scrap_data:
                key = (scrap_data["formid"], scrap_data["qty"])
                existing = next((x for x in _loose_scrap_items if (x["formid"], x["qty"]) == key), None)
                if existing:
                    existing["dropRate"] = round(existing["dropRate"] + scrap_data["dropRate"], 6)
                else:
                    _loose_scrap_items.append(scrap_data)

    # ── Emit grouped Junk & Scrap Rewards node if any loose scrap/bulk items were found ──
    if _loose_scrap_items:
        reward_tree.append({
            "type": "lvli",
            "formid": "",
            "edid": "_synthetic_scrap_rewards",
            "label": "Junk & Scrap",
            "useAll": True,
            "items": _loose_scrap_items,
            "entryRate": 100.0,
            "conditions": [],
        })

    # ── Inject missing Chem rewards into the Activity Rewards tree node ──
    # Some LVLI entries (e.g. LL_Chems_Stimpak) have incomplete TSV exports and
    # resolve to empty tree nodes.  If we have chemRewards data, inject them as
    # items into the Activity Rewards tree node so they appear on the page.
    if activity_data["chemRewards"]:
        for tree_node in reward_tree:
            if tree_node.get("edid", "") == "RA_LL_Rewards_Activities" and tree_node.get("useAll"):
                # Check if chems are already present
                child_edids = {c.get("edid", "").lower() for c in tree_node.get("children", [])}
                has_chems = any("ll_chems" in e or "chems_stimpak" in e for e in child_edids)
                if not has_chems:
                    chem_items = []
                    for cr in activity_data["chemRewards"]:
                        chem_items.append({
                            "formid": cr.get("formid", ""),
                            "edid": "",
                            "name": cr.get("name", ""),
                            "qty": cr.get("qty", 1),
                            "sig": "ALCH",
                            "dropRate": 100.0,
                        })
                    if chem_items:
                        chem_node = {
                            "type": "lvli",
                            "formid": "0052B10C",
                            "edid": "LL_Chems_Stimpak",
                            "label": "Chems",
                            "useAll": False,
                            "items": chem_items,
                            "entryRate": 100.0,
                            "conditions": simplify_conditions(
                                [c for cr in activity_data["chemRewards"] for c in cr.get("conditions", [])]
                            ),
                        }
                        tree_node["children"].append(chem_node)
                break

    activity_data["rewardTree"] = reward_tree

    # ── Repair: rebuild any LVLI tree nodes that lost children during build ──
    # Some pick-one LVLI nodes (e.g. T-51b Power Armor) sporadically lose
    # children during the full build despite correct TSV data.  Walk the tree
    # and, for any LVLI node whose TSV entry count exceeds its child count,
    # rebuild the missing children via build_lvli_tree_node on each sub-LVLI.
    def _repair_missing_children(node):
        if not node or node.get("type") == "leaf":
            return
        fid = node.get("formid", "")
        children = node.get("children", [])
        if fid and fid in lvli_entries_by_list:
            expected_sub_lvlis = []
            for entry in lvli_entries_by_list[fid]:
                idx = entry.get("EntryIndex")
                math = lvli_math_by_entry.get((fid, idx))
                if math:
                    sub = (math.get("SubLVLI_FormID") or "").strip()
                    if sub:
                        expected_sub_lvlis.append(sub)
            existing_fids = {c.get("formid", "") for c in children}
            missing = [s for s in expected_sub_lvlis if s not in existing_fids]
            if missing and len(children) < len(expected_sub_lvlis):
                for sub_fid in missing:
                    sub_node = build_lvli_tree_node(sub_fid)
                    if sub_node and (sub_node.get("children") or sub_node.get("items")):
                        sub_node["entryRate"] = 100.0
                        sub_node["isUniqueReward"] = node.get("isUniqueReward", False)
                        children.append(sub_node)
                if "children" not in node:
                    node["children"] = children
        for child in node.get("children", []):
            _repair_missing_children(child)

    for tree_node in reward_tree:
        _repair_missing_children(tree_node)

    # ── Tag tree nodes as unique or standard ──────────────────────────────
    # "Standard" top-level nodes (Activity Rewards, Scrap, Legendary, etc.)
    # keep their own expand on the page.  Everything else is tagged as
    # isUniqueReward=True so the JS renderer can merge them into a single
    # "Unique Activity Rewards" expand.
    _STANDARD_TREE_RE = re.compile(
        r'(?xi)'
        r'  ^Activity\s+Rewards?$'
        r'| ^Enclave\s+Activity\s+Rewards?$'
        r'| ^Junk\s+&\s+Scrap\s+Rewards?$'
        r'| ^Legendary'
        r'| ^Enclave\s+Urban\s+Scout'
        r'| ^Enclave\s+Plasma\s+Gun'
        r'| ^Mutated\s+Events?\s+Rewards?$'
        r'| ^Public\s+Event\s+Rewards?$'
        r'| ^U-Mine-It'
        r'| ^Loot\s+Recipes'
    )
    for node in reward_tree:
        if node.get("type") == "leaf":
            node["isUniqueReward"] = True
        else:
            label = node.get("label", "")
            node["isUniqueReward"] = not bool(_STANDARD_TREE_RE.search(label))

    # Attach modSlots to WEAP/ARMO items inside unique rewardTree nodes.
    # _is_unique_lvli only catches named legendaries; this catches everything
    # in nodes marked isUniqueReward=True.
    def _attach_modslots_to_tree(node, parent_edid=""):
        if not node or not node.get("isUniqueReward"):
            return
        node_edid = node.get("edid", "") or parent_edid
        for item in node.get("items", []):
            if "modSlots" in item:
                # Already attached — still filter junk and extract custom name + OMOD description
                cleaned, custom_prefix, custom_desc = _filter_and_clean_modslots(item["modSlots"], item.get("name"))
                if cleaned:
                    item["modSlots"] = cleaned
                else:
                    del item["modSlots"]
                if custom_prefix:
                    item["name"] = _apply_custom_prefix(item.get("name", ""), custom_prefix)
                    item["customModName"] = custom_prefix
                    desc = custom_desc or _CUSTOM_MOD_DESC_OVERRIDES.get(custom_prefix.lower())
                    if desc:
                        item["customModDescription"] = desc
                continue
            fid = item.get("formid", "")
            sig = (item.get("sig") or "").upper()
            # Only attach modSlots via variant match — no fallback.
            # Generic base weapon LVLIs (e.g. LL_Weapon_Ranged_10mmSMG) drop
            # the default combo and should NOT show named variant breakdowns.
            resolved = _resolve_variant_modslots(fid, sig, node_edid,
                                                  fallback=False)
            if resolved:
                raw_slots = [{"label": s["label"], "value": s["value"], "omod_fid": s.get("omod_fid", "")} for s in resolved]
                cleaned, custom_prefix, custom_desc = _filter_and_clean_modslots(raw_slots, item.get("name"))
                if cleaned:
                    item["modSlots"] = cleaned
                if custom_prefix:
                    item["name"] = _apply_custom_prefix(item.get("name", ""), custom_prefix)
                    item["customModName"] = custom_prefix
                    desc = custom_desc or _CUSTOM_MOD_DESC_OVERRIDES.get(custom_prefix.lower())
                    if desc:
                        item["customModDescription"] = desc
        for child in node.get("children", []):
            child["isUniqueReward"] = True
            _attach_modslots_to_tree(child, child.get("edid", "") or node_edid)

    for node in reward_tree:
        _attach_modslots_to_tree(node)

    # Sort plan rewards alphabetically
    activity_data["planRewards"].sort(key=lambda x: (x.get("name") or "").lower())

    # Attach weapon/armour mod-slot breakdowns (from ObjectTemplate TSVs)
    for uer_item in activity_data["uniqueEventRewards"]:
        fid = uer_item.get("formid", "")
        if not fid:
            continue
        sig = (uer_item.get("sig") or "").upper()
        item_edid = uer_item.get("edid", "")
        # The list that holds the base record names the version (Invaders from
        # Beyond drops the Alien Blaster through ..._AlienBlaster_TheVATSUnknown,
        # not Zeta's Revenge). See src/reward_variants.py.
        named = _named_version_slots(uer_item.pop("_root", ""), fid, uer_item.get("name", ""))
        slots = named[0] if named else _resolve_variant_modslots(fid, sig, item_edid)
        if not slots:
            # Fallback to generic best
            if fid in weap_mod_slots_by_formid:
                slots = weap_mod_slots_by_formid[fid]
            elif fid in armo_mod_slots_by_formid:
                slots = armo_mod_slots_by_formid[fid]
        if slots:
            # Strip includeIndex, filter junk mods, extract custom name prefix + OMOD description
            raw_slots = [{"label": s["label"], "value": s["value"], "omod_fid": s.get("omod_fid", "")} for s in slots]
            cleaned, custom_prefix, custom_desc = _filter_and_clean_modslots(raw_slots, uer_item.get("name"))
            if named and named[1]:
                custom_prefix = named[1]   # the version's own name
            if cleaned:
                uer_item["modSlots"] = cleaned
            # Prepend custom name to item display name (e.g. "Ski Sword" → "Black Diamond Ski Sword")
            if custom_prefix:
                uer_item["name"] = _apply_custom_prefix(uer_item.get("name", ""), custom_prefix)
                uer_item["customModName"] = custom_prefix
                desc = custom_desc or _CUSTOM_MOD_DESC_OVERRIDES.get(custom_prefix.lower())
                if desc:
                    uer_item["customModDescription"] = desc

    for uer_item in activity_data["uniqueEventRewards"]:
        uer_item.pop("_root", None)

    # Sort unique event rewards: titles first, then others
    def _uer_sort_key(item):
        kind = item.get("kind") or ""
        is_title = "title" in kind
        return (0 if is_title else 1, (item.get("name") or "").lower())
    activity_data["uniqueEventRewards"].sort(key=_uer_sort_key)

    # ── S.M.A.R.T. Machine Rewards (Monster Mash vending machine) ────────────
    # Detect Monster Mash by quest EDID, then resolve each vending LVLI and
    # group them by EDID suffix.  Item lists are fully generative from the TSV.
    _quest_edid = ""
    if gmrw_rows:
        _quest_parent = (gmrw_rows[0].get("ParentQuestLink") or "").strip()
        _quest_edid = _quest_parent.split(":")[1] if ":" in _quest_parent else ""

    _is_monster_mash = "CB02_MonsterMash" in _quest_edid
    _SMART_COST_MAP = {
        "SmallToy":   50,
        "MediumToy":  75,
        "LargeToy":   125,
        "Surprise1":  400,
        "Surprise2":  800,
    }
    _SMART_TITLE_MAP = {
        "SmallToy":   "Small Toy",
        "MediumToy":  "Medium Toy",
        "LargeToy":   "Large Toy",
        "Surprise1":  "Surprise Gift",
        "Surprise2":  "Mystery Gift",
    }
    _SMART_ORDER = ["SmallToy", "MediumToy", "LargeToy", "Surprise1", "Surprise2"]

    smart_categories = []
    if _is_monster_mash:
        for suffix in _SMART_ORDER:
            vend_edid = f"CB02_LL_VendingList_{suffix}"
            # Find formid for this EDID
            vend_fid = None
            for fid, edid in lvli_edid_by_formid.items():
                if edid == vend_edid:
                    vend_fid = fid
                    break
            if not vend_fid:
                continue

            # Use resolve_lvli_items_deep to fully flatten all sub-LVLIs
            flat_items = resolve_lvli_items_deep(vend_fid)
            if not flat_items:
                continue

            # Known ammo display names
            _AMMO_DISPLAY = {
                "Ammo10mm":             "10mm Round",
                "Ammo2mmEC":            "2mm Electromagnetic Cartridge",
                "Ammo308Caliber":       ".308 Round",
                "Ammo38Caliber":        ".38 Round",
                "Ammo44":               ".44 Round",
                "Ammo45Caliber":        ".45 Round",
                "Ammo50Caliber":        ".50 Round",
                "Ammo50CaliberBall":    ".50 Caliber Ball",
                "Ammo556":              "5.56 Round",
                "Ammo5mm":              "5mm Round",
                "AmmoRRSpike":          "Railway Spike",
            }
            def _clean_smart_name(name, sig, edid="", formid=""):
                """Normalise item names for S.M.A.R.T. machine display."""
                if edid in _AMMO_DISPLAY:
                    return _AMMO_DISPLAY[edid]
                if sig.upper() == "AMMO" or name.lower().startswith("ammo"):
                    n = re.sub(r"^Ammo\s*", "", name)
                    n = re.sub(r"([a-z])([A-Z])", r"\1 \2", n)
                    return n.strip()
                return name

            _smart_by_name = {}
            for it in flat_items:
                dr = it.get("dropRate", 0.0)
                if dr <= 0.0:
                    continue
                item_name = it.get("name", "")
                if re.fullmatch(r"[0-9A-Fa-f]{8}", item_name):
                    continue
                raw_conds = simplify_conditions(it.get("conditions", []))
                qty = it.get("qty", 1)
                item_name = _clean_smart_name(item_name, it.get("sig", ""), it.get("edid", ""), it.get("formid", ""))
                if item_name not in _smart_by_name:
                    _grp_entry = {
                        "formid": it.get("formid", ""),
                        "name": item_name,
                        "qtys": [qty],
                        "sig": it.get("sig", ""),
                        "dropRate": dr,
                        "conds_list": [raw_conds],
                    }
                    # Propagate keyword flags
                    if "tradeable" in it:
                        _grp_entry["tradeable"] = it["tradeable"]
                    if "unsellable" in it:
                        _grp_entry["unsellable"] = it["unsellable"]
                    _smart_by_name[item_name] = _grp_entry
                else:
                    grp = _smart_by_name[item_name]
                    grp["dropRate"] += dr
                    grp["qtys"].append(qty)
                    grp["conds_list"].append(raw_conds)

            vend_items = []
            for grp in _smart_by_name.values():
                qtys = sorted(set(grp["qtys"]))
                if len(qtys) == 1:
                    qty_val = qtys[0]
                else:
                    qty_val = f"{qtys[0]}\u2013{qtys[-1]}"

                # Merge conditions: extract minimum player level
                all_conds = grp["conds_list"]
                _has_unconditional = any(
                    not any("level" in c.lower() for c in cl) for cl in all_conds
                )
                merged_conds = []
                if not _has_unconditional:
                    _min_lvl = None
                    for cl in all_conds:
                        for c in cl:
                            m = re.search(r"level (\d+)\+", c, re.IGNORECASE)
                            if m:
                                lvl = int(m.group(1))
                                if _min_lvl is None or lvl < _min_lvl:
                                    _min_lvl = lvl
                    if _min_lvl and _min_lvl > 1:
                        merged_conds.append(f"Requires player level {_min_lvl}+")

                _vend_item = {
                    "formid": grp["formid"],
                    "name": grp["name"],
                    "qty": qty_val,
                    "sig": grp["sig"],
                    "dropRate": pct(grp["dropRate"]),
                    "conditions": merged_conds if merged_conds else None,
                }
                # Propagate keyword flags from grouped data
                if "tradeable" in grp:
                    _vend_item["tradeable"] = grp["tradeable"]
                if "unsellable" in grp:
                    _vend_item["unsellable"] = grp["unsellable"]
                vend_items.append(_vend_item)

            if not vend_items:
                continue

            smart_categories.append({
                "title": _SMART_TITLE_MAP.get(suffix, suffix),
                "cost": _SMART_COST_MAP.get(suffix, 0),
                "formid": vend_fid,
                "edid": vend_edid,
                "itemCount": len(vend_items),
                "items": sorted(vend_items, key=lambda x: x["name"].lower()),
            })

    if smart_categories:
        activity_data["smartMachine"] = smart_categories

    # Surface location-dedup info so the caller can filter its own gmrw_rows
    # to avoid tripled pools/freeRewards.
    if _did_location_dedup:
        activity_data["_kept_ris"] = list(_kept_ris)

    return activity_data

# --------------------------------------------------
# Index: CURV / XP at level 50
# --------------------------------------------------

curv_by_formid = {}
for r in CURV:
    fid = pick(r, "CURV_FormID", "FormID")
    if fid: curv_by_formid[fid] = {"formid": fid, "edid": pick(r, "CURV_EDID", "EDID")}

_curv_pts = defaultdict(list)
for r in CURV_POINTS:
    fid = pick(r, "CURV_FormID", "FormID")
    try: _curv_pts[fid].append((float(r.get("X") or 0), float(r.get("Y") or 0)))
    except (ValueError, TypeError): pass

# Build LVLI → CURV mapping from the CURV main TSV (non-POINTS file).
# Each row lists a CURV FormID and which LVLIs reference it (Ref1..RefN).
_lvli_to_curv = {}
try:
    _curv_main_candidates = glob.glob(str(_REPO_ROOT / "tsv" / "CURV_Export_*.tsv"))
    _curv_main_files = [f for f in _curv_main_candidates if "_POINTS" not in f]
    if _curv_main_files:
        _curv_main_files.sort(key=lambda x: (_filename_date_key(x), os.path.basename(x)))
        with open(_curv_main_files[-1], encoding="utf-8-sig", newline="") as _cf:
            for _line in _cf:
                _parts = _line.strip().split("\t")
                if len(_parts) < 6:
                    continue
                _curv_fid = _parts[0].strip()
                if not re.fullmatch(r"[0-9A-Fa-f]{8}", _curv_fid):
                    continue
                for _ref in _parts[5:]:
                    _ref = _ref.strip()
                    if not _ref:
                        continue
                    _lvli_fid = _ref.split(":")[0]
                    if re.fullmatch(r"[0-9A-Fa-f]{8}", _lvli_fid):
                        _lvli_to_curv[_lvli_fid] = _curv_fid
except (FileNotFoundError, UnicodeDecodeError):
    pass

# ---------------------------------------------------------------------------
# Rng76 Resolver — wraps the builder's already-loaded GLOB/CURV data so we
# can delegate ChanceNone and GRP-threshold math to the centralised engine.
# ---------------------------------------------------------------------------
_resolver = None

def _get_resolver():
    """Lazy-create an Rng76Resolver backed by the builder's own data."""
    global _resolver
    if _resolver is not None:
        return _resolver

    _rng_globs = GlobIndex()
    _rng_globs.vals = dict(glob_vals)        # already includes KNOWN_GLOB_VALS

    _rng_curvs = CurvIndex()
    _rng_curvs.points = dict(_curv_pts)      # formid → [(x,y), ...]
    _rng_curvs.lvli_to_curv = dict(_lvli_to_curv)

    # LvliIndex and ItemNameIndex aren't needed for ChanceNone / GRP math,
    # but the Rng76Resolver constructor requires them — pass empty instances.
    _rng_lvli  = LvliIndex()
    _rng_names = ItemNameIndex()

    _resolver = Rng76Resolver(_rng_lvli, _rng_globs, _rng_names, _rng_curvs)
    return _resolver

def xp_at_level(curv_ref, level=50):
    fid = curv_ref.split(":")[0] if ":" in curv_ref else curv_ref
    pts = _curv_pts.get(fid)
    if not pts: return None
    return int(sorted(pts, key=lambda p: abs(p[0] - level))[0][1])

# --------------------------------------------------
# Index: PLYT / CMPT
# --------------------------------------------------

plyt_by_edid = {}
for r in PLYT:
    edid = pick(r, "EDID - Editor ID", "EDID")
    if edid:
        plyt_by_edid[edid] = {
            "title":    pick(r, "ANAM - Male Title", "ANAM"),
            "isPrefix": str(pick(r, "PTPR - Is Prefix", "PTPR")).lower() == "true",
            "isSuffix": str(pick(r, "PTSU - Is Suffix", "PTSU")).lower() == "true",
        }

cmpt_by_edid = {}
for r in CMPT:
    edid = pick(r, "EDID")
    if edid:
        cmpt_by_edid[edid] = {
            "title":    pick(r, "ANAM - Title", "ANAM"),
            "isPrefix": str(pick(r, "PTPR - Is Prefix", "PTPR")).lower() == "true",
            "isSuffix": str(pick(r, "PTSU - Is Suffix", "PTSU")).lower() == "true",
        }

def book_edid_to_title(book_edid):
    # Remove _Recipe_ from BOOK EDID to match PLYT/CMPT EDIDs
    base = book_edid.replace("_Recipe_", "_")
    # Try PLYT (player titles): "PlayerTitle_Prefix_X" → "PlayerTitles_Prefix_X"
    s = base.replace("Title_", "Titles_")
    if s in plyt_by_edid: return ("player", plyt_by_edid[s])
    # Try CMPT (camp titles): "CampTitle_Prefix_X" → "CAMPTitles_Prefix_X"
    # Handle case variations: CampTitle_, CAMPTitle_, camptitle_
    s2 = re.sub(r"(?i)CampTitle_", "CAMPTitles_", base)
    if s2 in cmpt_by_edid: return ("camp", cmpt_by_edid[s2])
    # Also try just replacing Title_ → Titles_ on the base (handles CampTitle_ → CampTitles_)
    s3 = base.replace("Title_", "Titles_")
    # Normalize case: try upper-casing CAMP prefix
    s3 = re.sub(r"(?i)^camptitles_", "CAMPTitles_", s3)
    if s3 in cmpt_by_edid: return ("camp", cmpt_by_edid[s3])
    return None

# --------------------------------------------------
# LVLI pool classification
# --------------------------------------------------

KNOWN_FIDS = {
    "0000000F": ("Caps",             "caps"),
    "005652F9": ("Legendary Module", "legendary_modules"),
    "005A5443": ("Treasury Note",    "treasury_notes"),
    "007FDC33": ("Improved Bait",    "improved_bait"),
    "003F7410": ("Legendary Scrip",  "legendary_scrip"),
    "0072D4FC": ("Bobblehead Crate", "bobblehead"),
}
FLUX_EDIDS = {
    "c_NukeFlora_Blue_scrap", "c_NukeFlora_Orange_scrap",
    "c_NukeFlora_Purple_scrap", "c_NukeFlora_Red_scrap", "c_NukeFlora_Yellow_scrap",
}
POOL_TYPE_ORDER = [
    "caps", "chems", "improved_bait", "legendary_item", "legendary_modules",
    "legendary_scrip", "treasury_notes", "bobblehead", "treasure_maps",
    "flux", "player_title", "camp_title",
]

def classify_item_ref(ref_str):
    if not ref_str: return None
    parts = ref_str.split(":")
    fid   = parts[0]
    edid  = parts[1] if len(parts) > 1 else ""
    sig   = parts[-1] if len(parts) > 2 else ""
    if fid in KNOWN_FIDS: return KNOWN_FIDS[fid]
    if sig.upper() == "LGDI": return ("Legendary Item", "legendary_item")
    if edid in FLUX_EDIDS: return ("Flux", "flux")
    if "TreasuryNote" in edid or "Treasury_Note" in edid: return ("Treasury Note", "treasury_notes")
    if "LegendaryModule" in edid: return ("Legendary Module", "legendary_modules")
    if "Stimpak" in edid or edid.lower().startswith("ll_chems"): return ("Chems", "chems")
    if "Map" in edid and ("Lucky" in edid or "mtrz" in edid.lower()): return ("Treasure Map", "treasure_maps")
    if "PlayerTitle" in edid and "Recipe" in edid:
        result = book_edid_to_title(edid)
        if result: return (result[1]["title"], "player_title")
    if "CAMPTitle" in edid and "Recipe" in edid:
        result = book_edid_to_title(edid)
        if result: return (result[1]["title"], "camp_title")
    return None

def classify_pool(lvli_fid):
    types_seen  = {}
    titles      = []
    titles_seen = set()

    def _walk(fid, depth=0, seen=None):
        if seen is None: seen = set()
        if fid in seen or depth > 6: return
        seen.add(fid)
        for entry in lvli_entries_by_list.get(fid, []):
            ref = (entry.get("LVLO_Reference") or "").strip()
            if not ref: continue
            parts    = ref.split(":")
            ref_fid  = parts[0]
            ref_type = parts[-1].upper() if len(parts) > 1 else ""
            if ref_type == "LVLI":
                _walk(ref_fid, depth + 1, seen.copy())
            else:
                c = classify_item_ref(ref)
                if not c: continue
                label, tkey = c
                if tkey not in types_seen:
                    types_seen[tkey] = "Player Title" if tkey == "player_title" else \
                                       "Camp Title"   if tkey == "camp_title"   else label
                if tkey in ("player_title", "camp_title"):
                    edid = parts[1] if len(parts) > 1 else ""
                    if edid and edid not in titles_seen:
                        result = book_edid_to_title(edid)
                        if result:
                            titles_seen.add(edid)
                            kind, td = result
                            titles.append({
                                "title":    td["title"],
                                "kind":     kind,
                                "isPrefix": td["isPrefix"],
                                "isSuffix": td["isSuffix"],
                            })

    _walk(lvli_fid)
    pool_types = []
    for key in POOL_TYPE_ORDER:
        if key in types_seen:
            pool_types.append({"type": key, "label": types_seen[key]})
    for key, label in types_seen.items():
        if not any(p["type"] == key for p in pool_types):
            pool_types.append({"type": key, "label": label})
    return pool_types, titles

# --------------------------------------------------
# Index: GMRW
# --------------------------------------------------

def _gmrw_quest_backrefs(r):
    """QUEST FormIDs listed in this GMRW row's Ref1..RefN back-reference columns."""
    out = []
    for i in range(1, 21):
        ref = (r.get(f"Ref{i}") or "").strip()
        if not ref:
            continue
        if ":QUST" not in ref.upper():
            continue
        fid = ref.split(":")[0].strip()
        if fid and fid not in out:
            out.append(fid)
    return out


gmrw_rows_by_id     = defaultdict(list)
gmrw_rows_by_parent = defaultdict(list)

_GMRW_SKIP_RE = re.compile(r'^(zzz_|ZZZ_|CUT_|POST_|DEL_|P62_)', re.IGNORECASE)

for r in GMRW:
    edid = (r.get("EDID") or "").strip()
    if _GMRW_SKIP_RE.match(edid) or plan_sources.is_cut_content(edid):
        continue
    gmrw_fid   = pick(r, "FormID", "GMRW_FormID")
    parent_ref = (r.get("ParentQuestLink") or "").strip()
    parent_fid = parent_ref.split(":")[0] if ":" in parent_ref else parent_ref
    # A GMRW's Ref1..RefN back-references are written by the QUEST records that
    # actually award it, so they are authoritative. ParentQuestLink is wrong on
    # a handful of records (Burn_E01_QuestReward_GearinUp points at
    # Storm_RegionBoss / Neurological Warfare; QuestReward_E09D_MostWanted_Stage230
    # points at Test Your Metal) and empty on others (Burn_E02_QuestReward_Sinkhole).
    # When back-refs exist and disagree, drop the bogus parent so the reward does
    # not leak onto the wrong event page.
    _brefs = _gmrw_quest_backrefs(r)
    if _brefs and parent_fid and parent_fid not in _brefs:
        parent_fid = ""
    if gmrw_fid: gmrw_rows_by_id[gmrw_fid].append(r)
    if parent_fid: gmrw_rows_by_parent[parent_fid].append(r)

# Index every GMRW under the quests that actually reference it. This is what
# makes orphaned records (no ParentQuestLink) and mis-parented ones reachable
# from the correct event, and it is why CROSS_QUEST_GMRW is now belt-and-braces
# rather than the only route.
gmrw_rows_by_backref = defaultdict(list)
for _r in GMRW:
    for _qfid in _gmrw_quest_backrefs(_r):
        gmrw_rows_by_backref[_qfid].append(_r)


def get_gmrw_rows_for_quest(q):
    qid  = pick(q, "QUEST_FormID", "FormID")
    seen_fids = set()   # tracks GMRW FormIDs already pulled via a source
    all_rows = []
    # 1) GMRW rows parented directly to this quest — add ALL rows (multiple per FormID)
    parent_rows = gmrw_rows_by_parent.get(qid, [])
    all_rows.extend(parent_rows)
    for r in parent_rows:
        seen_fids.add((r.get("FormID") or "").strip())
    # 2) Legacy fallback: GMRWRef0-9 on QUEST row
    for i in range(10):
        ref = q.get(f"GMRWRef{i}")
        if not ref: continue
        gmrw_fid = ref.split(":")[0] if ":" in ref else ref
        if gmrw_fid in seen_fids: continue
        seen_fids.add(gmrw_fid)
        all_rows.extend(gmrw_rows_by_id.get(gmrw_fid, []))
    # 3) Cross-quest mapping: some events have GMRW rewards parented to a different quest
    cross_gmrw_fids = CROSS_QUEST_GMRW.get(qid, [])
    for gmrw_fid in cross_gmrw_fids:
        if gmrw_fid in seen_fids: continue
        seen_fids.add(gmrw_fid)
        all_rows.extend(gmrw_rows_by_id.get(gmrw_fid, []))
    # 4) Back-reference pass: GMRW rows whose own Ref1..RefN name this quest.
    #    This used to be gated behind `if not all_rows`, which made it dead for
    #    any quest that already had one unrelated GMRW (e.g. Gearing Up's emote
    #    reward masked its real reward lists). It also read Ref columns that
    #    read_tsv had already stripped, so it never matched anything at all.
    for r in gmrw_rows_by_backref.get(qid, []):
        fid = (r.get("FormID") or "").strip()
        if fid in seen_fids:
            continue
        seen_fids.add(fid)
        all_rows.extend(gmrw_rows_by_id.get(fid, []))
    return all_rows

# --------------------------------------------------
# Base Rewards builder
# --------------------------------------------------

TIER_ORDER = ("", "gold", "silver", "bronze", "mutated")

def build_base_rewards(gmrw_rows):
    by_tier = defaultdict(list)
    for r in gmrw_rows:
        by_tier[(r.get("TierLabel") or "").strip()].append(r)

    tiers = []
    for tier_key in TIER_ORDER:
        if tier_key not in by_tier: continue
        rows = by_tier[tier_key]

        # XP at level 50
        xp_val = xp_formid = None
        for r in rows:
            xpct = (r.get("XPCT_XPCurveTable") or "").strip()
            if xpct:
                fid = xpct.split(":")[0]
                xp_val = xp_at_level(fid)
                xp_formid = fid
                break

        # Caps
        caps_val = caps_formid = None
        for r in rows:
            caps_ref = (r.get("NAM8_CapsGlobal") or "").strip()
            if caps_ref:
                fid = caps_ref.split(":")[0]
                if fid in glob_vals:
                    caps_val    = int(glob_vals[fid])
                    caps_formid = fid
                break

        # Legendary rank
        leg_rank = None
        for r in rows:
            qrlr = (r.get("QRLR_LegendaryItemRewardRank") or "").strip()
            if qrlr and qrlr not in ("0", ""):
                try: leg_rank = int(qrlr)
                except ValueError: pass
                break

        # LVLI pool
        lvli_fid = pool_types = titles = None
        for r in rows:
            item_ref = (r.get("RewardedItem") or "").strip()
            if not item_ref: continue
            fid, sig = parse_ref(item_ref)
            if sig.upper() == "LVLI" and fid:
                lvli_fid = fid
                pool_types, titles = classify_pool(fid)
                break
        if pool_types is None: pool_types = []
        if titles     is None: titles     = []

        tiers.append({
            "tier":          tier_key,
            "xp":            xp_val,
            "xpFormID":      xp_formid,
            "caps":          caps_val,
            "capsFormID":    caps_formid,
            "legendaryRank": leg_rank,
            "lvliFormID":    lvli_fid,
            "poolTypes":     pool_types,
            "titles":        titles,
            "conditions":    simplify_conditions([c for r in rows for c in
                              (r.get("TierConditions") or r.get("TierConditionFunc")
                               or r.get("Conditions") or "").split("|")
                              if c.strip()]),
        })
    return {"tiers": tiers}

# --------------------------------------------------
# Misc helpers
# --------------------------------------------------

def add_free(free, label, value, meta=None):
    if value is None: return
    if isinstance(value, str) and value.strip() == "": return
    row = {"label": label, "value": value}
    if meta: row["meta"] = meta
    free.append(row)

def merge_conditions(*conds):
    out, seen = [], set()
    for c in conds:
        s = (c or "").strip()
        if s and s not in seen:
            seen.add(s); out.append(s)
    return out

def humanize_party_crasher_name(raw):
    s = (raw or "").strip()
    if not s: return "Party Crasher"
    formid = s.split(":")[0] if ":" in s else ""
    if formid and formid in crea_names: return crea_names[formid].strip()
    edid = s.split(":", 1)[1] if ":" in s else s
    edid = re.sub(r"^Lvl", "", edid)
    edid = re.sub(r"_?PartyCrasher$", "", edid)
    edid = re.sub(r"_", " ", edid).strip()
    edid = re.sub(r"(?<!^)(?=[A-Z])", " ", edid).strip()
    return edid if edid else "Party Crasher"

# --------------------------------------------------
# Guide mapping
# --------------------------------------------------

reward_pages = []
for r in GUIDE:
    slug = (r.get("slug") or "").strip()
    if not slug.endswith("-all-rewards"): continue
    url   = strip_trailing_slash(r.get("url") or "")
    title = (r.get("title") or "").strip()
    base_title = title
    if base_title.lower().endswith(" all rewards"):
        base_title = base_title[:-len(" all rewards")].strip()
    reward_pages.append({"slug": slug, "url": url, "title": title,
                          "eventTitle": base_title, "eventKey": norm_name(base_title)})

reward_pages_by_key = defaultdict(list)
for p in reward_pages:
    if p["eventKey"]: reward_pages_by_key[p["eventKey"]].append(p)

# --------------------------------------------------
# Quest indexing
# --------------------------------------------------

quest_by_key = defaultdict(list)
for q in QUEST:
    qid  = pick(q, "QUEST_FormID", "FormID")
    name = pick(q, "FULL - Name", "QUEST_FULL - Name", "QUEST_FULL_Name",
                "FULL", "QUEST_FULL", "EDID", "QUEST_EDID", default=qid)
    quest_by_key[norm_name(name)].append(q)
    # Also index by EDID so alias lookups can match EDID-based keys
    edid = pick(q, "QUEST_EDID", "EDID", default="")
    edid_key = norm_name(edid)
    if edid_key and edid_key != norm_name(name):
        quest_by_key[edid_key].append(q)

EVENT_KEY_ALIASES = {
    "arealblast":        ["enclaveactivityarealblast"],
    "botsonparade":      ["enclaveactivitybotsonparade"],
    "droppedconnection": ["enclaveactivitydroppedconnection"],
    # Guide title → QUEST name mismatches
    "fasnachtdayparade": ["fasnachtday", "eventfasnachtday", "e01ffasnacht"],
    "gearingup":         ["gearinup", "eventgearinup", "burne01gear"],
    "oneviolentnight":   ["eventoneviolentnight", "mtns04night"],
    "encryptid":         ["eventencryptid", "e01bencryptid"],
    "distinguishedguests": ["eventdistinguishedguests", "mtnm04guest"],
    "lodebaring":        ["eventlodebaring", "mtr08lode"],
    "meatweek":          ["eventgrahmsmeatcook", "e02ameatbbq", "meatcook"],
    "seismicactivity":   ["eventseismicactivity", "e09alauncher"],
    "sinkholesolutions": ["eventsinkholesolutions", "burne02sinkhole"],
    "campfiretales":     ["eventcampfiretales", "e01ctales"],
    "treasurehunter":    ["seasonaltreasurehunter", "e04treasurehunter"],
    "poweringuppowerstation": ["powerplantevent", "poweringup"],
    "caravansmilepostzero":   ["milecaravanintro", "milepostzero"],
    # Daily Ops → two modes (Uplink + Decryption)
    "dailyops":          ["dailyopsmode01quest", "dailyopsmode02quest"],
    # Holiday Scorched → Spotlight quest
    "holidayscorched":   ["spotlightholiday2018"],
    # Gleaming Depths — each stage maps to a raid encounter module quest
    "gleamingdepthsstage1": ["rd01enc01bot", "rd01questrewardenc01"],
    "gleamingdepthsstage2": ["rd01enc02drill", "rd01questrewardenc02"],
    "gleamingdepthsstage3": ["rd01enc04encladesquad", "rd01enc04enclavesquad", "rd01questrewardenc03"],
    "gleamingdepthsstage4": ["rd01enc05researchlab", "rd01questrewardenc04"],
    "gleamingdepthsstage5": ["rd01enc06scorchtongue", "rd01questrewardenc05"],
    # The Pitt Expeditions — two missions
    "thepittexpos":      ["xpdpitt01mission", "xpdpitt02mission", "thepittuniondues", "thepittfromashestofire"],
    # Atlantic City Expeditions — placeholder (no expedition quests in current TSV)
    "atlanticcityexpos": ["xpdac"],
}

# Explicit cross-quest GMRW mappings: some events have their GMRW rewards
# parented to a DIFFERENT quest (e.g. a region boss quest that aggregates
# sub-event rewards). Map event quest FormID → list of GMRW FormIDs.
CROSS_QUEST_GMRW = {
    # Dangerous Pastimes — GMRW lives under Neurological Warfare (006AD506)
    "00733DB5": ["0077082C"],  # QuestReward_Storm_DangerousPastimes_Stage9000
    # Gearing Up — main rewards also live under Neurological Warfare
    "007F1E8A": ["0080A089"],  # Burn_E01_QuestReward_GearinUp
    # Sinkhole Solutions — GMRW 00837FEB has no parent, Ref1 points to quest
    "0080BFD0": ["00837FEB"],  # Burn_E02_QuestReward_Sinkhole
}

# Container-based seasonal events: rewards come from opening containers
# (pails, gifts, treat bags) not from GMRW quest rewards. Map event key to
# a list of {"title": ..., "lvliFormID": ...} pool defs that should be injected
# when GMRW returns nothing useful.
CONTAINER_LOOT_EVENTS = {
    "treasurehunter": {
        "description": "Rewards from Mole Miner Pails (found/crafted). Tiers represent pail quality.",
        "pools": [
            {"title": "Ornate Mole Miner Pail (Found)",   "lvliFormID": "005D805A", "tier": ""},
            {"title": "Regular Mole Miner Pail (Found)",   "lvliFormID": "005D8054", "tier": ""},
            {"title": "Dusty Mole Miner Pail (Found)",     "lvliFormID": "005D8056", "tier": ""},
            {"title": "Ornate Mole Miner Pail (Crafted)",  "lvliFormID": "005D8053", "tier": ""},
            {"title": "Regular Mole Miner Pail (Crafted)", "lvliFormID": "005D8059", "tier": ""},
            {"title": "Dusty Mole Miner Pail (Crafted)",   "lvliFormID": "005D8055", "tier": ""},
        ],
    },
    "holidayscorched": {
        "description": "Rewards from Holiday Gifts dropped by Holiday Scorched. Tiers represent gift quality.",
        "pools": [
            {"title": "Large Holiday Gift (Found)",   "lvliFormID": "005DCA88", "tier": ""},
            {"title": "Medium Holiday Gift (Found)",  "lvliFormID": "005DCA8A", "tier": ""},
            {"title": "Small Holiday Gift (Found)",   "lvliFormID": "005DCA89", "tier": ""},
            {"title": "Large Holiday Gift (Crafted)",  "lvliFormID": "005DCA85", "tier": ""},
            {"title": "Medium Holiday Gift (Crafted)", "lvliFormID": "005DCA87", "tier": ""},
            {"title": "Small Holiday Gift (Crafted)",  "lvliFormID": "005DCA86", "tier": ""},
        ],
    },
    "halloweenscorched": {
        "description": "Rewards from Spooky Treat Bags dropped by Spooky Scorched.",
        "pools": [
            {"title": "Spooky Treat Bag",  "lvliFormID": "0062038D", "tier": ""},
        ],
    },
}

# Events that were cut or have no in-game rewards — suppress warnings.
CUT_EVENTS = {"caravansmilepostzero"}

# Enclave activity quest FormIDs — used to detect enclave events and inject
# the shared activities LVLI (008A9106) when it isn't already in GMRW rewards.
ENCLAVE_QUEST_FIDS = set()  # populated from alias keys at runtime
ENCLAVE_ACTIVITIES_LVLI = "008A9106"

# --------------------------------------------------
# Activity region / location — read from xlsx
# Falls back gracefully if the file is missing.
# --------------------------------------------------

def _load_region_location_tsv(path="tsv/events_region_location.tsv"):
    """
    Reads events_region_location.tsv and returns a dict:
      { norm_name(activity_name): [ {"region": str, "location": str}, ... ] }
    Columns: "Activity / Event Name", "Region", "Location / LCTN"
    """
    from collections import defaultdict
    out = defaultdict(list)
    try:
        rows = read_tsv(path)
        for row in rows:
            name     = str(row.get("Activity / Event Name") or "").strip()
            region   = str(row.get("Region") or "").strip()
            location = str(row.get("Location / LCTN") or "").strip()
            if not name: continue
            # Strip leading prefix so norm_name matches the event_key from the guide slug
            bare = re.sub(r"^(enclave\s+)?activity:\s*", "", name, flags=re.IGNORECASE).strip()
            bare = re.sub(r"^event:\s*", "", bare, flags=re.IGNORECASE).strip()
            key  = norm_name(bare)
            if key:
                out[key].append({"region": region, "location": location})
    except FileNotFoundError:
        print(f"[WARN] Region/location TSV not found at {path} — region data will be empty.")
    except Exception as e:
        print(f"[WARN] Could not read region/location TSV: {e}")
    return dict(out)

ACTIVITY_REGION_LOCATIONS = _load_region_location_tsv()


def region_locations_for_key(key):
    """
    Region/Location rows for a guide page key, falling back through
    EVENT_KEY_ALIASES.

    The TSV is keyed on the GAME name; the page key comes from the guide title,
    and the two disagree whenever Bethesda uses a contraction - norm_name()
    strips the apostrophe from "Event: Gearin' Up" to give "gearinup", while the
    Gearing Up guide page keys on "gearingup". A plain dict lookup silently
    returned nothing and the page rendered with no Region / Location lines.
    The aliases already existed for quest matching; this reuses them.
    """
    rows = ACTIVITY_REGION_LOCATIONS.get(key)
    if rows:
        return rows
    for alias in EVENT_KEY_ALIASES.get(key, []):
        rows = ACTIVITY_REGION_LOCATIONS.get(alias)
        if rows:
            return rows
    # Reverse direction: the page key may itself be listed as another key's alias.
    for canonical, aliases in EVENT_KEY_ALIASES.items():
        if key in aliases:
            rows = ACTIVITY_REGION_LOCATIONS.get(canonical)
            if rows:
                return rows
    return []

# Maps known regional sub-LVLI EDID substrings to region display names.
# Used to tag items in regional schematic pools with their region.
REGION_BY_SUBLVLI_EDID = {
    "regionforest":        "Forest",
    "regionashheap":       "Ash Heap",
    "regioncranberrybog":  "Cranberry Bog",
    "regionmire":          "Mire",
    "regionsavagedivide":  "Savage Divide",
    "regiontoxicvalley":   "Toxic Valley",
    "regionskylinevalley": "Skyline Valley",
    "regionburningsprings":"Burning Springs",
}

def _quest_has_gmrw(q):
    """Return True if this quest row has at least one non-empty GMRWRef."""
    for i in range(10):
        ref = (q.get(f"GMRWRef{i}") or "").strip()
        if ref: return True
    return False

def _quest_sort_key(q):
    """Sort key that prefers quests with GMRWRefs and penalises Master/CUT quests."""
    edid = (q.get("QUEST_EDID") or q.get("EDID") or "").lower()
    is_master_or_cut = ("_master" in edid or "cut_" in edid or edid.endswith("_misc"))
    has_gmrw = _quest_has_gmrw(q)
    # Also check if GMRW rows exist via parent link
    qid = pick(q, "QUEST_FormID", "FormID")
    has_gmrw_parent = bool(gmrw_rows_by_parent.get(qid))
    # Priority: (0) has GMRWRef + not master, (1) has GMRW parent, (2) has GMRWRef, (3) not master, (4) rest
    score = 0
    if has_gmrw and not is_master_or_cut: score = 0
    elif has_gmrw_parent: score = 1
    elif has_gmrw: score = 2
    elif not is_master_or_cut: score = 3
    else: score = 4
    return (score, edid)

def find_quest_candidates_for_key(event_key):
    event_key = (event_key or "").strip()
    if not event_key: return []
    # Always collect from ALL sources: direct match + aliases + substring
    c = list(quest_by_key.get(event_key, []))
    # Always try aliases too (even when direct match exists)
    for pref in EVENT_KEY_ALIASES.get(event_key, []):
        for qkey, rows in quest_by_key.items():
            if qkey.startswith(pref): c.extend(rows)
    # Substring fallback only when both direct + alias came up empty
    if not c:
        for qkey, rows in quest_by_key.items():
            if event_key in qkey: c.extend(rows)
    # Deduplicate by FormID
    seen = set()
    deduped = []
    for q in c:
        fid = pick(q, "QUEST_FormID", "FormID")
        if fid not in seen:
            seen.add(fid)
            deduped.append(q)
    # Sort so quests with actual reward data come first
    deduped.sort(key=_quest_sort_key)
    return deduped

# --------------------------------------------------
# Event builder
# --------------------------------------------------

events  = []
by_page = {}

for key, pages in sorted(reward_pages_by_key.items()):
    candidates = find_quest_candidates_for_key(key)

    # Skip cut/removed events entirely
    if key in CUT_EVENTS:
        event = {
            "questFormID": "", "name": pages[0]["eventTitle"] or "Event",
            "gameName": "", "freeRewards": [], "conditionalRewards": [],
            "baseRewards": {"tiers": []}, "regionLocations": [],
            "pools": [], "banners": [], "scenarios": [],
            "isCutContent": True,
            "warnings": [{"title": "Cut Content",
                          "message": f"'{pages[0]['eventTitle']}' was cut from the game and has no reward data."}]
        }
    elif not candidates:
        event = {
            "questFormID": "", "name": pages[0]["eventTitle"] or "Event",
            "gameName": "", "freeRewards": [], "conditionalRewards": [],
            "baseRewards": {"tiers": []}, "regionLocations": region_locations_for_key(key),
            "pools": [], "banners": [], "scenarios": [],
            "warnings": [{"title": "Missing QUEST match",
                          "message": f"No QUEST row matched guide title '{pages[0]['eventTitle']}'."}]
        }
    else:
        candidates.sort(key=_quest_sort_key)
        q         = candidates[0]
        qid       = pick(q, "QUEST_FormID", "FormID")
        game_name = pick(q, "FULL - Name", "QUEST_FULL - Name", "QUEST_FULL_Name",
                         "FULL", "QUEST_FULL", "EDID", "QUEST_EDID", default=qid)

        is_public = str(q.get("IsPublicEvent") or q.get("PublicEvent") or "0").strip() == "1"

        event = {
            "questFormID": qid, "name": pages[0]["eventTitle"] or game_name,
            "gameName": game_name, "isPublicEvent": is_public,
            "description": clean_alias_text(pick(q, "DESC - Description", "DESC", default=""),
                                            bool(region_locations_for_key(key))),
            "regionLocations": region_locations_for_key(key),
            "freeRewards": [], "conditionalRewards": [], "baseRewards": {"tiers": []},
            "pools": [], "banners": [], "scenarios": [],
        }

        # A zzz_ quest is cut content (Dogwood Die Off = zzz_TWZ09): its only
        # reward record is zzz_QuestReward_..., which the GMRW filter skips, so
        # the page rendered as empty expands. Say so on the page instead.
        _q_edid = pick(q, "EDID", "QUEST_EDID", default="") or ""
        if re.match(r"^zzz_", _q_edid, re.IGNORECASE):
            event["isCutContent"] = True
            event["warnings"] = [{"title": "Cut Content",
                                  "message": f"'{event['name']}' was cut from the game and has no reward data."}]

        # Invaders flag
        if str(q.get("InvadersTakeOver") or "0").strip() == "1":
            event["banners"].append({
                "type": "notice", "style": "invaders",
                "lines": ["Invaders Event Take Over",
                          "This event can be taken over by Invaders from Beyond."]
            })

        # Party Crashers
        pc_count = int(q.get("PartyCrasherCount") or 0)
        for i in range(pc_count):
            npc_raw  = q.get(f"PartyCrasher_NPC_{i}")
            glob_raw = q.get(f"PartyCrasher_GLOB_{i}")
            if not npc_raw or not glob_raw: continue
            glob_fid = glob_raw.split(":")[0] if ":" in str(glob_raw) else str(glob_raw)
            if glob_fid not in glob_vals: continue
            event["banners"].append({
                "type": "notice", "style": "party-crasher",
                "lines": [f"Party Crasher: {humanize_party_crasher_name(npc_raw)}",
                          f"{pct(glob_vals[glob_fid])}% chance to spawn at the end of the event."]
            })

        # Flag enclave activities based on quest key aliases
        is_enclave_activity = any(
            key in norm_name(game_name or "")
            for key in ["enclaveactivity", "enclave_activity"]
        ) or any(
            "enclave" in alias
            for aliases in EVENT_KEY_ALIASES.values()
            for alias in aliases
            if norm_name(game_name or "") in alias or alias in norm_name(game_name or "")
        )
        if is_enclave_activity:
            event["isEnclaveActivity"] = True

        # GMRW
        gmrw_rows = get_gmrw_rows_for_quest(q)
        if gmrw_rows:
            event["baseRewards"] = build_base_rewards(gmrw_rows)

        # Detect if this is an activity event
        is_activity = False
        quest_edid = pick(q, "QUEST_EDID", "EDID", default="").lower()
        # Activities use RA_LL_Rewards_Activities or similar patterns
        for rr in gmrw_rows:
            rewarded = (rr.get("RewardedItem") or "").strip()
            if "rewards_activities" in rewarded.lower() or "ra_ll_rewards" in rewarded.lower():
                is_activity = True
                break
        # Also check URL slug pattern. Public Events render through the same
        # activity reward tree, so they qualify on the path alone. Without this
        # the only thing flipping the flag for a public event is the shared
        # RA_LL_Rewards_PublicEvents pool matching the "ra_ll_rewards" substring
        # above - which silently excluded the two Burning Springs events
        # (Gearing Up, Sinkhole Solutions) that award from bespoke Burn_E0x
        # lists and never touch the shared pool.
        if not is_activity:
            for p in pages:
                _u = (p.get("url") or "").lower()
                if "/activit" in _u or "/public-events/" in _u:
                    is_activity = True
                    break

        _activity_kept_ris = None   # set below if location dedup applied
        if is_activity:
            event["type"] = "activity"
            event["activityData"] = build_activity_data(gmrw_rows, key, event.get("regionLocations", []))
            # Apply the same location dedup to the caller's gmrw_rows so
            # the pool/freeRewards builders below don't create per-location
            # duplicates (e.g. Powering Up tripling every pool × 3 stations).
            _raw_kept = event["activityData"].pop("_kept_ris", None)
            if _raw_kept is not None:
                _activity_kept_ris = set(_raw_kept)
                gmrw_rows = [
                    rr for rr in gmrw_rows
                    if int(rr.get("RewardIndex") or 0) in _activity_kept_ris
                ]

        # freeRewards (legacy / base tier only, for backward compat)
        pool_seen = set()
        free_seen = set()   # dedup: track (label, value) pairs already added
        for rr in gmrw_rows:
            tier_label = (rr.get("TierLabel") or "").strip()

            if tier_label == "":
                xpct = (rr.get("XPCT_XPCurveTable") or "").strip()
                if xpct:
                    xpv = xp_at_level(xpct.split(":")[0])
                    if xpv is not None and ("XP", xpv) not in free_seen:
                        free_seen.add(("XP", xpv))
                        add_free(event["freeRewards"], "XP", xpv,
                                 meta={"source": "GMRW", "curveFormID": xpct.split(":")[0]})
                caps_ref = (rr.get("NAM8_CapsGlobal") or "").strip()
                if caps_ref:
                    fid = caps_ref.split(":")[0]
                    if fid in glob_vals:
                        cv = int(glob_vals[fid])
                        if ("Caps", cv) not in free_seen:
                            free_seen.add(("Caps", cv))
                            add_free(event["freeRewards"], "Caps", cv,
                                     meta={"source": "GMRW", "globFormID": fid})
                qrlr = (rr.get("QRLR_LegendaryItemRewardRank") or "").strip()
                if qrlr and qrlr not in ("0", ""):
                    if ("Legendary Reward Rank", qrlr) not in free_seen:
                        free_seen.add(("Legendary Reward Rank", qrlr))
                        add_free(event["freeRewards"], "Legendary Reward Rank", qrlr,
                                 meta={"source": "GMRW"})

            # Pools (all tiers)
            rewarded = (rr.get("RewardedItem") or "").strip()
            if not rewarded: continue
            formid, kind = parse_ref(rewarded)
            count = (rr.get("RewardedItemCount") or "").strip() or "1"
            conds = simplify_conditions(merge_conditions(
                rr.get("Conditions"),
                rr.get("TierConditionFunc"),
                rr.get("ConditionGlobs"),
            ))
            tier_func  = (rr.get("TierConditionFunc")  or "").strip()
            tier_val   = (rr.get("TierConditionValue")  or "").strip()

            # Compute cond_mult BEFORE synthesis to avoid double-counting.
            # When TierConditionFunc/Value exist, use them directly.
            # The raw Conditions column (e.g. "GetRandomPercent 10100000 5.0") and the
            # synthesised canonical form both match the regex — running both through
            # parse_randompercent_multiplier multiplies the penalty twice.
            if tier_func.lower() == "getrandompercent" and tier_val:
                try:
                    _cond_mult_canon = max(0.0, min(1.0, float(tier_val) / 100.0))
                except (ValueError, TypeError):
                    _cond_mult_canon = 1.0
            else:
                _raw_for_mult = " | ".join(
                    c for c in [rr.get("Conditions"), rr.get("ConditionGlobs")]
                    if (c or "").strip()
                )
                _cond_mult_canon = parse_randompercent_multiplier(_raw_for_mult)

            # GetRandomPercent tier conditions are expressed via the poolChance/drop rate
            # display — no need to add them as separate conditions text.

            if kind.upper() == "LVLI":
                # For location-deduped activities, key by formid alone so the
                # same LVLI from different kept RIs (e.g. Minimal + Full both
                # awarding RA_LL_Rewards_Activities) only creates one pool.
                if _activity_kept_ris:
                    pool_key = (formid,)
                else:
                    pool_key = (formid, rr.get("RewardIndex") or "")
                if pool_key in pool_seen: continue
                pool_seen.add(pool_key)
                lvli_edid = lvli_edid_by_formid.get(formid, "")
                # Skip cut/Drifter content
                if _is_cut(lvli_edid) or _is_cut(rewarded):
                    continue
                label     = prettify_lvli_label(lvli_edid) or prettify_lvli_label(rewarded.replace(":", "_"))
                cond_mult = _cond_mult_canon  # pre-computed above, avoids double-counting
                lvli_edid_lower = lvli_edid.lower()

                # Detect special pool types for JS routing
                is_regional_schematics = (
                    "rewards_activities_regionalschematics" in lvli_edid_lower
                    or "regional_schematics" in lvli_edid_lower
                    or "regionalschematics" in lvli_edid_lower
                )
                is_progression_items = (
                    "rewards_activities_progressionitems" in lvli_edid_lower
                    or "progression_items" in lvli_edid_lower
                    or "progressionitems" in lvli_edid_lower
                )
                # Enclave routing flags — stamp the MAIN enclave pools so JS can
                # route them to their dedicated expands without EDID string matching.
                # Conditional pools sharing the same EDID keywords (Last Bastion chest,
                # Gatling Plasma plans) are distinguished by cond_mult < 1.0 and must
                # NOT get these flags — they route to Unique Event Rewards instead.
                is_enclave_armour = (
                    cond_mult >= 1.0 and (
                        "scoutuniform" in lvli_edid_lower
                        or "scout_uniform" in lvli_edid_lower
                        or "scoutarmor" in lvli_edid_lower
                    )
                )
                is_enclave_plasma = (
                    "enclave_plasmagun" in lvli_edid_lower
                    or "enclaveplasmagun" in lvli_edid_lower
                    or "plasmagun_all" in lvli_edid_lower
                )

                if is_regional_schematics:
                    # Use region-aware walk so each item gets a region tag
                    region_items_raw = compute_lvli_with_region(formid)
                    seen_fids = {}
                    for ri in region_items_raw:
                        fid2 = ri["formid"]
                        rgn2 = ri["region"] or ""
                        ch2  = ri["chance"] * cond_mult
                        dedup_key = (fid2, rgn2)
                        if dedup_key not in seen_fids or ch2 > seen_fids[dedup_key]["dropRate"] / 100:
                            nm2 = resolve_name_for_formid(fid2)
                            seen_fids[dedup_key] = {
                                "formid":   fid2,
                                "name":     nm2,
                                "dropRate": pct(ch2),
                                "qty":      1,
                                "isPlan":   any(n.startswith(("Plan:", "Recipe:")) for n in [nm2] if n),
                                "region":   rgn2,
                                "lctn":     ri["lctn"] or "",
                            }
                    items = sorted(seen_fids.values(),
                                   key=lambda x: (x["name"] or "", x["formid"] or ""))
                else:
                    probs = compute_lvli(formid)
                    # Normalise only when total > 1 (xEdit equal-weight artefact:
                    # apriori=1.0 for every entry in an N-entry pick-one list gives total=N).
                    # Do NOT normalise when total < 1 — that reflects legitimate entry-level
                    # ChanceNone (a real chance of no reward), now handled inside compute_lvli.
                    _total = sum(probs.values())
                    if _total > 1.0001:
                        probs = {k: v / _total for k, v in probs.items()}

                    # For Power Armor and PA mod pools, attach per-item drop
                    # conditions (including "Requires player level X+" derived
                    # from MinLvl GLOBs).  Conditions come from resolve_lvli_-
                    # items_deep() which already does the recursive walk and
                    # extracts MinLvl from LVLG, LVLT, the misplaced ChanceNone
                    # GLOB slot, and LVLV (see lines ~1782-1829).  JS renders
                    # these as a "Drop Conditions:" row above the Technical
                    # block (df-bnb-activities.js line ~2627).
                    _is_pa_pool = (
                        "powerarmor" in lvli_edid_lower
                        or "power_armor" in lvli_edid_lower
                        or "power_armour" in lvli_edid_lower
                    )
                    _pa_conds_by_fid = {}
                    if _is_pa_pool:
                        try:
                            _deep_items = resolve_lvli_items_deep(formid)
                        except Exception:
                            _deep_items = []
                        for _di in _deep_items:
                            _dfid = _di.get("formid")
                            _dconds = _di.get("conditions") or []
                            if not _dfid or not _dconds:
                                continue
                            existing = _pa_conds_by_fid.setdefault(_dfid, [])
                            for _c in _dconds:
                                if _c not in existing:
                                    existing.append(_c)

                    items = []
                    for fid, ch in probs.items():
                        _name = resolve_name_for_formid(fid)
                        _entry = {
                            "formid": fid,
                            "name": _name,
                            "dropRate": pct(ch * cond_mult),
                            "qty": 1,
                            "isPlan": bool(_name and _name.startswith(("Plan:", "Recipe:"))),
                        }
                        if _is_pa_pool:
                            _cs = _pa_conds_by_fid.get(fid)
                            if _cs:
                                _entry["conditions"] = simplify_conditions(_cs)
                        items.append(_entry)
                    items.sort(key=lambda x: (x["name"] or "", x["formid"] or ""))

                pt, ttl = classify_pool(formid)
                pool_entry = {
                    "title": label or "Reward Pool", "lvliFormID": formid, "lvliEdid": lvli_edid,
                    "tier": tier_label, "count": count, "conditions": conds,
                    "poolChance": pct(cond_mult), "poolTypes": pt, "items": items,
                    "itemCount": len(items),
                }
                if is_regional_schematics: pool_entry["isRegionalSchematics"] = True
                if is_progression_items:   pool_entry["isProgressionItems"]   = True
                if is_enclave_armour:      pool_entry["isEnclaveArmour"]      = True
                if is_enclave_plasma:      pool_entry["isEnclavePlasmaGun"]   = True
                event["pools"].append(pool_entry)
            else:
                # Skip cut/Drifter content direct rewards
                if _is_cut(rewarded):
                    continue
                nm = resolve_name_for_formid(formid) if formid else rewarded
                is_plan = nm.startswith(("Plan:", "Recipe:")) if nm else False
                cond_mult_item = _cond_mult_canon  # pre-computed above, avoids double-counting
                if cond_mult_item < 1.0:
                    # Conditional drop (e.g. GetRandomPercent) — goes to conditionalRewards
                    cond_entry = {
                        "formid":     formid,
                        "name":       nm,
                        "qty":        count,
                        "poolChance": round(cond_mult_item * 100, 6),
                        "isPlan":     is_plan,
                        "conditions": conds,
                        "source":     "GMRW",
                    }
                    # Detect player/camp title and add kind + affix fields
                    edid_parts = rewarded.split(":") if ":" in rewarded else []
                    item_edid  = edid_parts[1] if len(edid_parts) > 1 else ""
                    title_result = book_edid_to_title(item_edid) if item_edid else None
                    if title_result:
                        kind_str, td = title_result
                        cond_entry["kind"] = "player_title" if kind_str == "player" else "camp_title"
                        if td.get("isPrefix"): cond_entry["affix"] = "Prefix"
                        elif td.get("isSuffix"): cond_entry["affix"] = "Suffix"
                    # Tag BOOK items with tradeable/unsellable flags from keyword data
                    if formid:
                        _cr_fid = formid.strip().lower()
                        if _cr_fid in _book_non_tradable_fids:
                            cond_entry["tradeable"] = False
                        if _cr_fid in _book_unsellable_fids:
                            cond_entry["unsellable"] = True
                    event["conditionalRewards"].append(cond_entry)
                else:
                    add_free(event["freeRewards"], "Guaranteed Reward", f"{nm} x{count}",
                             meta={"source": "GMRW", "rewardedItem": rewarded, "conditions": conds,
                                   "name": nm, "qty": count, "isPlan": is_plan, "isUnique": not is_plan})

        event["pools"].sort(key=lambda p: (p.get("title") or "", p.get("lvliFormID") or ""))

        # For enclave activities: ensure the shared activities LVLI 008A9106 is present
        if event.get("isEnclaveActivity"):
            # If 008A9106 was already added by the GMRW loop (without the flag), stamp it now.
            for _p in event["pools"]:
                if _p["lvliFormID"] == ENCLAVE_ACTIVITIES_LVLI:
                    _p["isEnclaveActivities"] = True
            has_act = any(p["lvliFormID"] == ENCLAVE_ACTIVITIES_LVLI for p in event["pools"])
            if not has_act:
                act_edid  = lvli_edid_by_formid.get(ENCLAVE_ACTIVITIES_LVLI, "")
                act_probs = compute_lvli(ENCLAVE_ACTIVITIES_LVLI)
                act_items = sorted([
                    {
                        "formid": fid,
                        "name": resolve_name_for_formid(fid),
                        "dropRate": pct(ch),
                        "qty": 1,
                        "isPlan": resolve_name_for_formid(fid).startswith(("Plan:", "Recipe:")),
                    }
                    for fid, ch in act_probs.items()
                ], key=lambda x: (x["name"] or "", x["formid"] or ""))
                pt, ttl = classify_pool(ENCLAVE_ACTIVITIES_LVLI)
                event["pools"].append({
                    "title": "Enclave Activity Rewards",
                    "lvliFormID": ENCLAVE_ACTIVITIES_LVLI,
                    "lvliEdid": act_edid,
                    "tier": "", "count": "1", "conditions": [],
                    "poolChance": 100.0, "poolTypes": pt, "items": act_items,
                    "itemCount": len(act_items),
                    "isEnclaveActivities": True,
                })

    # Container-based seasonal events: inject LVLI pools when GMRW yields none
    if key in CONTAINER_LOOT_EVENTS and not event.get("pools"):
        cle = CONTAINER_LOOT_EVENTS[key]
        if cle.get("description"):
            event["containerLootDescription"] = cle["description"]
        event["isContainerLoot"] = True
        for pool_def in cle.get("pools", []):
            formid = pool_def["lvliFormID"]
            lvli_edid = lvli_edid_by_formid.get(formid, "")
            probs = compute_lvli(formid)
            _total = sum(probs.values())
            if _total > 1.0001:
                probs = {k: v / _total for k, v in probs.items()}
            items = sorted([
                {
                    "formid": fid,
                    "name": resolve_name_for_formid(fid),
                    "dropRate": pct(ch),
                    "qty": 1,
                    "isPlan": any(
                        n.startswith(("Plan:", "Recipe:"))
                        for n in [resolve_name_for_formid(fid)]
                        if n
                    ),
                }
                for fid, ch in probs.items()
            ], key=lambda x: (x["name"] or "", x["formid"] or ""))
            pt, ttl = classify_pool(formid)
            event["pools"].append({
                "title": pool_def["title"],
                "lvliFormID": formid,
                "lvliEdid": lvli_edid,
                "tier": pool_def.get("tier", ""),
                "count": "1",
                "conditions": [],
                "poolChance": 100.0,
                "poolTypes": pt,
                "items": items,
                "itemCount": len(items),
                "isContainerLoot": True,
            })
        # Remove the "Missing QUEST match" warning since we now have data
        event["warnings"] = [w for w in event.get("warnings", [])
                             if w.get("title") != "Missing QUEST match"]

    for p in pages:
        if p["slug"]: by_page[p["slug"]] = event
        if p["url"]:
            by_page[p["url"]] = event
            by_page[strip_trailing_slash(p["url"])] = event
    events.append(event)

# --------------------------------------------------
# Write output
# --------------------------------------------------

# Unique Rewards Checklist (src/activities_checklist.py): every /df/activities/
# page gets activityData.checklist - the unique plans, titles, weapons, armour
# and mod boxes from its own reward lists, once each, with rates + images.
# The shared Activity Rewards list is left out (every activity gives it).
try:
    import activities_checklist
    activities_checklist.add_to_pages(by_page)
except Exception as _e:  # never fatal - the page just shows no checklist
    print("  [WARN] activities checklist skipped: {}".format(_e))

# Shared image library (src/image_index.py): imageUrl on each page's Unique
# Rewards items - library first, then guide-images/activities/<slug>/.
try:
    import image_index
    _img_stats = {}
    for _slug, _page in by_page.items():
        for _k, _v in image_index.unique_rewards_page(
                _page, _slug.strip("/").rsplit("/", 1)[-1], "activities")[0].items():
            _img_stats[_k] = _img_stats.get(_k, 0) + _v
    image_index.report("build_activities_rewards", _img_stats)
except Exception as _e:  # images are never fatal
    print("  [WARN] image index skipped: {}".format(_e))

DIST_DIR.mkdir(parents=True, exist_ok=True)

with open(DIST_DIR / "activities_rewards.json", "w", encoding="utf-8") as f:
    json.dump({"events": events}, f, separators=(",", ":"))

# Min level on every weapon / armour reward. Every WEAP and ARMO record
# carries EILV - the item levels it exists at (Urban Scout chest 40|50,
# Missile Launcher 20|30|40|50). The lowest is the item's Min level, shown
# in the legendary block's "Min level" tile. EILV_Levels is written by the
# WEAP + ARMO xEdit exports; EILV_Level is the fallback (WEAP first entry /
# ARMO min). Read straight from the exports so it follows every patch + PTS.
def _eilv_min(row):
    vals = []
    for part in str(row.get("EILV_Levels") or "").split("|"):
        part = part.strip()
        if part.isdigit():
            vals.append(int(part))
    if not vals:
        one = str(row.get("EILV_Level") or "").strip()
        if one.isdigit():
            vals.append(int(one))
    return min(vals) if vals else None


def _load_min_levels():
    out = {}
    try:
        weap_base = read_tsv(newest("tsv/WEAP_Export_*_Base.tsv"))
    except FileNotFoundError:
        weap_base = []
    for _rows, _fid_col in ((weap_base, "WEAP_FormID"), (ARMO, "ARMO_FormID")):
        for _r in _rows:
            _fid = str(_r.get(_fid_col) or "").strip().upper()
            _lv = _eilv_min(_r)
            if _fid and _lv is not None:
                out[_fid] = _lv
    return out


_MIN_LEVELS = _load_min_levels()


def _stamp_min_levels(node):
    """Add minLevel to every reward item dict whose formid is a WEAP/ARMO."""
    n = 0
    if isinstance(node, dict):
        fid = str(node.get("formid") or "").strip().upper()
        if fid and node.get("name") and fid in _MIN_LEVELS and node.get("minLevel") is None:
            node["minLevel"] = _MIN_LEVELS[fid]
            n += 1
        for v in node.values():
            if isinstance(v, (dict, list)):
                n += _stamp_min_levels(v)
    elif isinstance(node, list):
        for v in node:
            n += _stamp_min_levels(v)
    return n


if not _MIN_LEVELS:
    print("  [WARN] no EILV levels found in WEAP/ARMO exports - Min level left blank")
# by_page shares its item dicts with events, and the events feed drives the
# patch log - a new field there would list every activity as "changed". So the
# stamp runs AFTER the events feed + patch log are written (no copy: a deep
# copy of events runs the build out of memory).
_ml_count = _stamp_min_levels(by_page)
print(f"  Min level stamped on {_ml_count} weapon/armour reward entries ({len(_MIN_LEVELS)} records with EILV)")

with open(DIST_DIR / "activities_rewards_by_page.json", "w", encoding="utf-8") as f:
    json.dump({"byPage": by_page}, f, separators=(",", ":"))

# Per-page slices. The monolith above is 67 MB and every visitor downloads all
# of it to render one 79 KB page. The slices cut that to an index plus one file.
# Both are written for now: the renderer prefers slices and falls back to the
# monolith, so the JS can ship before the monolith is retired. Delete the write
# above once the slice-aware df-bnb-activities.js is live everywhere.
write_by_page_slices(DIST_DIR, by_page, name="activities")


print(f"Activities Rewards build complete. events={len(events)} byPage={len(by_page)}")
