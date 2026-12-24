from __future__ import annotations

"""
DF/BNB - Camp Items JSON Builder
Produces:
  dist/collectrons.json          -> /bnb/camp-items/collectrons/collectrons/
  dist/resource_producers.json   -> /bnb/camp-items/resource-producers/food|junk|other/
"""

import argparse
import csv
import datetime as dt
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple


# Shared drop-rate engine — single source of truth. This module used to carry
# its own standalone copy of the LVLI resolver; it now delegates to rng76.py
# (the same engine build_drop_rates.py uses) so the two can never drift.
try:
    from rng76 import Rng76Data, read_tsv_columns
except ImportError:
    _SRC_DIR = Path(__file__).resolve().parent
    if str(_SRC_DIR) not in sys.path:
        sys.path.insert(0, str(_SRC_DIR))
    from rng76 import Rng76Data, read_tsv_columns

import camp_config         # hand-maintained per-page override tables
import reusable_images     # art the site already serves (dist-derived, no manifest file)
import tsv_source          # one resolver for every export selection
import gold_vendor         # generative Gold Bullion route (ENTM -> vendor plan)
# Populated once in main() from the TSV root; resolve_drops_via_rng76() reads it.
_RNG_RESOLVER = None

# AVIF EDID (upper) -> FULL name. The AVIF FULL is the in-game label for what a
# station actually produces ("Junk", "Ore", "Party Supplies", "Holiday Cheer").
# Populated in main() from AVIF_Export_*.tsv; read by build_station_item.
_AVIF_FULL_BY_EDID = {}


def resource_name_for_reso(reso_row):
    """The produced-resource label for one RESO row, via its ActorValue -> AVIF FULL."""
    avif_edid = extract_avif_edid(clean_str(reso_row.get("NAM1_ActorValue") or ""))
    if not avif_edid:
        return ""
    return _AVIF_FULL_BY_EDID.get(avif_edid.strip().upper(), "")

CUT_PREFIXES = ("DEL", "POST", "CUT", "ZZZ", "ZZZZ")
EXCLUDE_PATTERNS = re.compile(r"repair|repairbot", re.IGNORECASE)

VENDOR_MAP = {
    "samuel": "Samuel", "regs": "Regs", "freeman": "Freeman",
    "radcliff": "Radcliff", "gold": "a Gold Bullion Vendor",
}

MODE_SUFFIXES = (
    "_MeleeAndAmmo", "_AlcoholAndChems", "_WeaponsAndAmmo",
    "_Proletariat", "_Revolutionary", "_Party", "_Treats", "_Junk", "_All",
)

MODE_DISPLAY_MAP = {
    "MeleeAndAmmo": "Weapons & Ammo", "WeaponsAndAmmo": "Weapons & Ammo",
    "AlcoholAndChems": "Alcohol & Chems", "Proletariat": "Proletariat",
    "Revolutionary": "Revolutionary", "Party": "Party Supplies",
    "Treats": "Treats", "Electronics": "Electronics",
    "Electronics_Junk": "Junkyard", "All": "All",
}

# Season start dates come from tsv/fallout76_seasons.tsv (StartDate, dd/mm/yyyy),
# loaded in main() - the typed-in table stopped at Season 24 (12 Dec 2026).
SEASON_DATES = {}


def load_season_dates(tsv_root):
    path = _find_latest_tsv(tsv_root, "**/fallout76_seasons.tsv") if tsv_root else None
    if not path:
        print("[WARN] fallout76_seasons.tsv not found - no release dates from season numbers", file=sys.stderr)
        return
    for r in read_tsv(path):
        try:
            n = int(str(r.get("SeasonNumber") or "").strip())
            d, m, y = [int(x) for x in str(r.get("StartDate") or "").strip().split("/")]
            SEASON_DATES[n] = f"{y:04d}-{m:02d}-{d:02d}"
        except (ValueError, TypeError):
            continue

RE_RAND_PCT = re.compile(r"GetRandomPercent.*\)\s+[0-9A-Fa-f]+\s+(\d+\.\d+)\s*$", re.IGNORECASE)
RE_RAND_PCT_GLOB_EDID = re.compile(r"GetRandomPercent.*\)\s+[0-9A-Fa-f]+\s+(\S+)\s*$", re.IGNORECASE)
RE_GLOB_IN_COND = re.compile(r"\[GLOB:([0-9A-Fa-f]{8})\]", re.IGNORECASE)

# --- Season theme lookup (for scoreboard wording) ---
# Loaded once in main() from fallout76_seasons.tsv.
_SEASON_THEMES: Dict[int, str] = {}

def _load_season_themes(tsv_root: str):
    """Load season number → theme name from fallout76_seasons.tsv."""
    global _SEASON_THEMES
    path = os.path.join(tsv_root, "fallout76_seasons.tsv")
    if not os.path.isfile(path):
        print("[WARN] fallout76_seasons.tsv not found — scoreboard wording will be generic.", file=sys.stderr)
        return
    for row in read_tsv(path):
        sn = safe_int(row.get("SeasonNumber"))
        name = (row.get("SeasonName") or "").strip()
        if sn and name:
            # Drop leading "The" per camp-item-expands skill spec
            if name.lower().startswith("the "):
                name = name[4:]
            _SEASON_THEMES[sn] = name

def now_iso():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()

def today_ymd():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")

def safe_float(s, default=None):
    try: return float(str(s or "").strip())
    except Exception: return default

def safe_int(s, default=0):
    try: return int(str(s or "").strip())
    except Exception: return default

def starts_cut(edid):
    e = (edid or "").strip().upper()
    return any(e.startswith(p) for p in CUT_PREFIXES)

def is_excluded(edid):
    if starts_cut(edid): return True
    if EXCLUDE_PATTERNS.search(edid or ""): return True
    return False

def item_status(edid, modes=None, has_reso=True):
    """Three states, per the house rule:
         cut        - the record is explicitly retired (zzz / CUT / DEL prefix)
         unreleased - it exists as an entitlement but has no RESO record and no
                      leveled list behind it, so nothing in game produces from it
         live       - everything else
    """
    if starts_cut(edid): return "cut"
    if not has_reso: return "unreleased"
    if modes is not None and not any((m or {}).get("lvliFormId") for m in modes):
        return "unreleased"
    return "live"

# Images already uploaded elsewhere on the site are REUSED, never duplicated —
# storage costs money and a tile uploaded twice is a tile that drifts. The
# lookup used to read only the Atom Shop and bundle sets, keyed on ENTM EDID.
# It now goes through src/reusable_images.py, which also reads the per-season
# upload manifests in dist/season_images/ and matches on texture stem as well
# as EDID — so an item arriving on the next TSV drop finds the tile that was
# already published for its Scoreboard page instead of getting a brand-new
# path nothing has ever been uploaded to.
HOSTED = reusable_images.Index()

def load_reusable_images(outdir):
    """Kept as the old name so nothing else has to change; returns the index."""
    return reusable_images.build_index(outdir)

def clean_str(s):
    if s is None: return ""
    s = str(s).strip()
    if len(s) >= 2 and s.startswith('"') and s.endswith('"'):
        s = s[1:-1].strip()
    return re.sub(r"\s{2,}", " ", s).strip()

def clean_desc(s):
    s = clean_str(s)
    s = re.sub(r"\s*-\s*C\.A\.M\.P\. ITEMS APPEAR.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*-\s*THIS ITEM APPEARS WHILE.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*This item cannot be built inside (?:of )?a Shelter\.?\s*", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*-\s*AVAILABLE FOR GOLD BULLION.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*-\s*APPAREL IS CRAFTABLE.*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s{2,}", " ", s).strip()
    return re.sub(r"\s*-\s*$", "", s).strip()

def formid8(s):
    s = (s or "").strip().upper().replace("0X", "")
    if len(s) > 8: s = s[-8:]
    return s.zfill(8)

def extract_formid_from_ref(ref_str):
    m = re.match(r"^([0-9A-Fa-f]{8}):", (ref_str or "").strip())
    return m.group(1).upper() if m else None

def extract_ref_parts(ref_str):
    parts = (ref_str or "").strip().split(":")
    fid = parts[0].upper() if parts else ""
    name = parts[1] if len(parts) >= 2 else ""
    rectype = parts[2] if len(parts) >= 3 else ""
    return (fid, name, rectype)

def extract_avif_edid(field):
    if not field: return None
    field = field.strip()
    m = re.match(r'^([A-Za-z_][A-Za-z0-9_]*)\s', field)
    if m: return m.group(1)
    parts = field.split(":")
    if len(parts) >= 3 and parts[2].strip().upper() == "AVIF": return parts[1].strip()
    if len(parts) >= 2: return parts[1].strip()
    return None

def extract_glob_formid(field):
    if not field: return None
    m2 = re.search(r"\[GLOB:([0-9A-Fa-f]{8})\]", field)
    if m2: return m2.group(1).upper()
    m = re.match(r"^([0-9A-Fa-f]{8}):", field.strip())
    return m.group(1).upper() if m else None

def extract_lvli_formid(field):
    if not field: return None
    m2 = re.search(r"\[LVLI:([0-9A-Fa-f]{8})\]", field)
    if m2: return m2.group(1).upper()
    m = re.match(r"^([0-9A-Fa-f]{8}):", field.strip())
    return m.group(1).upper() if m else None

def parse_season_from_edid(edid):
    m = re.search(r"SCORE[_-]?S(\d+)[_-]", (edid or ""), re.IGNORECASE)
    return int(m.group(1)) if m else None

def prettify_edid_name(s):
    """Turn a raw RESO/EDID token into a readable display name for producers
    that have no ENTM/CONT FULL name (e.g. 'AdhesiveResource' -> 'Adhesive',
    'FoodPackagedResource01' -> 'Food Packaged')."""
    t = re.sub(r"^(ATX_F1_|ATX_|SCORE_S\d+_|SCORE_\w+?_|F1_|PETS_|W05_|SSE_|ENTM_)", "", s or "", flags=re.IGNORECASE)
    t = re.sub(r"_?(Resource\d*|Collector|Collectron|_resource)$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"_+", " ", t)
    t = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", t)
    t = re.sub(r"\s{2,}", " ", t).strip()
    return t or (s or "")

# --- Drop-name prettifier ---
# rng76 resolves each dropped FormID to its record FULL name (ALCH/MISC/WEAP/
# ARMO/…). Two record families can't resolve that way on the current export set,
# so rng76 falls back to a humanised EDID and the collectron loot tables show a
# raw-looking token instead of the real in-game name:
#   * AMMO — no AMMO_Export_*.tsv is published, so ammo shows as "Ammo556" etc.
#   * a couple of base crafting components humanised as "c Xxx".
# Mirror the reward pages (see _AMMO_DISPLAY in build_activities_rewards_json.py)
# and give those a clean display name. We ONLY rewrite names that are still a
# humanised fallback (start with "Ammo"/"c ") so a genuine FULL name is never
# clobbered, and we never invent a name — anything that can't be mapped cleanly
# keeps its honest cleaned-EDID fallback and is reported to stderr.
_AMMO_DISPLAY = {
    "Ammo10mm":          "10mm Round",
    "Ammo2mmEC":         "2mm Electromagnetic Cartridge",
    "Ammo308Caliber":    ".308 Round",
    "Ammo38Caliber":     ".38 Round",
    "Ammo44":            ".44 Round",
    "Ammo45Caliber":     ".45 Round",
    "Ammo50Caliber":     ".50 Round",
    "Ammo50CaliberBall": ".50 Caliber Ball",
    "Ammo556":           "5.56 Round",
    "Ammo5mm":           "5mm Round",
    "AmmoRRSpike":       "Railway Spike",
}

_UNRESOLVED_DROP_NAMES = set()

def prettify_drop_name(name, edid, formid=""):
    """Clean a humanised ammo/component fallback into a real in-game name.
    Leaves an already-resolved FULL name untouched (only acts on names that are
    still a humanised EDID fallback)."""
    n = (name or "").strip()
    e = (edid or "").strip()
    # AMMO family: rng76 humanises the EDID because no AMMO export is loaded.
    if n.lower().startswith("ammo"):
        if e in _AMMO_DISPLAY:
            return _AMMO_DISPLAY[e]
        base = re.sub(r"^Ammo[_ ]*", "", e or n)
        base = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", base).replace("_", " ")
        base = re.sub(r"\s{2,}", " ", base).strip()
        if base:
            return base
        _UNRESOLVED_DROP_NAMES.add((formid, e, n))
        return n
    # Base crafting component humanised as "c Xxx" (from a c_ EDID).
    if re.match(r"^c\s", n):
        base = re.sub(r"^c[_ ]", "", e or n)
        base = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", base).replace("_", " ")
        base = re.sub(r"\s{2,}", " ", base).strip()
        if base:
            return base
    return n

# --- TSV loading ---
def read_tsv(path):
    with open(path, "r", encoding="utf-8", errors="replace", newline="") as f:
        return [dict(r) for r in csv.DictReader(f, delimiter="\t")]

MONTH_ORD = {"jan":1,"feb":2,"mar":3,"march":3,"apr":4,"april":4,"may":5,"jun":6,"june":6,
    "jul":7,"july":7,"aug":8,"sep":9,"oct":10,"nov":11,"dec":12}

def _tsv_date_key(path):
    """Chronological sort key for an export filename.

    Delegates to tsv_source so all 22 copies of this helper agree, and so PTS
    filenames (ACTI_Export_PTS_2026-08-22_0925.tsv) stop scoring as "undated".
    """
    return tsv_source.export_key(path)

def _find_latest_tsv(tsv_root, glob_pattern):
    import glob as globmod
    hits = globmod.glob(os.path.join(tsv_root, glob_pattern), recursive=True)
    # "**" also walks into tsv/pts/. A PTS export newer than the live one (18 Dec
    # 2026) would put PTS-only items on the live pages, so a live root never
    # reads that folder. The PTS build normalises its exports into tsv/ first.
    if "pts" not in os.path.normpath(tsv_root).split(os.sep):
        hits = [h for h in hits
                if "pts" not in os.path.relpath(h, tsv_root).split(os.sep)[:-1]]
    if not hits: return None
    return sorted(hits, key=_tsv_date_key, reverse=True)[0]

def load_latest_tsv(tsv_root, given, glob_pattern, columns=None):
    """Load the newest export matching *glob_pattern*.

    *columns* narrows the read to the named columns. Use it on very wide
    exports — GLOB carries one "RefN" back-reference column per referencing
    record (5,500+ of them) and reading it whole costs ~1.6 GB, against a few
    MB for the three columns this script actually uses.
    """
    def _read(path):
        return read_tsv_columns(path, columns) if columns else read_tsv(path)
    if given:
        rows = []
        for p in given:
            if os.path.isfile(p): rows.extend(_read(p))
        return rows
    if not tsv_root: return []
    path = _find_latest_tsv(tsv_root, glob_pattern)
    return _read(path) if path else []

# --- Index builders ---
def build_index(rows, key_field):
    idx = {}
    for r in rows:
        k = (r.get(key_field) or "").strip().upper()
        if k: idx[k] = r
    return idx

def build_multi_index(rows, key_field):
    idx = {}
    for r in rows:
        k = (r.get(key_field) or "").strip().upper()
        if k: idx.setdefault(k, []).append(r)
    return idx

def glob_fltv(glob_index, glob_formid):
    r = glob_index.get((glob_formid or "").strip().upper())
    return safe_float(r.get("FLTV") or r.get("DATA") or "") if r else None

def glob_fltv_by_edid(glob_edid_index, edid):
    r = glob_edid_index.get((edid or "").strip())
    return safe_float(r.get("FLTV") or r.get("DATA") or "") if r else None

def interval_display(hours):
    total_seconds = hours * 3600
    mins = int(total_seconds // 60)
    secs = round(total_seconds % 60)
    if mins == 0: return "{} sec".format(secs)
    if secs == 0: return "{} min".format(mins)
    return "{} min {} sec".format(mins, secs)

# --- LVLI drop rate calculation (delegated to rng76.py) ---
# This module previously carried a standalone re-implementation of the engine
# (waterfall / pick-one / first-match / independent). That copy diverged from
# rng76.py — it never read the ChanceNoneCurve column, had no MinLvl-GLOB guard
# and no list-level ChanceNone — so it could emit wrong rates. Per the
# drop-rate-engine skill's "Standalone Copy Rule", produce LVLIs are now
# resolved through the shared rng76 engine (one source of truth with
# build_drop_rates.py). The rng76 resolver also reads a separate LVLI Math TSV,
# which the old copy did not.
def resolve_drops_via_rng76(resolver, lvli_formid):
    """Resolve a produce LVLI to [{item, name, formId, chance}] via rng76.
    `chance` is a 0-100 percentage. Returns [] when the list is unresolved or
    the engine is unavailable."""
    fid = (lvli_formid or "").strip().upper()
    if not fid or resolver is None:
        return []
    out = []
    for it in resolver.resolve_deep(fid):
        rate = float(it.get("dropRate") or 0.0)
        edid = it.get("edid") or ""
        _fid = (it.get("formid") or "").upper()
        out.append({
            "item":   edid or it.get("name") or it.get("formid") or "",
            "name":   prettify_drop_name(it.get("name") or "", edid, _fid),
            "formId": _fid,
            "chance": round(rate * 100.0, 5),
        })
    return out

def consolidate_drops(drops):
    merged = {}
    for d in drops:
        key = d["formId"]
        if key in merged:
            # Use max instead of sum: duplicate entries represent quantity, not extra probability
            merged[key]["chance"] = round(max(merged[key]["chance"], d["chance"]), 5)
        else:
            merged[key] = dict(d)
    result = sorted(merged.values(), key=lambda x: (-x["chance"], (x.get("item") or "").lower()))
    for r in result: r.pop("recType", None)
    return result

# --- CONT ---
def parse_cont_properties(cont_row):
    result = {"capacity": None, "powerRequired": False, "flamingoUnits": None, "lockable": None}
    kw_blob = " ".join(str(cont_row.get("KW{}".format(i)) or "") for i in range(1, 12)).lower()
    if "workshopcanpowered" in kw_blob or "workshopcanbepowered" in kw_blob:
        result["powerRequired"] = True
    if "containertakeonly" in kw_blob:
        result["lockable"] = True
    prop_count = safe_int(cont_row.get("PropertyCount") or "0")
    for i in range(1, min(prop_count, 6) + 1):
        av = (cont_row.get("Prop_{}_AV".format(i)) or "").strip().lower()
        val = safe_float(cont_row.get("Prop_{}_Val".format(i)) or "")
        if av == "carryweight" and val is not None: result["capacity"] = int(val)
        elif av == "workshopbudgetobjectmultiplier" and val is not None: result["flamingoUnits"] = int(val)
        elif av == "powerrequired" and val is not None and val > 0: result["powerRequired"] = True
    return result

def extract_cont_avif_edids(cont_row):
    edids = set()
    prop_count = safe_int(cont_row.get("PropertyCount") or "0")
    for i in range(1, min(prop_count, 6) + 1):
        av = (cont_row.get("Prop_{}_AV".format(i)) or "").strip()
        if av and "ResourceAV" in av: edids.add(av)
    return edids

def build_avif_edid_to_cont(cont_rows):
    idx = {}
    for r in cont_rows:
        if starts_cut((r.get("EDID") or "").strip()): continue
        for ae in extract_cont_avif_edids(r): idx[ae.upper()] = r
    return idx

# --- COBJ ---
def _parse_fvpa_qty(raw):
    """Failsafe for curve-table-driven component counts. Returns (qty, scaled):
    a positive int for a fixed count, or (None, True) when the count is
    curve-driven (exported as 0 / blank / non-numeric). Keeps a stray
    level-scaled material from rendering as a misleading ×0 / ×1."""
    try:
        n = int(str(raw).strip())
    except (ValueError, TypeError):
        return None, True
    return (n, False) if n > 0 else (None, True)


def parse_crafting_components(fvpa):
    result = []
    for part in re.split(r"\s*\|\s*", (fvpa or "").strip()):
        part = part.strip()
        if not part: continue
        tokens = part.split(":")
        name = tokens[0].strip()
        if name.startswith("c_"): name = name[2:]
        count, scaled = _parse_fvpa_qty(tokens[1]) if len(tokens) >= 2 else (1, False)
        if name:
            if scaled: result.append({"item": name, "count": None, "scaled": True})
            else:      result.append({"item": name, "count": count})
    return result


def fvpa_to_array(fvpa):
    """Parse COBJ FVPA string to [{"name": "...", "qty": N}, ...].
    Curve-driven counts emit qty=None + scaled=True (failsafe)."""
    result = []
    for part in re.split(r"\s*\|\s*", (fvpa or "").strip()):
        part = part.strip()
        if not part: continue
        tokens = part.split(":")
        name = tokens[0].strip()
        if name.startswith("c_"): name = name[2:]
        name = re.sub(r"([a-z])([A-Z])", r"\1 \2", name)
        qty, scaled = _parse_fvpa_qty(tokens[1]) if len(tokens) >= 2 else (1, False)
        if name:
            if scaled: result.append({"name": name, "qty": None, "scaled": True})
            else:      result.append({"name": name, "qty": qty})
    return result

def build_cobj_cnam_index(cobj_rows):
    idx = {}
    for r in cobj_rows:
        cnam = (r.get("CNAM_FormID") or "").strip().upper()
        if cnam and cnam != "00000000": idx[cnam] = r
    return idx


# Grouped workshop items (exercise equipment, containers, decor, etc.) keep
# their components on a shared recipe whose CNAM is a leveled list, while the
# per-item COBJ/CondProxy row carries only the plan name. _COBJ_FVPA_BY_CNAM
# maps every CNAM FormID that owns components to its FVPA so an empty-FVPA row
# can borrow them via its ReferencedBy LVLI(s). _CATEGORY_RECIPE_FVPA maps a
# shared category recipe's CNAM EDID (e.g. ATX_workshop_LL_Collectrons) to its
# FVPA — every collectron is an entry in that leveled list and shares the one
# recipe, but the per-item rows don't carry it, so we assign by category.
# Populated once in main().
_COBJ_FVPA_BY_CNAM = {}
_CATEGORY_RECIPE_FVPA = {}
# Workshop CAMP-build recipes matched by EDID name when there's no structural
# link from the item to its recipe (collectors / resource producers keep the
# recipe on a created-object FormID, not the container). Each entry is
# (name_key, fvpa). Only recipes crafted at the CAMP build bench
# (BNAM WorkshopWorkbench*) are eligible, which excludes cooking/brewing/chem
# recipes that merely share the item's name.
_WORKSHOP_RECIPES = []

# Structural EDID words to drop before name-matching. Only structural/category
# tokens — never product or material words, so e.g. "BrahminMilkMachine" and
# "BabeBrahmin" don't both collapse to "brahmin".
_RECIPE_NOISE = set((
    "score workshop co camp entm reso resource resources collector collectron "
    "utility generators generator decorations decoration containers container "
    "empty atx community f1 the copy condproxy cond proxy category "
    "categoryresources goldvendor vendor w05 babylon"
).split())
_RECIPE_MIN_KEY = 7  # min shared key length to accept a name match


def recipe_name_key(edid):
    """Distinctive lower-case name key for a COBJ/item EDID: split camelCase,
    drop structural words and numeric tokens, keep the rest joined."""
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", edid or "")
    s = re.sub(r"[^A-Za-z0-9]", " ", s).lower()
    out = []
    for w in s.split():
        if w in _RECIPE_NOISE:
            continue
        if re.fullmatch(r"s?\d+|w\d+|\d+mm|\d+|\d+caliber|556", w):
            continue
        if len(w) >= 3:
            out.append(w)
    return "".join(out)


def init_cobj_lvli_index(cobj_rows):
    _COBJ_FVPA_BY_CNAM.clear()
    _CATEGORY_RECIPE_FVPA.clear()
    _WORKSHOP_RECIPES.clear()
    for r in cobj_rows:
        cnam = (r.get("CNAM_FormID") or "").strip().upper()
        fv = (r.get("FVPA") or "").strip()
        if cnam and fv:
            _COBJ_FVPA_BY_CNAM.setdefault(cnam, fv)
        cnam_edid = (r.get("CNAM_EDID") or "").strip()
        if cnam_edid and fv:
            _CATEGORY_RECIPE_FVPA.setdefault(cnam_edid, fv)
    # Second pass (needs the LVLI index above for effective_fvpa).
    for r in cobj_rows:
        if "WorkshopWorkbench" not in (r.get("BNAM_EDID") or ""):
            continue
        fv = effective_fvpa(r)
        if not fv:
            continue
        k = recipe_name_key(r.get("COBJ_EDID") or "")
        if len(k) >= _RECIPE_MIN_KEY:
            _WORKSHOP_RECIPES.append((k, fv))


def match_workshop_recipe(*edids):
    """FVPA of the CAMP-build recipe whose EDID name best matches any of the
    item's EDIDs (entm / reso / cont). Returns '' if nothing clears the
    threshold. Best = longest shared key, tie-broken by closest length so a
    specific recipe wins over a generic one."""
    best_fv, best_len, best_diff = "", 0, 999
    for edid in edids:
        ik = recipe_name_key(edid)
        if len(ik) < _RECIPE_MIN_KEY:
            continue
        for rk, fv in _WORKSHOP_RECIPES:
            if ik in rk or rk in ik:
                L = min(len(ik), len(rk))
                diff = abs(len(ik) - len(rk))
                if L > best_len or (L == best_len and diff < best_diff):
                    best_fv, best_len, best_diff = fv, L, diff
    return best_fv


# CNAM EDID of the shared leveled-list recipe every collectron is built from.
COLLECTRON_RECIPE_CNAM_EDID = "ATX_workshop_LL_Collectrons"


def collectron_shared_fvpa():
    """FVPA shared by all collectrons (Circuitry/Copper/Gears/Steel), resolved
    from the COBJ whose CNAM is the collectron leveled list. '' if not found."""
    return _CATEGORY_RECIPE_FVPA.get(COLLECTRON_RECIPE_CNAM_EDID, "")


def refby_lvli_fids(cobj_row):
    """FormIDs of LVLI leveled lists referencing this COBJ row, from
    ReferencedBy_Flat + Ref_1..Ref_37. Entry format '<FID>:<EDID>:<TYPE>'."""
    fids = []
    blobs = [cobj_row.get("ReferencedBy_Flat", "")]
    blobs += [cobj_row.get("Ref_{}".format(i), "") for i in range(1, 38)]
    for blob in blobs:
        for piece in (blob or "").split("|"):
            bits = piece.split(":")
            if len(bits) >= 3 and bits[2].strip() == "LVLI" and bits[0].strip():
                fids.append(bits[0].strip().upper())
    return fids


def effective_fvpa(cobj_row):
    """FVPA for a COBJ row: its own, else borrowed from the shared LVLI recipe
    (CONDPROXY -> ReferencedBy LVLI -> COBJ whose CNAM == that LVLI)."""
    if not cobj_row:
        return ""
    fv = clean_str(cobj_row.get("FVPA") or "").strip()
    if fv:
        return fv
    for fid in refby_lvli_fids(cobj_row):
        if fid in _COBJ_FVPA_BY_CNAM:
            return _COBJ_FVPA_BY_CNAM[fid]
    return ""

# --- BOOK ---
def parse_book_for_plan(book_row, glob_index):
    result = {"planName": None, "tradeable": None, "goldBullionPrice": None, "vendor": None}
    if not book_row: return result
    result["planName"] = clean_str(book_row.get("FULL") or "")
    blob = " ".join(str(v) for v in book_row.values()).lower()
    result["tradeable"] = not ("nonplayertradeable" in blob or "nonplayertradable" in blob or "unsellableobject" in blob)
    bvgo = clean_str(book_row.get("BVGO") or "")
    if bvgo:
        gf = extract_glob_formid(bvgo)
        if gf:
            price = glob_fltv(glob_index, gf)
            if price is not None: result["goldBullionPrice"] = int(price)
    ref_count = safe_int(book_row.get("ReferencedByCount") or "0")
    for i in range(1, min(ref_count, 30) + 1):
        ref = clean_str(book_row.get("Ref{}".format(i)) or book_row.get("Ref_{}".format(i)) or "")
        if ":LVLI" not in ref.upper(): continue
        rp = ref.split(":")
        if len(rp) >= 2 and "goldvendor" in rp[1].lower():
            for vk, vn in VENDOR_MAP.items():
                if vk in rp[1].lower(): result["vendor"] = vn; break
            if not result["vendor"]: result["vendor"] = "a Gold Bullion Vendor"
            break
    return result

# --- Obtain ---
# Items Bethesda sold on their own, with no bundle found: "certain bundles" would be
# wrong. Evidence per item in data/camp/resource_producers.json -> atom_shop_single.
_ATOM_SHOP_SINGLE = {}
ATOM_SHOP_SINGLE_LINE = "Can be purchased from the Atom Shop when it is in stock."


def resolve_obtain(entm_edid, book_data):
    edid_l = (entm_edid or "").lower()
    season = parse_season_from_edid(entm_edid)
    result = {"method": "unknown", "seasonNumber": season, "goldBullionPrice": book_data.get("goldBullionPrice"),
        "vendor": book_data.get("vendor"), "tradeable": book_data.get("tradeable"),
        "planName": book_data.get("planName"), "display": "", "badge": "default"}
    if "atx_f1_" in edid_l or "_f1_entm_" in edid_l:
        result.update(method="f1", badge="f1", display="Free for Fallout 1st members from the Atom Shop.")
        return result
    if "community" in edid_l:
        result.update(method="community", display="Awarded through a Bethesda community event or promotion.")
        return result
    if season:
        theme = _SEASON_THEMES.get(season, "")
        sb_label = "{} Scoreboard (Season {})".format(theme, season) if theme else "Season {} Scoreboard".format(season)
        # The Scoreboard is always a source of a SCORE_S item, also when a gold
        # vendor sells its plan too: seven collectrons showed only the Gold
        # Bullion row (Duchess, 20 Dec 2026). S<=15 claim, S>=16 tickets. A
        # theme that opens with "A"/"An" takes no "the".
        art = "" if re.match(r"an?\s", sb_label, re.IGNORECASE) else "the "
        result["scoreboardLine"] = "{} {}{}".format(
            "Claim from" if season <= 15 else "Purchase with tickets from", art, sb_label)
        if result["goldBullionPrice"] and result["vendor"]:
            result.update(method="gold", badge="gold",
                display="Purchase from {} for {} Gold Bullion. Requires unlocking the {}.".format(
                    result["vendor"], result["goldBullionPrice"], sb_label))
        else:
            result.update(method="scoreboard", badge="scoreboard",
                display=result["scoreboardLine"])
        return result
    if (entm_edid or "").upper().startswith("ATX_"):
        result.update(method="atom", badge="atom", display="Can be purchased with certain bundles from the Atom Shop.")
        return result
    result.update(method="default", display="Available in the base game.")
    return result

def _thousands(value):
    """1250 -> "1,250". Left untouched when the value is not a plain number."""
    try:
        return "{:,}".format(int(str(value).replace(",", "").strip()))
    except (ValueError, TypeError):
        return str(value)


# --- 9-route obtain routes (camp-item-expands spec) ---
# The one How to Obtain row list for every page (plan checklists, CAMP items,
# apparel): plan_sources.LEDGER_ROWS - 13 rows since Oct 2026 (Badges,
# Containers, Enemies and Scrap to Learn added). Imported, not copied, so the
# CAMP pages can never fall behind again (they were still on the old 9 until
# 12 Dec 2026).
from plan_sources import LEDGER_ROWS as _LEDGER_ROWS
OBTAIN_ROUTE_ORDER = list(_LEDGER_ROWS)

def build_obtain_routes(obtain, book_data):
    """Build the 9-route obtainRoutes array per the camp-item-expands skill spec.
    Each route: {route, populated, lines[], tradeable, dropRate}."""
    method = obtain.get("method", "unknown")
    tradeable = obtain.get("tradeable")
    routes = []
    for route_label in OBTAIN_ROUTE_ORDER:
        entry = {"route": route_label, "populated": False, "lines": [], "tradeable": None, "dropRate": None}
        if route_label == "Scoreboard" and obtain.get("scoreboardLine"):
            entry["populated"] = True
            entry["lines"] = [obtain["scoreboardLine"]]
            entry["tradeable"] = False          # claimed rewards are bound
            entry["dropRate"] = "N/A"
        elif route_label == "Gold Bullion" and method == "gold":
            entry["populated"] = True
            # One labelled line per fact ("Plan: X" / "Vendor: Y" / "Cost: Z") —
            # the renderer splits these into aligned sub-rows. See the
            # camp-item-expands skill, "Route detail formats".
            lines = []
            plan = obtain.get("planName")
            # GNAM_FULL values usually already read "Plan: X", so strip the
            # leading "Plan:" rather than doubling it — otherwise the route
            # renders "Plan: Plan: Auto-Miner Collectron".
            if plan:
                plan = re.sub(r"^\s*plan\s*:\s*", "", str(plan), flags=re.I).strip()
                if plan:
                    lines.append("Plan: {}".format(plan))
            vendor = obtain.get("vendor", "")
            if vendor: lines.append("Vendor: {}".format(vendor))
            price = obtain.get("goldBullionPrice")
            if price: lines.append("Cost: {} Gold Bullion".format(_thousands(price)))
            if not lines: lines = [obtain.get("display", "")]
            entry["lines"] = lines
            entry["tradeable"] = tradeable
            entry["dropRate"] = "N/A"
        elif route_label == "Atom Shop" and method in ("atom", "f1"):
            entry["populated"] = True
            entry["lines"] = [obtain.get("display", "Can be purchased with certain bundles from the Atom Shop.")]
            entry["tradeable"] = False          # Atom Shop unlocks are bound
            entry["dropRate"] = "N/A"
        elif route_label == "Events & Activities" and method == "community":
            entry["populated"] = True
            entry["lines"] = [obtain.get("display", "")]
            entry["tradeable"] = tradeable
            entry["dropRate"] = "N/A"
        elif route_label == "Caps" and method == "default":
            # Base game items typically available via plan vendor
            pass  # leave as N/A unless we have specific vendor data
        routes.append(entry)
    return routes

# --- Subcategory ---
_FOOD_BUCKETS = {"Raw Ingredients", "Cooked Dishes", "Candy", "Drinks",
                 "Dirty Water", "Boiled Water", "Purified Water"}
_JUNK_BUCKETS = {"Scrap & Crafting Materials", "Misc Junk"}


def resource_subcategory(bucket):
    """Food / Junk / Other row tag, from the producer's output bucket (which
    comes from the game's own item tags) - no word lists (12 Dec 2026)."""
    if bucket in _FOOD_BUCKETS: return "food"
    if bucket in _JUNK_BUCKETS: return "junk"
    return "other"

# --- Output-type buckets (resource generators) ---
# Root expands on the Resource Generators page are grouped by what a producer
# OUTPUTS. The bucket is derived generatively from the produced items (majority
# vote), with a producer-EDID fallback for stations that resolve to no drops.
# Empty buckets are still rendered (handled on the front end).
BUCKET_ORDER = [
    "Raw Ingredients", "Cooked Dishes", "Candy", "Drinks",
    "Dirty Water", "Boiled Water", "Purified Water", "Toxic Goo",
    "Ammo", "Weapons", "Chems", "Magazines", "Scrap & Crafting Materials", "Misc Junk",
]

# The game's own record type + keywords decide each produced item's bucket
# (Duchess, 12 Dec 2026). Filled in main() from the LVLI entries (record type
# of every list entry) and the ALCH / MISC exports (keywords). The EDID rules
# in _item_bucket_by_edid() are only used for an item neither source covers.
_ITEM_SIG = {}   # FormID -> "ALCH" / "MISC" / "AMMO" / "WEAP" ...
_ITEM_KW = {}    # FormID -> set of keyword EDIDs


def load_item_tags(lvli_entry_rows, tsv_root):
    for r in lvli_entry_rows or []:
        ref = str(r.get("LVLO_Reference") or "")
        parts = ref.split(":")
        if len(parts) == 3 and re.fullmatch(r"[0-9A-Fa-f]{8}", parts[0]):
            _ITEM_SIG.setdefault(parts[0].upper(), parts[2].strip().upper())
    for pat, col, sig in (("**/ALCH_Export_*.tsv", "Keywords_Flat", "ALCH"),
                          ("**/MISC_Export_*.tsv", "Keywords", "MISC")):
        path = _find_latest_tsv(tsv_root, pat) if tsv_root else None
        if path and re.search(r"_(Effects|Refs|PRPS)\.tsv$", path, re.I):
            alt = re.sub(r"_(Effects|Refs|PRPS)\.tsv$", ".tsv", path, flags=re.I)
            path = alt if os.path.isfile(alt) else path
        if not path:
            print(f"[WARN] no {pat} - produced items of that type fall back to EDID rules", file=sys.stderr)
            continue
        for row in read_tsv(path):
            fid = str(next(iter(row.values())) or "")[-8:].upper()
            raw = row.get(col) or ""
            ks = set(re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\[[0-9A-Fa-f]{8}\]", raw)) \
                or set(k.strip() for k in raw.split("|") if k.strip())
            _ITEM_KW[fid] = ks
            _ITEM_SIG.setdefault(fid, sig)


_CHEM_KW = {"ObjectTypeChem", "ObjectTypeStimpak", "ObjectTypeRadX", "ObjectTypeBloodPack", "ObjectTypeSalve"}


def _item_bucket_by_tags(fid, edid):
    f = str(fid or "")[-8:].upper()
    sig = _ITEM_SIG.get(f, "")
    kw = _ITEM_KW.get(f, set())
    if not sig and not kw:
        return None
    if sig == "AMMO": return "Ammo"
    if sig == "WEAP": return "Weapons"
    if sig == "ALCH":
        if "DrinkTypeWaterDirty" in kw: return "Dirty Water"
        if "DrinkTypeWaterBoiled" in kw: return "Boiled Water"
        if "DrinkTypeWaterPurified" in kw: return "Purified Water"
        if "DrinkTypeWaterFEV" in kw: return "Toxic Goo"
        if "MagazineKeyword" in kw: return "Magazines"
        if kw & _CHEM_KW or any(k.startswith("ChemType") for k in kw): return "Chems"
        if "ObjectTypeCandy" in kw: return "Candy"
        if "ObjectTypeDrink" in kw: return "Drinks"
        if "MealTypeCooked" in kw or "MealTypePackaged" in kw: return "Cooked Dishes"
        if kw & {"MealTypeRaw", "ObjectTypeFood", "ObjectTypeFlowers", "ObjectTypeFish"}: return "Raw Ingredients"
        return None
    if sig == "MISC":
        el = (edid or "").lower()
        # Ores carry no keyword; their EDIDs (Chem_Smelting_Ore_*) are the game's own.
        if kw & {"ObjectTypeComponent", "Junk_ScrapAllJunk"} or "chem_smelting_ore" in el \
                or (el.startswith("c_") and el.endswith("_scrap")):
            return "Scrap & Crafting Materials"
        # A misc item with no tags at all (bait, cooking oil) says nothing
        # about itself: fall through to the EDID rules rather than guess Junk.
        return "Misc Junk" if any(k.startswith(("ObjectType", "Junk_")) for k in kw) else None
    return None

_CHEM_ITEMS = {
    "stimpak", "stimpakdiluted", "superstimpak", "radaway", "radx", "psycho",
    "psychobuff", "psychotats", "buffout", "bufftats", "mentats", "berrymentats",
    "grapementats", "orangementats", "medx", "daytripper", "fury", "overdrive",
    "xcell", "calmex", "daddyo", "bloodpack", "bloodpackirradiated", "healingsalve",
    "ratpoison",
}
_CANDY_ITEMS = {"sugarbombs", "fancyladsnackcakes", "dandyboyapples"}
_DRINK_TOKENS = ("brew_", "whiskey", "bourbon", "beer", "lager", "pilsner", "ale_",
    "nukacola", "nukavictory", "nukaquantum", "_tea", "companytea", "coffee",
    "sarsaparilla")

def _item_bucket(edid, fid=""):
    """Classify one produced item: game record type + keywords first
    (_item_bucket_by_tags), the old EDID rules only when neither covers it."""
    _t = _item_bucket_by_tags(fid, edid)
    if _t: return _t
    return _item_bucket_by_edid(edid)


def _item_bucket_by_edid(edid):
    """Fallback for produced items no export tags (EDID patterns)."""
    el = (edid or "").strip().lower()
    base = re.sub(r"_prewar.*$", "", el)
    base = re.sub(r"_clean$", "", base)
    # Waters / goo
    if "watertoxicgoo" in el: return "Toxic Goo"
    if "waterdirty" in el: return "Dirty Water"
    if "waterboiled" in el: return "Boiled Water"
    if "waterpurified" in el: return "Purified Water"
    # Ammo (incl. fusion-core and plasma-core rechargers)
    if el.startswith("ammo") or "fusioncore" in el or "plasmacore" in el: return "Ammo"
    # Candy
    if "candy" in el or base in _CANDY_ITEMS: return "Candy"
    # Drinks (soda + alcohol + tea/coffee)
    if any(t in el for t in _DRINK_TOKENS): return "Drinks"
    # Chems
    if base in _CHEM_ITEMS or "stimpak" in el or "mentats" in el or "bloodpack" in el:
        return "Chems"
    # Cooked dishes / prepared food
    if any(t in el for t in ("cooked", "jerky", "gourmet", "soup", "tasty", "hotdog",
            "smores", "pemmican", "popcorn", "cakeslice", "pieslice", "mudcookie",
            "macandcheese", "instamash", "salisburysteak", "dogfood", "slimecake")):
        return "Cooked Dishes"
    # Raw ingredients
    if "scrap" not in el and any(t in el for t in ("meat", "herb", "_egg", "egg_",
            "milk", "honey", "cookingflavor", "cookingoil", "_food", "fishing_fish_meal",
            "fishing_bait", "flora", "fruit", "mothmanegg")):
        return "Raw Ingredients"
    # Scrap / crafting materials (incl. smelted ore)
    if (el.startswith("c_") and el.endswith("_scrap")) or "chem_smelting_ore" in el or "_scrap" in el:
        return "Scrap & Crafting Materials"
    return "Misc Junk"

def classify_producer_bucket(drops, *edids):
    """Bucket a producer by majority vote over its produced items; fall back to
    producer-EDID keywords when the station resolves to no drops."""
    from collections import Counter
    votes = Counter(_item_bucket(d.get("item") or "", d.get("formId") or "") for d in (drops or []))
    if votes:
        return sorted(votes.items(), key=lambda kv: (-kv[1], BUCKET_ORDER.index(kv[0])))[0][0]
    blob = " ".join(e for e in edids if e).lower()
    if "steamboiler" in blob or "boiler" in blob: return "Boiled Water"
    if "dirtywater" in blob: return "Dirty Water"
    if "purifiedwater" in blob or "waterresource" in blob or "cooler" in blob: return "Purified Water"
    if "toxicgoo" in blob: return "Toxic Goo"
    if "ammo" in blob: return "Ammo"
    if "food" in blob or "meat" in blob: return "Raw Ingredients"
    if "scrap" in blob or "junk" in blob or "ore" in blob: return "Scrap & Crafting Materials"
    return "Misc Junk"

# --- Image + release date ---
# Collectron art was re-cut as .avif and now lives under
# /wp-content/uploads/guide-images/camp-items/collectrons/, named after the ENTM
# texture handles rather than the ENTM EDID: the main tile is the ETDI stem plus
# the "_l" (large) suffix the storefront textures carry, and each carousel frame
# is its ECIL stem. Resource producer art has now had the same treatment, so it
# uses the identical ETDI-stem/.avif scheme under its own camp-items subfolder;
# the old ENTM-EDID/.webp naming it used to emit pointed at files that were
# never uploaded.
IMAGE_SETS = {
    "collectrons": {
        "base": "/wp-content/uploads/guide-images/camp-items/collectrons",
        "ext": ".avif",
        "main_from": "etdi",
    },
    "camp-items-resource-producers": {
        "base": "/wp-content/uploads/guide-images/camp-items/resource-generators",
        "ext": ".avif",
        "main_from": "etdi",
    },
}

# A handful of physical producers have an ENTM row that carries no ETDI, so no
# tile name can be derived even though the art exists. camp_config supplies the
# stem by display name from data/camp/resource_producers.json — an override
# table, kept out of here for the reason every other CAMP page keeps its own out
# of the Python.
_PRODUCER_ETDI_BY_NAME = {}

# FormID -> why the item is deliberately off its page, from the "excluded" table
# in data/camp/<page>.json. Cut records Bethesda never shipped still arrive in
# the ENTM export and are appended by build_entitlement_only_items() to keep the
# page complete, which is right for something that MIGHT ship and wrong for
# something that never will: it leaves a row whose art cannot exist, so the page
# shows a permanent placeholder and every missing-image sweep reports it again.
# Excluding it here keeps the reasoning as data instead of losing it.
_EXCLUDED_BY_PAGE = {}

def drop_excluded(items, page):
    """Remove the rows data/camp/<page>.json marks excluded. Logs each one."""
    table = _EXCLUDED_BY_PAGE.get(page) or {}
    if not table:
        return items
    kept, dropped = [], []
    for it in items:
        reason = table.get((it.get("formId") or "").strip().upper())
        if reason:
            dropped.append("{} ({})".format(it.get("displayName") or it.get("formId"), reason))
        else:
            kept.append(it)
    for d in dropped:
        print("  excluded from {}: {}".format(page, d), file=sys.stderr)
    return kept

def producer_etdi_fallback(display_name):
    return _PRODUCER_ETDI_BY_NAME.get(clean_str(display_name or ""), "")

def _image_set(subfolder):
    return IMAGE_SETS.get(subfolder, {
        "base": "/wp-content/uploads/storefront/{}".format(subfolder),
        "ext": ".webp",
        "main_from": "edid",
    })

def image_webp_url(entm_row, subfolder, etdi_override=""):
    if not entm_row and not etdi_override: return None
    entm_row = entm_row or {}
    # Reuse an image already hosted elsewhere on the site before inventing a new
    # path — no point uploading the same tile twice.
    reuse = HOSTED.find(edid=clean_str(entm_row.get("EDID") or ""),
                        texture=clean_str(entm_row.get("ETDI") or "") or etdi_override)
    if reuse: return reuse
    cfg = _image_set(subfolder)
    if cfg["main_from"] == "etdi":
        raw = clean_str(entm_row.get("ETDI") or "") or clean_str(etdi_override or "")
        stem = os.path.splitext(raw)[0].lower()
        if not stem: return None
        # A few ETDI handles already carry the "_l" (large) suffix — SirLoin is
        # one — so only append it when it isn't there, or the name doubles up
        # into "..._sirloin_l_l".
        if not stem.endswith("_l"): stem += "_l"
        return "{}/{}{}".format(cfg["base"], stem, cfg["ext"])
    edid = (entm_row.get("EDID") or "").strip().lower()
    return "{}/{}{}".format(cfg["base"], edid, cfg["ext"]) if edid else None

def split_ecil(entm_row):
    """Carousel frame names for one ENTM row.

    The export packs EVERY frame into ECIL_1 as one unseparated run of .dds
    names ("..._C1.dds..._C2.dds..._C3.dds"), which is why the carousel URLs
    used to come out concatenated into a single broken path. Split them back
    apart on the .dds boundary, and still read the numbered columns in case a
    future export starts filling them properly."""
    names = []
    for i in range(1, safe_int(entm_row.get("ECIL_Count") or "0") + 1):
        raw = clean_str(entm_row.get("ECIL_{}".format(i)) or "")
        if raw:
            names.extend(m.group(0) for m in re.finditer(r".+?\.dds", raw, re.IGNORECASE))
    seen, out = set(), []
    for n in names:
        if n.lower() not in seen:
            seen.add(n.lower()); out.append(n)
    return out

def image_carousel_urls(entm_row, subfolder):
    if not entm_row: return []
    cfg = _image_set(subfolder)
    return ["{}/{}{}".format(cfg["base"], os.path.splitext(n)[0].lower(), cfg["ext"])
            for n in split_ecil(entm_row)]

def release_date_from_edid(edid):
    sn = parse_season_from_edid(edid)
    return SEASON_DATES.get(sn) if sn else None

def load_previous_release_dates(dist_path):
    if not dist_path or not os.path.exists(dist_path): return {}
    try:
        with open(dist_path, "r", encoding="utf-8") as f: data = json.load(f)
        out = {}
        for it in (data.get("items") or []):
            fid = str(it.get("formId") or "").strip().upper()
            rd = str(it.get("releaseDate") or "").strip()
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", rd): out[fid] = rd
        return out
    except Exception: return {}

# --- RESO filtering ---
# The bare ScrapResource* family (ScrapResourceGold, ScrapResourceCopper,
# ScrapResourceCircuitry, ...) are raw junk-scrap actor values, NOT stations.
# They were being grouped as collectrons, which is where the bogus "Scavenging
# Station" entry came from — it was ScrapResourceGold, while the real gold
# station (ATX_Resource_Collectron_Gold) fell off the page entirely.
RAW_SCRAP_RESOURCE = re.compile(r"^(ScrapResource|ScavengeResource)", re.IGNORECASE)

def is_camp_resource(reso_edid):
    edid_u = (reso_edid or "").strip().upper()
    if RAW_SCRAP_RESOURCE.match((reso_edid or "").strip()):
        return False
    # Standard ATX / SCORE / F1 prefixed camp items
    if re.match(r"^(ATX_|SCORE_S\d+_|ATX_F1_)", edid_u):
        if any(kw in edid_u for kw in ("RESOURCE", "COLLECTRON", "COLLECTOR", "BEEHIVE",
                                         "CHICKENCOOP", "BRAHMIN", "MORBIDWELL", "TOXICBOB",
                                         "PEPPINO", "SIRLOIN", "LIBERATED", "EVIDENCE")):
            return True
    # Pets resource producers
    if re.match(r"^PETS_", edid_u) and "RESOURCE" in edid_u: return True
    # Catch-all for any RESO with "Resource" or "Collector" anywhere in EDID
    if "RESOURCE" in edid_u or "COLLECTOR" in edid_u or "COLLECTRON" in edid_u:
        return True
    # Explicit whitelist for edge cases
    if edid_u in ("ATX_MORBIDWELL",): return True
    return False

def is_collectron_edid(reso_edid):
    return bool(re.search(r"Collectron", reso_edid or "", re.IGNORECASE))

# --- ENTM matching ---
def find_entm_via_cont_refs(cont_row, entm_formid_index):
    for i in range(1, min(safe_int(cont_row.get("ReferencedByCount") or "0"), 1225) + 1):
        ref = clean_str(cont_row.get("Ref_{}".format(i)) or "")
        if ref and ":ENTM" in ref.upper():
            fid = extract_formid_from_ref(ref)
            if fid and fid in entm_formid_index: return entm_formid_index[fid]
    return None

def find_entm_via_cobj_refs(cont_formid, cobj_rows, entm_formid_index):
    cont_fid = (cont_formid or "").strip().upper()
    if not cont_fid: return None
    for r in cobj_rows:
        if (r.get("CNAM_FormID") or "").strip().upper() != cont_fid: continue
        all_refs = []
        rf = clean_str(r.get("ReferencedBy_Flat") or "")
        if rf: all_refs.append(rf)
        for i in range(1, min(safe_int(r.get("ReferencedByCount") or "0"), 37) + 1):
            ref = clean_str(r.get("Ref_{}".format(i)) or "")
            if ref: all_refs.append(ref)
        for ref_str in all_refs:
            for seg in ref_str.split("|"):
                seg = seg.strip()
                if ":ENTM" in seg.upper():
                    fid = extract_formid_from_ref(seg)
                    if fid and fid in entm_formid_index: return entm_formid_index[fid]
    return None

def build_list_gates(lvli_entry_rows):
    """{CONT FormID: (build list FormID, ENTM FormID)} for containers a workshop build
    list hands out behind HasEntitlement. The Steam Boiler shares the Water Boiler's
    recipe and RESO, so this is the only record tying it to its own Atom Shop entry
    (23 Dec 2026)."""
    out = {}
    for r in lvli_entry_rows:
        ref = (r.get("LVLO_Reference") or "").split(":")
        if len(ref) < 3 or ref[2] != "CONT": continue
        conds = " ".join(v for k, v in r.items() if k and k.startswith("Cond") and isinstance(v, str))
        m = re.search(r"HasEntitlement\(.*?\[ENTM:([0-9A-Fa-f]{8})\]", conds)
        if m:
            out.setdefault(ref[0].strip().upper(),
                           ((r.get("LVLI_FormID") or "").strip().upper(), m.group(1).upper()))
    return out


def workshop_count_limits(tsv_root):
    """{COBJ FormID: {"camp": n, "workshop": n}} from the *WorkshopCount* GLOBs, the
    game's own build limits. Streamed: the GLOB export is thousands of columns wide."""
    path = _find_latest_tsv(tsv_root, "**/GLOB_Export_*.tsv") if tsv_root else None
    out = {}
    if not path: return out
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as fh:
        for row in csv.reader(fh, delimiter="\t"):
            if len(row) < 5 or "workshopcount" not in row[1].lower() or starts_cut(row[1]): continue
            val = safe_float(row[2])
            if val is None: continue
            kind = "camp" if row[1].lower().endswith("_camp") else "workshop"
            for ref in row[4:]:
                parts = ref.split(":")
                if len(parts) >= 3 and parts[2] == "COBJ":
                    out.setdefault(parts[0].upper(), {})[kind] = int(val)
    return out


def build_recipe_index(cobj_rows, lvli_entry_rows):
    """({object FormID: [COBJ FormIDs that build it]}, [collectron COBJ FormIDs]).
    A recipe's CNAM is the object itself or a leveled list of it and its skins."""
    kids = {}
    for r in lvli_entry_rows:
        ref = (r.get("LVLO_Reference") or "").split(":")[0].strip().upper()
        if ref: kids.setdefault((r.get("LVLI_FormID") or "").strip().upper(), []).append(ref)
    recipes, collectron = {}, []
    for r in cobj_rows:
        cnam, cobj = (r.get("CNAM_FormID") or "").strip().upper(), (r.get("COBJ_FormID") or "").strip().upper()
        if not cnam or _NOT_A_BUILD_RECIPE.search((r.get("COBJ_EDID") or "").strip()): continue
        if (r.get("CNAM_EDID") or "").strip() == COLLECTRON_RECIPE_CNAM_EDID: collectron.append(cobj)
        todo, seen = [cnam], set()
        while todo:
            f = todo.pop()
            if f in seen: continue
            seen.add(f)
            recipes.setdefault(f, []).append(cobj)
            todo.extend(kids.get(f, ()))
    return recipes, collectron


def build_limit_lines(item, recipes, collectron_recipes, limits):
    """The two "Build Limit" lines, read from the item's own recipe (Duchess, 24 Dec
    2026: they were typed in as 1 and 0). No recipe, or cut = "—". A recipe with no
    WorkshopCount GLOB has no limit in the game files."""
    mine = collectron_recipes if item.get("isCollectron") else recipes.get((item.get("contFormId") or "").upper(), [])
    if not mine or item.get("status") == "cut":
        camp = work = "—"
    else:
        lim = next((limits[c] for c in mine if c in limits), None)
        if lim is None:
            camp = work = ("No set limit (needs a matching resource deposit)"
                           if "Extractor" in (item.get("displayName") or "") else "No limit")
        else:
            # One GLOB on its own is the limit everywhere.
            work = lim.get("workshop", lim.get("camp")); camp = lim.get("camp", work)
    return "Build Limit per Camp: {}\nBuild Limit per Workshop: {}\n".format(camp, work)


def _name_token(edid):
    s = (edid or "").lower()
    for prefix in (r"score_s\d+_", r"atx_f1_", r"atx_community\d*_\w+_", r"atx_"):
        s = re.sub("^{}".format(prefix), "", s)
    s = re.sub(r"^(entm_|camp_|utility_|resource_|resources?_|collector_|collectron_)+", "", s)
    return re.sub(r"_(entm|camp|utility|resource|collector|collectron)_", "_", s)

# Collectron entitlement EDIDs are highly regular:
#   {prefix}_ENTM_CAMP_Utility_Collectron_{Token}
# so a direct token index beats the fuzzy scorer below, which was failing for 13
# of them — and a failed ENTM match meant no FULL name (the page fell back to a
# prettified RESO EDID, e.g. "Peppino Collectron Station" instead of "Peppino the
# Clown Collectron Station") AND no imageUrl at all.
_COLLECTRON_ENTM_TOKEN = re.compile(r"_ENTM_CAMP_Utility_Collectron_(.+)$", re.IGNORECASE)

def build_collectron_entm_index(entm_rows):
    """token(lower) -> ENTM row. Cut/dupe rows are indexed too; callers decide."""
    idx = {}
    for r in entm_rows:
        m = _COLLECTRON_ENTM_TOKEN.search(clean_str(r.get("EDID") or ""))
        if not m: continue
        tok = m.group(1).strip().lower()
        if "duplicate" in tok:            # ATX_..._GoldBotDUPLICATE000 carries the WRONG FULL
            continue
        # A live row always beats a zzz-prefixed cut row for the same token.
        if tok in idx and starts_cut(clean_str(r.get("EDID") or "")):
            continue
        idx[tok] = r
    return idx

# Station EDIDs that don't share any token with their entitlement.
COLLECTRON_TOKEN_ALIASES = {
    "scrapall": "scavenger",   # ATX_Resource_Scrap_CollectronAll -> Scavenger
    "scrap":    "scavenger",
    # ENTM ..._EvidenceCollectionAssistantCollectron_ECT: without this the page
    # listed the station twice, once with no picture (20 Dec 2026).
    "evidencecollectionassistant": "evidencecollectionassistantcollectronect",
}

def collectron_store_state(entm_row):
    """Can a player have this collectron at all? Read off its own ENTM record.

    "cut"        - zzz record, or nothing that builds or sells it references
                   the entitlement (no build list, recipe or gold-vendor list):
                   Free States and Copper, Dec 2026.
    "unreleased" - on the build list, but the store record has no store
                   category yet, so the Atom Shop cannot list it (FloraTron on
                   live, Dec 2026; the PTS record already has one).
    ""           - normal.
    Every answer flips by itself when Bethesda finishes the record."""
    if not entm_row: return ""
    if starts_cut(clean_str(entm_row.get("EDID") or "")): return "cut"
    refs = clean_str(entm_row.get("ReferencedBy") or "")
    # A Scoreboard / gold item is tied to its recipe by a ..._COBJ_..._Condition
    # record instead of sitting on a list itself.
    if not re.search(r":(?:LVLI|COBJ)(?:\||$)|_COBJ_\w*:CNDF", refs): return "cut"
    if not clean_str(entm_row.get("KEYWORDS") or ""): return "unreleased"
    return ""

# Generic words that carry no identity — stripped before tokenising.
_GENERIC_TOKENS = {"atx", "score", "zzz", "entm", "camp", "utility", "resource",
                   "resourceav", "collectron", "collector", "station", "f1",
                   "community2020", "atlas", "co"}

def _norm_token(s):
    """Comparison form: lowercase, letters+digits only. Collapses the
    camelCase/underscore mismatch between MrFarmhand and mr_farmhand."""
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())

def _token_candidates(src):
    """Every contiguous run of identity-bearing words in an EDID, longest first.
    Splits on underscores AND camelCase so ATX_PeppinoResource_Collector and
    ATX_Resource_Collectron_BoS_MissionSupplies both yield usable tokens."""
    s = re.sub(r"_?S\d+_", "_", src or "", flags=re.IGNORECASE)
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", s)          # camelCase -> snake
    parts = [p for p in re.split(r"[^A-Za-z0-9]+", s) if p]
    kept = [p.lower() for p in parts if p.lower() not in _GENERIC_TOKENS]
    out = []
    for i in range(len(kept)):
        for j in range(len(kept), i, -1):
            out.append(_norm_token("".join(kept[i:j])))
    return [t for t in sorted(set(out), key=len, reverse=True) if t]

def find_entm_via_collectron_token(reso_edid, cont_edid, entm_token_idx):
    """Match a station to its entitlement by token, longest candidate first.

    Matching is EXACT on the normalised token, with one narrow allowance for the
    "...Bot" entitlement suffix (station says 'Gold', entitlement says 'GoldBot').
    Loose prefix matching is deliberately NOT used: it silently bound Red Rocket
    to Auto-Miner on 'auto' and Nuka Quantum to Nuka-Cola on 'nuka'."""
    norm_idx = {}
    for k, r in entm_token_idx.items():
        norm_idx.setdefault(_norm_token(k), r)
    cands = []
    for src in (cont_edid or "", reso_edid or ""):
        cands.extend(_token_candidates(src))
    cut = None      # a retired entitlement only when no live one matches (the Silver station)
    for t in sorted(set(cands), key=len, reverse=True):
        t = _norm_token(COLLECTRON_TOKEN_ALIASES.get(t, t))
        if len(t) < 3: continue
        for probe in (t, t + "bot", t + "collectron", t + "station"):
            r = norm_idx.get(probe)
            if r and not starts_cut(r.get("EDID")): return r
            cut = cut or r
    return cut

def build_entitlement_only_items(entm_token_idx, covered_edids, today):
    """Collectron entitlements with NO RESO record behind them.

    They exist in the store data but nothing in game produces from them, so the
    RESO-driven grouping above can never emit them. Surface them anyway, flagged
    per the house rule: zzz/CUT/DEL prefix -> cut, otherwise -> unreleased."""
    out = []
    for _tok, r in sorted(entm_token_idx.items()):
        edid = clean_str(r.get("EDID") or "")
        if not edid or edid.upper() in covered_edids: continue
        name = clean_str(r.get("FULL") or "")
        if not name: continue
        fid = clean_str(r.get("FormID") or "")
        status = collectron_store_state(r) or "unreleased"
        # Even entitlement-only (cut/unreleased) collectrons must carry the same
        # obtainRoutes + buildInfo shape as the RESO-backed ones, or the camp-items
        # JSON contract (verify_camp_items_json.py, which requires non-empty
        # 'obtainRoutes' and 'buildInfo' on every collectron) fails the build.
        # Derive them from the ENTM EDID we have; there is no RESO/container here,
        # so buildInfo uses the standard defaults (1 per camp, non-powered, no
        # flamingo cost) and the obtain routes come out all-N/A unless the EDID
        # itself names an Atom Shop / F1 / scoreboard source.
        _book_data = {"planName": None, "tradeable": None,
                      "goldBullionPrice": None, "vendor": None}
        _obtain = resolve_obtain(edid, _book_data)
        _obtain_routes = build_obtain_routes(_obtain, _book_data)
        _build_info = ("Build Limit per Camp: {}\nBuild Limit per Workshop: {}\n"
                       "Power Required: {}\nFlamingo Units: {}").format(1, 0, "No", "—")
        out.append({
            "formId": fid, "edid": edid,
            "resoFormId": "", "contFormId": "", "entmFormId": fid,
            "displayName": name,
            "description": clean_desc(r.get("DESC") or ""),
            "imageUrl": image_webp_url(r, "collectrons"),
            "imageCarousel": image_carousel_urls(r, "collectrons"),
            "imageDds": clean_str(r.get("ETDI") or ""),
            "imageFolder": clean_str(r.get("ETIP") or ""),
            "isCollectron": True,
            "production": {"intervalHours": None, "intervalDisplay": None,
                           "resourceName": "", "resourceEdid": "",
                           "drops": [], "modes": []},
            "station": {"capacity": None, "powerRequired": False,
                        "flamingoUnits": None, "lockable": None},
            "crafting": {"components": []}, "craftingRequirements": [],
            "howToObtain": _obtain, "obtainRoutes": _obtain_routes,
            "buildInfo": _build_info,
            "seasonNumber": _obtain.get("seasonNumber"),
            "cutContent": status == "cut",
            "status": status,
            "releaseDate": "",
        })
    return out

def find_entm_by_token_match(entm_rows, reso_edid):
    reso_tok = _name_token(reso_edid).replace("_", " ").strip()
    if not reso_tok: return None
    collectron_suffix = ""
    m = re.search(r"(?:_Collectron_?|_Collector_?|_Resource_?)(.+)$", reso_edid, re.IGNORECASE)
    if m: collectron_suffix = m.group(1).lower().rstrip("_").replace("_resource", "").replace("_collector", "")
    best, best_score = None, 0
    for r in entm_rows:
        edid = (r.get("EDID") or "").strip()
        if not edid or starts_cut(edid): continue
        edid_l = edid.lower()
        if "_entm_" not in edid_l or "camp" not in edid_l: continue
        score = 0
        if collectron_suffix and collectron_suffix in edid_l: score += 10
        for word in reso_tok.split():
            if len(word) >= 4 and word in edid_l: score += 2
        rs = parse_season_from_edid(reso_edid)
        es = parse_season_from_edid(edid)
        if rs and rs == es: score += 5
        elif rs and es and rs != es: score -= 3
        if score > best_score: best_score, best = score, r
    return best if best_score >= 4 else None

# --- Terminal mode grouping ---
def detect_mode_name(reso_edid):
    m = re.search(r"(?:Collectron|Collector)_([A-Za-z_]+?)(?:_resource)?$", (reso_edid or "").strip(), re.IGNORECASE)
    if m:
        suffix = m.group(1)
        if suffix in MODE_DISPLAY_MAP: return MODE_DISPLAY_MAP[suffix]
        name = re.sub(r"([a-z])([A-Z])", r"\1 \2", suffix)
        return name.replace("_", " ").replace("And", "&").strip()
    return "Default"

def _reso_station_base(reso_edid):
    edid = (reso_edid or "").strip()
    for suffix in MODE_SUFFIXES:
        if edid.endswith(suffix): return edid[:-len(suffix)]
    return edid

def group_reso_by_station(reso_rows, avif_edid_to_cont):
    eligible = []
    for reso_row in reso_rows:
        reso_edid = clean_str(reso_row.get("EDID") or "")
        if not reso_edid or is_excluded(reso_edid) or not is_camp_resource(reso_edid): continue
        avif_edid = extract_avif_edid(clean_str(reso_row.get("NAM1_ActorValue") or ""))
        cont_row = avif_edid_to_cont.get((avif_edid or "").upper()) if avif_edid else None
        cont_fid = (cont_row.get("FormID") or "").strip().upper() if cont_row else None
        eligible.append((_reso_station_base(reso_edid), cont_fid, reso_row))
    base_to_cont = {}
    for base_edid, cont_fid, _ in eligible:
        if cont_fid and base_edid not in base_to_cont: base_to_cont[base_edid] = cont_fid
    groups = {}
    for base_edid, cont_fid, reso_row in eligible:
        gk = cont_fid or base_to_cont.get(base_edid) or "BASE_{}".format(base_edid)
        groups.setdefault(gk, []).append(reso_row)
    return groups


# --- Public-workshop built-ins (Oct 2026) ---
# is_camp_resource() accepts any RESO with "Resource" in its EDID, which let a
# public workshop's BUILT-IN collectors onto the CAMP page: the Sunshine Meadows
# Food Packaging collectors (shown as "Food Packaged"), the Munitions Factory
# AmmoResource* records ("Ammo Resource45caliber"), the Fusion Core Processor,
# Ore Extractor and so on. A player can't build those in a C.A.M.P.
#
# The test is generative, three facts from the exports:
#   1. no Atom Shop entitlement (ENTM)
#   2. placed by a public-workshop REFR (a *WorkshopRef in the RESO's refs)
#   3. NOT player-buildable: no live, non-repair COBJ builds an object that
#      carries the RESO's resource actor value (COBJ CNAM -> through LVLI entries
#      -> ACTI / FURN / CONT Prop_N_AV), builds its container, or builds an object
#      of the same name (Ashforge's COBJ builds a pack-in). A *_REPAIR COBJ only
#      repairs the native machine, so it does not count.
# Extractors and water purifiers have real build recipes and stay on the page.
# The built-ins go to dist/workshop_producers.json instead (same shape, NOT read
# by the CAMP page) so the farming guides can still show "claim the workshop" as
# a source, with the workshop named from LCTN.
_NOT_A_BUILD_RECIPE = re.compile(r"(?i)_repair$|^(zzz|cut_|del_|deprecated_)|test")


def _prop_av_tokens(row):
    out = set()
    for k, v in row.items():
        if k and re.fullmatch(r"Prop_\d+_AV", k) and v:
            v = v.strip()
            m = re.search(r"\[AVIF:([0-9A-Fa-f]{8})\]", v)
            if m:
                out.add(m.group(1).upper())
            out.add(v.split(":")[0].split(" ")[0].upper())
    return out


def build_buildable_index(cobj_rows, lvli_entry_rows, object_tables):
    obj_av = {}
    for rows, key in object_tables:
        for r in rows:
            fid = (r.get(key) or "").strip().upper()
            if fid:
                obj_av.setdefault(fid, set()).update(_prop_av_tokens(r))
    kids = {}
    for r in lvli_entry_rows:
        ref = (r.get("LVLO_Reference") or "").split(":")
        if ref and ref[0].strip():
            kids.setdefault((r.get("LVLI_FormID") or "").strip().upper(), []).append(ref[0].strip().upper())

    def expand(fid, depth=0, seen=None):
        seen = seen if seen is not None else set()
        if fid in seen or depth > 5:
            return seen
        seen.add(fid)
        for c in kids.get(fid, ()):
            expand(c, depth + 1, seen)
        return seen

    objs, avs, names = set(), set(), set()
    for r in cobj_rows:
        if _NOT_A_BUILD_RECIPE.search((r.get("COBJ_EDID") or "").strip()):
            continue
        c = (r.get("CNAM_FormID") or "").strip().upper()
        if not c:
            continue
        nm = (r.get("CNAM_FULL") or "").strip().lower()
        if nm:
            names.add(nm)
        for o in expand(c):
            objs.add(o)
            avs |= obj_av.get(o, set())
    return {"objects": objs, "avs": avs, "names": names}


def _reso_refs(reso_row):
    return [v.strip() for k, v in reso_row.items()
            if k and re.fullmatch(r"Ref\d+", k) and v and v.strip()]


def _workshop_placed(grp):
    return any("WorkshopRef" in x and x.endswith(":REFR") for r in grp for x in _reso_refs(r))


def _player_buildable(grp, cont_row, display_name, idx):
    if cont_row and (cont_row.get("FormID") or "").strip().upper() in idx["objects"]:
        return True
    if (display_name or "").strip().lower() in idx["names"]:
        return True
    for r in grp:
        av = clean_str(r.get("NAM1_ActorValue") or "")
        m = re.search(r"\[AVIF:([0-9A-Fa-f]{8})\]", av)
        if (m and m.group(1).upper() in idx["avs"]) or av.split(" ")[0].upper() in idx["avs"]:
            return True
    return False


def build_workshop_names(lcsr_rows, lctn_rows):
    """Workshop REFR FormID -> its location's FULL name (LCSR WorkshopRefType row)."""
    loc = {(r.get("LCTN_FormID") or "").strip().upper(): (r.get("LCTN_FULL") or "").strip()
           for r in lctn_rows}
    out = {}
    for r in lcsr_rows:
        if (r.get("LocRefType_EDID") or "").strip() == "WorkshopRefType":
            nm = loc.get((r.get("LCTN_FormID") or "").strip().upper())
            if nm:
                out[(r.get("Ref_FormID") or "").strip().upper()] = nm
    return out


def _workshop_names(grp, names_by_ref):
    out = set()
    for r in grp:
        for x in _reso_refs(r):
            if x.endswith(":REFR"):
                nm = names_by_ref.get(x.split(":")[0].upper())
                if nm:
                    out.add(nm)
    return sorted(out)

# --- Core builder ---
def build_station_item(reso_rows, cont_row, entm_row, cobj_row, book_row,
    glob_index, glob_edid_index, entries_index, list_index, is_collectron, subfolder, prev_release_dates, today):
    primary_reso = reso_rows[0]
    for r in reso_rows:
        edid = clean_str(r.get("EDID") or "")
        if not re.search(r"_(MeleeAndAmmo|AlcoholAndChems|WeaponsAndAmmo|Proletariat|Revolutionary|Party|Treats|Electronics_Junk|All)$", edid, re.IGNORECASE):
            primary_reso = r; break
    primary_edid = clean_str(primary_reso.get("EDID") or "")
    primary_fid = clean_str(primary_reso.get("FormID") or "")
    if entm_row:
        display_name = clean_str(entm_row.get("FULL") or entm_row.get("NNAM") or "")
        description = clean_desc(entm_row.get("DESC") or "")
    elif cont_row:
        display_name = clean_str(cont_row.get("FULL") or "")
        description = ""
    else:
        display_name, description = prettify_edid_name(primary_edid), ""
    if not display_name: return None
    modes = []
    for reso_row in reso_rows:
        re_edid = clean_str(reso_row.get("EDID") or "")
        re_fid = clean_str(reso_row.get("FormID") or "")
        mode_name = detect_mode_name(re_edid) if len(reso_rows) > 1 else "Default"
        lvli_fid = extract_lvli_formid(clean_str(reso_row.get("NAM2_Produce") or ""))
        drops = consolidate_drops(resolve_drops_via_rng76(_RNG_RESOLVER, lvli_fid)) if lvli_fid else []
        modes.append({"name": mode_name, "resoFormId": re_fid, "lvliFormId": lvli_fid or "",
                      "resourceName": resource_name_for_reso(reso_row), "drops": drops})
    interval_hours, interval_str = None, None
    nam4 = clean_str(primary_reso.get("NAM4_Interval") or "")
    if nam4:
        gfid = extract_glob_formid(nam4)
        if gfid:
            fltv = glob_fltv(glob_index, gfid)
            if fltv is not None: interval_hours, interval_str = fltv, interval_display(fltv)
    cont_props = parse_cont_properties(cont_row) if cont_row else {"capacity": None, "powerRequired": False, "flamingoUnits": None, "lockable": None}
    _cobj_fvpa = effective_fvpa(cobj_row)
    if not _cobj_fvpa and is_collectron:
        # Every collectron is built from the one shared leveled-list recipe; the
        # per-item COBJ rows don't carry the FVPA, so assign it by category.
        _cobj_fvpa = collectron_shared_fvpa()
    if not _cobj_fvpa:
        # Collectors / resource producers keep their recipe on a created-object
        # FormID, not the container, so cobj_idx misses them. Match the CAMP
        # build recipe by EDID name (workshop bench only — see match_workshop_recipe).
        _cobj_fvpa = match_workshop_recipe(
            clean_str(entm_row.get("EDID") or "") if entm_row else "",
            primary_edid,
            clean_str(cont_row.get("EDID") or "") if cont_row else "",
        )
    components = parse_crafting_components(_cobj_fvpa) if _cobj_fvpa else []
    book_data = parse_book_for_plan(book_row, glob_index)
    entm_edid = clean_str(entm_row.get("EDID") or primary_edid) if entm_row else primary_edid
    obtain = resolve_obtain(entm_edid, book_data)
    obtain_routes = build_obtain_routes(obtain, book_data)
    cont_fid = clean_str(cont_row.get("FormID") or "") if cont_row else ""
    entm_fid = clean_str(entm_row.get("FormID") or "") if entm_row else ""
    fid_key = formid8(entm_fid or primary_fid)
    release_date = prev_release_dates.get(fid_key) or release_date_from_edid(entm_edid) or today
    # Flat drops list for backward compat: merge all mode drops, one row per
    # formId, keeping the HIGHEST chance across modes. Keeping the first mode's
    # row hid the Fasnacht Treats mode's Sugar Bombs (3.125%) behind the cut
    # Party mode's 0%.
    _best_drop = {}
    for m in modes:
        for d in m.get("drops", []):
            prev = _best_drop.get(d["formId"])
            if prev is None or d.get("chance", 0) > prev.get("chance", 0):
                _best_drop[d["formId"]] = d
    flat_drops = list(_best_drop.values())
    flat_drops.sort(key=lambda d: -d.get("chance", 0))
    # What the station produces, as the game labels it (AVIF FULL). Prefer the
    # primary RESO; multi-mode stations whose every RESO carries a mode suffix
    # (Fasnacht Party/Treats) fall back to the first mode that resolved a name.
    resource_edid = (extract_avif_edid(clean_str(primary_reso.get("NAM1_ActorValue") or "")) or "")
    resource_name = resource_name_for_reso(primary_reso)
    if not resource_name:
        resource_name = next((m.get("resourceName") for m in modes if m.get("resourceName")), "")
    season_num = obtain.get("seasonNumber")
    # Producers whose ENTM row has no ETDI still have art on disk; the override
    # table names its stem so the tile is linked instead of silently dropped.
    _etdi_fallback = ""
    if not (entm_row and clean_str(entm_row.get("ETDI") or "")):
        _etdi_fallback = producer_etdi_fallback(display_name)
    item = {
        "formId": entm_fid or primary_fid, "edid": entm_edid,
        "resoFormId": primary_fid, "contFormId": cont_fid,
        "entmFormId": entm_fid,
        "displayName": display_name, "description": description,
        "imageUrl": image_webp_url(entm_row, subfolder, _etdi_fallback),
        "imageCarousel": image_carousel_urls(entm_row, subfolder),
        "imageDds": (clean_str(entm_row.get("ETDI") or "") if entm_row else "") or _etdi_fallback,
        "imageFolder": clean_str(entm_row.get("ETIP") or "") if entm_row else "",
        "isCollectron": is_collectron,
        "production": {
            "intervalHours": interval_hours, "intervalDisplay": interval_str,
            "resourceName": resource_name, "resourceEdid": resource_edid,
            "drops": flat_drops, "modes": modes,
        },
        "station": cont_props,
        "crafting": {"components": components},
        "craftingRequirements": fvpa_to_array(_cobj_fvpa) if _cobj_fvpa else [],
        "howToObtain": obtain,
        "obtainRoutes": obtain_routes,
        "buildInfo": "Build Limit per Camp: {}\nBuild Limit per Workshop: {}\nPower Required: {}\nFlamingo Units: {}".format(
            "\u2014", "\u2014",   # real limits: build_limit_lines() in main()
            "Yes" if cont_props.get("powerRequired") else "No",
            cont_props.get("flamingoUnits") or "—",
        ),
        "seasonNumber": season_num,
        "releaseDate": release_date,
        "cutContent": starts_cut(primary_edid),
        "status": item_status(primary_edid, modes, has_reso=True),
    }
    if not is_collectron:
        item["bucket"] = classify_producer_bucket(flat_drops, primary_edid, entm_edid)
        item["subcategory"] = resource_subcategory(item["bucket"])
    return item

# --- Main ---
def main():
    ap = argparse.ArgumentParser(description="Build collectrons + resource producers JSON")
    ap.add_argument("--tsv-root", default=None)
    ap.add_argument("--reso", action="append"); ap.add_argument("--cont", action="append")
    ap.add_argument("--entm", action="append"); ap.add_argument("--cobj", action="append")
    ap.add_argument("--book", action="append"); ap.add_argument("--lvli-list", action="append")
    ap.add_argument("--lvli-entries", action="append"); ap.add_argument("--glob", action="append")
    ap.add_argument("--avif", action="append")
    ap.add_argument("--outdir", required=True)
    args = ap.parse_args()
    root = args.tsv_root
    print("Loading TSVs...", file=sys.stderr)
    reso_rows = load_latest_tsv(root, args.reso, "**/RESO_Export_*.tsv")
    cont_rows = load_latest_tsv(root, args.cont, "**/CONT_Export_*.tsv")
    entm_rows = load_latest_tsv(root, args.entm, "**/ENTM_Export_*.tsv")
    cobj_rows = load_latest_tsv(root, args.cobj, "**/COBJ_Export_*.tsv")
    book_rows = load_latest_tsv(root, args.book, "**/BOOK_Export_*.tsv")
    lvli_list_rows = load_latest_tsv(root, args.lvli_list, "**/*LVLI*List*.tsv")
    lvli_entry_rows = load_latest_tsv(root, args.lvli_entries, "**/*LVLI*Entries*.tsv")
    load_item_tags(lvli_entry_rows, root)
    load_season_dates(root)
    glob_rows = load_latest_tsv(root, args.glob, "**/GLOB_Export_*.tsv",
                                columns=("FormID", "EDID", "FLTV"))
    avif_rows = load_latest_tsv(root, args.avif, "**/AVIF_Export_*.tsv")
    # For the public-workshop built-in test (build_buildable_index). Optional:
    # without them nothing is moved off the CAMP page.
    acti_rows = load_latest_tsv(root, None, "**/ACTI_Export_*_ACTI.tsv")
    furn_rows = load_latest_tsv(root, None, "**/FURN_Export_*_FURN.tsv")
    lcsr_rows = load_latest_tsv(root, None, "**/LCTN_Export_*_LCSR.tsv")
    lctn_rows = load_latest_tsv(root, None, "**/LCTN_Export_*_LCTN.tsv")
    # AVIF FULL is the produced-resource label shown on the item head pill.
    global _AVIF_FULL_BY_EDID
    _AVIF_FULL_BY_EDID = {}
    for r in avif_rows:
        ae = clean_str(r.get("EDID") or "")
        full = clean_str(r.get("FULL") or "")
        if ae and full:
            _AVIF_FULL_BY_EDID[ae.upper()] = full
    if not avif_rows:
        print("[WARN] Missing: AVIF (produced-resource names will be blank)", file=sys.stderr)
    for name, rows in [("RESO", reso_rows), ("CONT", cont_rows), ("ENTM", entm_rows),
                        ("COBJ", cobj_rows), ("BOOK", book_rows), ("LVLI Entries", lvli_entry_rows)]:
        if not rows: print("[WARN] Missing: {}".format(name), file=sys.stderr)
    print("  RESO:{} CONT:{} ENTM:{} COBJ:{} BOOK:{} LVLI_L:{} LVLI_E:{} GLOB:{}".format(
        len(reso_rows), len(cont_rows), len(entm_rows), len(cobj_rows),
        len(book_rows), len(lvli_list_rows), len(lvli_entry_rows), len(glob_rows)), file=sys.stderr)
    # Load season themes for scoreboard wording (≤15 "Claim from" / ≥16 "Purchase with tickets from")
    if root:
        _load_season_themes(root)
    # Build the shared rng76 resolver once from the same TSV root. Produce
    # LVLIs are resolved through this (see resolve_drops_via_rng76).
    global _RNG_RESOLVER
    if root:
        print("Loading rng76 drop-rate engine...", file=sys.stderr)
        _RNG_RESOLVER = Rng76Data.from_tsv_root(root).resolver
    else:
        print("[WARN] No --tsv-root; drop rates will be empty.", file=sys.stderr)
    os.makedirs(args.outdir, exist_ok=True)
    global HOSTED, _PRODUCER_ETDI_BY_NAME, _EXCLUDED_BY_PAGE, _ATOM_SHOP_SINGLE
    try:
        _PRODUCER_ETDI_BY_NAME = camp_config.load("resource_producers").get("etdi_by_name", {})
        _ATOM_SHOP_SINGLE = camp_config.load("resource_producers").get("atom_shop_single", {})
    except FileNotFoundError:
        _PRODUCER_ETDI_BY_NAME = {}
    print("  producer ETDI overrides loaded: {}".format(len(_PRODUCER_ETDI_BY_NAME)), file=sys.stderr)
    _EXCLUDED_BY_PAGE = {}
    for _page in ("collectrons", "resource_producers"):
        try:
            _EXCLUDED_BY_PAGE[_page] = {
                str(k).strip().upper(): v
                for k, v in (camp_config.load(_page).get("excluded") or {}).items()}
        except FileNotFoundError:
            _EXCLUDED_BY_PAGE[_page] = {}
    print("  exclusions loaded: {}".format(
        ", ".join("{}={}".format(k, len(v)) for k, v in _EXCLUDED_BY_PAGE.items())), file=sys.stderr)
    HOSTED = load_reusable_images(args.outdir)
    print("  " + HOSTED.summary(), file=sys.stderr)
    today = today_ymd()
    prev_col = load_previous_release_dates(os.path.join(args.outdir, "collectrons.json"))
    prev_res = load_previous_release_dates(os.path.join(args.outdir, "resource_producers.json"))
    print("Building indices...", file=sys.stderr)
    glob_index = build_index(glob_rows, "FormID")
    glob_edid_index = build_index(glob_rows, "EDID")
    list_index = build_index(lvli_list_rows, "LVLI_FormID")
    entries_index = build_multi_index(lvli_entry_rows, "LVLI_FormID")
    entm_fid_idx = build_index(entm_rows, "FormID")
    avif_to_cont = build_avif_edid_to_cont(cont_rows)
    collectron_entm_idx = build_collectron_entm_index(entm_rows)
    print("  collectron entitlements indexed: {}".format(len(collectron_entm_idx)), file=sys.stderr)
    cobj_idx = build_cobj_cnam_index(cobj_rows)
    init_cobj_lvli_index(cobj_rows)
    book_idx = build_index(book_rows, "FormID")
    cont_idx = build_index(cont_rows, "FormID")
    buildable_idx = build_buildable_index(
        cobj_rows, lvli_entry_rows,
        [(acti_rows, "ACTI_FormID"), (furn_rows, "FURN_FormID"), (cont_rows, "FormID")])
    workshop_names = build_workshop_names(lcsr_rows, lctn_rows)
    can_test_workshop = bool(acti_rows and furn_rows)
    print("Grouping RESO...", file=sys.stderr)
    station_groups = group_reso_by_station(reso_rows, avif_to_cont)
    # Only entitlements whose own RESO makes nothing (Steam Boiler): any other shared
    # container is a base item with skins, and must keep its own name.
    empty_entms = set()
    for rr in reso_rows:
        re_edid = clean_str(rr.get("EDID") or "")
        if (is_camp_resource(re_edid) and not is_excluded(re_edid)
                and not extract_lvli_formid(clean_str(rr.get("NAM2_Produce") or ""))):
            em = find_entm_by_token_match(entm_rows, re_edid)
            if em: empty_entms.add((em.get("FormID") or "").strip().upper())
    list_gates = {c: g for c, g in build_list_gates(lvli_entry_rows).items() if g[1] in empty_entms}
    print("  empty RESO joined to its build-list container: {}".format(
        ", ".join(sorted(entm_fid_idx[g[1]].get("FULL") or g[1] for g in list_gates.values()
                         if g[1] in entm_fid_idx)) or "none"), file=sys.stderr)
    count_limits = workshop_count_limits(root)
    recipes, collectron_recipes = build_recipe_index(cobj_rows, lvli_entry_rows)
    print("  {} groups, {} RESOs".format(len(station_groups), sum(len(v) for v in station_groups.values())), file=sys.stderr)
    col_items, res_items, ws_items, seen = [], [], [], set()
    for cont_key, grp in station_groups.items():
        primary_edid = clean_str(grp[0].get("EDID") or "")
        cont_row = cont_idx.get(cont_key) if not cont_key.startswith("BASE_") else None
        if not cont_row:
            for rr in grp:
                ae = extract_avif_edid(clean_str(rr.get("NAM1_ActorValue") or ""))
                if ae:
                    cont_row = avif_to_cont.get(ae.upper())
                    if cont_row: break
        entm_row = None
        if cont_row: entm_row = find_entm_via_cont_refs(cont_row, entm_fid_idx)
        if cont_row and not entm_row:
            entm_row = find_entm_via_cobj_refs((cont_row.get("FormID") or "").strip().upper(), cobj_rows, entm_fid_idx)
        gate = list_gates.get((cont_row.get("FormID") or "").strip().upper()) if cont_row else None
        gated = bool(gate and not entm_row and entm_fid_idx.get(gate[1]))
        if gated: entm_row = entm_fid_idx[gate[1]]
        if not entm_row and any("collectron" in x.lower() for x in
                                [primary_edid, clean_str(cont_row.get("EDID") or "") if cont_row else ""]):
            # Only for records that call themselves a collectron: the token of the
            # Nuka-Cola CANDY MACHINE is also "nukacola", so it took the Nuka-Cola
            # Collectron's entitlement, read as a duplicate and fell off the page.
            # Direct collectron token index first — it is exact where the fuzzy
            # scorer below guesses (and often gave up entirely).
            entm_row = find_entm_via_collectron_token(
                primary_edid,
                clean_str(cont_row.get("EDID") or "") if cont_row else "",
                collectron_entm_idx)
        if not entm_row: entm_row = find_entm_by_token_match(entm_rows, primary_edid)
        if not entm_row:
            # The actor value names the station (ATX_ResourceAV_RedRocketDumpster_Junk)
            # where the RESO's own EDID is a copy or carries an extra word.
            m = re.search(r"ResourceAV_([A-Za-z0-9]+)_", clean_str(grp[0].get("NAM1_ActorValue") or ""))
            if m:
                tail = "_camp_utility_" + m.group(1).lower()
                entm_row = next((r for r in entm_rows if not starts_cut(r.get("EDID"))
                                 and (r.get("EDID") or "").strip().lower().endswith(tail)), None)
        cobj_row = cobj_idx.get((cont_row.get("FormID") or "").strip().upper()) if cont_row else None
        book_row = None
        if cobj_row:
            gf = (cobj_row.get("GNAM_FormID") or "").strip().upper()
            if gf and gf != "00000000": book_row = book_idx.get(gf)
        if not book_row:
            m = re.search(r"(?:_Collectron_|_Collector_|_Resource_)(.+?)(?:_resource)?$", primary_edid, re.IGNORECASE)
            if m:
                tok = m.group(1).lower()
                for br in book_rows:
                    if tok in (br.get("EDID") or "").lower() or tok in (br.get("FULL") or "").lower():
                        book_row = br; break
        # Collectron classification. Three positive signals, checked in order:
        #   S1  a RESO EDID literally contains "Collectron"
        #   S2  the ENTM is a "_Utility_Collectron_" record
        #   S3  the station container EDID names a "_Collectron_" station
        is_col = any(is_collectron_edid(clean_str(r.get("EDID") or "")) for r in grp)
        # S1 is loose. Bethesda ships a couple of STATIC resource generators whose
        # RESO EDID still contains "Collectron" but which are NOT robot collectrons:
        #   * 0067F3B2 ATX_Resource_Collectron_TreeSapBucket  -> "Tree Sap Collector"
        #   * 0068E77E ATX_Resource_Collectron_RadstagFieldDressingStation
        #                                       -> "Radstag Field Dressing Station"
        # Both sit on a bare "ATX_Collector_*" WorkshopCollectorObject container, not
        # on a Collectron Station, and produce a raw resource on an interval like any
        # generator. A genuine collectron's container EDID always names a Collectron
        # (…Collectron_Station_…, …RobotCollectron…, …CollectronStation…) — note
        # "Collector" is NOT a substring of "Collectron". So when S1 is the only
        # signal and the container is a bare Collector object (EDID has "Collector"
        # but NOT "Collectron"), demote it to the resource-producers page. This never
        # touches GoldBot, RedRocket, the FETCH Junkyard Dog or any real collectron —
        # they all carry a Collectron container (S3) or Collectron ENTM (S2).
        if is_col and cont_row:
            cont_edid = clean_str(cont_row.get("EDID") or "")
            if (re.search(r"Collector", cont_edid, re.IGNORECASE)
                    and not re.search(r"Collectron", cont_edid, re.IGNORECASE)):
                is_col = False
        if not is_col and entm_row:
            entm_edid = clean_str(entm_row.get("EDID") or "")
            if re.search(r"_Utility_Collectron_", entm_edid, re.IGNORECASE):
                is_col = True
        if not is_col and cont_row:
            cont_edid = clean_str(cont_row.get("EDID") or "")
            if re.search(r"_Collectron_", cont_edid, re.IGNORECASE):
                is_col = True
        sf = "collectrons" if is_col else "camp-items-resource-producers"
        item = build_station_item(grp, cont_row, entm_row, cobj_row, book_row,
            glob_index, glob_edid_index, entries_index, list_index, is_col, sf, prev_col if is_col else prev_res, today)
        if item is None: continue
        single = _ATOM_SHOP_SINGLE.get((item.get("entmFormId") or "").upper())
        if single and item["howToObtain"]["method"] == "atom":
            item["howToObtain"]["display"] = ATOM_SHOP_SINGLE_LINE
            for r in item["obtainRoutes"]:
                if r["route"] == "Atom Shop": r["lines"] = [ATOM_SHOP_SINGLE_LINE]
        fid = item["formId"]
        if fid in seen: continue
        seen.add(fid)
        if (can_test_workshop and not is_col and not entm_row and _workshop_placed(grp)
                and not _player_buildable(grp, cont_row, item.get("displayName"), buildable_idx)):
            item["workshops"] = _workshop_names(grp, workshop_names)
            ws_items.append(item)      # public-workshop built-in, not a CAMP item
            continue
        if is_col:
            state = collectron_store_state(entm_row)
            if state:
                item["status"] = state
                item["cutContent"] = state == "cut"
                for r in item["obtainRoutes"]:
                    r.update(populated=False, lines=[], tradeable=None, dropRate=None)
                item["howToObtain"] = dict(item["howToObtain"], method="default", display="")
        (col_items if is_col else res_items).append(item)
    # Entitlement-only collectrons (no RESO): cut or unreleased, appended so the
    # page is a complete list rather than only what the RESO grouping found.
    covered = {(i.get("edid") or "").upper() for i in col_items}
    extra = build_entitlement_only_items(collectron_entm_idx, covered, today)
    if extra:
        print("  entitlement-only collectrons added: {}".format(
            ", ".join("{} [{}]".format(e["displayName"], e["status"]) for e in extra)), file=sys.stderr)
        col_items.extend(extra)
    col_items = drop_excluded(col_items, "collectrons")
    res_items = drop_excluded(res_items, "resource_producers")
    # Live first, then unreleased, then cut; alphabetical within each band.
    _rank = {"live": 0, "unreleased": 1, "cut": 2}
    sk = lambda x: (_rank.get(x.get("status"), 0 if not x.get("cutContent") else 2),
                    (x.get("displayName") or "").lower())
    col_items.sort(key=sk); res_items.sort(key=sk)
    # Generative Gold Bullion route (src/gold_vendor.py). This builder had no
    # gold-vendor handling of any kind, so every collectron and resource
    # producer a gold vendor sells read "N/A" — which the page contract states
    # as "we checked, it isn't sold there".
    for _it in col_items + res_items:
        _it["buildInfo"] = (build_limit_lines(_it, recipes, collectron_recipes, count_limits)
                            + (_it.get("buildInfo") or "").split("\n", 2)[-1])
    _gv = gold_vendor.index()
    for _label, _items in [("collectron", col_items),
                           ("resource producer", res_items)]:
        _gv.apply_to_items(_items, _label)
        _gv.report_unstocked(_items, _label)

    ws_items.sort(key=lambda x: (x.get("displayName") or "").lower())
    if ws_items:
        print("  public-workshop built-ins kept off the CAMP page ({}): {}".format(
            len(ws_items), ", ".join(sorted({i.get("displayName") or "" for i in ws_items}))),
            file=sys.stderr)
    # Build Menu path + CAMP page per item (Producers / Water / Food split).
    import camp_build_menu
    tsv_dir = args.tsv_root or "tsv"
    camp_build_menu.annotate(col_items, "collectrons", tsv_dir)
    camp_build_menu.annotate(res_items, "resource-producers", tsv_dir)
    # Plan-checklist sources + Limited Time Bundles (camp_plan_routes.py).
    import camp_plan_routes
    for _pg, _its in (("collectrons", col_items), ("resource_producers", res_items),
                      ("workshop_producers", ws_items)):
        camp_plan_routes.enrich(_its, args.outdir, _pg)
    for fname, typ, items in [("collectrons.json", "collectrons", col_items),
                               ("resource_producers.json", "resource_producers", res_items),
                               ("workshop_producers.json", "workshop_producers", ws_items)]:
        out = {"generatedAt": now_iso(), "type": typ, "count": len(items), "items": items}
        if typ == "resource_producers":
            out["bucketOrder"] = BUCKET_ORDER   # the page reads its root groups from here
        with open(os.path.join(args.outdir, fname), "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
        print("[OK] {}: {} items".format(fname, len(items)), file=sys.stderr)
    if _UNRESOLVED_DROP_NAMES:
        print("[drop-names] {} dropped item(s) have no resolvable FULL name — "
              "showing cleaned EDID (add the matching record export to fix):".format(
                  len(_UNRESOLVED_DROP_NAMES)), file=sys.stderr)
        for fid, edid, shown in sorted(_UNRESOLVED_DROP_NAMES):
            print("           {} {} -> '{}'".format(fid, edid, shown), file=sys.stderr)
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
