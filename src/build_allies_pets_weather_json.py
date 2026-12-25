#!/usr/bin/env python3
"""
build_allies_pets_weather_json.py

Reads xEdit TSV exports and builds the dist/ JSON files for:
  - weather_stations.json
  - allies.json
  - pets.json
  - pet_furniture.json
  - pet_apparel.json
  - cryos.json
  - fridges.json
  - repair_bots.json

Inputs (from data/tsv/ in the repo):
  COBJ_Export.tsv
  ENTM_Export.tsv
  FURN_Export_FURN.tsv
  FLST_Export_Entries.tsv
  ACTI_Export_ACTI.tsv

Usage:
  python build_allies_pets_weather_json.py [--tsv-dir data/tsv] [--out-dir dist]
"""

import csv
import glob
import json
import os

import reusable_images   # art the site already serves (dist-derived, no manifest file)
from asset_paths import asset_url   # one routing rule for reward art (Python twin of dfbnbAssetUrl)
import re
import argparse
from datetime import datetime
from pathlib import Path

import tsv_source          # one resolver for every export selection
import camp_config       # hand-maintained tables live in data/camp/*.json
import gold_vendor       # generative Gold Bullion route (ENTM -> vendor plan)
import chal_names        # challenge names carry their required count

_CFG_WEATHER_STATIONS = camp_config.load("weather_stations")
_CFG_ALLIES = camp_config.load("allies")
_CFG_REPAIR_BOTS = camp_config.load("repair_bots")
_CFG_PETS = camp_config.load("pets")

# ---------------------------------------------------------------------------
# CLI args + env var resolution (matches dfbnb-patch-build.yml pattern)
#
# TSV paths are resolved in priority order:
#   1. Explicit env vars set by the workflow picker step
#      (COBJ_TSV, ENTM_TSV, FURN_TSV, FLST_ENTRIES_TSV)
#   2. Glob search inside --tsv-dir for the newest matching file
#   3. Bare filename fallback inside --tsv-dir (for local dev)
# ---------------------------------------------------------------------------

parser = argparse.ArgumentParser()
parser.add_argument("--tsv-dir", default="tsv",  help="Folder containing TSV exports")
parser.add_argument("--out-dir", default="dist", help="Output folder for JSON files")
args = parser.parse_args()

TSV_DIR = Path(args.tsv_dir)
OUT_DIR = Path(args.out_dir)
OUT_DIR.mkdir(parents=True, exist_ok=True)

# Index the art the site already serves before anything is built, so a new item
# arriving on the next TSV drop finds its existing tile instead of being given a
# freshly-invented path that nothing has ever uploaded to. Read straight out of
# dist/ — the season upload manifests plus atom shop and bundles — so there is
# no separate index file to fall out of date. See src/reusable_images.py.
HOSTED = reusable_images.build_index(str(OUT_DIR))


def _scoreboard_tile_by_entm(dist_dir):
    """Entitlement EDID -> the Scoreboard tile path the season sync uploads to.

    Read from every row of dist/season_images/season_*_images.json, INCLUDING
    rows still listed in unpublished_images.json: HOSTED leaves those out
    because the site does not serve them yet, but for a Scoreboard ally the
    season folder is still the one place the tile should live, so pointing at
    it now means uploading the season set fixes the page with no second copy.
    zzz/cut entitlements are skipped.
    """
    out = {}
    for f in sorted(Path(dist_dir, "season_images").glob("season_*_images.json")):
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except Exception:
            continue
        for row in data.get("images", []):
            ent = (row.get("entitlement") or "").strip()
            name, up = row.get("outAvif") or "", row.get("uploadTo") or ""
            if ent and name and up and not ent.lower().startswith("zzz"):
                out.setdefault(ent.upper(), up.rstrip("/") + "/" + name)
    return out


SCOREBOARD_TILE = _scoreboard_tile_by_entm(OUT_DIR)
print("  " + HOSTED.summary())


_MONTH_ORD = {"jan": 1, "feb": 2, "mar": 3, "march": 3, "apr": 4, "april": 4,
              "may": 5, "jun": 6, "june": 6, "jul": 7, "july": 7, "aug": 8,
              "sep": 9, "oct": 10, "nov": 11, "dec": 12}


def _tsv_date_key(path):
    """Chronological sort key for an export filename.

    Delegates to tsv_source so all 22 copies of this helper agree, and so PTS
    filenames (ACTI_Export_PTS_2026-08-22_0925.tsv) stop scoring as "undated".
    """
    return tsv_source.export_key(path)


def _newest_glob(pattern, exclude_suffix=None):
    matches = glob.glob(pattern)
    if exclude_suffix:
        matches = [m for m in matches if not m.lower().endswith(exclude_suffix.lower())]
    if not matches:
        return None
    return sorted(matches, key=_tsv_date_key)[-1]


def _resolve_tsv(env_var, glob_pattern, fallback_name, exclude_suffix=None):
    """Resolve a TSV path via env var → glob → bare fallback."""
    v = os.environ.get(env_var, "").strip()
    if v and Path(v).exists():
        return Path(v)
    found = _newest_glob(str(TSV_DIR / glob_pattern), exclude_suffix=exclude_suffix)
    if found:
        return Path(found)
    fallback = TSV_DIR / fallback_name
    if fallback.exists():
        return fallback
    raise FileNotFoundError(
        f"Cannot find TSV for {env_var}. "
        f"Tried env var, glob '{glob_pattern}', and '{fallback_name}' in {TSV_DIR}"
    )


COBJ_PATH = _resolve_tsv("COBJ_TSV",         "COBJ_Export_*.tsv",         "COBJ_Export.tsv")
ENTM_PATH = _resolve_tsv("ENTM_TSV",         "ENTM_Export_*.tsv",         "ENTM_Export.tsv")
FURN_PATH = _resolve_tsv("FURN_TSV",         "FURN_Export_*_FURN.tsv",    "FURN_Export_FURN.tsv")
FLST_PATH = _resolve_tsv("FLST_ENTRIES_TSV", "FLST_Export_*_Entries.tsv", "FLST_Export_Entries.tsv")
BOOK_PATH = _resolve_tsv("BOOK_TSV",         "BOOK_Export_*.tsv",         "BOOK_Export.tsv",
                         exclude_suffix="_locations.tsv")
ACTI_PATH = _resolve_tsv("ACTI_TSV",         "ACTI_Export_*_ACTI.tsv",    "ACTI_Export_ACTI.tsv")
# WTHR TSV — optional. Only weather station fishing classification uses it;
# if absent the builder falls back to an empty classification.
try:
    WTHR_PATH = _resolve_tsv("WTHR_TSV",     "WTHR_Export_*_WTHR.tsv",    "WTHR_Export_WTHR.tsv")
except FileNotFoundError:
    WTHR_PATH = None

# NPC PRPS TSV — optional. Only repair bot NPC stats (Health/AP/Perception)
# use it; if absent the builder falls back to the hardcoded June 2026 values.
try:
    NPC_PRPS_PATH = _resolve_tsv("NPC_PRPS_TSV", "NPC_Export_*_PRPS.tsv", "NPC_Export_PRPS.tsv")
except FileNotFoundError:
    NPC_PRPS_PATH = None

# GLOB TSV — optional. Used to resolve gold-vendor plan prices
# (BOOK BVGO → Econ_GoldVendor_Tier_NN → FLTV). If absent, gold-vendor
# How to Obtain blocks fall back to omitting the price line.
try:
    GLOB_PATH = _resolve_tsv("GLOB_TSV", "GLOB_Export_*.tsv", "GLOB_Export.tsv")
except FileNotFoundError:
    GLOB_PATH = None

# PERK / MGEF / SPEL TSVs — optional. Drive the ally "Buffs & Effects"
# sub-expand (the passive buff each ally grants) and romanceable detection.
# If absent, allies simply render without buff text (never fabricated).
try:
    PERK_PATH = _resolve_tsv("PERK_TSV", "PERK_Export_*.tsv", "PERK_Export.tsv")
except FileNotFoundError:
    PERK_PATH = None
try:
    MGEF_PATH = _resolve_tsv("MGEF_TSV", "MGEF_Export_*.tsv", "MGEF_Export.tsv",
                              exclude_suffix="_explosions.tsv")   # the side file sorts last and hid every MGEF name/desc (12 Dec 2026)
except FileNotFoundError:
    MGEF_PATH = None
try:
    SPEL_PATH = _resolve_tsv("SPEL_TSV", "SPEL_Export_*_HEADER.tsv", "SPEL_Export_HEADER.tsv")
except FileNotFoundError:
    SPEL_PATH = None
# SPEL effects (spell → its magic effects + magnitudes) — lets us describe what
# a buff actually DOES (not just its name) even when the effect record carries
# no written tooltip.
try:
    SPEL_EFF_PATH = _resolve_tsv("SPEL_EFFECTS_TSV", "SPEL_Export_*_EFFECTS.tsv", "SPEL_Export_EFFECTS.tsv")
except FileNotFoundError:
    SPEL_EFF_PATH = None
# AVIF (actor values) — holds per-ally romance variables (e.g.
# COMP_AV_Beckett_FirstRomanceDone), the cleanest romanceable signal.
try:
    AVIF_PATH = _resolve_tsv("AVIF_TSV", "AVIF_Export_*.tsv", "AVIF_Export.tsv")
except FileNotFoundError:
    AVIF_PATH = None

# Seasons TSV — optional, falls back gracefully if missing
_SEASONS_PATH = TSV_DIR / "fallout76_seasons.tsv"

# Build SeasonNumber -> SeasonName lookup
# e.g. {1: "The Legendary Run", 19: "The Distant Reborn", ...}
SEASON_NAMES: dict = {}
if _SEASONS_PATH.exists():
    with open(_SEASONS_PATH, encoding="utf-8", errors="replace", newline="") as _sf:
        for _row in csv.DictReader(_sf, delimiter="\t"):
            _num  = _row.get("SeasonNumber", "").strip()
            _name = _row.get("SeasonName",   "").strip()
            if _num.isdigit() and _name:
                SEASON_NAMES[int(_num)] = _name


def scoreboard_how(season_num):
    """Return the full howToObtain string for a scoreboard item."""
    name = SEASON_NAMES.get(season_num, "")
    # Reward model changed at Season 16 (Duel with the Devil, 26 Mar 2024):
    # S1-S15 was claim-as-you-rank; S16+ is the ticket/Season Pass system.
    verb = "Claim from" if (season_num or 0) <= 15 else "Purchase with tickets from"
    if name:
        # Drop the leading "The " of the theme name so we emit a single
        # lowercase article: "...the Big Score Scoreboard" — never
        # "...The Big Score" (no article) or "...the The Big Score" (doubled).
        # A mid-name "The" (e.g. "Gleaming Depths: The Scientific Forge") is
        # left untouched.
        if name.lower().startswith("the "):
            name = name[4:]
        # A theme that already opens with an article keeps it and gets no
        # "the": "...from A Better Life Underground Scoreboard", never
        # "...from the A Better Life Underground Scoreboard".
        if re.match(r"(?:a|an)\s", name, re.IGNORECASE):
            return f"{verb} {name} Scoreboard (Season {season_num})"
        return f"{verb} the {name} Scoreboard (Season {season_num})"
    return f"{verb} the Season {season_num} Scoreboard"


# Standard Atom Shop howToObtain string used across all builders.
ATX_HOW = "Can be purchased with certain bundles from the Atom Shop."
# Fallout 1st items (XALG flag "Fallout 1st"): the Atom Shop gives them to
# members for nothing ("UNLOCK FOR FREE!", Duchess's screenshots 2 Dec 2026).
ATX_F1_HOW = "Free for Fallout 1st members from the Atom Shop."

# ---------------------------------------------------------------------------
# OBTAIN ROUTES (camp-item-expands spec — fixed How to Obtain list, plan_sources.LEDGER_ROWS)
# ---------------------------------------------------------------------------
# Every CAMP item renders a fixed list of obtain routes, always in this order.
# Populated routes carry detail line(s) + a per-route tradeable pill and a
# drop-rate pill ("N/A" for buy/unlock/vendor/scoreboard sources). Unpopulated
# routes are emitted too (dimmed "N/A" in the renderer) so the reader can see
# we checked every source — they carry no pills.
# The one How to Obtain row list for every page (plan checklists, CAMP items,
# apparel): plan_sources.LEDGER_ROWS - 13 rows since Oct 2026 (Badges,
# Containers, Enemies and Scrap to Learn added). Imported, not copied, so the
# CAMP pages can never fall behind again (they were still on the old 9 until
# 12 Dec 2026).
from plan_sources import LEDGER_ROWS as _LEDGER_ROWS
OBTAIN_ROUTE_ORDER = list(_LEDGER_ROWS)


def make_obtain_routes(populated):
    """Build the fixed How to Obtain route array (OBTAIN_ROUTE_ORDER).

    `populated` maps route name -> (lines, tradeable, drop_rate). Routes not in
    the map are emitted as empty/N/A (no pills).
    """
    routes = []
    for name in OBTAIN_ROUTE_ORDER:
        if name in populated:
            lines, tradeable, drop_rate = populated[name]
            lines = [ln for ln in lines if str(ln).strip()]
        else:
            lines, tradeable, drop_rate = [], None, None
        routes.append({
            "route":     name,
            "populated": bool(lines),
            "lines":     lines,
            "tradeable": tradeable if lines else None,
            "dropRate":  (drop_rate if lines else None),
        })
    return routes


# The generative Gold Bullion index, built once. Every call site below asks it
# for the route rather than deriving one from a local table — see
# src/gold_vendor.py for the ENTM -> plan -> vendor chain and why the old
# per-script tables went stale.
_GV = gold_vendor.index()


def gold_block_for(entm_form_id="", display_name=""):
    """The Gold Bullion block for an item, as a newline-joined string.

    Passed straight into ``simple_obtain_routes(gold_block=...)``. Resolving it
    at the construction site — not only in the ``apply_to_items`` post-pass —
    matters because ``simple_obtain_routes`` returns an EMPTY array when
    nothing is populated, and a post-pass has no Gold Bullion slot to write
    into on an item that came back empty. That is exactly how Daphne and Sam
    Nguyen, both sold by Samuel for 4,000 bullion, ended up with no obtain
    routes at all.
    """
    lines = (_GV.route_for_entm(entm_form_id) if entm_form_id
             else _GV.route_for_name(display_name))
    return "\n".join(lines)


_LTB_CACHE = None


def ltb_how_for(entm_id):
    """The Limited Time Bundle line for an ENTM sold in a real-money bundle
    (dist/atom_shop.json "ltb"), or "". Same source as the repair bots'
    REPAIR_BOT_HOW_OVERRIDE; built once on first use because the helper is
    defined further down this file."""
    global _LTB_CACHE
    if _LTB_CACHE is None:
        _LTB_CACHE = _ltb_how_by_entm()
    return _LTB_CACHE.get(str(entm_id or "").upper()[-8:], "")


def simple_obtain_routes(season_num=None, gold_block="", atom_shop=False,
                         tradeable=None, quest_lines=None, fallout1st=False,
                         entm_id="", atom_how=""):
    """Build the How to Obtain route array for the simpler camp item types
    (pets / pet furniture / pet apparel / cryos / fridges / allies) from the
    same signals their howToObtain string is built from.

    Returns an EMPTY list when none of Scoreboard / Gold Bullion / Atom Shop
    apply (e.g. a craft-only or quest/event source) so the renderer falls back
    to the flat howToObtain line instead of showing a column of dimmed N/A routes.
    All these sources are vendor/unlock/claim — never drops — so dropRate is
    always "N/A". Scoreboard items are bound at claim, hence tradeable=False on
    that route regardless of the item's overall tradeability."""
    populated = {}
    if season_num:
        populated["Scoreboard"] = ([scoreboard_how(season_num)], False, "N/A")
    if gold_block:
        populated["Gold Bullion"] = (
            [ln for ln in str(gold_block).split("\n") if str(ln).strip()],
            tradeable, "N/A")
    # A storefront item that came in a real-money Limited Time Bundle (e.g. the
    # Deathclaw Pet Bundle, 2 Jun 2026) shows that bundle instead of the
    # generic Atom Shop line - the same rule the repair bots use.
    _ltb = ltb_how_for(entm_id) if (atom_shop and entm_id) else ""
    if _ltb:
        populated["Limited Time Bundle"] = ([_ltb], tradeable, "N/A")
    elif atom_shop:
        populated["Atom Shop"] = (
            [atom_how or (ATX_F1_HOW if fallout1st else ATX_HOW)], tradeable, "N/A")
    if quest_lines:
        # Quest unlocks bind to the character, so the route is never tradeable.
        populated["Quests"] = (list(quest_lines), False, "N/A")
    if not populated:
        return []
    return make_obtain_routes(populated)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def load_tsv(path, encoding="utf-8"):
    """Load a TSV file by path. Returns list of dicts."""
    rows = []
    with open(path, encoding=encoding, errors="replace", newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for row in reader:
            # Strip surrounding quotes that xEdit sometimes adds. Guard against
            # None values: DictReader returns None for missing trailing cells
            # on short rows (common in wide exports like WTHR where unused
            # KW_N columns are absent on records with few keywords).
            rows.append({
                k: ((v or "").strip().strip('"'))
                for k, v in row.items()
                if k is not None
            })
    return rows


# CAMP page key per output file — camp_build_menu stamps buildMenu + pages.
_CAMP_PAGE = {"weather_stations.json": "weather-stations", "repair-bots.json": "repair-bots",
              "allies.json": "allies", "pets.json": "pets", "cryos.json": "fridges-cryos",
              "fridges.json": "fridges-cryos", "dispensers.json": "dispensers",
              "pet-furniture.json": "pet-furniture"}


def save_json(filename, data):
    if filename in _CAMP_PAGE and isinstance(data, dict):
        import camp_build_menu
        camp_build_menu.annotate(data.get("items"), _CAMP_PAGE[filename], args.tsv_dir)
    # Plan-checklist sources + Limited Time Bundles the page would otherwise
    # miss (camp_plan_routes.py; verify_camp_items_json.py enforces it).
    if isinstance(data, dict) and isinstance(data.get("items"), list):
        import camp_plan_routes
        camp_plan_routes.enrich(data["items"], OUT_DIR, filename)
    path = OUT_DIR / filename
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    print(f"  Wrote {path}  ({len(data.get('items', data))} items)")


def clean_desc(raw):
    """Strip the ALL-CAPS marketing/boilerplate runs from an ENTM DESC field.

    Bethesda appends a shouty storefront note to most CAMP DESC strings, always
    fenced by hyphens:

        "Introducing Adelaide… - ALLIES APPEAR ONCE THEIR FURNITURE IS
         PLACED IN C.A.M.P. MODE. -"

    The wording varies per item type (ALLIES / C.A.M.P. ITEMS / PETS / THIS
    ITEM…), so matching each phrase by hand meant a new regex every time a new
    category shipped — which is why the ally descriptions still carried theirs.
    Anything fenced in hyphens that is entirely upper case is a marketing tag by
    construction, so that is what gets removed. The prose is untouched: the
    camp-item-expands spec says clean the DESC, never rewrite it.
    """
    if not raw:
        return ""
    text = raw.strip()

    # Hyphen-fenced ALL-CAPS run, anywhere in the string. "No lower-case
    # letters" is the test, so punctuation, digits and C.A.M.P. dots are fine.
    text = re.sub(r"\s*-\s*[^a-z\-]{8,}?\.?\s*-\s*", " ", text)

    # Same run left dangling at the end with no closing hyphen.
    text = re.sub(r"\s*-\s*[^a-z\-]{8,}\.?\s*$", "", text)

    # Collapse multiple spaces and drop a trailing bare hyphen.
    text = re.sub(r"  +", " ", text).strip()
    text = re.sub(r"\s*-\s*$", "", text).strip()
    return text


def safe_int(raw, default=0):
    """int() that tolerates the malformed cells some exports produce
    (e.g. a ReferencedBy value spilling into ECIL_Count)."""
    try:
        return int(float(str(raw).strip() or default))
    except (ValueError, TypeError):
        return default


def is_cut(edid):
    """Return True if the EDID marks cut/unreleased content."""
    s = str(edid or "").strip().upper()
    return s.startswith(("ZZZ", "ZZZZ", "DEL_", "DELETE_", "CUT_"))


# The original /wp-content/uploads/storefront/ tree was abandoned — every URL
# under it 404s on the live site. Pets, allies and fridges/cryos move to the
# guide-images/camp-items/<page>/ scheme the pages that DO work (weather
# stations, repair bots, collectrons, resource producers) already use. Pet
# furniture and pet apparel have no camp-items folder yet, so they keep the old
# token: their URLs are dead either way and inventing a folder name would only
# move the 404 somewhere harder to find.
LEGACY_STOREFRONT = "/wp-content/uploads/storefront"
CAMP_ITEMS_BASE   = "/wp-content/uploads/guide-images/camp-items"
IMAGE_BASES = {
    # The pets themselves share the World Pets folders, one per animal (Kat moved
    # them 20 Dec 2026) - see pet_folder(). This base is only for a pet whose file
    # name doesn't say which animal it is.
    "pets":              CAMP_ITEMS_BASE + "/camp-pets/pets",
    "pet-furniture":     CAMP_ITEMS_BASE + "/camp-pets/camp-pet-furniture",
    "pet-apparel":       CAMP_ITEMS_BASE + "/camp-pets/camp-pet-apparel",
    "allies":            CAMP_ITEMS_BASE + "/camp-allies",
    "fridges-and-cryos": CAMP_ITEMS_BASE + "/fridges-and-cryos",
    "dispensers":        CAMP_ITEMS_BASE + "/dispensers",
    "repair-bots":       CAMP_ITEMS_BASE + "/repair-bots",
}

# Art already on the server under another name or folder (Kat's rule: never
# upload a second copy). data/server_listing.tsv is refreshed by
# tools/list_server_images.py; names are compared lower case with the
# atx_ / score_sNN_ prefix dropped, season_images first.
def _load_server_listing():
    out = {}
    path = Path(__file__).resolve().parent.parent / "data" / "server_listing.tsv"
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line or line.startswith("#") or line.startswith("path\t"):
            continue
        rel = line.split("\t", 1)[0]
        if not rel.lower().endswith(".avif"):
            continue
        key = _server_key(os.path.splitext(os.path.basename(rel))[0])
        url = "/wp-content/uploads/" + rel
        cur = out.get(key)
        if cur is None or ("/season_images/" in url and "/season_images/" not in cur):
            out[key] = url
    return out


def _server_key(stem):
    s = stem.lower()
    s = re.sub(r"^(atx_|score_s\d+_)", "", s)
    # Bundle tiles sometimes carry "Outfit_" and a bare version number
    # (ATX_Apparel_CAMPPets_Deathclaw_Outfit_DCPlating2 = …_dcplatingv2).
    s = s.replace("_outfit_", "_")
    s = re.sub(r"v(\d+)$", r"\1", s)
    return s


SERVER_FILES = _load_server_listing()


WORLD_PETS_BASE = "/wp-content/uploads/guide-images/pets/world-pets"


def pet_folder(name):
    """atx_camp_camppets_cat_farm -> .../world-pets/cats ('' when no animal in it)."""
    m = re.search(r"_camppets_(cat|dog|radhog|deathclaw)_", name)
    return f"{WORLD_PETS_BASE}/{m.group(1)}s" if m else ""


def storefront_img_url(ecil_val, folder=""):
    """
    Convert a .dds ECIL/ETDI image value to its published avif URL.
    Values look like: ATX_CAMP_Utility_WeatherStation_Standard_Clear_C1.dds
    """
    if not ecil_val or not ecil_val.strip():
        return None
    name = os.path.splitext(os.path.basename(ecil_val.strip()))[0].lower()
    # Bethesda typo in one store texture (…_iidlefurniture_radhog_scratchingpost_c2);
    # the uploaded file uses the correct spelling.
    name = name.replace("_iidlefurniture_", "_idlefurniture_")
    if not name:
        return None
    base = IMAGE_BASES.get(folder)
    # Scoreboard pet art (score_sNN_…, gallery views included) lives once in
    # season_images/season-NN/ and the CAMP Pets pages reuse it.
    if folder in ("pets", "pet-furniture", "pet-apparel"):
        _hit = SERVER_FILES.get(_server_key(name))
        if _hit:
            return _hit
        _sm = re.match(r"score_s0*(\d+)_", name)
        if _sm:
            return f"/wp-content/uploads/season_images/season-{_sm.group(1)}/{name}.avif"
    if folder == "pets":
        base = pet_folder(name) or base
    if base:
        # Ally art routes through the one asset rule: Scoreboard allies' frames
        # live in their season folder, Atom Shop allies' in camp-allies.
        return asset_url(f"{base}/{name}.avif") if folder == "allies" else f"{base}/{name}.avif"
    if folder:
        return f"{LEGACY_STOREFRONT}/{folder}/{name}.avif"
    return f"{LEGACY_STOREFRONT}/{name}.avif"


def main_image(etdi, folder, carousel=None, edid=""):
    """The image at the top of an item expand.

    It is ALWAYS the single-item tile on a transparent background — the ETDI
    texture — never a carousel frame. Carousel frames are ``_C1``/``_C2``/``_C3``
    scene shots of the item placed in a CAMP, which read as clutter at thumbnail
    size and are not what the row is meant to show. See the camp-item-expands
    skill; verify_camp_items_json.py fails the build if one leaks through.

    Art the site already hosts wins over a freshly-derived path, because that
    URL is known to resolve and re-uploading the same tile costs storage for
    nothing.

    When neither exists this returns "" — deliberately. The old behaviour was to
    fall back to ``carousel[0]``, which is why whole pages ended up showing
    shack interiors at 40px. An item with no tile should render the placeholder
    and show up in the missing-images report, not quietly wear the wrong photo.
    """
    hit = HOSTED.find(edid=edid, texture=etdi or "")
    if hit:
        return hit
    # Scoreboard ally the season manifest does not list as hosted: Duchess
    # uploads its cartoon tile to season_images/season-{N} as <ETDI stem>_l.avif
    # (score_s11_camp_ally_leopetrov_l.avif, Sept 2026), beside the frames.
    if folder == "allies" and etdi:
        _stem = os.path.splitext(os.path.basename(etdi.strip()))[0].lower()
        _sm = re.match(r"score_s0*(\d+)_", _stem)
        if _sm:
            return f"/wp-content/uploads/season_images/season-{_sm.group(1)}/{_stem}_l.avif"
    if etdi:
        url = storefront_img_url(etdi, folder)
        if url:
            # A Scoreboard ally's tile lives in its season folder (the season
            # sync uploads it there), not camp-allies - asset_url() owns that
            # rule, so a tile the index has not seen yet still gets the one
            # path it will be uploaded to instead of a second copy's path.
            return asset_url(url) if folder == "allies" else url
    return ""


def is_fallout1st(furn=None, entm=None):
    """True when the game files mark an item as Fallout 1st anywhere.
    Bethesda doesn't mark these the same way every time (Dec 2026 ENTM
    export: 138 carry the XALG flag, 94 an ATX_F#_ EDID, 70 say "Fallout 1st
    Members" in DESC, 37 the Store_Fallout1st keyword), so any one is enough."""
    furn, entm = furn or {}, entm or {}
    if "fallout 1st" in str(furn.get("XALG_Flags", "")).lower():
        return True
    if "fallout 1st" in str(entm.get("XALG_Flags", "") or entm.get("XALG", "")).lower():
        return True
    if "Store_Fallout1st" in str(entm.get("KEYWORDS", "")):
        return True
    if re.match(r"(?:ATX_)?F\d*_", str(entm.get("EDID", ""))):
        return True
    return "fallout 1st member" in str(entm.get("DESC", "")).lower()


def xalg_to_source(xalg):
    """Map XALG flag string to a human-readable obtain source."""
    s = str(xalg or "").lower()
    if "fallout 1st" in s or "f1st" in s:
        return "Fallout 1st"
    if "premium" in s:
        return "Atom Shop"
    return ""


# ---------------------------------------------------------------------------
# Load TSVs
# ---------------------------------------------------------------------------

print("Loading TSVs…")
print(f"  COBJ: {COBJ_PATH}")
print(f"  ENTM: {ENTM_PATH}")
print(f"  FURN: {FURN_PATH}")
print(f"  FLST: {FLST_PATH}")
print(f"  BOOK: {BOOK_PATH}")
print(f"  ACTI: {ACTI_PATH}")
print(f"  WTHR: {WTHR_PATH if WTHR_PATH else '(not found — weather-station fishing classification disabled)'}")
print(f"  NPC PRPS: {NPC_PRPS_PATH if NPC_PRPS_PATH else '(not found — repair bot NPC stats falling back to June 2026 constants)'}")

cobj_rows      = load_tsv(COBJ_PATH)
entm_rows      = load_tsv(ENTM_PATH)
furn_rows      = load_tsv(FURN_PATH)
flst_entries   = load_tsv(FLST_PATH)
book_rows      = load_tsv(BOOK_PATH)
acti_rows      = load_tsv(ACTI_PATH)
wthr_rows      = load_tsv(WTHR_PATH) if WTHR_PATH else []
npc_prps_rows  = load_tsv(NPC_PRPS_PATH) if NPC_PRPS_PATH else []
glob_rows      = load_tsv(GLOB_PATH) if GLOB_PATH else []
# PERK/MGEF have thousands of ReferencedBy columns; loading whole rows as dicts
# is huge. We only need EDID / FULL / description, so read those three columns.
def load_tsv_slim(path, edid_col, full_col, desc_col):
    if not path:
        return []
    out = []
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        try:
            header = next(reader)
        except StopIteration:
            return []
        idx = {h: i for i, h in enumerate(header)}
        ie, ifl, idc = idx.get(edid_col), idx.get(full_col), idx.get(desc_col)
        for row in reader:
            def _c(i):
                return row[i].strip() if (i is not None and i < len(row)) else ""
            out.append({"edid": _c(ie), "full": _c(ifl), "desc": _c(idc)})
    return out

perk_rows = load_tsv_slim(PERK_PATH, "PERK_EDID", "FULL", "DESC")
mgef_rows = load_tsv_slim(MGEF_PATH, "EDID", "FULL", "DNAM_MagicItemDescription")
spel_rows = load_tsv_slim(SPEL_PATH, "SPEL_EDID", "SPEL_FULL", "SPEL_DESC")
avif_rows = load_tsv_slim(AVIF_PATH, "EDID", "FULL", "DESC")

# SPEL effects: keep spell EDID, effect MGEF EDID, and magnitude only.
def load_spel_effects(path):
    if not path:
        return []
    out = []
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        try:
            header = next(reader)
        except StopIteration:
            return []
        idx = {h: i for i, h in enumerate(header)}
        ise = idx.get("SPEL_EDID"); ime = idx.get("EFID_MGEF_EDID")
        img = idx.get("EFIT_Magnitude")
        for row in reader:
            def _c(i):
                return row[i].strip() if (i is not None and i < len(row)) else ""
            out.append({"spel": _c(ise), "mgef": _c(ime), "mag": _c(img)})
    return out

spel_eff_rows = load_spel_effects(SPEL_EFF_PATH)

# GLOB: FormID → float value AND EDID → float value (gold vendor tiers etc.)
glob_fltv_by_id:   dict = {}
glob_fltv_by_edid: dict = {}
for r in glob_rows:
    _v = (r.get("FLTV") or "").strip()
    if not _v:
        continue
    if r.get("FormID"):
        glob_fltv_by_id[r["FormID"].strip()] = _v
    if r.get("EDID"):
        glob_fltv_by_edid[r["EDID"].strip().lower()] = _v

# ---------------------------------------------------------------------------
# WorkshopCount build-limit GLOBs → normalised-token lookup.
# Naming conventions present in the data:
#   ATX_WorkshopCount_<Token>        (per-workshop)  / _CAMP  (per-camp)
#   WorkshopCount_<Token>_Workshop   (per-workshop)  / _Camp  (per-camp)
#   SCORE_S##_WorkshopCount_<Token>  (+ _CAMP)
# A bare token (no _CAMP/_Camp/_Workshop suffix) is the per-workshop value.
# These globals are NOT referenced by the item's FURN/ACTI/COBJ record in the
# xEdit export, so the link is by token. Values are read straight from the
# GLOB FLTV — never hardcoded.
def _wc_norm(tok):
    return re.sub(r"[^a-z0-9]", "", tok.lower())


workshop_count_by_token: dict = {}
for r in glob_rows:
    _ed = (r.get("EDID") or "").strip()
    _v  = (r.get("FLTV") or "").strip()
    if "WorkshopCount" not in _ed or not _v:
        continue
    if _ed.lower().startswith("zzz"):          # deprecated/cut globals
        continue
    _core = re.sub(r"^(ATX_|SCORE_S\d+_|F1_|MILE_)", "", _ed)
    _core = re.sub(r"^WorkshopCount_", "", _core)
    _low  = _core.lower()
    if _low.endswith("_camp"):
        _kind, _tok = "camp", _core[:-5]
    elif _low.endswith("_workshop"):
        _kind, _tok = "workshop", _core[:-9]
    else:
        _kind, _tok = "workshop", _core
    try:
        _wc_val = int(float(_v))
    except (ValueError, TypeError):
        continue
    workshop_count_by_token.setdefault(_wc_norm(_tok), {})[_kind] = _wc_val


def workshop_count_for(*tokens):
    """Return (camp, workshop) build limits for the first matching token, or
    (None, None) when no WorkshopCount GLOB exists for any token supplied."""
    for t in tokens:
        entry = workshop_count_by_token.get(_wc_norm(t))
        if entry:
            return entry.get("camp"), entry.get("workshop")
    return None, None


def _limit_str(v):
    """Format a WorkshopCount build-limit value for display.

    Three distinct cases — the 0 vs None distinction matters because a bare
    "0" reads to players as "no limit" when it means the opposite:
      • None → no WorkshopCount GLOB exists for this item: there is no hard cap,
               so you can place as many as your CAMP budget allows.
      • 0    → a GLOB is present and explicitly set to 0: the item cannot be
               built via this route at all (spelled out so 0 isn't misread as
               "unlimited").
      • N    → the literal build cap.
    """
    if v is None:
        return "As many as your CAMP budget allows"
    if v == 0:
        return "0 — Cannot be built"
    return str(v)

# ---------------------------------------------------------------------------
# Shared Build Information + Crafting Requirements
# ---------------------------------------------------------------------------
# The camp-item-expands spec requires EVERY camp-item page to carry the same
# Build Information rows and a Crafting Requirements block. Weather stations
# and repair bots already did; allies, pets, pet furniture, pet apparel,
# fridges and cryos did not, which is why those pages rendered a thinner
# Technical section than collectrons.
#
# Everything here is read from the TSVs — WorkshopCount GLOBs for the limits,
# FURN PRPS for power and the CAMP budget cost, COBJ FVPA for components.
# Nothing is invented: when a value genuinely has no record the row is either
# omitted or spelled out ("As many as your CAMP budget allows"), because a
# guessed number is worse than an honest absence.
#
# NOTE these two helpers are defined AFTER _limit_str but reference lookups
# built further down (furn_by_id / cobj_by_cnam / fvpa_to_array). That is fine
# — they are only ever CALLED from the build_* functions, which run at the
# bottom of the file, long after every module-level map exists.


def camp_build_block(furn_id: str = "", *wc_tokens, extra_lines=None) -> str:
    """Standard Build Information block for a placeable CAMP item.

    furn_id    FURN FormID whose PRPS carry PowerRequired and
               WorkshopBudgetObjectMultiplier. Pass "" for non-placeable
               items (pet apparel) — those rows are then simply left out.
    wc_tokens  WorkshopCount GLOB tokens to try, in order.
    extra_lines  page-specific rows appended verbatim (e.g. Fishing Weather).

    Returns a "Label: value\\n…" string, or "" when there is nothing to say.
    """
    lines = []

    camp, workshop = workshop_count_for(*wc_tokens) if wc_tokens else (None, None)
    if wc_tokens:
        lines.append(f"Build Limit per Camp: {_limit_str(camp)}")
        lines.append(f"Build Limit per Workshop: {_limit_str(workshop)}")

    # Only read PRPS when the id actually resolves to a FURN row. A few CAMP
    # items are placed by a PKIN (pack-in) rather than a single FURN — Daphne's
    # Toy Box is one — and a pack-in carries no PRPS at all. Falling through to
    # the "0" / "1" defaults below would print a Power and Flamingo figure that
    # no record supports, which is exactly the invented number this block is
    # meant to avoid, so the rows are omitted instead.
    if furn_id and furn_by_id.get(furn_id):
        _power_raw = furn_prps_value(furn_id, "PowerRequired")
        try:
            _power = str(int(float(_power_raw))) if _power_raw else "0"
        except (ValueError, TypeError):
            _power = _power_raw or "0"
        lines.append(f"Power Required: {_power}")

        _flam_raw = furn_prps_value(furn_id, "WorkshopBudgetObjectMultiplier")
        try:
            _flam = str(int(float(_flam_raw))) if _flam_raw else "1"
        except (ValueError, TypeError):
            _flam = "1"
        lines.append(f"Flamingo Units: {_flam}")

    for extra in (extra_lines or []):
        if extra:
            lines.append(extra)

    return "\n".join(lines)


def craft_array_for(*form_ids, edid_hint: str = "") -> list:
    """Crafting components for an item, as [{"name":…, "qty":…}, …].

    Tries each FormID against the COBJ CNAM index (borrowing the shared LVLI
    recipe's FVPA when the per-item CondProxy row has none), then falls back
    to a COBJ_EDID suffix match on edid_hint for items whose recipe isn't
    linked by CNAM. Returns [] when no recipe exists — the renderer prints
    "obtained as a complete item" for that, which is the truthful outcome for
    an Atom Shop bundle item.
    """
    for fid in form_ids:
        fid = (fid or "").strip()
        if not fid:
            continue
        for _c in cobj_by_cnam.get(fid, []):
            arr = fvpa_to_array(effective_fvpa(_c))
            if arr:
                return arr

    hint = (edid_hint or "").strip().lower()
    if hint:
        for _c in cobj_rows:
            _ce = (_c.get("COBJ_EDID") or "").strip().lower()
            if not _ce or hint not in _ce:
                continue
            arr = fvpa_to_array(effective_fvpa(_c))
            if arr:
                return arr
    return []


# ---------------------------------------------------------------------------
# Build lookup maps
# ---------------------------------------------------------------------------

# ENTM by FormID
entm_by_id   = {r["FormID"]: r for r in entm_rows}
# ENTM by EDID (for suffix matching)
entm_by_edid = {r["EDID"]: r for r in entm_rows}

# COBJ: map CNAM_FormID → list of COBJ rows (multiple COBJs can share a CNAM)
cobj_by_cnam = {}
# CNAM FormID → FVPA, for every recipe that owns components. Grouped workshop
# items keep components on a shared recipe whose CNAM is a leveled list, while
# the per-item CondProxy row carries only the plan name; an empty-FVPA row can
# borrow them via its ReferencedBy LVLI(s).
cobj_fvpa_by_cnam = {}
for r in cobj_rows:
    cnam = r.get("CNAM_FormID", "").strip()
    if cnam:
        cobj_by_cnam.setdefault(cnam, []).append(r)
        _fv = (r.get("FVPA") or "").strip()
        if _fv:
            cobj_fvpa_by_cnam.setdefault(cnam.upper(), _fv)


def refby_lvli_fids(cobj_row) -> list:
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


def effective_fvpa(cobj_row) -> str:
    """FVPA for a COBJ row: its own, else borrowed from the shared LVLI recipe
    (CondProxy -> ReferencedBy LVLI -> COBJ whose CNAM == that LVLI)."""
    if not cobj_row:
        return ""
    fv = (cobj_row.get("FVPA") or "").strip()
    if fv:
        return fv
    for fid in refby_lvli_fids(cobj_row):
        if fid in cobj_fvpa_by_cnam:
            return cobj_fvpa_by_cnam[fid]
    return ""

# FURN by FormID
furn_by_id = {r["FURN_FormID"]: r for r in furn_rows}

# NPC PRPS: map NPC FormID → {ActorValue name → value} (repair bot stats)
npc_prps_by_id = {}
for r in npc_prps_rows:
    fid = r.get("NPC_FormID", "").strip()
    av  = r.get("ActorValue_Name", "").strip() or r.get("ActorValue_EDID", "").strip()
    if fid and av:
        npc_prps_by_id.setdefault(fid, {})[av] = r.get("Value", "").strip()

# ACTI by EDID — used to pull PRPS properties (e.g. PowerRequired) for weather stations
acti_by_edid = {r["ACTI_EDID"]: r for r in acti_rows}

# FLST entries by FLST FormID
flst_by_list = {}
for r in flst_entries:
    flst_by_list.setdefault(r["FLST_FormID"], []).append(r)

# ---------------------------------------------------------------------------
# BOOK: tradeable-via-plan lookups
# A BOOK (plan) is non-tradeable if any of its ReferencedBy Ref columns
# contains "Untradable" or "Untradeable" — these are untradeable leveled lists
# (e.g. LL_DailyOps_Rewards_HighLVL_Chase_RareUntradable).
# ---------------------------------------------------------------------------

# Gold-vendor LVLI ref pattern inside BOOK ReferencedBy columns, e.g.
#   005A0AC5:W05_LLV_GoldVendor_Settler_Samuel_1_Cautious:LVLI
# → faction "Settler", vendor "Samuel", reputation rank "Cautious"
_GOLD_VENDOR_LVLI_RE = re.compile(
    r"W05_LLV_GoldVendor_(?P<faction>[A-Za-z]+)_(?P<vendor>[A-Za-z]+)_\d+_(?P<rank>[A-Za-z]+)",
    re.IGNORECASE,
)
# BVGO column, e.g. "Econ_GoldVendor_Tier_10 [GLOB:005A504D]"
_BVGO_RE = re.compile(r"^\s*(?P<edid>\S+)\s*\[GLOB:(?P<fid>[0-9A-Fa-f]+)\]")

def _faction_display(name):
    """LVLI faction token -> the name players see: "Settler" -> "Settlers"."""
    n = (name or "").strip()
    if not n:
        return ""
    n = n[0].upper() + n[1:]
    return n if n.endswith("s") else n + "s"


def _thousands(value):
    """1250 -> "1,250". Left untouched when the value is not a plain number."""
    try:
        return "{:,}".format(int(str(value).replace(",", "").strip()))
    except (ValueError, TypeError):
        return str(value)


book_by_id: dict = {}
for r in book_rows:
    ref_vals = [r.get(f"Ref{i}", "") for i in range(1, 44)]
    is_untrad = any("Untradable" in v or "Untradeable" in v for v in ref_vals)

    # Gold-vendor data (vendor + rank from refs, price tier from BVGO)
    _gv_vendor, _gv_rank, _gv_faction = "", "", ""
    for v in ref_vals:
        m = _GOLD_VENDOR_LVLI_RE.search(v or "")
        if m:
            _gv_vendor, _gv_rank = m.group("vendor"), m.group("rank")
            _gv_faction = _faction_display(m.group("faction"))
            break
    _gv_price = ""
    _bvgo_m = _BVGO_RE.match(r.get("BVGO", "") or "")
    if _bvgo_m:
        _fltv = (glob_fltv_by_id.get(_bvgo_m.group("fid").upper().zfill(8))
                 or glob_fltv_by_id.get(_bvgo_m.group("fid"))
                 or glob_fltv_by_edid.get(_bvgo_m.group("edid").lower()))
        if _fltv:
            try:
                _gv_price = str(int(float(_fltv)))
            except (ValueError, TypeError):
                _gv_price = _fltv

    book_by_id[r["FormID"]] = {
        "full":            r.get("FULL", ""),
        "edid":            r.get("EDID", ""),
        "is_untradeable":  is_untrad,
        "gold_vendor":     _gv_vendor,
        "gold_rank":       _gv_rank,
        "gold_faction":    _gv_faction,
        "gold_price":      _gv_price,
    }


def vendor_purchase_block(plan_name="", vendor="", location="",
                          cost="", currency="", faction="", rank="", note=""):
    """The shared vendor-purchase block for the Caps, Stamps and Gold Bullion
    routes (camp-item-expands, "Route detail formats").

    One labelled line per fact, in a fixed order — the renderer turns
    "Label: value" lines into aligned sub-rows:

        Plan: {plan name}
        Vendor: {vendor} — {location}
        Cost: {price} {currency}
        Reputation: {faction} — {rank}
        Note: {note}

    Lines whose data is missing are omitted, so a caps vendor with no known
    reputation gate simply has no Reputation row.
    """
    lines = []
    plan = re.sub(r"^\s*plan\s*:\s*", "", str(plan_name or ""), flags=re.I).strip()
    if plan:
        lines.append(f"Plan: {plan}")
    if vendor:
        lines.append(f"Vendor: {vendor} — {location}" if location
                     else f"Vendor: {vendor}")
    if cost:
        lines.append(f"Cost: {_thousands(cost)} {currency}".strip())
    if rank:
        lines.append(f"Reputation: {faction} — {rank}" if faction
                     else f"Reputation: {rank}")
    if note:
        lines.append(f"Note: {note}")
    return "\n".join(lines)


def plan_purchase_block(book_fid: str) -> str:
    """Gold Bullion block for a purchasable plan, built from the BOOK record
    (FULL, the W05_LLV_GoldVendor_* LVLI ref, and the BVGO price-tier GLOB).
    Returns "" if the BOOK is unknown. Caps/Stamps vendor plans: no reliable
    purchase-price field in the current exports — when one appears, call
    vendor_purchase_block with currency="Caps" / "Stamps".
    """
    b = book_by_id.get(book_fid)
    if not b:
        return ""
    return vendor_purchase_block(
        plan_name=(b["full"] or "").strip(),
        vendor=b["gold_vendor"],
        cost=b["gold_price"],
        currency="Gold Bullion",
        faction=b.get("gold_faction", ""),
        rank=b["gold_rank"],
    )

# COBJ: CNAM FormID → {gnam_fid, gnam_full} (direct crafted-item → plan-book)
# Only rows with a non-empty GNAM_FormID are stored.
cobj_gnam_by_cnam: dict = {}
# CondProxy COBJs (used by GoldVendor / scoreboard unlock proxy):
#   EDID: SCORE_workshop_CondProxy_co_Category<Type>_<NameToken>_GoldVendor
# Indexed by lower-case <NameToken> stripped of the GoldVendor suffix.
condproxy_gnam_by_token: dict = {}

for r in cobj_rows:
    gnam = r.get("GNAM_FormID", "").strip().strip('"')
    if not gnam:
        continue
    gnam_full = r.get("GNAM_FULL", "").strip().strip('"')
    cnam = r.get("CNAM_FormID", "").strip().strip('"')
    cobj_edid = r.get("COBJ_EDID", "").strip().strip('"')

    if cnam:
        cobj_gnam_by_cnam.setdefault(cnam, {"gnam_fid": gnam, "gnam_full": gnam_full})

    if "CondProxy" in cobj_edid:
        token = re.sub(
            r"^.*?CondProxy_co_Category\w+_", "", cobj_edid, flags=re.IGNORECASE
        )
        token = re.sub(r"_GoldVendor.*$", "", token, flags=re.IGNORECASE).lower()
        if token:
            condproxy_gnam_by_token.setdefault(token, {"gnam_fid": gnam, "gnam_full": gnam_full})


def plan_for_cnam(cnam_id: str) -> tuple[str, str]:
    """Return (gnam_fid, gnam_full) for a craftable-item FormID, or ('','')."""
    r = cobj_gnam_by_cnam.get(cnam_id, {})
    return r.get("gnam_fid", ""), r.get("gnam_full", "")


def plan_for_condproxy_token(edid_hint: str) -> tuple[str, str]:
    """
    Return (gnam_fid, gnam_full) by matching the EDID hint against
    CondProxy name tokens.  Tries progressively shorter suffix matches.
    """
    key = edid_hint.lower()
    # Direct lookup
    if key in condproxy_gnam_by_token:
        r = condproxy_gnam_by_token[key]
        return r["gnam_fid"], r["gnam_full"]
    # Substring search (e.g. "acboardwalk" inside a longer token)
    for token, r in condproxy_gnam_by_token.items():
        if key and key in token:
            return r["gnam_fid"], r["gnam_full"]
    return "", ""


def tradeable_from_plan(gnam_fid: str) -> bool:
    """True only if a plan book exists AND is not in an untradeable leveled list."""
    if not gnam_fid:
        return False
    return not book_by_id.get(gnam_fid, {}).get("is_untradeable", True)


def get_entm_for_cobj(cobj_row):
    """
    Find the ENTM record that owns a COBJ via ECIL columns.
    We search all ENTM rows whose ECIL_1..ECIL_N contain the COBJ FormID.
    (Expensive but only done for a small set of items.)
    """
    cobj_id = cobj_row["COBJ_FormID"]
    for entm in entm_rows:
        count = safe_int(entm.get("ECIL_Count", 0))
        for i in range(1, count + 1):
            ecil = entm.get(f"ECIL_{i}", "").strip()
            if ecil == cobj_id:
                return entm
    return None


def ecil_images(entm_row, folder=""):
    """Extract carousel images from ENTM ECIL columns.

    Some exports (June 2026+) concatenate every carousel filename into ECIL_1
    with no separator ('Foo_C1.ddsFoo_C2.dds') and leave ECIL_2+ empty, so
    each cell is regex-split on .dds boundaries instead of being taken whole.
    """
    images = []
    count = safe_int(entm_row.get("ECIL_Count", 0))
    for i in range(1, count + 1):
        val = entm_row.get(f"ECIL_{i}", "").strip()
        if not val:
            continue
        for dds in re.findall(r"[^\\/:*?\"<>|]+?\.dds", val, flags=re.IGNORECASE):
            url = storefront_img_url(dds, folder)
            if url:
                images.append(url)
    return images


def xalg_source_from_furn(form_id):
    """Get obtain source from FURN XALG flags."""
    furn = furn_by_id.get(form_id, {})
    return xalg_to_source(furn.get("XALG_Flags", ""))


def acti_prps_value(acti_edid: str, av_name: str) -> str:
    """
    Return the float value (as a string) for a named Actor Value from an ACTI
    record's PRPS properties, or '' if not found.

    The ACTI TSV stores properties as dynamic column groups:
      Prop_1_AV | Prop_1_Val | Prop_1_Curve
      Prop_2_AV | Prop_2_Val | Prop_2_Curve  …

    We scan all Prop_N_AV columns for a case-insensitive match on av_name.
    """
    row = acti_by_edid.get(acti_edid, {})
    if not row:
        return ""
    prop_count = int(row.get("PropCount", 0) or 0)
    for i in range(1, prop_count + 1):
        if row.get(f"Prop_{i}_AV", "").strip().lower() == av_name.lower():
            return row.get(f"Prop_{i}_Val", "").strip()
    return ""


def furn_prps_value(furn_id: str, av_name: str) -> str:
    """
    Return the float value (as a string) for a named Actor Value from a FURN
    record's PRPS properties, or '' if not found. Same dynamic column layout
    as acti_prps_value:  Prop_1_AV | Prop_1_Val | Prop_1_Curve …
    The Prop_N_AV cells hold the AV EDID directly (e.g. ATX_RepairBot_RepairRate).
    """
    row = furn_by_id.get(furn_id, {})
    if not row:
        return ""
    prop_count = int(row.get("PropCount", 0) or 0)
    for i in range(1, prop_count + 1):
        if row.get(f"Prop_{i}_AV", "").strip().lower() == av_name.lower():
            return row.get(f"Prop_{i}_Val", "").strip()
    return ""


def fmt_num(raw: str) -> str:
    """'2.000000' → '2', '0.5000' → '0.5', '' → ''."""
    s = str(raw or "").strip()
    if not s:
        return ""
    try:
        f = float(s)
        return str(int(f)) if f == int(f) else str(f)
    except (ValueError, TypeError):
        return s


# Failsafe for curve-table-driven component counts.
# Every camp recipe today uses a plain positive integer, but Bethesda drives
# some armour/weapon mod counts from a curve table; in the xEdit export those
# arrive as "0" (or, if they ever change the format, a non-numeric token) in the
# quantity slot. A literal "0"/"1" would misrepresent a level-scaled amount, so
# we flag those components as variable instead.
def _parse_fvpa_qty(raw):
    """Return (qty, scaled): a positive int when the count is fixed, or
    (None, True) when it's curve-driven (0 / blank / non-numeric)."""
    try:
        n = int(str(raw).strip())
    except (ValueError, TypeError):
        return None, True          # non-numeric → curve/level-scaled
    return (n, False) if n > 0 else (None, True)   # 0 → curve-driven, not "none"


def fvpa_to_text(fvpa: str) -> str:
    """
    Convert a COBJ FVPA component string to display text.
      'c_Circuitry:1:COBJ_Workshop_Circuitry|c_Steel:3:COBJ_Workshop_Steel'
      → 'Circuitry ×1\nSteel ×3'
    A curve-driven count renders as '×(varies)' rather than a misleading ×0.
    """
    parts = []
    for chunk in str(fvpa or "").split("|"):
        bits = chunk.strip().split(":")
        if len(bits) < 2:
            continue
        name = re.sub(r"^c_", "", bits[0].strip())
        # CamelCase → spaced words (e.g. 'NuclearMaterial' → 'Nuclear Material')
        name = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", name)
        if not name:
            continue
        qty, scaled = _parse_fvpa_qty(bits[1])
        parts.append(f"{name} ×(varies)" if scaled else f"{name} ×{qty}")
    return "\n".join(parts)


def fvpa_to_array(fvpa: str) -> list:
    """Parse COBJ FVPA string to [{"name": "...", "qty": N}, ...].
    Curve-driven counts emit {"name": ..., "qty": None, "scaled": True} so the
    renderer can show a variable amount instead of ×0 / ×1 / ×NaN."""
    result = []
    for chunk in str(fvpa or "").split("|"):
        bits = chunk.strip().split(":")
        if len(bits) < 2:
            continue
        name = re.sub(r"^c_", "", bits[0].strip())
        name = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", name)
        if not name:
            continue
        qty, scaled = _parse_fvpa_qty(bits[1])
        if scaled:
            result.append({"name": name, "qty": None, "scaled": True})
        else:
            result.append({"name": name, "qty": qty})
    return result


# ---------------------------------------------------------------------------
# WEATHER STATIONS — fishing-weather classification from WTHR keywords
# ---------------------------------------------------------------------------
# Source: FLST 006EE8F0 (ATX_Weather_FormList_WeatherStations) → 18 ACTI entries
# ENTM matched by EDID suffix after ATX_Weather_WeatherStation_ /
# SCORE_*_Weather_WeatherStation_
#
# Fishing classification is derived from WTHR record keywords, cross-referenced
# against the CNDF fishing conditions (Fishing_IsCamp*Weather_Condition). Each
# CNDF tests for the presence of specific keywords via GetCurrentCAMPWeatherHasKeyword.
# By categorising each WTHR's keywords we can label what a player would fish in:
#
#   FISHING_GLOWING_KWS   — Fishing_IsCampGlowingWeather_Condition
#   FISHING_SANDSTORM_KWS — Fishing_IsCampSandstormWeather_Condition
#   FISHING_RAINY_KWS     — Fishing_IsCampRainyWeather_Condition
#   (anything else)       — Fishing_IsCampAnyFallbackWeather_Condition
#
# ENTM → WTHR linkage is hardcoded for now (manual mapping keyed by ENTM EDID
# suffix). Once the ACTI export picks up VMAD script properties, this will be
# replaced by a data-driven station→WTHR lookup via the weather-station
# Papyrus scripts.

WEATHER_FLST = "006EE8F0"

# Keyword EDIDs (without the FormID prefix) that each fishing CNDF tests for.
FISHING_GLOWING_KWS   = {"s_wt_StormRad", "s_wt_StormNuke"}
FISHING_SANDSTORM_KWS = {"s_wt_Sandstorm"}
FISHING_RAINY_KWS     = {
    "s_wt_StormMistyRainy",
    "s_wt_StormRain",
    "s_wt_StormRainOcclusion",
    "ATX_Weather_WeatherTypeKW_ThunderStorm",
}

# Generative (Duchess, 21 Dec 2026): read the keyword sets straight from the
# fishing CNDFs, so a keyword Bethesda adds to a condition is picked up on the
# next export. The sets above are only the fallback if the CNDF export is missing.
def _fishing_kws_from_cndf():
    try:
        path = _resolve_tsv("CNDF_TSV", "CNDF_Export_*.tsv", "CNDF_Export.tsv")
    except Exception:
        path = None
    if not path or not os.path.exists(path):
        return {}
    want = {"Fishing_IsCampGlowingWeather_Condition": "glow",
            "Fishing_IsCampSandstormWeather_Condition": "sand",
            "Fishing_IsCampRainyWeather_Condition": "rain"}
    out = {}
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            cells = line.split("\t", 2)
            if len(cells) > 1 and cells[1] in want:
                out[want[cells[1]]] = set(re.findall(
                    r"GetCurrentCAMPWeatherHasKeyword\|[^|]*\|[^|]*\|([A-Za-z0-9_]+) \[KYWD:", line))
    return {k: v for k, v in out.items() if v}

_FISH_CNDF = _fishing_kws_from_cndf()
FISHING_GLOWING_KWS   = _FISH_CNDF.get("glow", FISHING_GLOWING_KWS)
FISHING_SANDSTORM_KWS = _FISH_CNDF.get("sand", FISHING_SANDSTORM_KWS)
FISHING_RAINY_KWS     = _FISH_CNDF.get("rain", FISHING_RAINY_KWS)
print(f"  [weather] fishing keywords from CNDF: {sorted(_FISH_CNDF) or 'none (fallback sets)'}")

def _wthr_kw_edids(wthr_row):
    """Extract the set of keyword EDIDs from a WTHR_Export row.

    KW_N cells look like '0017698E:s_wt_StormRad:KYWD'; we only need the middle
    segment. Empty cells are skipped. Returns a set for fast membership tests.
    """
    kws = set()
    # WTHR export currently emits up to 7 KW columns (KW_1..KW_7)
    for i in range(1, 20):
        cell = wthr_row.get(f"KW_{i}", "").strip()
        if not cell:
            continue
        parts = cell.split(":")
        if len(parts) >= 2 and parts[1]:
            kws.add(parts[1])
    return kws

def _classify_wthr_keywords(kw_set):
    """Map a WTHR's keyword set to a fishing catch-condition label.

    The fishing catch lists (Fishing_LL_*) test exactly these CAMP-weather
    conditions, in this precedence:
      Fishing_IsCampGlowingWeather_Condition  — s_wt_StormRad OR s_wt_StormNuke
      Fishing_IsCampRainyWeather_Condition    — rain-type keywords
      Fishing_IsCampAnyFallbackWeather_Condition — anything else ("No Weather")
    s_wt_Sandstorm is only tested by the Burning Springs sandstorm fishing
    CHALLENGES (Fishing_IsCampSandstormWeather_Condition) — no catch table.

    Returns one of: 'Nuke Storm', 'Rad Storm', 'Sandstorm', 'Rain',
    'No Weather'. Nuke before Rad so the Nuke Zone station (which carries
    BOTH keywords) labels as Nuke Storm; both trigger the same glowing
    catch table.
    """
    if kw_set & FISHING_GLOWING_KWS:
        return "Nuke Storm" if "s_wt_StormNuke" in kw_set else "Rad Storm"
    if kw_set & FISHING_SANDSTORM_KWS:
        return "Sandstorm"
    if kw_set & FISHING_RAINY_KWS:
        return "Rain"
    return "No Weather"

# Build the WTHR classification lookups: by FormID and by lowercase EDID.
wthr_class_by_fid  = {}
wthr_class_by_edid = {}
for _w in wthr_rows:
    _fid  = _w.get("WTHR_FormID", "").strip()
    _edid = _w.get("WTHR_EDID", "").strip()
    if not _fid and not _edid:
        continue
    _kws  = _wthr_kw_edids(_w)
    _cls  = _classify_wthr_keywords(_kws)
    if _fid:
        wthr_class_by_fid[_fid.upper()] = _cls
    if _edid:
        wthr_class_by_edid[_edid.lower()] = _cls

# ---------------------------------------------------------------------------
# Authoritative station -> fishing-weather class, via the parallel FormLists
# ATX_Weather_FormList_WeatherStations (006EE8F0) and ...Weathers (006EE8EF).
# The two lists are index-aligned: the station ACTI at row i sets the weather
# (WTHR) at row i. We pair them by EntryIndex, classify the paired WTHR's
# keywords (_classify_wthr_keywords via wthr_class_by_*), and key the result on
# the station's display-name parenthetical ("Weather Control Station (Mothman)"
# -> "mothman") so it joins back to the ENTM record. This replaces the old
# hand-maintained ENTM_SUFFIX_TO_WTHR_EDID table and stays correct automatically
# as Bethesda adds new stations or re-points existing ones to a new weather.
#
# The station's own ATX_Weather_WeatherTypeKW_* keyword wins over the list row
# when exactly ONE weather in the list carries the same keyword (25 Dec 2026):
# rows 14/15 list Burning Night / Burning Sandstorm against each other's weather,
# but the keywords (and names, and Matt at Bethesda) say they are not swapped.
# No keyword (Nuke Zone) or a shared one (Radstorm) -> list row, as before.
WEATHER_STATIONS_FLST = "006EE8F0"
WEATHER_WEATHERS_FLST  = "006EE8EF"

def _station_paren_key(full):
    """('Weather Control Station (Atlantic City Fog)') -> 'atlantic city fog'."""
    m = re.search(r"\(([^)]+)\)", full or "")
    return m.group(1).strip().lower() if m else ""

def _build_station_fishing_class():
    """Parenthetical station name -> fishing-weather class, paired straight from
    the two FormLists. Empty string when the paired WTHR isn't in the current
    WTHR export (the Fishing label then renders as '—')."""
    def _by_index(list_fid):
        out = {}
        for r in flst_by_list.get(list_fid, []):
            idx = (r.get("EntryIndex") or "").strip()
            if idx.isdigit():
                out[int(idx)] = r
        return out
    st = _by_index(WEATHER_STATIONS_FLST)
    we = _by_index(WEATHER_WEATHERS_FLST)

    def _type_kws(row):
        return {k for k in _wthr_kw_edids(row or {})
                if k.startswith("ATX_Weather_WeatherTypeKW_")}
    acti_by_fid = {(r.get("ACTI_FormID") or "").upper(): r for r in acti_rows}
    wthr_by_fid = {(r.get("WTHR_FormID") or "").strip().upper(): r for r in wthr_rows}
    rows_by_kw = {}
    for wrow in we.values():
        for k in _type_kws(wthr_by_fid.get((wrow.get("Entry_FormID") or "").upper())):
            rows_by_kw.setdefault(k, []).append(wrow)

    out = {}
    for i, srow in st.items():
        wrow = we.get(i)
        for k in _type_kws(acti_by_fid.get((srow.get("Entry_FormID") or "").upper())):
            hits = rows_by_kw.get(k, [])
            if len(hits) == 1:
                if hits[0] is not wrow:
                    print(f"  [weather] {srow.get('Entry_FULL')}: keyword {k} -> "
                          f"{hits[0].get('Entry_EDID')} (list row said "
                          f"{(wrow or {}).get('Entry_EDID')})")
                wrow = hits[0]
        if not wrow:
            continue
        wedid = (wrow.get("Entry_EDID") or "").strip()
        wfid  = (wrow.get("Entry_FormID") or "").upper()
        cls = wthr_class_by_fid.get(wfid) or wthr_class_by_edid.get(wedid.lower()) or ""
        key = _station_paren_key(srow.get("Entry_FULL", ""))
        if key:
            out[key] = (cls, wedid)   # (fishing-weather label, paired WTHR EDID)
    return out

STATION_FISHING_CLASS = _build_station_fishing_class()


# Suffix extractor for ACTI EDID
_ACTI_PREFIX_RE = re.compile(
    r"^(?:SCORE_S\d+_)?ATX_Weather_WeatherStation_(.+)$",
    re.IGNORECASE
)
_ENTM_PREFIX_RE = re.compile(
    r"^(?:SCORE_S\d+_)?(?:ATX_)?ENTM_CAMP_Utility_WeatherStation_(.+)$",
    re.IGNORECASE
)

# Build suffix → ENTM map
entm_by_suffix = {}
for entm in entm_rows:
    m = _ENTM_PREFIX_RE.match(entm.get("EDID", ""))
    if m:
        entm_by_suffix[m.group(1).lower()] = entm


def build_weather_stations():
    """Build weather station list directly from ENTM records (no FLST needed)."""
    # Atlantic City Fog has a Gold Bullion plan but the CondProxy token regex
    # mislabels it — hardcode tradeable status here keyed by ENTM FormID.
    # The plan (0075FF95) has NonPlayerTradable keyword — plan is NOT tradeable.
    WEATHER_TRADEABLE = _CFG_WEATHER_STATIONS["weather_tradeable"]

    # ── Hand-uploaded page images (June 2026) ──
    # Mirrors the repair-bot approach: these AVIFs live in guide-images
    # (NOT the storefront folder) and the suffixes aren't uniform (base / _l /
    # _c1 / _c2 / _c3), so each station maps to an explicit ordered file list.
    # ORDER MATTERS: the primary render (no _c suffix — bare or _l) is first so
    # it becomes imageUrl / the row thumbnail; the _c1/_c2/_c3 colourways follow.
    # Up to 4 images per station. Stations not in this map fall back to the
    # storefront ECIL-derived URLs.
    WEATHER_STATION_IMG_BASE = _CFG_WEATHER_STATIONS["weather_station_img_base"]
    WEATHER_STATION_IMG_MAP = _CFG_WEATHER_STATIONS["weather_station_img_map"]

    # ── Real-money Limited Time Bundle overrides ──
    # A few weather stations were NOT Atom-shop purchases — they shipped in a
    # paid (real-money) bundle. Same treatment as the Enclave Repair Bot
    # (REPAIR_BOT_HOW_OVERRIDE): the How to Obtain line + populated route move
    # from "Atom Shop" to "Limited Time Bundle". Sourced from atom_shop.json
    # "ltb" section. Keyed by ENTM FormID.
    #   007586AC — Skyline Valley station → Skyline Valley — Lost Treasures
    #              Bundle (2024-06-12, Skyline Valley update, Steam/PS/Xbox).
    # Limited Time Bundle stations come from dist/atom_shop.json "ltb" via
    # ltb_how_for() (12 Dec 2026) - no hand table. Skyline Valley (007586AC)
    # resolves to "Skyline Valley — Lost Treasures Bundle" that way.

    # ── Atom Shop catch-up bundle additions ──
    # Stations that were originally Scoreboard-only but later returned for sale
    # in an Atom Shop (Fallout 1st) catch-up bundle. This ADDS an "Atom Shop"
    # route on top of the existing Scoreboard route. Verified in-store from the
    # live Atom Shop — the bundle does not yet appear in the ENTM/COBJ export,
    # so the line is hardcoded here. Keyed by ENTM FormID.
    #   007990A2 — Nuke Zone (S19) → Fallout 1st Enclave Field Supplies
    #              Catch Up Bundle (1,500 Atoms, Fallout 1st members).
    WEATHER_ATOM_SHOP_ALSO = _CFG_WEATHER_STATIONS.get("atom_shop_also", {})   # data/camp/weather_stations.json

    # Fishing-weather classification is derived at build time by:
    #   1. Pairing the station to the weather it sets via the index-aligned
    #      FormLists 006EE8F0 (stations) <-> 006EE8EF (weathers) — see
    #      STATION_FISHING_CLASS above. No manual station->WTHR table.
    #   2. Classifying that WTHR's keywords via _classify_wthr_keywords()
    #      using the fishing-CNDF keyword sets.
    #
    # Labels emitted: 'Nuke Storm', 'Rad Storm', 'Sandstorm', 'Rain', or
    # 'No Weather' (empty string if the paired weather isn't in the WTHR export).

    # ── Physical plan books per station ──
    # ENTM FormID → BOOK FormID. The CondProxy token lookup false-positives
    # on weather stations, so the BOOK link stays a manual override — but the
    # How to Obtain wording (plan name / vendor / rank / price) is derived
    # from the BOOK record via plan_purchase_block().
    WEATHER_PLAN_BOOKS = _CFG_WEATHER_STATIONS.get("plan_books", {})   # data/camp/weather_stations.json

    items = []

    for entm in entm_rows:
        edid = entm.get("EDID", "")
        if "WeatherStation" not in edid:
            continue
        if is_cut(edid):
            continue

        entm_id   = entm["FormID"]
        display   = entm.get("FULL", "").strip() or edid
        nnam      = entm.get("NNAM", "").strip()
        desc      = clean_desc(entm.get("DESC", ""))
        xalg_flag = entm.get("XALG", "")
        source    = xalg_to_source(xalg_flag) or "Atom Shop"

        # Images: prefer the hand-uploaded guide-images set (up to 4 per
        # station — primary render first, then colourways); fall back to the
        # storefront ECIL-derived URLs for any station not yet mapped.
        _etdi     = entm.get("ETDI", "").strip()
        _hand     = WEATHER_STATION_IMG_MAP.get(entm_id)
        if _hand:
            # An entry starting with "/" is a full URL (e.g. a season_images tile
            # the season manifest does not list yet) and is used verbatim.
            carousel  = [f if f.startswith("/") else WEATHER_STATION_IMG_BASE + f for f in _hand]
            image_url = carousel[0]
            # Season-first: a Scoreboard station's main tile is already hosted
            # in season_images, so use that and keep only the _c frames here.
            _season = HOSTED.find_season(edid=entm.get("EDID", ""), texture=_etdi)
            if _season:
                image_url = _season
                carousel  = [_season] + [u for u in carousel[1:]]
        else:
            carousel  = ecil_images(entm, "camp-utility")
            image_url = main_image(_etdi, "camp-utility", carousel, entm.get("EDID") if entm else "")

        season_m   = re.match(r"SCORE_S(\d+)_", edid, re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None
        if season_num:
            source = "Scoreboard"

        # Tradeable: ALL weather stations are non-tradeable.
        # They are entitlement-based items (Atom Shop / Scoreboard / Gold Bullion).
        # AC Fog plan (0075FF95) explicitly has NonPlayerTradable keyword.
        # The CondProxy lookup can false-positive on some stations (e.g. Halloween,
        # Mothman), so we hardcode False for all and only look up plan names.
        # Plan name: only AC Fog has a confirmed purchasable plan book (BOOK FormID 0075FF95).
        # All other weather stations are entitlement-based with no player-purchasable plan.
        # CondProxy token lookups false-positive on some stations — hard-clear for non-AC-Fog.
        _ws_tradeable = False
        _ws_book = book_by_id.get(WEATHER_PLAN_BOOKS.get(entm_id, ""), {})
        _ws_plan_name = (_ws_book.get("full") or "").strip()
        if _ws_plan_name and not _ws_plan_name.lower().startswith("plan"):
            _ws_plan_name = f"Plan: {_ws_plan_name}"

        # ── Fishing-weather classification ──
        # Authoritative: the weather this station actually sets is paired in the
        # parallel FormLists (006EE8F0 <-> 006EE8EF); STATION_FISHING_CLASS holds
        # the classified result keyed on the display-name parenthetical.
        _paren = _station_paren_key(display)
        _sc = STATION_FISHING_CLASS.get(_paren)
        _fishing   = _sc[0] if _sc else ""
        _wthr_edid = _sc[1] if _sc else ""
        if _sc is None:
            # Station not yet in the weather-station FormList (brand-new) — it
            # still appears on the page, but its Fishing line shows "—" until the
            # next FLST export pairs it with a weather.
            print(f"  [WARN] weather station '{display}' not in FormList 006EE8F0 — "
                  f"Fishing label will show '—'")

        # ── How to Obtain ──
        # Scoreboard / Atom Shop use the standard templates. Stations with a
        # physical plan get the plan-purchase block (gold-merge convention:
        # scoreboard line first, then the plan/vendor/price lines).
        _plan_block = plan_purchase_block(WEATHER_PLAN_BOOKS.get(entm_id, ""))
        if _plan_block:
            _how = f"{scoreboard_how(season_num)}\nOR\n{_plan_block}" if season_num else _plan_block
        elif season_num:
            _how = scoreboard_how(season_num)
        elif ltb_how_for(entm_id):
            _how = ltb_how_for(entm_id)
        else:
            _how = ATX_HOW

        # Catch-up bundle stations gain an extra Atom Shop line on the combined
        # How to Obtain (Scoreboard line first, then the Atom Shop bundle line).
        if entm_id in WEATHER_ATOM_SHOP_ALSO:
            _how = f"{_how}\nOR\n{WEATHER_ATOM_SHOP_ALSO[entm_id]}"

        # ── Structured How to Obtain list (camp-item-expands spec) ──
        # Mirrors the _how branches above, but as per-route data so the
        # renderer can show every source (populated or dimmed N/A) with
        # per-route tradeable/drop pills. Drop rate is "N/A" for all weather
        # stations (vendor/scoreboard/unlock sources — none are drops).
        _populated_routes = {}
        if season_num:
            _populated_routes["Scoreboard"] = (
                [scoreboard_how(season_num)], False, "N/A")
        if entm_id in WEATHER_ATOM_SHOP_ALSO:
            _populated_routes["Atom Shop"] = (
                [WEATHER_ATOM_SHOP_ALSO[entm_id]], _ws_tradeable, "N/A")
        if _plan_block:
            _populated_routes["Gold Bullion"] = (
                _plan_block.split("\n"), _ws_tradeable, "N/A")
        if not season_num and not _plan_block:
            if ltb_how_for(entm_id):
                _populated_routes["Limited Time Bundle"] = (
                    [ltb_how_for(entm_id)], _ws_tradeable, "N/A")
            else:
                _populated_routes["Atom Shop"] = ([ATX_HOW], _ws_tradeable, "N/A")
        _obtain_routes = make_obtain_routes(_populated_routes)

        # ── Build Information — PowerRequired read from ACTI PRPS ──
        # The ACTI EDID for weather stations follows these patterns:
        #   Atom-shop:  ATX_Weather_WeatherStation_<Suffix>
        #   Scoreboard: SCORE_S##_Weather_WeatherStation_<Suffix>  (no ATX_)
        # We derive it from the ENTM EDID by swapping the ENTM prefix. BUT a few
        # seasonal stations keep an ATX_ ACTI record with NO season prefix
        # (e.g. SCORE_S15 ENTM "XPDACBoardwalk" → ACTI
        # "ATX_Weather_WeatherStation_XPDACBoardwalk", because AC Fog is also a
        # Gold Bullion/Atom item). So try the season prefix first, then fall
        # back to the unprefixed (ATX) form — resolve against whichever ACTI
        # record actually exists rather than assuming the prefix.
        _acti_suffix    = re.sub(
            r"^(?:SCORE_S\d+_)?(?:ATX_)?ENTM_CAMP_Utility_WeatherStation_",
            "", edid, flags=re.IGNORECASE
        )
        _season_prefix_m = re.match(r"^(SCORE_S\d+_)", edid, re.IGNORECASE)
        _season_prefix   = _season_prefix_m.group(1) if _season_prefix_m else ""
        _acti_edid       = f"{_season_prefix}ATX_Weather_WeatherStation_{_acti_suffix}"
        _acti_found = False
        for _pfx in (_season_prefix, ""):
            for _stem in ("Weather_WeatherStation_", "ATX_Weather_WeatherStation_"):
                _cand = f"{_pfx}{_stem}{_acti_suffix}"
                if _cand in acti_by_edid:
                    _acti_edid = _cand
                    _acti_found = True
                    break
            if _acti_found:
                break

        # Fallback: the ACTI EDID's suffix sometimes drifts from the ENTM's —
        # a case difference (Radstorm vs RadStorm), a trailing number
        # (Halloween → Halloween01), or a dropped Standard_/Storm_ stem
        # (Standard_LightRain → LightRain). When the exact lookups above miss,
        # match on a normalised token (lowercased, leading Standard_/Storm_
        # and trailing digits stripped, non-alphanumerics removed) across all
        # non-cut weather ACTI records so PowerRequired/Flamingo still resolve.
        if not _acti_found:
            def _ws_acti_norm(tok):
                tok = re.sub(r"^(?:standard_|storm_)", "", tok.lower())
                tok = re.sub(r"[^a-z0-9]", "", tok)
                return re.sub(r"\d+$", "", tok)
            _want_norm = _ws_acti_norm(_acti_suffix)
            for _ae in acti_by_edid:
                _ael = _ae.lower()
                if ("weatherstation" not in _ael or _ael.startswith("zzz")
                        or "entrancebutton" in _ael or "deafult" in _ael):
                    continue
                _ae_suffix = (_ae.split("WeatherStation_", 1)[1]
                              if "WeatherStation_" in _ae else _ae)
                if _ws_acti_norm(_ae_suffix) == _want_norm:
                    _acti_edid = _ae
                    _acti_found = True
                    break

        _power_raw = acti_prps_value(_acti_edid, "PowerRequired")
        try:
            _power_val = str(int(float(_power_raw))) if _power_raw else "—"
        except (ValueError, TypeError):
            _power_val = _power_raw or "—"

        # Build limit and flamingo units are workshop-system globals with no
        # per-record game field — these are the only values that stay hardcoded.
        # `Fishing Weather` is appended so the Technical-section renderer picks
        # it up without needing a new Wix field mapping. Falls back to an
        # em-dash when the ENTM isn't in our suffix→WTHR map (unknown or newly
        # added station) or when the WTHR TSV is missing.
        # Build limits from the WorkshopCount_WeatherStation_Camp / _Workshop
        # globals; Flamingo Units from the ACTI WorkshopBudgetObjectMultiplier
        # (defaults to 1 — base CAMP budget cost — when the property is absent).
        _ws_camp, _ws_workshop = workshop_count_for("WeatherStation")
        _ws_flam_raw = acti_prps_value(_acti_edid, "WorkshopBudgetObjectMultiplier")
        try:
            _ws_flamingo = str(int(float(_ws_flam_raw))) if _ws_flam_raw else "1"
        except (ValueError, TypeError):
            _ws_flamingo = "1"
        # ── Crafting Requirements — pull from COBJ via ACTI FormID ──
        _acti_row = acti_by_edid.get(_acti_edid, {})
        _acti_fid = (_acti_row.get("ACTI_FormID") or "").strip()
        _ws_craft_arr = []
        if _acti_fid:
            for _c in cobj_by_cnam.get(_acti_fid, []):
                _ws_craft_arr = fvpa_to_array(effective_fvpa(_c))
                if _ws_craft_arr:
                    break
        if not _ws_craft_arr:
            # Fallback: all weather stations share the same recipe
            _ws_craft_arr = [
                {"name": "Circuitry", "qty": 2},
                {"name": "Rubber", "qty": 2},
                {"name": "Steel", "qty": 4},
                {"name": "Screw", "qty": 2},
            ]

        _fishing_line = _fishing if _fishing else "—"
        _build_info = (
            f"Build Limit per Camp: {_limit_str(_ws_camp)}\n"
            f"Build Limit per Workshop: {_limit_str(_ws_workshop)}\n"
            f"Power Required: {_power_val}\n"
            f"Flamingo Units: {_ws_flamingo}\n"
            f"Fishing Weather: {_fishing_line}"
        )

        items.append({
            "formId":               entm_id,
            "entmFormId":           entm_id,
            "edid":                 edid,
            "displayName":          display,
            "shortName":            nnam,
            "description":          desc,
            "obtainSource":         source,
            "seasonNumber":         season_num,
            "howToObtain":          _how,
            "obtainRoutes":         _obtain_routes,
            "dropRate":             "N/A",
            "tradeable":            _ws_tradeable,
            "planName":             _ws_plan_name,
            "imageUrl":             image_url,
            "imageCarousel":        carousel,
            "buildInfo":            _build_info,
            "craftingRequirements": _ws_craft_arr,
            "fishingCondition":     _fishing,    # Back-compat: same as fishingWeather
            "fishingWeather":       _fishing,    # Catch label: No Weather/Rad Storm/Nuke Storm/Sandstorm/Rain
            "wthrEdid":             _wthr_edid,  # WTHR record whose keywords drive the label
            "cutContent":           False,
        })

    items.sort(key=lambda x: x["displayName"])
    return {"items": items}


# ---------------------------------------------------------------------------
# REPAIR BOTS
# ---------------------------------------------------------------------------
# Source: ENTM_Export_March_2026.tsv — all ATX_ENTM_CAMP_Utility_RepairBot_* records.
# All four skins are Atom Shop (XALG flag 000000001 = Premium/ATX).
# No base/default repair bot exists as a separate ENTM entry.
#
# AUTO-DISCOVERY (titles.js pattern): bots are found by EDID — every skin's
# storefront record matches ENTM_CAMP_Utility_RepairBot_<Suffix>, and the
# pod FURN matches RepairBot(_)?Pod_<Suffix>. New skins appear automatically
# on the next TSV drop; unmatched parts log a [WARN].

def _rb_norm(s):
    return re.sub(r"[^a-z0-9]", "", str(s).lower())

REPAIR_BOT_ENTM_IDS = []
_rb_suffix_by_entm = {}
for _e in entm_rows:
    _m = re.search(r"ENTM_CAMP_Utility_RepairBot_(.+)$", _e.get("EDID", ""), re.I)
    if _m and not is_cut(_e.get("EDID", "")):
        REPAIR_BOT_ENTM_IDS.append(_e["FormID"])
        _rb_suffix_by_entm[_e["FormID"]] = _rb_norm(_m.group(1))
REPAIR_BOT_ENTM_IDS.sort()

# Pod FURN per suffix (the pod carries PRPS: ATX_RepairBot_RepairRate etc.)
_rb_furn_by_suffix = {}
for _f in furn_rows:
    _m = re.search(r"RepairBot_?Pod_(.+)$", _f.get("FURN_EDID", ""), re.I)
    if _m:
        _rb_furn_by_suffix[_rb_norm(_m.group(1))] = _f.get("FURN_FormID", "")

REPAIR_BOT_FURN_IDS = {}
for _eid, _sfx in _rb_suffix_by_entm.items():
    _fid = _rb_furn_by_suffix.get(_sfx, "")
    if not _fid:
        print(f"  [WARN] repair bot '{_sfx}': no pod FURN matched — pod stats will be blank")
    REPAIR_BOT_FURN_IDS[_eid] = _fid

# Bot NPC record + race — DERIVED. The NPC export's Refs file records which
# records point at each NPC; the bot's own pod FURN is one of them, so the
# pod -> NPC link comes straight out of the data. Race is the NPC's RNAM.
# (Was a hand table in data/camp/repair_bots.json; a new bot now needs nothing.)
_rb_npc_by_pod = {}
_rb_npc_row = {}
# tsv_source ranks the base export above its same-month _PRPS/_Refs
# companions, so this lands on NPC_Export_<Month>_<Year>.tsv itself.
_npc_main_path = tsv_source.newest(str(TSV_DIR / "NPC_Export_*.tsv"),
                                   exclude=["_PRPS", "_Refs"], required=False)
try:
    _npc_refs_path = _resolve_tsv("NPC_REFS_TSV", "NPC_Export_*_Refs.tsv", "NPC_Export_Refs.tsv")
except FileNotFoundError:
    _npc_refs_path = None
if _npc_main_path:
    for _r in load_tsv(_npc_main_path):
        if re.search(r"RepairBot", _r.get("EDID", ""), re.I):
            _rb_npc_row[_r.get("FormID", "")] = _r
if _npc_refs_path:
    for _r in load_tsv(_npc_refs_path):
        if (_r.get("RefBy_Signature", "").upper() == "FURN"
                and _r.get("NPC_FormID", "") in _rb_npc_row):
            _rb_npc_by_pod[_r.get("RefBy_FormID", "")] = _r.get("NPC_FormID", "")

REPAIR_BOT_NPC_INFO = {}
for _eid, _sfx in _rb_suffix_by_entm.items():
    _npc_id = _rb_npc_by_pod.get(REPAIR_BOT_FURN_IDS.get(_eid, ""), "")
    _nr = _rb_npc_row.get(_npc_id, {})
    if not _npc_id:
        print(f"  [WARN] repair bot '{_sfx}': no NPC references its pod FURN "
              f"— NPC fields left blank (check the NPC_Export Refs file)")
    REPAIR_BOT_NPC_INFO[_eid] = {
        "npcFormId": _npc_id,
        "npcEdid":   _nr.get("EDID", ""),
        "race":      _nr.get("RNAM_Name", "") or _nr.get("RNAM_EDID", ""),
    }

# NOTE: bot NPC combat stats (Health/AP/Perception) were dropped from the
# page output June 2026 — the npc_prps_by_id map stays available for future
# stat displays (e.g. pets).

# Crafting COBJ: ATX_workshop_co_CategoryResources_RepairBot (007AE545).
# Its CNAM is the LVLI ATX_workshop_LL_RepairBots (007AE547) — entries are
# entitlement-gated so the one COBJ crafts whichever skin you own.
REPAIR_BOT_LVLI_ID = next((c.get("CNAM_FormID", "") for c in cobj_rows
                           if re.search(r"LL_RepairBots?$", c.get("CNAM_EDID", ""), re.I)),
                          "")

# Build limits are read at build time from the WorkshopCount GLOBs via
# workshop_count_for("RepairBot") — globals 008020FB ATX_WorkshopCount_RepairBot_CAMP
# and 008020FA ATX_WorkshopCount_RepairBot. No hardcoded values.

# Per-bot howToObtain from real-money Limited Time Bundles — DERIVED from
# dist/atom_shop.json "ltb" (bundle name, release date, update), keyed by the
# ENTM FormID the bundle contains. The Enclave Repair Bot (Enclave Armory
# Bundle, 3 Dec 2024) comes out of this with no hand entry.
def _ltb_how_by_entm():
    out = {}
    try:
        with open(OUT_DIR / "atom_shop.json", encoding="utf-8") as fh:
            _ltb = json.load(fh).get("ltb") or []
    except Exception:
        return out
    for _b in _ltb:
        _name = (_b.get("name") or "").strip()
        if not _name:
            continue
        _when = ""
        try:
            _d = datetime.strptime(str(_b.get("released") or ""), "%Y-%m-%d")
            _when = f"{_d.day} {_d.strftime('%B %Y')}"
        except ValueError:
            pass
        _upd = (_b.get("update") or "").strip()
        _tail = ""
        if _when:
            _tail = f" (released {_when}" + (f" with the {_upd} update" if _upd else "") + ")"
        _line = f"Limited Time Bundle: {_name}{_tail}."
        for _fid in re.findall(r'"formId":\s*"([0-9A-Fa-f]{8})"', json.dumps(_b)):
            out.setdefault(_fid.upper(), _line)
    return out

REPAIR_BOT_HOW_OVERRIDE = {k: v for k, v in _ltb_how_by_entm().items()
                           if k in set(REPAIR_BOT_ENTM_IDS)}

# Images are derived, not mapped: main tile = the ENTM ETDI texture, carousel
# = every ECIL frame (_C1, _C2 …), all under camp-items/repair-bots/ named
# after the texture (lowercase, .avif). Repair bots keep their carousel. A frame
# that is not uploaded yet is dropped by the renderer rather than shown broken.


def build_repair_bots():
    # Crafting requirements — parsed from the shared COBJ FVPA components.
    # Falls back to the June 2026 values if the COBJ row is missing.
    _craft_arr = []
    for _cobj in cobj_by_cnam.get(REPAIR_BOT_LVLI_ID, []):
        _craft_arr = fvpa_to_array(effective_fvpa(_cobj))
        if _craft_arr:
            break
    if not _craft_arr:
        print(f"  [WARN] repair bots: COBJ for {REPAIR_BOT_LVLI_ID} has no components "
              f"— Crafting Requirements left empty rather than guessed")

    items = []
    for entm_id in REPAIR_BOT_ENTM_IDS:
        entm = entm_by_id.get(entm_id, {})
        if not entm:
            continue

        furn_id  = REPAIR_BOT_FURN_IDS.get(entm_id, "")
        furn     = furn_by_id.get(furn_id, {})
        npc_info = REPAIR_BOT_NPC_INFO.get(entm_id, {})

        # Source: prefer FURN XALG_Flags if a FURN exists, otherwise fall back
        # to the ENTM XALG field. All current skins are Atom Shop.
        xalg_raw = furn.get("XALG_Flags", "") or entm.get("XALG", "")
        source   = xalg_to_source(xalg_raw) or "Atom Shop"

        # Season number from EDID (none currently, kept for future scoreboards)
        edid       = entm.get("EDID", "")
        season_m   = re.match(r"SCORE_S(\d+)_", edid, re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None
        if season_num:
            source = "Scoreboard"

        desc      = clean_desc(entm.get("DESC", ""))
        display   = entm.get("FULL", "")

        # Images (season-first via main_image -> HOSTED, then the ETDI name).
        _etdi     = entm.get("ETDI", "").strip()
        _frames   = ecil_images(entm, "repair-bots")
        image_url = main_image(_etdi, "repair-bots", _frames, edid)
        carousel  = ([image_url] if image_url else []) + [u for u in _frames if u != image_url]

        # --- Output data (from the pod FURN PRPS) ---
        repair_rate = fmt_num(furn_prps_value(furn_id, "ATX_RepairBot_RepairRate")) or "—"
        budget_mult = fmt_num(furn_prps_value(furn_id, "WorkshopBudgetObjectMultiplier")) or "—"
        if "—" in (repair_rate, budget_mult):
            print(f"  [WARN] repair bot {entm_id}: pod FURN PRPS missing "
                  f"RepairRate/Budget — shown as '—' (no guessed constants)")
        _rb_camp, _rb_workshop = workshop_count_for("RepairBot")
        # Power Required from FURN PRPS; absent property = needs no power (0).
        _rb_power_raw = furn_prps_value(furn_id, "PowerRequired")
        try:
            _rb_power = str(int(float(_rb_power_raw))) if _rb_power_raw else "0"
        except (ValueError, TypeError):
            _rb_power = "0"

        # Output — from the data: the pod's ATX_RepairBot_RepairRate AV and
        # the limitation Bethesda states in the ENTM description.
        _raw_desc = entm.get("DESC", "")
        # (the rate itself renders as its own "Repair Rate" row from repairRate)
        _out = ["Automatically repairs damaged objects in your C.A.M.P. while deployed."]
        if re.search(r"(does not repair|cannot rebuild)[^.]*destroyed", _raw_desc, re.I):
            _out.append("Cannot rebuild objects that have been completely destroyed.")
        output_info = "\n".join(_out)
        # Shelter placement — Bethesda states it in the ENTM text; there is no
        # FURN keyword for it, so the description is the authoritative source.
        _no_shelter = bool(re.search(r"cannot be built inside (?:of )?a Shelter", _raw_desc, re.I))

        # --- Build information (weather-station buildInfo format) ---
        build_info = (
            f"Build Limit per Camp: {_limit_str(_rb_camp)}\n"
            f"Build Limit per Workshop: {_limit_str(_rb_workshop)}\n"
            f"Power Required: {_rb_power}\n"
            f"Flamingo Units: {budget_mult}\n"
            f"Shelter Placement: {'No' if _no_shelter else 'Yes'}"
        )

        npc_id = npc_info.get("npcFormId", "")

        # ── Structured How to Obtain list (camp-item-expands spec) ──
        # Mirrors the howToObtain choice below: scoreboard (future), the
        # Enclave real-money Limited Time Bundle override, or the Atom Shop
        # default. Drop rate is "N/A" (no drop sources) and all skins are
        # account-bound (Non-tradeable).
        _rb_how = (REPAIR_BOT_HOW_OVERRIDE.get(entm_id)
                   or (scoreboard_how(season_num) if season_num else ATX_HOW))
        _rb_populated = {}
        if season_num:
            _rb_populated["Scoreboard"] = ([_rb_how], False, "N/A")
        elif entm_id in REPAIR_BOT_HOW_OVERRIDE:
            _rb_populated["Limited Time Bundle"] = ([_rb_how], False, "N/A")
        else:
            _rb_populated["Atom Shop"] = ([ATX_HOW], False, "N/A")
        _rb_routes = make_obtain_routes(_rb_populated)

        technical_notes = "\n".join([
            f"Pod EDID: {furn.get('FURN_EDID', '') or '—'}",
            f"Pod FormID: {furn_id or '—'}",
            f"Bot NPC EDID: {npc_info.get('npcEdid', '') or '—'}",
            f"Bot NPC FormID: {npc_id or '—'}",
            f"Bot Race: {npc_info.get('race', '') or '—'}",
            f"Repair Rate AV (ATX_RepairBot_RepairRate): {repair_rate}",
        ])

        items.append({
            "formId":       furn_id or entm_id,
            "entmFormId":   entm_id,
            "furnFormId":   furn_id,
            "edid":         edid,
            "furnEdid":     furn.get("FURN_EDID", ""),
            "npcFormId":    npc_id,
            "npcEdid":      npc_info.get("npcEdid", ""),
            "race":         npc_info.get("race", ""),
            "displayName":  display,
            "description":  desc,
            "obtainSource": source,
            "howToObtain":  _rb_how,
            "obtainRoutes": _rb_routes,
            "dropRate":     "N/A",
            "seasonNumber": season_num,
            "tradeable":    False,  # no plan book exists — account-bound CAMP skin
            "planName":     "",
            "imageUrl":     image_url,
            "imageCarousel": carousel,
            "outputInfo":   output_info,
            "repairRate":   f"{repair_rate}% per hour",
            "buildInfo":    build_info,
            "craftingRequirements": _craft_arr,
            "technicalNotes": technical_notes,
            "xalgFlags":    xalg_raw,
            "cutContent":   is_cut(edid),
        })

    items.sort(key=lambda x: x["displayName"])
    return {"items": items}


# ---------------------------------------------------------------------------
# CAMP ALLIES
# ---------------------------------------------------------------------------
# Sourced from COBJ list. Two types:
#   1. Quest/companion allies — FURN in Babylon_WorkshopBlacklist (no XALG)
#   2. Premium/scoreboard allies — XALG = Premium

# Known ally COBJ → FURN mapping (from session research)
# Per ally, in addition to the furniture record we resolve the ALLY itself:
#   ally        — full NPC name (NPC FULL) shown as the list/row label
#   vendor_base — MerchantContainerBase EDID (from NPC2_Vendors) → the shop stock
#                 the ally sells; resolved to a drop-rate inventory via rng76.
#                 "" when the ally has no shop.
#   buff_token  — distinctive PERK/MGEF/SPEL EDID substring for the passive buff
#                 the ally grants; "" when the ally grants no buff.
#   rom_token   — token used to detect a datamined romance path (a *_Romance /
#                 *FadeToBlack record naming this ally). "" = not romanceable.
# These are IDs/tokens only — all display text (name, buff, rates) is pulled
# generatively from the TSVs at build time, never hardcoded.
ALLY_COBJ_FURN = _CFG_ALLIES["ally_cobj_furn"]
_FURN_FRAME = _CFG_ALLIES.get("furniture_frame", {}) or {}


def _ally_slug(display):
    return re.sub(r"[^a-z0-9]+", "-", str(display or "").lower()).strip("-")


def ally_furniture_render(cobj_id, display, carousel):
    """The ally's furniture for slide 2 of the image gallery ("Ally Furniture").

    Every ally's piece is rendered from the game files (render_game_model.py,
    12 Dec 2026) as ally-furniture-<slug>.avif in camp-allies/, so the slide is
    a clean cut-out for every ally, quest allies included. An ally listed in
    data/camp/allies.json furniture_render.use_frame (a pack-in the renderer
    cannot assemble, e.g. Daphne) keeps its in-game carousel frame instead."""
    cfg = _CFG_ALLIES.get("furniture_render", {}) or {}
    if cobj_id in (cfg.get("use_frame") or {}):
        return ally_furniture_image(cobj_id, carousel)
    return f"{IMAGE_BASES['allies']}/{cfg.get('prefix', 'ally-furniture-')}{_ally_slug(display)}.avif"


def ally_headshot(cobj_id, display):
    """Our own main image for an ally listed in data/camp/allies.json
    headshots: the companion-quest allies (no ENTM, so no store tile - Fallout
    wiki headshot) and Cambot Nine (store tile is poster art - game-file
    render). Wins over the store tile (Duchess, 12 Dec 2026)."""
    if cobj_id not in ((_CFG_ALLIES.get("headshots") or {}).get("allies") or {}):
        return ""
    return f"{IMAGE_BASES['allies']}/ally-{_ally_slug(display)}.avif"


def ally_furniture_image(cobj_id, carousel):
    """The carousel frame that shows the ally's FURNITURE, for the Allies
    Furniture expand. Default frame c2; data/camp/allies.json furniture_frame
    overrides it per ally ("" = no furniture shot, so no image rather than the
    NPC). Never the ally's cartoon tile - that is the item image, not the
    thing you place."""
    key = (_FURN_FRAME.get("overrides", {}) or {}).get(cobj_id, _FURN_FRAME.get("default", "c2"))
    if not key:
        return ""
    for u in carousel or []:
        if re.search(rf"_{re.escape(key)}\.[a-z0-9]+$", u, re.IGNORECASE):
            return u
    return ""

# Drift check: warn when a NEW ally camp object exists that isn't mapped.
# Ally COBJ EDIDs match COMP_Constructible_CampObject (or LiteAlly for the
# Initiate). Allies need a manual COBJ→FURN pair, so new ones are flagged.
_known_ally_cobjs = set(ALLY_COBJ_FURN)
# Moved into data/camp/allies.json so the builder's warning below and the roster
# check in verify_camp_items_json.py read the SAME list. While it lived here as
# a literal, the verifier could not see it and would have re-flagged the three
# cut allies every run — two exclusion lists is exactly the drift this table is
# meant to prevent. Reasons live with the entries.
_ALLY_DRIFT_EXCLUDE = {
    k for k in (_CFG_ALLIES.get("drift_exclude") or {}) if not k.startswith("_")
}
for _c in cobj_rows:
    _ce = _c.get("COBJ_EDID", "")
    if (re.search(r"COMP_Constructible_CampObject|LiteAlly", _ce, re.I)
            and not is_cut(_ce)):
        _cid = _c.get("COBJ_FormID", "")
        if _cid and _cid not in _known_ally_cobjs and _cid not in _ALLY_DRIFT_EXCLUDE:
            print(f"  [INFO] new ally auto-built from data: {_cid} {_ce} "
                  f"— add an override in data/camp/allies.json ONLY if a derived "
                  f"field (furn/name/obtain/buff/ally) comes out wrong")

# ENTM → COBJ link: scan ENTM ECIL cols for our COBJ FormIDs
_ally_entm_cache = {}

def find_entm_for_cobj_id(cobj_id):
    """Find ENTM by checking if cobj_id appears in ECIL fields (works for pets/furniture)."""
    if cobj_id in _ally_entm_cache:
        return _ally_entm_cache[cobj_id]
    for entm in entm_rows:
        count = safe_int(entm.get("ECIL_Count", 0))
        for i in range(1, count + 1):
            if entm.get(f"ECIL_{i}", "").strip() == cobj_id:
                _ally_entm_cache[cobj_id] = entm
                return entm
    _ally_entm_cache[cobj_id] = None
    return None


# ---------------------------------------------------------------------------
# Ally ENTM lookup: match by ETDI prefix vs FURN EDID
# ENTM ETDI = "SCORE_S16_CAMP_Ally_Adelaide.dds"
# FURN EDID = "SCORE_S16_CAMP_Ally_Adelaide_Table_FURN"
# The ETDI base (without .dds) is a leading prefix of the FURN EDID (case-insensitive).
# ---------------------------------------------------------------------------
_ally_entm_by_etdi: dict = {}
for _entm in entm_rows:
    _etdi = _entm.get("ETDI", "").strip()
    if _etdi and "CAMP_Ally" in _entm.get("EDID", ""):
        _base = re.sub(r"\.dds$", "", _etdi, flags=re.IGNORECASE).lower()
        _ally_entm_by_etdi[_base] = _entm


def find_ally_entm_for_furn(furn_edid: str):
    """Find ally ENTM by matching ETDI base as prefix of the FURN EDID."""
    key = furn_edid.lower()
    # Try progressively shorter prefixes of the furn edid to find a match
    for etdi_base, entm in _ally_entm_by_etdi.items():
        if key.startswith(etdi_base):
            return entm
    return None


# Fallback ally ENTM match by OWNER NAME + season. Ally items are named
# "Owner's Thing" and the ENTM EDID carries the owner name
# (e.g. "Adelaide's Table" -> SCORE_S16_ENTM_CAMP_Ally_Adelaide). The
# prefix/ETDI match misses these because the FURN EDID word order differs.
_ALLY_ENTMS_TOK = [e for e in entm_rows
                   if re.search(r"ENTM_CAMP_Ally", e.get("EDID", ""), re.IGNORECASE)
                   and not is_cut(e.get("EDID", ""))]


def find_ally_entm_by_token(display_name, season_num):
    owner = re.split(r"[’']s\b", display_name or "", maxsplit=1)[0]
    words = [w.lower() for w in re.split(r"[^A-Za-z]+", owner) if len(w) >= 4]
    if not words:
        return None
    fallback = None
    for e in _ALLY_ENTMS_TOK:
        ed = e.get("EDID", "").lower()
        if any(w in ed for w in words):
            if season_num and re.search(rf"_s0*{season_num}_", ed):
                return e
            fallback = fallback or e
    return fallback


# ---------------------------------------------------------------------------
# Ally Buffs & Effects, romanceability, and shop Inventory (all generative)
# ---------------------------------------------------------------------------
# Every value below is read straight from the datamined TSVs — nothing typed.
# The ALLY_COBJ_FURN config only holds IDs/tokens; the display text (buff name,
# effect lines, romance flag, sold-item names and drop %) is resolved here.

def _rec(r, *keys):
    for k in keys:
        v = (r.get(k) or "").strip()
        if v:
            return v
    return ""

# Effect description lines that still contain xEdit template placeholders
# (<+MAG>, <ITEM1.ABBR>, <Alignment>, …) are internal — skip them for display.
_BUFF_TEMPLATE_RE = re.compile(r"<[^>]+>")

# MGEF EDID → written tooltip (DNAM), for describing effects reached via a
# spell's effect list even when the effect's EDID doesn't carry the ally token.
_MGEF_DESC_BY_EDID = {}
for _m in mgef_rows:
    if _m["edid"] and _m["desc"] and not _BUFF_TEMPLATE_RE.search(_m["desc"]):
        _MGEF_DESC_BY_EDID.setdefault(_m["edid"].lower(), _m["desc"])


def _mag_str(mag):
    try:
        v = float(mag)
    except (TypeError, ValueError):
        return None
    if v == 0:
        return None
    return f"{v:g}"


def _compose_effect_line(mgef_edid, mag):
    """Compose a quantified effect line ("+5% XP", "+50 Max Health", …) from an
    effect MGEF EDID + magnitude. Returns None for service restores (health,
    rads, disease, hunger, thirst — already named by the ability) and for
    effects better described by their own written tooltip, so we never duplicate
    or fabricate. Kept to well-known stems; unknown effects fall through."""
    ed = (mgef_edid or "").lower()
    m = _mag_str(mag)
    # Service restores — the ability name already says it; skip the raw units.
    if any(k in ed for k in ("restorehealth", "restorerads", "restoredisease",
                             "diseasecure", "restorehunger", "restorethirst")):
        return None
    if not m:
        return None
    SPECIAL = (("fortifystrength", "Strength"), ("fortifyendurance", "Endurance"),
               ("fortifyintelligence", "Intelligence"), ("fortifyperception", "Perception"),
               ("fortifyagility", "Agility"), ("fortifyluck", "Luck"),
               ("fortifycharisma", "Charisma"))
    for stem, label in SPECIAL:
        if stem in ed:
            return f"+{m} {label}"
    if "fortifyxp" in ed or "xpbonus" in ed:
        return f"+{m}% XP"
    if "apregen" in ed:
        return f"+{m}% AP Regen"
    if "actionpoints" in ed or "fortifyap" in ed:
        return f"+{m} Action Points"
    if "fortifyhealth" in ed:
        return f"+{m} Max Health"
    if "sneak" in ed:
        return f"+{m}% Sneak"
    if "diseaseresist" in ed:
        return f"+{m} Disease Resistance"
    if "resistrad" in ed or "radexposure" in ed or "radingestion" in ed or "radiationexpose" in ed:
        return f"+{m} Rad Resistance"
    if "damageresist" in ed:
        return f"+{m} Damage Resistance"
    return None


def _spell_effect_lines(token):
    """Effect lines for every spell whose EDID contains ``token``: the effect's
    written MGEF tooltip when present, otherwise a composed quantified line."""
    tl = token.lower()
    out = []
    for r in spel_eff_rows:
        if tl not in r["spel"].lower():
            continue
        desc = _MGEF_DESC_BY_EDID.get(r["mgef"].lower())
        line = desc or _compose_effect_line(r["mgef"], r["mag"])
        if line and line not in out:
            out.append(line)
    return out


def resolve_ally_buff(token):
    """Passive buff an ally grants, from PERK/MGEF/SPEL records whose EDID
    contains ``token``. Returns {"buffName", "lines"} or None.

    - Player-facing names come from PERK/SPEL FULL; effect text from PERK DESC,
      SPEL DESC and MGEF DNAM_MagicItemDescription.
    - When several distinct ability names exist (e.g. the Medic's three "Ally:"
      spells, the Nuka Agent's random Nuka-Inspiration buffs) they are listed as
      lines and no single headline name is forced.
    """
    if not token:
        return None
    tl = token.lower()
    perk_fulls, spel_fulls, mgef_fulls, descs = [], [], [], []

    def _add(seq, val):
        if val and val not in seq:
            seq.append(val)

    for r in perk_rows:
        if tl in r["edid"].lower():
            _add(perk_fulls, r["full"])
            _add(descs, r["desc"])
    for r in spel_rows:
        if tl in r["edid"].lower():
            _add(spel_fulls, r["full"])
            _add(descs, r["desc"])
    for r in mgef_rows:
        if tl in r["edid"].lower():
            _add(mgef_fulls, r["full"])
            _add(descs, r["desc"])

    # Drop template-placeholder lines
    descs = [d for d in descs if not _BUFF_TEMPLATE_RE.search(d)]

    # Enrich with what the spell's effects actually DO (magnitudes / tooltips),
    # so buffs describe their effect and not just their name.
    for _ln in _spell_effect_lines(token):
        if _ln not in descs:
            descs.append(_ln)

    player = []
    for f in perk_fulls + spel_fulls:
        # A record with no FULL falls back to its EDID (W05_AbCompanion...):
        # that is not a player-facing buff name.
        if f and not re.match(r"^[A-Za-z0-9]+_[A-Za-z0-9_]+$", f) and f not in player:
            player.append(f)

    # Random-buff family (e.g. the Nuka Agent's many "Nuka-Inspiration: X"
    # spells — you receive ONE at random). Collapse to a single headline so the
    # variant list doesn't read as "you get all of these at once".
    prefixes = {}
    for p in player:
        mm = re.match(r"^(.+?):\s", p)
        if mm:
            prefixes.setdefault(mm.group(1), []).append(p)
    random_family = next(((k, v) for k, v in prefixes.items() if len(v) >= 4), None)

    if random_family:
        name = f"{random_family[0]} (random buff)"
        lines = random_family[1]                       # the possible variants
    elif player:
        if len(player) == 1:
            name, lines = player[0], list(descs)
        else:
            name, lines = "", player + [d for d in descs if d not in player]
    else:
        name = mgef_fulls[0] if mgef_fulls else ""
        lines = list(descs)

    if not name and not lines:
        return None
    return {"buffName": name, "lines": lines}


# --- Ally buff detail (what each buff does, figures, how long it lasts) -----
# Duchess, 13 Dec 2026: "the buffs need more detail like duration and % and
# figures" and Daphne's day buff was missing. The game's own list of the buffs
# an ally hands out is the MySpells property on the ally's quest script
# (QUST2 ScriptProps). For every spell in it this reads, straight from the
# game files:
#   - the effect's own tooltip (MGEF DNAM), <mag> filled in
#   - stat figures (+N <actor value FULL>) the tooltip doesn't already give
#   - the perk the effect applies: its ability spells (flat or level-scaled
#     via CURV, "+10 at level 1 up to +30 at level 50") and its entry points
#   - how long it lasts (EFIT_Duration) and "Once a day" when the quest
#     carries a cooldown property
# Spells tied to a time/state by EDID suffix (_Day/_Night/_Romance) become
# their own labelled entries (Daphne by day / by night); a copy that does the
# same thing (Adelaide's romance spell) or nothing (FadeToBlack) is dropped.
# Several un-labelled spells (Sam's Tune-Up, Leo's Nuka-Inspiration) are one
# pick among them. Instant services (Solomon, Yasmin) go through
# _service_detail(). Allies whose quest has no spells keep resolve_ally_buff().
def _opt_tsv(env, pat, fb):
    try:
        return _resolve_tsv(env, pat, fb)
    except FileNotFoundError:
        return None


QUST2_PROPS_PATH = _opt_tsv("QUST2_PROPS_TSV", "QUST2_Export_*_ScriptProps.tsv", "QUST2_Export_ScriptProps.tsv")
PERKEP_PATH = _opt_tsv("PERKEP_TSV", "PERKEP_Export_*.tsv", "PERKEP_Export.tsv")
CURV_POINTS_PATH = _opt_tsv("CURV_POINTS_TSV", "CURV_Export_*_POINTS.tsv", "CURV_POINTS.tsv")

_VARIANT_WHEN = (("night", "Night-time"), ("day", "Daytime"), ("romance", "When romanced"))
_BD = None


def _bd():
    """Lazy indexes for the buff detail."""
    global _BD
    if _BD is not None:
        return _BD
    d = {"quests": {}, "cooldown": set(), "eff": {}, "mgef": {}, "full": {}, "av": {},
         "perkep": {}, "curv": {}}
    if QUST2_PROPS_PATH:
        for r in load_tsv(QUST2_PROPS_PATH):
            q = (r.get("QuestEDID") or "").strip()
            prop = (r.get("Property") or "").strip()
            if "cooldown" in prop.lower():
                d["cooldown"].add(q)
            # MySpells = the list most allies use; Spell_Meal = Yasmin's one spell.
            if prop != "MySpells" and not prop.startswith("Spell_"):
                continue
            m = re.match(r"^[0-9A-Fa-f]{8}:([^:]+):SPEL$", (r.get("Value") or "").strip())
            if m:
                lst = d["quests"].setdefault(q, [])
                if m.group(1) not in lst:
                    lst.append(m.group(1))
    if SPEL_EFF_PATH:
        for r in load_tsv(SPEL_EFF_PATH):
            d["eff"].setdefault((r.get("SPEL_EDID") or "").strip(), []).append(r)
    if MGEF_PATH:
        for r in load_tsv(MGEF_PATH):
            d["mgef"][(r.get("EDID") or "").strip()] = r
    for r in spel_rows:
        d["full"][r["edid"]] = r["full"]
    for r in avif_rows:
        if r["full"]:
            d["av"][r["edid"]] = r["full"]
    if PERKEP_PATH:
        for r in load_tsv(PERKEP_PATH):
            d["perkep"].setdefault((r.get("PERK_EDID") or "").strip(), []).append(r)
    if CURV_POINTS_PATH:
        for r in load_tsv(CURV_POINTS_PATH):
            try:
                d["curv"].setdefault((r.get("EDID") or "").strip(), []).append(
                    (float(r.get("X") or 0), float(r.get("Y") or 0)))
            except ValueError:
                pass
    _BD = d
    return d


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _gfmt(v):
    return f"{v:g}"


def _kw_words(conds):
    """Readable targets from an entry point's keyword conditions."""
    out = []
    for kw in re.findall(r"(?:HasKeyword|EPAlchemyEffectHasKeyword)\(([A-Za-z0-9_]+)", conds or ""):
        w = re.sub(r"^(ActorType|ObjectType|WeaponType|AmmoType|ArmorType)", "", kw)
        w = re.sub(r"^(Melee)1H$", r"one-handed \1", w)
        w = re.sub(r"^(Melee)2H$", r"two-handed \1", w)
        w = re.sub(r"(?<=[a-z])(?=[A-Z0-9])", " ", w)
        w = re.sub(r"\s+", " ", w).strip().lower()
        if kw.startswith("AmmoType"):
            w += " ammo"
        elif kw.startswith("ActorType"):
            w += "s"
        if w and w not in out:
            out.append(w)
    if re.search(r"GetIsID\(Caps001", conds or ""):
        out.append("caps")
    return out


def _join(ws):
    return ws[0] if len(ws) == 1 else ", ".join(ws[:-1]) + " and " + ws[-1]


def _ep_line(ep, fn, val, conds):
    """One plain sentence for a perk entry point, or None when unknown."""
    t = _kw_words(conds)
    tt = _join(t) if t else ""
    v = val
    if ep == "Mod Incoming Weapon Damage" and fn.startswith("Multiply"):
        return f"Take {_gfmt(round((1 - v) * 100, 2))}% less damage" + (f" from {tt}" if tt else "")
    if ep == "Mod Weapon DMG Bonus Mult" and fn.startswith("Add"):
        return f"+{_gfmt(round(v * 100, 2))}% damage" + (f" against {tt}" if tt else "")
    if ep == "Mod Item Weight" and fn.startswith("Add") and v < 0:
        return f"{(tt or 'items').capitalize()} weigh {_gfmt(round(-v * 100, 2))}% less"
    if ep == "Mod Fast Travel Cost" and fn.startswith("Multiply"):
        card = re.search(r"HasPerkCardEquipped\(TravelAgentCard[^)]*\)\s+\S+\s+([01])", conds or "")
        tail = ""
        if card:
            tail = " with the Travel Agent perk card" if card.group(1) == "1" else " without the Travel Agent perk card"
        return f"Fast travel costs {_gfmt(round((1 - v) * 100, 2))}% fewer caps{tail}"
    if ep == "Mod Item Spawn Count" and fn.startswith("Multiply"):
        where = " in caps stashes" if "CapsStashKeyword" in (conds or "") else ""
        what = "caps" if "caps" in t else (tt or "items")
        return f"{_gfmt(round((v - 1) * 100, 2))}% more {what}{where}"
    if ep == "Mod Item Repair Condition" and fn.startswith("Multiply"):
        return f"Repair {tt or 'items'} up to {_gfmt(round(v * 100, 2))}% condition"
    if ep == "Mod Barter Charisma":
        who = ""
        g = re.search(r"GetIsPlayerGhoul\(\)\s+(\S+)", conds or "")
        if g:
            who = "Ghouls" if g.group(1).startswith("1") else "Humans"
        if fn.startswith("Set"):
            return f"{who or 'You'}: Charisma counts as {_gfmt(v)} while bartering"
        return f"{who or 'You'}: +{_gfmt(v)} Charisma while bartering"
    if ep == "Mod Incoming Stagger" and fn.startswith("Add") and v < 0:
        return f"Stagger reduced by {_gfmt(-v)} level when hit"
    if ep == "Mod Workshop Build Cost" and fn.startswith("Multiply"):
        return f"CAMP items cost {_gfmt(round((1 - v) * 100, 2))}% fewer materials to build"
    if ep == "Mod ingredients harvested" and fn.startswith("Multiply"):
        return f"Harvest {_gfmt(v)}x as much wood and flora"
    return None


def _curve_text(curve, label):
    pts = sorted(_bd()["curv"].get(curve, []))
    if not pts:
        return None
    (x0, y0), (x1, y1) = pts[0], pts[-1]
    if y0 == y1:
        return f"+{_gfmt(y0)} {label}"
    return f"+{_gfmt(y0)} {label} at level {_gfmt(x0)}, up to +{_gfmt(y1)} at level {_gfmt(x1)}"


def _effect_figures(e, desc):
    """Figure lines for one spell effect that the tooltip doesn't already say."""
    d = _bd()
    out = []
    mg = d["mgef"].get((e.get("EFID_MGEF_EDID") or "").strip(), {})
    av = (mg.get("ActorValue") or "").strip()
    label = d["av"].get(av, "")
    mag = _num(e.get("EFIT_Magnitude"))
    curve = (e.get("CVTO_CURV_EDID") or "").strip()
    if label and curve:
        out.append(_curve_text(curve, label))
    elif label and mag and not av.startswith(("SCORE_", "ATX_", "COMP_")):
        unit = "%" if av in ("STAT_XPMult", "ActionPointsRate", "STAT_Sneak") else ""
        out.append(f"+{_gfmt(mag)}{unit} {label}")
    perk = (mg.get("PerkToApply") or "").strip()
    for r in d["perkep"].get(perk, []):
        if (r.get("EffectType") or "") == "Ability":
            for ae in d["eff"].get((r.get("Ability_EDID") or "").strip(), []):
                out.extend(_effect_figures(ae, desc))
        elif (r.get("EffectType") or "") == "Entry Point":
            out.append(_ep_line((r.get("EntryPoint") or "").strip(), (r.get("Function") or "").strip(),
                                _num(r.get("Value")), r.get("Conditions") or ""))
    keep = []
    for ln in out:
        if not ln or ln in keep:
            continue
        nums = re.findall(r"\d+(?:\.\d+)?", ln)
        # The tooltip already gives this figure ("Perception increased by 1").
        if desc and nums and all(re.search(rf"(?<![\d.]){re.escape(n)}(?!\d|\.\d)", desc) for n in nums):
            continue
        if desc and ln.startswith("Harvest ") and "harvest" in desc.lower():
            continue
        keep.append(ln)
    return keep


def _duration_text(secs):
    if secs <= 0:
        return ""
    if secs % 3600 == 0:
        h = secs // 3600
        return f"Lasts {h} hour" + ("s" if h != 1 else "")
    if secs % 60 == 0:
        return f"Lasts {secs // 60} minutes"
    return f"Lasts {secs} seconds"


# Hunger / thirst maths (Duchess, 17 Dec 2026: "add some maths or figures").
# All from the game files, no hand numbers:
#   meter size  = GLOB SURV_HungerThreshold_5_Max / SURV_ThirstThreshold_5_Max
#   normal rate = SURV_Hunger_Effect / SURV_Thirst_Effect magnitude in
#                 SURV_Hunger_Ability / SURV_Thirst_Ability (points a second)
#   "freeze"    = a perk the buff applies that multiplies Mod Spell Magnitude
#                 by 0 for SURV_EffectTypeHunger / SURV_EffectTypeThirst
#   "fill"      = a Restore effect on SURV_Hunger / SURV_Thirst at least the
#                 size of the meter
_HT = (("Hunger", "SURV_Hunger", "SURV_HungerThreshold_5_Max", "SURV_Hunger_Ability",
        "SURV_Hunger_Effect", "SURV_EffectTypeHunger"),
       ("Thirst", "SURV_Thirst", "SURV_ThirstThreshold_5_Max", "SURV_Thirst_Ability",
        "SURV_Thirst_Effect", "SURV_EffectTypeThirst"))


def _ht_meter(glob_edid, abil, eff):
    size = next((_num(g.get("FLTV")) for g in glob_rows if (g.get("EDID") or "") == glob_edid), 0.0)
    rate = next((_num(e.get("EFIT_Magnitude")) for e in _bd()["eff"].get(abil, [])
                 if (e.get("EFID_MGEF_EDID") or "").strip() == eff), 0.0)
    return size, rate


def _hunger_thirst_lines(effects, dur):
    d = _bd()
    filled, frozen = set(), set()
    for e in effects:
        me = (e.get("EFID_MGEF_EDID") or "").strip()
        mg = d["mgef"].get(me, {})
        av = (mg.get("ActorValue") or "").strip()
        mag = _num(e.get("EFIT_Magnitude"))
        for label, avn, gmax, abil, eff, kw in _HT:
            if av == avn and me.lower().startswith("restore"):
                size, _r = _ht_meter(gmax, abil, eff)
                if size and mag >= size:
                    filled.add(label)
        perk = (mg.get("PerkToApply") or "").strip()
        for r in d["perkep"].get(perk, []):
            if (r.get("Entry Point") or r.get("EntryPoint") or "").strip() != "Mod Spell Magnitude":
                continue
            fn = (r.get("Function") or "").strip()
            vals = [v for k, v in r.items() if k and k.lower().startswith("value")]
            if not fn.startswith("Multiply") or not any(_num(v) == 0 and (v or "").strip() for v in vals[:1]):
                continue
            conds = " ".join(v or "" for v in r.values())
            for label, *_x, kw in _HT:
                if kw in conds:
                    frozen.add(label)
    # Plain wording (Duchess, 17 Dec 2026): "Fills your food and water bars to
    # full, then freezes them" - no meter maths, no tooltip line beside it.
    order = [h[0] for h in _HT]
    bar = {"Hunger": "food", "Thirst": "water"}
    f = [bar[x] for x in order if x in filled]
    z = [bar[x] for x in order if x in frozen]
    if f and f == z:
        many = len(f) > 1
        return [f"Fills your {' and '.join(f)} bar{'s' if many else ''} to full, "
                f"then freezes {'them' if many else 'it'}"]
    lines = []
    if f:
        lines.append(f"Fills your {' and '.join(f)} bar{'s' if len(f) > 1 else ''} to full")
    if z:
        lines.append(f"Freezes your {' and '.join(z)} bar{'s' if len(z) > 1 else ''}")
    return lines


def _spell_detail(sp):
    """(name, figure lines, duration secs) for one spell."""
    d = _bd()
    lines, dur = [], 0
    for e in d["eff"].get(sp, []):
        mg = d["mgef"].get((e.get("EFID_MGEF_EDID") or "").strip(), {})
        desc = (mg.get("DNAM_MagicItemDescription") or "").strip()
        mag = _num(e.get("EFIT_Magnitude"))
        desc = re.sub(r"<mag>", _gfmt(mag), desc, flags=re.I)
        if _BUFF_TEMPLATE_RE.search(desc):
            desc = ""
        if desc and desc not in lines:
            lines.append(desc)
        for f in _effect_figures(e, " ".join(lines)):
            if f not in lines:
                lines.append(f)
        dur = max(dur, int(_num(e.get("EFIT_Duration"))))
    ht = _hunger_thirst_lines(d["eff"].get(sp, []), dur)
    if ht:
        # These replace the game's own tooltip ("Hunger & thirst do not increase.").
        lines = ht
    return d["full"].get(sp, ""), lines, dur


# --- What an ally's buff or service costs, and when you can have it ----------
# Duchess, 18 Dec 2026: "how does he restore health? how much does it cost? how
# much health?" The spell only says what it does. The price and the rules sit
# in the conditions on the ally's dialogue lines (ALLYDLG export):
#   GetCurrency >= N           price in caps, on the "Heal me, doc." choice
#   GetItemCount >= N          item payment (only items in the quest's
#                              DesiredItems list, "for payments")
#   GetHealthPercentage <= N   only offered when you are hurt enough
#   GetValue Rads >= N         only offered with enough rads
#   GetNumActiveEffects...     only offered when you have a disease
#   GetValue SURV_Hunger >= N  only offered when you are hungry enough
#   IsDailyCooldownExpired     once a day
_TERMS = None


def _ctda(cell):
    """[(op, value, function, record EDID, record FULL)] for a dialogue CTDA cell.
    xEdit prints the type byte lowest bit first: equal, greater, less."""
    ops = {"100": "=", "110": ">=", "101": "<=", "010": ">", "001": "<", "000": "!="}
    out = []
    for one in re.split(r" ; ", cell or ""):
        p = one.strip().split("|")
        if len(p) < 3:
            continue
        edid = full = ""
        for x in p[3:]:
            m = re.match(r'^\s*([A-Za-z0-9_]+)\s*(?:"+(.*?)"+)?\s*\[[A-Z_0-9]{4}:[0-9A-F]{8}\]', x)
            if m:
                edid, full = m.group(1), (m.group(2) or "")
                break
        out.append((ops.get(p[0].strip()[:3], ""), _num(p[1]), p[2].strip(), edid, full))
    return out


def _ally_terms(quest):
    """{daily, items, caps: {kind: n}, needs: {kind: n}, mutations} for a quest."""
    global _TERMS
    if _TERMS is None:
        _TERMS = {}
        wanted = {}
        if QUST2_PROPS_PATH:
            for r in load_tsv(QUST2_PROPS_PATH):
                if (r.get("Property") or "") == "DesiredItems":
                    parts = (r.get("Value") or "").split(":")
                    if len(parts) == 3:
                        wanted.setdefault((r.get("QuestEDID") or "").strip(), []).append(parts[1])
        names = {}
        for r in (load_tsv(ALLYDLG_LINES_PATH) if ALLYDLG_LINES_PATH else []):
            q = (r.get("QuestEDID") or "").strip()
            t = _TERMS.setdefault(q, {"daily": False, "items": [], "caps": {}, "needs": {},
                                      "mutations": False, "known": True})
            said = ((r.get("PlayerPrompt") or "") or (r.get("TopicPrompt") or "")).lower()
            conds = _ctda(r.get("Conditions"))
            for op, val, fn, edid, full in conds:
                if fn == "IsDailyCooldownExpired":
                    t["daily"] = True
                elif fn == "GetCurrency" and op == ">=" and edid == "Caps001":
                    kind = next((k for k, w in (("disease", "disease"), ("rads", "rads"),
                                                ("health", "heal")) if w in said), "")
                    if kind:
                        t["caps"][kind] = val
                elif fn == "GetItemCount" and op == ">=" and edid in wanted.get(q, []):
                    names.setdefault(q, {})[edid] = (full or edid, val)
                elif fn == "GetHealthPercentage" and op == "<=" and said:
                    t["needs"]["health"] = val
                elif fn == "GetValue" and op == ">=" and edid == "Rads" and said:
                    t["needs"]["rads"] = val
                    if "lose any mutations" in (r.get("ResponseText") or "").lower():
                        t["mutations"] = True
                elif fn == "GetValue" and op == ">=" and edid == "SURV_Hunger" and said:
                    t["needs"]["hunger"] = val
                elif (fn == "GetNumActiveEffectsWithKeyword" and op == ">="
                      and edid == "SURV_EffectTypeDisease"):
                    t["needs"]["disease"] = val
        for q, got in names.items():
            _TERMS[q]["items"] = [got[e] for e in wanted[q] if e in got]
    return _TERMS.get(quest) or {"daily": False, "items": [], "caps": {}, "needs": {},
                                 "mutations": False}


def _cost_line(items):
    if not items:
        return ""
    n = _gfmt(max(v for _, v in items))
    if len(items) == 1:
        return f"Cost: {n} {items[0][0]}"
    return f"Cost: {n} of any of these: " + ", ".join(i for i, _ in items)


def _service_detail(quest, spells):
    """One entry per instant service (Solomon's three, Yasmin's meal): what it
    does with the figure, the price, when it is offered and how often."""
    d, t, out = _bd(), _ally_terms(quest), []
    for sp in spells:
        kind, lines = "", []
        for e in d["eff"].get(sp, []):
            me = (e.get("EFID_MGEF_EDID") or "").strip()
            mg = d["mgef"].get(me, {})
            av = (mg.get("ActorValue") or "").strip()
            mag = f"{_num(e.get('EFIT_Magnitude')):,.0f}"
            if av == "Health":
                kind = "health"
                lines.append(f"Restores {mag} health instantly")
            elif av == "Rads":
                kind = "rads"
                lines.append(f"Removes {mag} rads instantly")
            elif me.startswith("SURV_DiseaseCure"):
                kind = "disease"
                desc = (mg.get("DNAM_MagicItemDescription") or "Cures one disease").strip()
                lines.append(f"{desc} instantly")
        if not kind:
            lines = _hunger_thirst_lines(d["eff"].get(sp, []), 0)
            kind = "hunger" if lines else ""
        if not kind:
            return []                               # unknown service: old path
        if kind == "rads" and t["mutations"]:
            lines.append("Can remove your mutations. The Starched Genes perk card helps protect them")
        caps = t["caps"].get(kind)
        if not t.get("known"):
            # No dialogue export to read the price from: say nothing, never "Free".
            out.append({"when": "", "name": re.sub(r"^Ally:\s*", "", d["full"].get(sp, "")), "lines": lines})
            continue
        lines.append(f"Cost: {_gfmt(caps)} caps" if caps else (_cost_line(t["items"]) or "Cost: Free"))
        need = t["needs"].get(kind)
        if need and kind == "health":
            lines.append(f"Only offered when your health is at {_gfmt(round(need * 100, 1))}% or lower")
        elif need and kind == "rads":
            lines.append(f"Only offered when you have {_gfmt(need)} rads or more")
        elif need and kind == "disease":
            lines.append("Only offered when you have a disease")
        elif need and kind == "hunger":
            size = _ht_meter(*_HT[0][2:5])[0]
            if size:
                lines.append(f"Only offered when your food bar is at {_gfmt(round((1 - need / size) * 100, 1))}% or lower")
        lines.append("Once a day" if t["daily"] else "No daily limit")
        out.append({"when": "", "name": re.sub(r"^Ally:\s*", "", d["full"].get(sp, "")), "lines": lines})
    return out


def _ally_quest(haystack):
    """The ally's quest EDID: the longest quest name (after COMP_ /
    Camp_Lite_) found in the ally's token, names and vendor chest."""
    best = ("", 0)
    for q in _bd()["quests"]:
        m = re.search(r"Camp_Lite_([A-Za-z0-9]+)$", q) or re.search(r"COMP_([A-Za-z0-9]+)_Camp$", q)
        if not m:
            continue
        k = re.sub(r"[^a-z0-9]", "", m.group(1).lower())
        if len(k) >= 4 and k in haystack and len(k) > best[1]:
            best = (q, len(k))
    return best[0]


def ally_buff_detail(*names):
    """[{when, name, lines}] for the ally, or [] to keep the old path."""
    hay = re.sub(r"[^a-z0-9]", "", " ".join(n or "" for n in names).lower())
    q = _ally_quest(hay)
    spells = _bd()["quests"].get(q, []) if q else []
    if not spells:
        return []
    rows, seen = [], set()
    for sp in spells:
        name, lines, dur = _spell_detail(sp)
        if not lines or tuple(lines) in seen:
            continue
        seen.add(tuple(lines))
        tail = sp.rsplit("_", 1)[-1].lower()
        when = next((lab for k, lab in _VARIANT_WHEN if tail == k), "")
        rows.append({"when": when, "name": name, "lines": lines, "dur": dur})
    if not rows or all(r["dur"] <= 0 for r in rows):
        return _service_detail(q, spells)           # instant services
    terms = _ally_terms(q)
    cost = _cost_line(terms["items"])
    # The cooldown is a quest property on most allies; Maul, Daphne and Sam
    # only carry it as a condition on their dialogue.
    daily = "Once a day" if (q in _bd()["cooldown"] or terms["daily"]) else ""
    if len(rows) > 1 and not all(r["when"] for r in rows):
        # One pick among several (Sam's Tune-Up, Leo's Nuka-Inspiration).
        heads = [r["name"] for r in rows]
        pre = {re.split(r":\s", h)[0] for h in heads}
        head = pre.pop() if len(pre) == 1 else ""
        opts = []
        for r in rows:
            sub = re.sub(rf"^{re.escape(head)}:\s*", "", r["name"]) if head else r["name"]
            body = "; ".join(r["lines"])
            opts.append(f"{sub}: {body}" if sub and sub != head else body)
        durs = {r["dur"] for r in rows}
        tail = [x for x in (_duration_text(max(durs)) if len(durs) == 1 else "", cost, daily) if x]
        return [{"when": "", "name": f"{head or 'One buff'} (one of these at random)",
                 "lines": opts + tail}]
    order = {"Daytime": 0, "Night-time": 1}
    rows.sort(key=lambda r: order.get(r["when"], 2))
    out = []
    for r in rows:
        tail = [x for x in (_duration_text(r["dur"]), cost, daily) if x]
        out.append({"when": r["when"], "name": r["name"], "lines": r["lines"] + tail})
    return out


# --- Daily quest + quest line ------------------------------------------------
# Duchess, 18 Dec 2026: "add if they have a daily quest or a quest line".
#   Daily quest: the ally's CAMP dialogue offers the game's radiant ally quests
#     (condition COMP_Cond_RadiantQuest_Available). The kinds are the active
#     quest types the same dialogue talks about.
#   Quest line: the named COMP_Quest_Intro / Camp / Outro _Full_<Ally> quests,
#     in that order. The lite allies only have a recruiting quest, which How to
#     Obtain already covers.
_ALLY_QUESTS = None


def ally_quest_info(token):
    """{"daily": "Yes (kill, fetch or rescue)" | "No", "line": "A, B, C" | "No"},
    or None when the exports to tell are missing."""
    global _ALLY_QUESTS
    if not ALLYDLG_LINES_PATH:
        return None
    if _ALLY_QUESTS is None:
        radiant, kinds, line = set(), {}, {}
        for r in load_tsv(ALLYDLG_LINES_PATH):
            a = (r.get("AllyGuess") or "").strip().lower()
            c = r.get("Conditions") or ""
            if "_Quest_Camp_" not in (r.get("QuestEDID") or ""):
                continue
            if "COMP_Cond_RadiantQuest_Available" in c:
                radiant.add(a)
            for k in re.findall(r"COMP_Cond_ActiveQuestType_(Kill|Fetch|Rescue)", c):
                kinds.setdefault(a, set()).add(k.lower())
        path = _opt_tsv("QUEST_TSV", "QUEST_Export_*.tsv", "QUEST_Export.tsv")
        for r in (load_tsv(path) if path else []):
            m = re.match(r"^COMP_Quest_(Intro|Camp|Outt?ro)_Full_([A-Za-z0-9]+)$", (r.get("EDID") or "").strip())
            name = re.sub(r"^Ally:\s*", "", (r.get("FULL - Name") or "").strip())
            if m and name:
                line.setdefault(m.group(2).lower(), {})[("i", "c", "o")[("I", "C", "O").index(m.group(1)[0])]] = name
        _ALLY_QUESTS = {"radiant": radiant, "kinds": kinds, "line": line, "named": bool(path)}
    q, t = _ALLY_QUESTS, (token or "").lower()
    if not t:
        return None
    ks = [k for k in ("kill", "fetch", "rescue") if k in q["kinds"].get(t, ())]
    out = {"daily": "No"}
    if t in q["radiant"]:
        out["daily"] = "Yes" + (f" ({', '.join(ks[:-1])} or {ks[-1]})" if len(ks) > 1 else "")
    if q["named"]:
        names = q["line"].get(t, {})
        out["line"] = ", ".join(names[k] for k in "ico" if k in names) or "No"
    return out


# --- Romance detection -----------------------------------------------------
# A camp ally is romanceable when the game data carries a romance path naming
# them — a record whose EDID contains the ally token together with "Romance" or
# "FadeToBlack" (e.g. ATX_COMP_..._Adelaide_Spell_Romance, Beckett_FirstRomance,
# Astronaut_...Romance). Collected generatively so a newly romanceable ally is
# picked up automatically on the next TSV drop.
_ROMANCE_EDIDS = []
for _ed in ([_r["edid"] for _r in avif_rows]
            + [_r["edid"] for _r in spel_rows]
            + [_r["edid"] for _r in mgef_rows]
            + [_r["edid"] for _r in perk_rows]):
    _edl = _ed.lower()
    if _edl and ("romance" in _edl or "fadetoblack" in _edl):
        _ROMANCE_EDIDS.append(_edl)


def ally_romanceable(rom_token):
    if not rom_token:
        return False
    t = rom_token.lower()
    return any(t in ed for ed in _ROMANCE_EDIDS)


# --- Shop inventory (items the ally sells + drop %) -------------------------
# The ally's merchant container base (config vendor_base) → the vendor record in
# dist/vendors.json → its ROOT stock LVLIs → rng76.resolve_deep() → every sold
# item with its per-roll drop rate. Items are then grouped into readable
# categories (Weapons, Apparel & Armour, Food & Drinks, Plans, …).
_INV_STATE = {"loaded": False, "vendors_by_base": {}, "rng": None}

# Category -> display label + sort order
_CAT_ORDER = ["weapons", "armour", "ammo", "chems", "food", "magazines", "plans",
              "recipes", "mods", "materials", "notes", "keys", "currency", "other"]
_CAT_LABEL = {
    "weapons": "Weapons", "armour": "Apparel & Armour", "ammo": "Ammunition",
    "chems": "Chems & Meds", "food": "Food & Drinks", "magazines": "Magazines",
    "plans": "Plans", "recipes": "Recipes", "mods": "Mods",
    "materials": "Materials & Junk", "notes": "Notes & Holotapes", "keys": "Keys",
    "currency": "Currency", "other": "Other",
}

# The game's own keywords decide the consumable and misc groups (Duchess,
# 12 Dec 2026) - no hand word lists. Read from the newest ALCH / MISC exports:
#   ALCH  MagazineKeyword                                  -> Magazines
#         ObjectTypeChem / Stimpak / RadX / BloodPack,
#         any ChemType* (Stealth Boy)                      -> Chems & Meds
#         ObjectTypeFood / ObjectTypeDrink                 -> Food & Drinks
#   MISC  ObjectTypeLooseMod                               -> Mods
#         anything else                                    -> Materials & Junk
# The word lists put 1,153 loose mods under Materials & Junk and 49 magazines
# under Food & Drinks.
_ITEM_KW = None


def _item_keywords(fid):
    global _ITEM_KW
    if _ITEM_KW is None:
        _ITEM_KW = {}
        for pat, col in (("ALCH_Export_*.tsv", "Keywords_Flat"), ("MISC_Export_*.tsv", "Keywords")):
            path = tsv_source.newest(str(TSV_DIR / pat), required=False,
                                     exclude=["_Refs", "_PRPS", "_Effects", "_EFFECTS"])
            if not path:
                print(f"  [WARN] no {pat} - inventory groups for that record type fall back to Other")
                continue
            with open(path, encoding="utf-8", errors="replace", newline="") as fh:
                for row in csv.DictReader(fh, delimiter="\t"):
                    f = str(next(iter(row.values())) or "")[-8:].upper()
                    _ITEM_KW[f] = set(re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\[[0-9A-Fa-f]{8}\]", row.get(col) or "")) \
                        or set(k.strip() for k in (row.get(col) or "").split("|") if k.strip())
    return _ITEM_KW.get(str(fid or "")[-8:].upper(), set())


def _categorise(sig, name, edid, fid=""):
    sig = (sig or "").upper()
    nm = (name or "").lower()
    if nm.startswith("plan:"):
        return "plans"
    if nm.startswith("recipe:"):
        return "recipes"
    if sig == "WEAP":
        return "weapons"
    if sig == "ARMO":
        return "armour"
    if sig == "AMMO":
        return "ammo"
    if sig in ("NOTE", "BOOK"):
        return "notes"
    if sig == "KEYM":
        return "keys"
    if sig == "ALCH":
        kw = _item_keywords(fid)
        if "MagazineKeyword" in kw:
            return "magazines"
        if any(k in ("ObjectTypeChem", "ObjectTypeStimpak", "ObjectTypeRadX", "ObjectTypeBloodPack")
               or k.startswith("ChemType") for k in kw):
            return "chems"
        if "ObjectTypeFood" in kw or "ObjectTypeDrink" in kw:
            return "food"
        return "other"
    if sig == "MISC":
        return "mods" if "ObjectTypeLooseMod" in _item_keywords(fid) else "materials"
    return "other"


def _load_inventory_state():
    if _INV_STATE["loaded"]:
        return
    _INV_STATE["loaded"] = True
    # Vendor master (dist/vendors.json): base EDID → vendor record
    vpath = OUT_DIR / "vendors.json"
    if vpath.exists():
        try:
            _vdoc = json.load(open(vpath, encoding="utf-8"))
            _vlist = _vdoc.get("vendors", _vdoc) if isinstance(_vdoc, dict) else _vdoc
            for _v in _vlist:
                _b = (_v.get("container_base") or "").strip()
                if _b and _b not in _INV_STATE["vendors_by_base"]:
                    _INV_STATE["vendors_by_base"][_b] = _v
        except Exception as e:
            print(f"  [WARN] could not read vendors.json for ally inventory: {e}")
    # rng76 dataset for drop-rate resolution
    try:
        import rng76
        _INV_STATE["rng"] = rng76.Rng76Data.from_tsv_root(str(TSV_DIR))
    except Exception as e:
        print(f"  [WARN] rng76 unavailable — ally inventory drop rates skipped: {e}")


def vendor_base_for(token):
    """The ally's merchant-container base EDID, found from its token.

    Every ally that sells anything has a container named ...<token>...VendorChest
    (ATX_COMP_Adelaide_VendorChest, SCORE_S5_COMP_Inspector_VendorChest,
    COMP_VisitorVendor_VendorChest_Beckett) — checked against all 20 rows of the
    old hand table, which is why vendor_base no longer has to be typed out.
    Returns "" when the ally has no shop, which is a real state: Cambot Nine has
    no container at all, so he correctly gets no Inventory expand.
    """
    if not token:
        return ""
    _load_inventory_state()
    keys = _INV_STATE.get("vendors_by_base") or {}
    tl = token.lower()
    hits = [k for k in keys if tl in k.lower() and "vendorchest" in k.lower()]
    if len(hits) == 1:
        return hits[0]
    if len(hits) > 1:
        print(f"  [WARN] ally token {token!r} matches {len(hits)} vendor containers "
              f"({', '.join(sorted(hits)[:3])}…) — add a 'vendor_base' override")
    return ""


def resolve_ally_inventory(vendor_base):
    """Return {"totalItems", "groups":[{"label","drops":[{name,formId,chance}]}]}
    for the ally whose merchant container base EDID is ``vendor_base``. Empty
    dict when the ally has no shop or the data can't be resolved."""
    if not vendor_base:
        return {}
    _load_inventory_state()
    vend = _INV_STATE["vendors_by_base"].get(vendor_base)
    rng = _INV_STATE["rng"]
    if not vend or not rng:
        return {}
    lvli = rng.lvli
    res = rng.resolver
    edid2fid = {}
    for _fid, _ed in lvli.edid_by_formid.items():
        edid2fid.setdefault(_ed, _fid)

    # ROOT stock lists (drop any that are referenced as a sub-list by another)
    sells = vend.get("sells") or []
    fids = [edid2fid[e] for e in sells if e in edid2fid]
    children = set()
    for f in fids:
        for entry in lvli.entries_by_list.get(f, []):
            ref = (entry.get("LVLO_Reference") or "")
            if ":LVLI" in ref.upper():
                children.add(ref.split(":")[0].upper())
    roots = [f for f in fids if f.upper() not in children]

    # Resolve every root → leaf items; keep the highest per-item drop rate.
    best = {}   # formid → {chance, name, sig}
    for root in roots:
        try:
            leaves = res.resolve_deep(root)
        except Exception:
            continue
        for it in leaves:
            fid = (it.get("formid") or "").strip()
            if not fid:
                continue
            chance = float(it.get("dropRate") or 0.0)
            if chance <= 0:
                continue
            name = (it.get("name") or "").strip()
            # Skip unresolved (name == formid) and sub-list rows
            if not name or name.upper() == fid.upper():
                continue
            if fid.upper() in lvli.entries_by_list:
                continue
            cur = best.get(fid)
            if not cur or chance > cur["chance"]:
                best[fid] = {"chance": chance, "name": name, "sig": it.get("sig", "")}

    if not best:
        return {}

    # Group by category
    groups = {}
    for fid, d in best.items():
        cat = _categorise(d["sig"], d["name"], lvli.edid_by_formid.get(fid, ""), fid)
        groups.setdefault(cat, []).append({
            "name": d["name"],
            "formId": fid,
            "chance": round(d["chance"] * 100.0, 3),   # percent, e.g. 16.667
        })

    out_groups = []
    for cat in _CAT_ORDER:
        rows_ = groups.get(cat)
        if not rows_:
            continue
        rows_.sort(key=lambda x: (-x["chance"], x["name"].lower()))
        out_groups.append({"label": _CAT_LABEL[cat], "drops": rows_})

    return {"totalItems": len(best), "groups": out_groups}


_ALLY_TOKEN_RE = re.compile(r"Constructible_CampObject_?(.*)$", re.I)


# ---------------------------------------------------------------------------
# ALLY DIALOGUE  (ALLYDLG export -> the "Dialog" sub-expand)
# ---------------------------------------------------------------------------
# Source: ALLYDLG_Export_*_Lines.tsv, written by the xEdit pass
# "!!!Wordpress - ExportCampAllyDialogToTSV.pas". One row per SPOKEN LINE,
# already carrying QuestEDID / AllyGuess / TopicOrder / TopicPrompt, so nothing
# here has to re-walk the dialogue tree — it only has to group and join.
#
# Optional, like every other secondary export: no file means allies render with
# no Dialog box, never a fabricated one. The renderer omits the sub-expand
# rather than showing an empty shell.

try:
    ALLYDLG_LINES_PATH = _resolve_tsv(
        "ALLYDLG_LINES_TSV", "ALLYDLG_Export_*_Lines.tsv", "ALLYDLG_Export_Lines.tsv")
except FileNotFoundError:
    ALLYDLG_LINES_PATH = None


# Condition functions that only assert WHO is speaking. They sit on 1,755 of
# the 9,562 spoken lines and say nothing a reader of the script wants — the
# ally's own name under the ally's own line. Dropped, not rendered small.
_DIALOG_COND_NOISE = {"getisaliasref", "getisid", "getisvoicetype", "getisrace"}

# Prefixes stripped off a resolved condition record so the cell reads
# "Cambot_Hint_1" rather than "ATX_COMP_AV_Cambot_Hint_1 [AVIF:008F610D]".
_DIALOG_AV_PREFIX = re.compile(r"^(?:ATX_|SCORE_S\d+_|BS01_)?COMP_(?:AV_)?", re.I)


def _dialog_condition(cell: str) -> str:
    """One short human line for a CTDA cell, or ''.

    The cell is Type|CompareValue|Function|Params|RunOn|Reference, the same
    shape ExportCNDFToTSV writes. The function name ALONE is not worth
    printing — "GetValue" sits on 3,688 lines and tells you nothing. What
    matters is the record it reads, which arrives inside the params as
    "ATX_COMP_AV_Cambot_Hint_1 [AVIF:008F610D]".
    """
    out = []
    for one in (cell or "").split(" ; "):
        parts = one.split("|")
        if len(parts) < 3:
            continue
        fn = parts[2].strip()
        if not fn or fn.lower() in _DIALOG_COND_NOISE:
            continue

        rec = ""
        for p in parts[3:]:
            p = p.strip()
            if "[" in p and ":" in p:
                rec = p.split("[")[0].strip()
                break
        if rec:
            rec = _DIALOG_AV_PREFIX.sub("", rec)
            label = f"{fn}: {rec}"
        else:
            label = fn
        if label not in out:
            out.append(label)
    return ", ".join(out)


def _split_words(t: str) -> str:
    t = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", t or "")
    return re.sub(r"\s+", " ", t.replace("_", " ")).strip()


_ALLYDLG_QUEST_NAMES = None


def _ally_quest_name(quest_edid: str) -> str:
    """The quest's in-game name from ALLYDLG_Export_*_Quests.tsv (QuestName),
    e.g. COMP_Quest_Camp_Full_Beckett -> "Ally: An Eagle Flies Free"."""
    global _ALLYDLG_QUEST_NAMES
    if _ALLYDLG_QUEST_NAMES is None:
        _ALLYDLG_QUEST_NAMES = {}
        try:
            qp = _resolve_tsv("ALLYDLG_QUESTS_TSV", "ALLYDLG_Export_*_Quests.tsv",
                              "ALLYDLG_Export_Quests.tsv")
            for r in load_tsv(qp):
                ed, nm = (r.get("QuestEDID") or "").strip(), (r.get("QuestName") or "").strip()
                if ed and nm and "<" not in nm and "[" not in nm:
                    _ALLYDLG_QUEST_NAMES[ed.lower()] = nm
        except FileNotFoundError:
            pass
    return _ALLYDLG_QUEST_NAMES.get((quest_edid or "").lower(), "")


def _dialog_group_label(quest_edid: str, ally: str) -> str:
    """A readable heading for one of an ally's dialogue quests (12 Dec 2026).

    The quest's in-game name wins:  COMP_Quest_Camp_Full_Beckett -> Ally: An Eagle Flies Free
    Otherwise from the record name:
      COMP_Quest_Camp_(Full|Lite)_X                  -> At your C.A.M.P.
      COMP_Quest_Intro_Lite_X                        -> First meeting
      COMP_Conversation_X_Visitor_004_Sage           -> Visitor: Sage
      COMP_Conversation_X_Emerson_003_FirstMet       -> With Emerson: First Met
      COMP_Dialogue_X_Grahm                          -> With Grahm
    A _CUT quest (never in the game) says so.
    """
    edid = quest_edid or ""
    cut = bool(re.search(r"(?:^|_)CUT(?:_|$)", edid, re.I))
    name = _ally_quest_name(edid)
    if not name:
        s = re.sub(r"^(?:ATX_|SCORE_S\d+_|BS01_)+", "", edid, flags=re.I)
        s = re.sub(r"^COMP_", "", s, flags=re.I)
        s = re.sub(r"(?:^|_)CUT(?=_|$)", "", s, flags=re.I)
        if ally:
            s = re.sub(rf"(?<=_){re.escape(ally)}(?=_|$)", "", s, flags=re.I)
        parts = [p for p in s.split("_") if p]
        kind, rest = (parts[0].lower(), parts[1:]) if parts else ("", [])
        if kind == "quest" and rest and rest[0].lower() == "camp":
            name = "At your C.A.M.P."
        elif kind == "quest" and rest and rest[0].lower() == "intro":
            name = "First meeting"
        elif kind == "conversation" and rest and rest[0].lower() == "visitor":
            words = [w for w in rest[1:] if not re.fullmatch(r"\d+|PQ", w, re.I)]
            name = "Visitor" + (": " + _split_words(" ".join(words)) if words else "")
        elif kind in ("conversation", "dialogue") and rest:
            who = rest[0]
            words = [w for w in rest[1:] if not re.fullmatch(r"\d+", w)]
            name = f"With {who}" + (": " + _split_words(" ".join(words)) if words else "")
        else:
            name = _split_words(" ".join(parts)) or "Dialogue"
    return name + (" (cut - not in the game)" if cut else "")


def _load_ally_dialog():
    """ally key(lower) -> the dialogue block the renderer consumes.

    ONE ALLY OWNS SEVERAL QUESTS. Beggar, Hunter, RaiderPunk, Scavenger and
    Wanderer each have an Intro and a Camp quest; Beckett has four and the
    Astronaut eleven. Keying on the first quest seen and discarding the rest
    lost 2,700 of the Astronaut's 3,158 lines on the first pass — so quests are
    merged per ally and, when there is more than one, emitted as `groups` so
    the reader can still tell the intro from the main script.

    Indexed by BOTH the AllyGuess column and every contributing quest EDID,
    because the two naming systems do not always agree: the roster's token
    comes off the COBJ (Cambot, Inspector, Lawson) while AllyGuess comes off
    the quest EDID.
    """
    index = {}
    if not ALLYDLG_LINES_PATH:
        return index

    # ally key -> quest FormID -> accumulating record
    by_ally = {}
    for row in load_tsv(ALLYDLG_LINES_PATH):
        text = (row.get("ResponseText") or "").strip()
        # Silent INFOs earn a row in the TSV so the branch structure survives.
        # They have nothing to say, so they do not earn one on the page.
        if not text:
            continue

        qfid = (row.get("QuestFormID") or "").strip()
        ally = (row.get("AllyGuess") or "").strip()
        if not qfid or not ally:
            continue

        quests = by_ally.setdefault(ally.lower(), {"ally": ally, "quests": {}})
        rec = quests["quests"].setdefault(qfid, {
            "questFormId": qfid,
            "questEdid":   (row.get("QuestEDID") or "").strip(),
            "_topics":     {},          # TopicOrder -> topic dict
        })

        # TopicOrder is the tree order, and it is the only ordering the game
        # data gives us. Sorting by prompt text alphabetically instead would
        # scramble a conversation into a glossary.
        try:
            order = int((row.get("TopicOrder") or "0").strip() or 0)
        except ValueError:
            order = 0

        topic = rec["_topics"].setdefault(order, {"prompt": "", "lines": []})
        if not topic["prompt"]:
            # The DIAL's FULL is the player's line, but it is set on only
            # about half the topics — the rest are ambient and scene lines
            # with no player choice at all. RNAM on the INFO is the other
            # place the game keeps that string, so fall back to it before
            # giving up and rendering the replies on their own.
            topic["prompt"] = ((row.get("TopicPrompt") or "").strip()
                               or (row.get("PlayerPrompt") or "").strip())

        line = {"text": text}
        cond = _dialog_condition(row.get("Conditions") or "")
        if cond:
            line["condition"] = cond
        # NAM2 — the writers' own voice direction, on half the lines and
        # far better content than the emotion field FO76 does not carry.
        # Some entries are just a casting name ("Daphne", "Inspector");
        # those are not direction and say nothing next to the line.
        note = (row.get("ScriptNotes") or "").strip()
        if note and note.lower() != ally.lower() and " " in note:
            line["note"] = note
        topic["lines"].append(line)

    for key, rec in by_ally.items():
        groups = []
        for qfid, q in rec["quests"].items():
            topics = [q["_topics"][k] for k in sorted(q["_topics"])]
            if not topics:
                continue
            groups.append({
                "label":       _dialog_group_label(q["questEdid"], rec["ally"]),
                "questFormId": qfid,
                "questEdid":   q["questEdid"],
                "topics":      topics,
                "_lines":      sum(len(t["lines"]) for t in topics),
            })
        if not groups:
            continue

        # Biggest script first. Someone opening an ally's Dialog wants the
        # conversation, not the thirty-line intro they heard once.
        # Two quests with the same heading (Beckett's Visitor 004 and 011 Sage
        # conversations) get "part 1 / part 2" in the game's own order.
        _seen = {}
        for g in groups:
            _seen.setdefault(g["label"], []).append(g)
        for lab, gs in _seen.items():
            if len(gs) > 1:
                gs.sort(key=lambda g: g["questEdid"])
                for i, g in enumerate(gs, 1):
                    g["label"] = f"{lab} - part {i}"
        groups.sort(key=lambda g: ("(cut - not in the game)" in g["label"], -g["_lines"]))
        entry = {
            "topicCount": sum(len(g["topics"]) for g in groups),
            "lineCount":  sum(g["_lines"] for g in groups),
        }
        if len(groups) == 1:
            entry["questFormId"] = groups[0]["questFormId"]
            entry["questEdid"]   = groups[0]["questEdid"]
            entry["topics"]      = groups[0]["topics"]
        else:
            for g in groups:
                g.pop("_lines", None)
            entry["groups"] = groups

        index[key] = entry
        for g in groups:
            if g.get("questEdid"):
                index.setdefault(g["questEdid"].lower(), entry)

    return index


ALLY_DIALOG_INDEX = _load_ally_dialog()
if ALLYDLG_LINES_PATH and not ALLY_DIALOG_INDEX:
    print(f"  [WARN] {ALLYDLG_LINES_PATH.name} parsed to zero dialogue — "
          f"check the ResponseText / QuestFormID / TopicOrder column names")


def resolve_ally_dialog(token: str, display_name: str = ""):
    """The dialogue block for one ally, or None.

    Exact token match first, then a substring scan over the indexed keys.
    The scan is what catches the allies whose quest is named for the character
    while the roster token is the archetype (and the reverse) — but it is also
    the part that could mis-attach one ally's script to another, so it requires
    a token of at least four characters. "Sam" matching "Samurai" is exactly
    the class of bug this guard exists for.
    """
    for cand in (token, display_name):
        key = (cand or "").strip().lower()
        if key and key in ALLY_DIALOG_INDEX:
            return ALLY_DIALOG_INDEX[key]

    key = (token or "").strip().lower()
    if len(key) < 4:
        return None
    for indexed, entry in ALLY_DIALOG_INDEX.items():
        if key in indexed:
            return entry
    return None


# --- How to Romance (Duchess, 16 Dec 2026) ----------------------------------
# Read from the same ALLYDLG export as the Dialogue sub-expand:
#   * the [Flirt] choices, in the order the ally's script offers them
#   * the flirt count the romance choice needs (full allies, COMP_AV_FlirtCount_*):
#     the choice whose reply checks the HIGHEST count with ">=" is the romance one
#   * the [Romance] choice (Lite allies) and the replies that accept it: the next
#     player choices in the same scene whose replies do not jump back to the
#     main scene (the ones that do are the "no thanks" answers)
#   * romanceable = the ally's dialogue checks a *Romance* actor value or offers
#     a [Romance] choice
# data/camp/allies.json only adds lead-in steps and choices to avoid; every
# quote there is checked against this ally's dialogue (missingQuotes).
# Romance Benefit comes from the SPEL / PERK exports: Lite allies get the
# _Romance variant of their own buff spell; full allies get Lover's Embrace
# (COMP_WellRested3_LoversEmbrace) in place of Kindred Spirit.
_ROM_LEAD = {k.lower(): v for k, v in (_CFG_ALLIES.get("romance_lead_in") or {}).items()}
_ROM_AVOID = {k.lower(): v for k, v in (_CFG_ALLIES.get("romance_avoid") or {}).items()}
_WELL_RESTED_GUIDE = "/bnb/specials-stats/well-rested/well-rested-buffs/"
_COND_RE = re.compile(r"^(\d{3})\d*\|([-\d.]+)\|(\w+)\|[^|]*\|[^|]*\|([^|\[]+?)\s*(?:\[|\|)")


def _rom_conds(cond_text):
    """[(op, value, function, param)] from one Lines row's Conditions column.
    op: '==', '!=' or '>=' (the three the companion scripts use)."""
    out = []
    for part in (cond_text or "").split(" ; "):
        m = _COND_RE.match(part.strip())
        if not m:
            continue
        op = {"100": "==", "010": "!=", "110": ">="}.get(m.group(1), m.group(1))
        try:
            val = float(m.group(2))
        except ValueError:
            continue
        param = m.group(4).strip().split(" ")[0]          # drop the quoted display name
        out.append((op, val, m.group(3), param))
    return out


def _load_romance_rows():
    by_ally = {}
    if not ALLYDLG_LINES_PATH:
        return by_ally, {}
    for r in load_tsv(ALLYDLG_LINES_PATH):
        q = (r.get("QuestEDID") or "")
        if "_cut" in q.lower() or q.lower().startswith("zzz"):
            continue
        a = (r.get("AllyGuess") or "").strip().lower()
        if a:
            by_ally.setdefault(a, []).append(r)
    topics = {}
    tpath = Path(str(ALLYDLG_LINES_PATH).replace("_Lines.tsv", "_Topics.tsv"))
    if tpath.exists():
        for t in load_tsv(tpath):
            topics[(t.get("TopicFormID") or "").strip()] = t
    return by_ally, topics


_ROM_ROWS, _ROM_TOPICS = _load_romance_rows()


def _spel_effect_rows(spel_edid):
    if not SPEL_EFF_PATH:
        return []
    if not hasattr(_spel_effect_rows, "_cache"):
        _spel_effect_rows._cache = {}
        for r in load_tsv(SPEL_EFF_PATH):
            _spel_effect_rows._cache.setdefault(r.get("SPEL_EDID") or "", []).append(r)
    return _spel_effect_rows._cache.get(spel_edid, [])


def _hours(seconds):
    s = float(seconds or 0)
    if s >= 3600 and s % 3600 == 0:
        h = int(s // 3600)
        return f"{h} hour{'s' if h != 1 else ''}"
    m = int(round(s / 60))
    return f"{m} minute{'s' if m != 1 else ''}"


def _well_rested_benefit():
    """Lover's Embrace vs Kindred Spirit, from SPEL effects + PERK text."""
    def parts(spel):
        rows = _spel_effect_rows(spel)
        if not rows:
            return None
        name = (rows[0].get("SPEL_FULL") or "").strip()
        dur = rows[0].get("EFIT_Duration") or "0"
        special = ""
        for r in rows[1:]:
            av = (r.get("EFID_MGEF_EDID") or "")
            if av.startswith("Fortify") and "Homebody" in (r.get("Conditions") or ""):
                stat = av.replace("Fortify", "")
                special = f"+{int(float(r.get('EFIT_Magnitude') or 0))} {stat}"
        return name, dur, special
    le = parts("COMP_WellRested3_LoversEmbrace")
    ks = parts("COMP_WellRested3_KindredSpirit")
    if not le:
        return None
    def xp_of(edid):
        for p in perk_rows:
            if p["edid"] == edid:
                m = re.search(r"\+\s*(\d+)%\s*XP", p["desc"])
                return f"+{m.group(1)}%" if m else ""
        return ""
    xp = xp_of("COMP_WellRestedXPBonus3_LoversEmbrace")
    ks_xp = xp_of("COMP_WellRestedXPBonus3_KindredSpirit")
    lines = []
    if xp:
        lines.append(f"{xp} XP for {_hours(le[1])}")
    if le[2]:
        lines.append(f"With the Homebody Perk Card: {le[2]}" + (f" (Kindred Spirit gives {ks[2]})" if ks and ks[2] else ""))
    # Before / after table for the page (Duchess, 16 Dec 2026): one row per
    # thing the buff does, Friends column = Kindred Spirit, Romanced = Lover's Embrace.
    rows = [["Buff", ks[0] if ks else "", le[0]]]
    if xp or ks_xp:
        rows.append(["XP", f"{ks_xp} for {_hours(ks[1])}" if ks and ks_xp else "",
                     f"{xp} for {_hours(le[1])}" if xp else ""])
    if le[2] or (ks and ks[2]):
        rows.append(["With Homebody Perk Card", ks[2] if ks else "", le[2]])
    return {"name": le[0], "instead": ks[0] if ks else "", "lines": lines,
            "compare": {"columns": ["Friends", "Romanced"], "rows": rows},
            "link": {"text": "Well Rested Buff Guide", "url": _WELL_RESTED_GUIDE}}


def _lite_romance_benefit(rows, buff_lines):
    """The _Romance variant of a Lite ally's own buff spell."""
    spells = set()
    for r in rows:
        for op, val, fn, param in _rom_conds(r.get("Conditions")):
            if fn == "HasMagicEffect" and param.endswith("_Effect"):
                spells.add(param)
    if not hasattr(_spel_effect_rows, "_cache"):
        _spel_effect_rows("")
    base = rom_sp = None
    for spel, effs in _spel_effect_rows._cache.items():
        for e in effs:
            me = e.get("EFID_MGEF_EDID") or ""
            if me in spells:
                base = e
            elif me in {s + "_Romance" for s in spells}:
                rom_sp = e
    if not rom_sp:
        return None
    same = base is not None and (base.get("EFIT_Duration"), base.get("EFIT_Magnitude")) == \
        (rom_sp.get("EFIT_Duration"), rom_sp.get("EFIT_Magnitude"))
    lines = list(buff_lines or [])
    if same:
        lines.append("Same strength as the normal buff. Romancing changes its name and the dialogue")
    _nm = (rom_sp.get("SPEL_FULL") or "").strip()
    if _nm.count('"') % 2:                       # the TSV reader eats a closing quote
        _nm += '"'
    _base_nm = (base.get("SPEL_FULL") or "").strip() if base else ""
    out = {"name": _nm, "instead": _base_nm, "lines": lines, "link": None}
    # Same strength (Duchess, 17 Dec 2026): a Friends vs Romanced table with two
    # matching columns looked broken, so say plainly that nothing changes.
    # Homebody only boosts the Well Rested buffs, never an ally's own buff.
    if same and _base_nm:
        eff = " ".join(l.rstrip(".") + "." for l in (buff_lines or [])[:1])
        out["noChange"] = True
        out["summary"] = [
            f"Romancing renames the buff from {_base_nm} to {_nm}." if _nm != _base_nm
            else "Romancing keeps the same buff.",
            "It works exactly the same, romanced or not.",
            *([f"Effect: {eff}"] if eff else []),
            "The Homebody Perk Card doesn't boost it.",
            "Romancing only changes the buff's name and the dialogue.",
        ]
    return out


def ally_romance_guide(token, display, buff_lines=None):
    """The How to Romance block for one ally, or None if not romanceable."""
    key = None
    for cand in (token, display):
        k = (cand or "").strip().lower()
        if k in _ROM_ROWS:
            key = k
            break
    if key is None and len((token or "").strip()) >= 4:
        key = next((k for k in _ROM_ROWS if (token or "").strip().lower() in k), None)
    if key is None:
        return None
    rows = _ROM_ROWS[key]
    prompt_of = lambda r: (r.get("PlayerPrompt") or "").strip() or \
        (_ROM_TOPICS.get((r.get("TopicFormID") or "").strip(), {}).get("TopicPrompt") or "").strip()
    all_prompts = {prompt_of(r).lower() for r in rows if prompt_of(r)}

    romance_avs = {p for r in rows for _o, _v, fn, p in _rom_conds(r.get("Conditions"))
                   if fn == "GetValue" and "romance" in p.lower()}
    rom_topic = next((r for r in rows if prompt_of(r).startswith("[Romance]")), None)
    if not romance_avs and not rom_topic:
        return None

    steps, kind = [], "full" if any("_Full_" in (r.get("QuestEDID") or "") for r in rows) else "lite"
    flirts = []
    for r in sorted(rows, key=lambda r: (int(r.get("TopicOrder") or 0), int(r.get("InfoOrder") or 0))):
        p = prompt_of(r)
        if p.startswith("[Flirt]") and p not in flirts:
            flirts.append(p)

    if kind == "full":
        best = None
        for r in rows:
            for op, val, fn, p in _rom_conds(r.get("Conditions")):
                if fn == "GetValue" and "flirtcount" in p.lower() and op == ">=" and prompt_of(r):
                    if best is None or val > best[0]:
                        best = (val, prompt_of(r))
        flirts = [f for f in flirts if not best or f != best[1]]
        if flirts:
            steps.append({"text": "Pick the [Flirt] choices whenever they come up:", "quotes": flirts})
        if best:
            n = int(best[0])
            steps.append({"text": f"After {n} flirt{'s' if n != 1 else ''}, pick:", "quotes": [best[1]]})
        benefit = _well_rested_benefit()
    else:
        for st in _ROM_LEAD.get(key, []):
            steps.append({"text": st.get("text", ""), "quotes": list(st.get("quotes") or [])})
        if rom_topic:
            steps.append({"text": "When she asks why you helped her, pick:" if key == "adelaide" else "Pick:",
                          "quotes": [prompt_of(rom_topic)]})
            order = int(rom_topic.get("TopicOrder") or 0)
            by_order = {}
            for r in rows:
                by_order.setdefault(int(r.get("TopicOrder") or 0), []).append(r)
            accept = []
            for o in range(order + 1, order + 12):
                rs = by_order.get(o)
                if not rs:
                    continue
                t = _ROM_TOPICS.get((rs[0].get("TopicFormID") or "").strip(), {})
                p = (t.get("TopicPrompt") or "").strip()
                if (t.get("TopicCategory") or "") != "Scene":
                    break
                if not p:
                    continue
                if any("TSCE=" in (r.get("Links") or "") for r in rs):
                    continue
                accept.append(p)
            if accept:
                steps.append({"text": "Then reassure her with any one of:" if key == "adelaide" else "Then pick any one of:",
                              "quotes": accept})
        benefit = _lite_romance_benefit(rows, buff_lines)

    avoid = list(_ROM_AVOID.get(key, []))
    missing = [q for st in steps for q in st["quotes"] if q.lower() not in all_prompts] + \
              [q for q in avoid if q.lower() not in all_prompts]
    if missing:
        print(f"  [WARN] {display}: romance quotes not in the dialogue export: {missing}")
    return {"kind": kind, "benefit": benefit, "steps": steps, "avoid": avoid,
            "romanceFlags": sorted(romance_avs), "missingQuotes": missing}


def ally_token(cobj_edid: str) -> str:
    """The ally's short token from its COBJ EDID.

    ATX_co_COMP_Constructible_CampObject_Cambot -> Cambot
    SCORE_S5_co_COMP_Constructible_CampObject_Inspector -> Inspector

    Bethesda names some by character (Cambot, Adelaide) and some by archetype
    (Inspector, Medic, Ghoul); either way it is the string the SPEL/MGEF and
    vendor-container EDIDs are built from, which is what makes the rest of the
    row derivable.
    """
    m = _ALLY_TOKEN_RE.search(cobj_edid or "")
    if m:
        return (m.group(1) or "").strip("_")
    # Second naming shape, used by the Initiate:
    # ATX_workshop_co_Furniture_LiteAllyTheInitiate_Lawson -> Lawson.
    # The character name is the trailing segment, and it is that — not the
    # "TheInitiate" role — that the vendor container and buff records use.
    m = re.search(r"LiteAlly(.*)$", cobj_edid or "", re.I)
    if m:
        tail = (m.group(1) or "").strip("_")
        return tail.rsplit("_", 1)[-1] if "_" in tail else tail
    return ""


def discover_allies() -> dict:
    """Every CAMP ally in the TSVs, derived — overrides merged on top.

    The roster used to be a hand-written whitelist, so a new ally simply did
    not exist on the page until someone added a row; Cambot Nine shipped that
    way. Everything the whitelist held is recoverable from the records:

        furn          COBJ CNAM_FormID (a PKIN resolves via _pkin_furn)
        name          COBJ CNAM_FULL          - exact on all 20
        vendor_base   container EDID carrying the token - exact on all 20
        buff_token    the token; resolve_ally_buff already substring-matches
        ally          ENTM FULL minus "Lite Ally: "

    ALLY_COBJ_FURN is now an EXCEPTIONS table, not a roster. It still holds the
    pre-storefront quest allies (Beckett, Daguerre, Raider Punk, the two
    Settlers), which have no ENTM and so no derivable display name, plus any
    row where a derived value is wrong. A new seasonal ally needs nothing.
    """
    out = {}
    for row in cobj_rows:
        edid = row.get("COBJ_EDID", "")
        if not re.search(r"COMP_Constructible_CampObject|LiteAlly", edid, re.I):
            continue
        if is_cut(edid):
            continue
        cid = (row.get("COBJ_FormID") or "").strip()
        if not cid or cid in _ALLY_DRIFT_EXCLUDE:
            continue

        token = ally_token(edid)
        furn_id = (row.get("CNAM_FormID") or "").strip()
        # A CNAM that is not in the FURN export is a PKIN — a pack-in dropping
        # several pieces at once (Maul, Raider Punk, Sam, Daphne). A PKIN has no
        # PRPS, so Power and Flamingo Units come out blank unless a row pins the
        # piece a player actually sees. Those four already carry that override;
        # this warns rather than guessing if a new one turns up.
        if furn_id and furn_id not in furn_by_id and not (ALLY_COBJ_FURN.get(cid) or {}).get("furn"):
            print(f"  [WARN] ally {cid} ({edid}) builds pack-in {furn_id}, not a FURN "
                  f"— add a 'furn' override in data/camp/allies.json for the visible piece")

        # The storefront flag lives on the FURN, not the COBJ — the COBJ's own
        # XALG is blank for every ally, so reading it there silently labelled
        # Atom Shop allies as Companion Quest.
        _xalg = (furn_by_id.get(furn_id, {}) or {}).get("XALG_Flags", "")
        derived = {
            "furn":        furn_id,
            "name":        (row.get("CNAM_FULL") or "").strip(),
            "obtain":      xalg_to_source(_xalg) or "Companion Quest",
            "ally":        "",          # filled from ENTM inside build_allies()
            "vendor_base": "",          # resolved by token at inventory time
            "buff_token":  token,
            "rom_token":   "",
            "_token":      token,
        }
        # Season lives on the FURN EDID, not the COBJ: Adelaide's constructible
        # is ATX_co_..._Adelaide while her furniture is SCORE_S16_CAMP_Adelaide_
        # Table_FURN. Matching the COBJ alone labelled five Scoreboard allies as
        # Atom Shop, because their FURN carries the Premium storefront flag too.
        _furn_edid = (furn_by_id.get(furn_id, {}) or {}).get("FURN_EDID", "")
        if re.match(r"SCORE_S\d+_", _furn_edid or edid, re.I):
            derived["obtain"] = "Scoreboard"

        # A hand row wins field by field, so an override fixes ONE value
        # without freezing the other five at whatever they were that season.
        over = ALLY_COBJ_FURN.get(cid) or {}
        for k, v in over.items():
            if v not in ("", None):
                derived[k] = v
        # An explicit empty buff_token in the hand table means "this ally gives
        # no buff" (the companion-quest allies, Del Lawson). Without this the
        # name-derived token ("Wanderer", "Scavenger") matched the Lone Wanderer
        # perk and a radiation-event buff (12 Dec 2026).
        if "buff_token" in over and over["buff_token"] in ("", None):
            derived["buff_token"] = ""
        out[cid] = derived

    # Hand rows for allies with no discoverable COBJ are kept verbatim.
    for cid, meta in ALLY_COBJ_FURN.items():
        if cid not in out:
            out[cid] = dict(meta)
    return out


def build_allies():
    items = []
    for cobj_id, meta in discover_allies().items():
        furn_id  = meta["furn"]
        furn     = furn_by_id.get(furn_id, {})

        # Resolve ENTM: entm_override wins (for items like Leo where ETDI≠FURN prefix)
        # then ETDI-prefix match, then ECIL scan fallback
        entm_override_id = meta.get("entm_override", "")
        if entm_override_id:
            entm = entm_by_id.get(entm_override_id, {})
        else:
            furn_edid_val = furn.get("FURN_EDID", "")
            entm = find_ally_entm_for_furn(furn_edid_val) if furn_edid_val else None
            if not entm:
                entm = find_entm_for_cobj_id(cobj_id)
            if not entm:
                _sm = re.search(r"SCORE_S(\d+)_", (furn_edid_val or ""), re.IGNORECASE)
                entm = find_ally_entm_by_token(meta["name"], int(_sm.group(1)) if _sm else None)
            if not entm and meta.get("ally"):
                # "Sam's Workbench" gives the 3-letter owner "Sam", below the
                # 4-letter floor, so Sam Nguyen matched no ENTM at all and lost
                # his image and his Season 8 Scoreboard route. The ally's full
                # name ("Sam Nguyen" -> "nguyen") finds SCORE_S8_ENTM_..._SamNguyen.
                entm = find_ally_entm_by_token(meta["ally"], None)

        furniture_name = meta["name"]
        # Row label is the ALLY, not the furniture. A hand row wins; otherwise
        # the storefront name ("Lite Ally: Cambot Nine") is the ally's own, and
        # is what makes a new seasonal ally need no table entry at all. The
        # quest allies predate the storefront and have no ENTM, so they keep
        # their hand-written names and fall back to the furniture only if even
        # that is missing.
        display = meta.get("ally") or ""
        if not display and entm:
            display = re.sub(r"^\s*Lite Ally:\s*", "", entm.get("FULL", "")).strip()
        display = display or furniture_name
        obtain   = meta["obtain"]
        source   = obtain

        desc     = clean_desc(entm.get("DESC", "")) if entm else ""
        entm_id  = entm["FormID"] if entm else ""

        # Use ETDI for the primary icon image (not ECIL_1 which has _C1 suffix)
        _etdi    = entm.get("ETDI", "").strip() if entm else ""
        carousel = ecil_images(entm, "allies") if entm else []
        # Carousel frames the site actually has, when ECIL disagrees with the
        # frame set in the camp-allies folder (ECIL lists 2, the folder has 4;
        # or ECIL names a frame that was never shot). Filenames only - they all
        # live in camp-allies. An empty list means "no frames yet".
        if isinstance(meta.get("carousel_frames"), list):
            carousel = [asset_url(IMAGE_BASES["allies"] + "/" + f) for f in meta["carousel_frames"] if f]
        img      = main_image(_etdi, "allies", carousel, entm.get("EDID") if entm else "")

        # Use FURN XALG to refine source if available
        xalg = furn.get("XALG_Flags", "")
        if xalg:
            source = xalg_to_source(xalg) or source

        # Season: the ENTM (the storefront entitlement the Scoreboard hands
        # out) is the authority, the FURN EDID only a fallback. Reading the FURN
        # first mislabelled six allies: Yasmin, Solomon, Katherine, Xerxo and
        # Dottie have furniture with no SCORE_S prefix (BS01_/ATX_/COMP_), so
        # they fell to "Atom Shop"; Maul's furniture is SCORE_S5_ but his
        # entitlement is SCORE_S6_ (Season 6, rank 50 - season_rewards.tsv).
        _ally_furn_edid = furn.get("FURN_EDID", "")
        season_m = None
        for _season_edid in ((entm.get("EDID", "") if entm else ""), _ally_furn_edid):
            season_m = re.match(r"SCORE_S0*(\d+)_", _season_edid or "", re.IGNORECASE)
            if season_m:
                break
        season_num      = int(season_m.group(1)) if season_m else None
        if season_num:
            source = "Scoreboard"
            obtain = scoreboard_how(season_num)
        elif obtain == "Atom Shop":
            obtain = ATX_HOW

        # Tradeable via plan
        _ally_token = re.sub(
            r"^(?:SCORE_S\d+_)?(?:ATX_|SCORE_)?CAMP_(?:Ally_)?", "",
            _ally_furn_edid, flags=re.IGNORECASE
        )
        _ally_token = re.sub(r"_(?:FURN|Table|Chair|Workbench|Bar|Stage|Shrine|Console|"
                             r"Radio|Guitar|Stove|Box|Boxes|Bag|Cauldron|Spaceship|Desk).*$",
                             "", _ally_token, flags=re.IGNORECASE).lower().replace("_", "")
        _ally_gnam_fid, _ally_plan_name = plan_for_condproxy_token(_ally_token)
        # The CondProxy lookup is a substring search, so a long token can land
        # on an unrelated plan - Del Lawson came back as "Plan: Robot Beer
        # Steins Display Case" and was marked tradeable off it. Keep a plan
        # only if it names this ally or this ally's furniture.
        _plan_l = (_ally_plan_name or "").lower()
        _names  = [w.lower() for w in re.split(r"[^A-Za-z]+", f"{display} {furniture_name}") if len(w) >= 4]
        if _plan_l and not any(w in _plan_l for w in _names):
            _ally_gnam_fid, _ally_plan_name = "", ""
        _ally_tradeable = tradeable_from_plan(_ally_gnam_fid)

        # Crafting Requirements — pull from COBJ via FURN FormID
        _ally_craft = []
        for _c in cobj_by_cnam.get(furn_id, []):
            _ally_craft = fvpa_to_array(effective_fvpa(_c))
            if _ally_craft:
                break

        # Buffs & Effects: passive buff + romanceable flag (both from TSVs)
        _ally_buff = resolve_ally_buff(meta.get("buff_token", ""))
        _ally_rom_guide = ally_romance_guide(meta.get("_token", ""), display,
                                             (_ally_buff or {}).get("lines", []))
        # Romanceable: the ally's own dialogue (romance actor value / [Romance]
        # choice) decides; the old rom_token match stays as a fallback.
        _ally_romance = bool(_ally_rom_guide) or ally_romanceable(meta.get("rom_token", ""))
        # Record EDIDs (W05_AbCompanionLiteAllyInitialSpell_RaiderPunk) are
        # technical data, not buff text - a reader can't use them. Anything
        # that looks like an EDID (no spaces, has an underscore) moves to
        # Technical; only readable names and effect lines stay in the buff box.
        _edid_like = lambda t: bool(re.fullmatch(r"[A-Za-z0-9]+(?:_[A-Za-z0-9]+)+", str(t or "").strip()))
        _bname  = (_ally_buff or {}).get("buffName", "")
        _blines = list((_ally_buff or {}).get("lines", []))
        _buff_edids = [t for t in [_bname] + _blines if _edid_like(t)]
        _buffs_effects = {
            "buffName":    "" if _edid_like(_bname) else _bname,
            "lines":       [t for t in _blines if not _edid_like(t)],
            "hasBuff":     bool(_ally_buff),
            "romanceable": _ally_romance,
        }
        # Full buff detail from the ally quest's own spell list: figures,
        # duration, once a day, day/night variants (ally_buff_detail). One
        # entry per buff in `buffs`; buffName/lines carry the same flattened
        # for renderers that don't read `buffs` yet.
        _detail = ally_buff_detail(meta.get("buff_token", ""), display, _ally_furn_edid,
                                   meta.get("vendor_base") or "")
        if _detail:
            _buffs_effects["buffs"] = _detail
            if len(_detail) == 1:
                _buffs_effects["buffName"] = _detail[0]["name"]
                _buffs_effects["lines"] = list(_detail[0]["lines"])
            else:
                _buffs_effects["buffName"] = ""
                _buffs_effects["lines"] = [
                    (f"{v['when']} - " if v["when"] else "") + f"{v['name']}: " + "; ".join(v["lines"])
                    for v in _detail]
            _buffs_effects["hasBuff"] = True

        # Daily quest / quest line rows under Romanceable.
        _quests = ally_quest_info(meta.get("_token") or meta.get("rom_token") or "")
        if _quests:
            _buffs_effects["quests"] = _quests

        # Inventory: items the ally sells, grouped, with rng76 drop rates
        _ally_inventory = resolve_ally_inventory(
            meta.get("vendor_base") or vendor_base_for(meta.get("_token", "")))

        # Build Information. No WorkshopCount GLOB exists for allies, so no
        # token is passed: printing "As many as your CAMP budget allows" would
        # be an outright lie (the game caps you at one ally), and inventing a
        # number is worse. Power + Flamingo Units come off the ally's FURN.
        _ally_build_info = camp_build_block(furn_id)

        items.append({
            "formId":           furn_id or cobj_id,
            "cobjFormId":       cobj_id,
            "entmFormId":       entm_id,
            "furnFormId":       furn_id,
            "edid":             _ally_furn_edid,
            "displayName":      display,
            "furnitureName":    furniture_name,
            "description":      desc,
            "obtainSource":     source,
            "howToObtain":      obtain,
            "dropRate":         "N/A",
            "seasonNumber":     season_num,
            "tradeable":        _ally_tradeable,
            "planName":         _ally_plan_name,
            # Scoreboard when seasonal, Atom Shop when the source resolves to
            # Scoreboard when seasonal, Gold Bullion when a gold vendor sells
            # the ally's plan, Atom Shop when the source resolves to ATX.
            # Quest/event allies with none of the three leave this empty so the
            # flat howToObtain line shows instead.
            "obtainRoutes":     simple_obtain_routes(
                                    season_num=season_num,
                                    gold_block=gold_block_for(entm_id, display),
                                    atom_shop=(not season_num and obtain == ATX_HOW),
                                    tradeable=_ally_tradeable,
                                    # Quest allies' recruitment quest, from
                                    # data/camp/allies.json (see quest_lines_note).
                                    quest_lines=meta.get("quest_lines") or None),
            "imageUrl":         ally_headshot(cobj_id, display) or img,   # our own picture wins where listed (headshots table)
            "imageCarousel":    carousel,
            "furnitureImageUrl": ally_furniture_render(cobj_id, display, carousel),
            "technicalNotes":   "\n".join(f"Buff Spell EDID: {t}" for t in dict.fromkeys(_buff_edids)),
            "xalgFlags":        xalg,
            "buffsAndEffects":  _buffs_effects,
            # Dialog sub-expand. None for the Atom Shop allies, which have no
            # quest and so no lines; the renderer drops the section entirely
            # rather than showing an empty box on half the roster.
            "dialog":           resolve_ally_dialog(meta.get("_token", ""), display),
            # How to Romance sub-expand (16 Dec 2026). None = not romanceable.
            "romance":          _ally_rom_guide,
            "inventory":        _ally_inventory,
            "buildInfo":        _ally_build_info,
            "craftingRequirements": _ally_craft,
            "cutContent":       is_cut(_ally_furn_edid),
        })

    items.sort(key=lambda x: x["displayName"])
    return {"items": items}


# ---------------------------------------------------------------------------
# CAMP PETS
# ---------------------------------------------------------------------------
# Source of truth: KYWD_Export_March_2026_Refs.tsv
# Per-pet keywords give exact FURN FormIDs; ENTM FormIDs confirmed by ENTM export.
#
# FURN = the spawn bed/house/kennel placed in CAMP (workshop furniture item)
# ENTM = the storefront entry that carries displayName, description, images
# NPC_ = the actual pet actor (lives in game world, not used in JSON)

PET_ANIMAL_MAP = {
    "_cat_": "cat", "_cats_": "cat",
    "_dog_": "dog", "_dogs_": "dog",
    "_radhog_": "radhog", "_radhogs_": "radhog",
    "_deathclaw_": "deathclaw",
}


def animal_from_edid(edid):
    s = str(edid or "").lower()
    for k, v in PET_ANIMAL_MAP.items():
        if k in s:
            return v
    if "mongrel" in s: return "dog"
    if "rooter"  in s: return "radhog"
    return "other"


# ---------------------------------------------------------------------------
# Authoritative FURN → ENTM map for spawn pets.
# Derived from per-pet KYWD refs (CampPets_*, ATX_CAMPPets_*, SCORE_*).
# Regex EDID matching is unreliable — many FURNs have no bed-type segment
# (e.g. SpawnFurniture_Cat_RoboPaw, SpawnFurniture_Cat_Lykoi,
#        SpawnFurniture_Dog_MongrelDogHouse) which breaks suffix extraction.
# ---------------------------------------------------------------------------
SPAWN_FURN_TO_ENTM = dict(_CFG_PETS["spawn_furn_to_entm"])
# ATX_-named pets that are really Scoreboard rewards (Cyberdog = Season 26).
_PET_SEASON_OVERRIDE = {k: int(v) for k, v in (_CFG_PETS.get("season_override") or {}).items()
                        if not k.startswith("_")}

# Drift check: warn when a NEW pet ENTM exists that isn't mapped above.
# Pets need a manual FURN→ENTM pair (regex suffix matching is unreliable for
# spawn furniture), so new pets are flagged here instead of auto-added.
_known_pet_entms = set(SPAWN_FURN_TO_ENTM.values())
for _e in entm_rows:
    _ed = _e.get("EDID", "")
    if (re.search(r"ENTM_CAMP_CAMPPets_", _ed, re.I)
            and not re.search(r"Furniture|Apparel|Emote", _ed, re.I)
            and not is_cut(_ed)
            and _e["FormID"] not in _known_pet_entms):
        # Auto-pair (Duchess, 6 Dec 2026: new pets must show on live/PTS
        # without a hand edit). The store ENTM and its spawn bed/house share a
        # name: ATX_ENTM_CAMP_CAMPPets_Dog_PlottHound ->
        # ATX_CAMPPets_SpawnFurniture_Dog_PlottHound. Exact match first, then
        # a single FURN that starts with that name (…_MongrelDogHouse style).
        _want = re.sub(r"ENTM_CAMP_", "", _ed, flags=re.I)
        _want = re.sub(r"CAMPPets_", "CAMPPets_SpawnFurniture_", _want, count=1, flags=re.I).lower()
        _cands = [r for r in furn_rows if r.get("FURN_EDID", "").lower() == _want]
        if not _cands:
            _cands = [r for r in furn_rows if r.get("FURN_EDID", "").lower().startswith(_want)]
        if len(_cands) == 1 and _cands[0].get("FURN_FormID") not in SPAWN_FURN_TO_ENTM:
            SPAWN_FURN_TO_ENTM[_cands[0]["FURN_FormID"]] = _e["FormID"]
            print(f"  [auto] new pet paired: {_e['FormID']} {_ed} -> "
                  f"{_cands[0]['FURN_FormID']} {_cands[0].get('FURN_EDID','')}")
        else:
            print(f"  [WARN] NEW pet not in SPAWN_FURN_TO_ENTM: {_e['FormID']} {_ed} "
                  f"— add the spawn FURN→ENTM pair ({len(_cands)} name matches)")

# ---------------------------------------------------------------------------
# Authoritative ENTM ID list for pet idle furniture.
# Source: KYWD ATX_Entitlement_Filter_Store_CAMP_Pet_Furniture (008538E5)
# plus RadHog-specific items confirmed from ENTM export.
# Switched to ENTM-first approach (same pattern as pet apparel) because
# some items lack or have inconsistent FURN EDID IdleFurniture patterns.
# ---------------------------------------------------------------------------
# AUTO-DISCOVERY: every pet idle-furniture storefront record matches
# CAMPPets_(Idle)Furniture in its ENTM EDID. New items appear automatically;
# unknown animal types log a [WARN] (add to PET_FURNITURE_ANIMAL below).
PET_FURNITURE_ENTM_IDS = sorted({
    _e["FormID"] for _e in entm_rows
    if re.search(r"CAMPPets_(Idle)?Furniture", _e.get("EDID", ""), re.I)
    and not is_cut(_e.get("EDID", ""))
})

# Animal type for each furniture ENTM (for grouping on page)
PET_FURNITURE_ANIMAL = _CFG_PETS["pet_furniture_animal"]


def _placeholder_pet_furniture():
    """ENTM FormIDs of pet furniture Bethesda never finished: the placed FURN
    uses the same model as an older pet furniture item AND no store picture has
    ever been uploaded for it (Knick Knack Table is built with the Cat Tree's
    model and the game has no picture of it). The picture test keeps a real
    recolour, which also shares a model, on the page. Placeholders go to Cut
    Content and come back by themselves once the item is finished (Duchess,
    20 Dec 2026)."""
    path = tsv_source.newest("STATNAMES_Export_*.tsv", required=False)
    if not path:
        return set()
    by_model = {}
    for r in load_tsv(path):
        if (r.get("Sig") == "FURN" and r.get("Model")
                and re.search(r"CAMPPets_(Idle)?Furniture", r.get("EDID", ""), re.I)
                and not is_cut(r.get("EDID", ""))):
            by_model.setdefault(r["Model"].replace("\\", "/").lower(), []).append(
                (r["FormID"].upper(), r["EDID"]))
    copies = {re.sub(r"^.*_", "", ed).lower()
              for rows in by_model.values() if len(rows) > 1
              for _, ed in sorted(rows)[1:]}
    return {e["FormID"] for e in entm_rows
            if e.get("FormID") in PET_FURNITURE_ENTM_IDS
            and _server_key(os.path.splitext(e.get("ETDI", ""))[0]) not in SERVER_FILES
            and re.sub(r"^.*_", "", e.get("EDID", "")).lower() in copies}


# ---------------------------------------------------------------------------
# PET DETAILS (CAMP Pets page "Pet Details" sub-expand)
# ---------------------------------------------------------------------------
# Every CAMP pet has an NPC_ actor (CAMPPets_Actor_*) that the bed / dog house
# spawns. The actor's perks are its stats: each perk lists the actors that
# carry it in its ReferencedBy list, so we read which perks point at which
# actor rather than typing the stats in. Numbers (poison multiplier, heal text)
# come from the PERK / PERKEP exports so a patch that changes them flows
# through on the next build.
#
# Pet Prowess is left out on purpose: on these actors it is the World Pets
# levelling upgrade (ranks unlock with Pet Level), not a fixed stat.

def _optional_tsv(env, pattern, fallback):
    try:
        return _resolve_tsv(env, pattern, fallback)
    except FileNotFoundError:
        return None

_PD_NPC_PATH    = _optional_tsv("NPC_TSV",    "NPC_Export_*.tsv",    "NPC_Export.tsv")
_PD_PERKEP_PATH = _optional_tsv("PERKEP_TSV", "PERKEP_Export_*.tsv", "PERKEP_Export.tsv")


def _pd_load_npcs():
    """CAMP pet actors (no debug / placeholder copies)."""
    if not _PD_NPC_PATH or not str(_PD_NPC_PATH).endswith(".tsv") \
            or re.search(r"_(PRPS|Refs)\.tsv$", str(_PD_NPC_PATH)):
        # _resolve_tsv's glob also matches the _PRPS / _Refs files; pick the
        # newest plain NPC export by hand.
        cands = [p for p in glob.glob(os.path.join(os.path.dirname(str(_PD_NPC_PATH or COBJ_PATH)),
                                                   "NPC_Export_*.tsv"))
                 if not re.search(r"_(PRPS|Refs)\.tsv$", p)]
        if not cands:
            return []
        path = max(cands, key=_tsv_date_key)
    else:
        path = _PD_NPC_PATH
    out = []
    for r in load_tsv(path):
        e = r.get("EDID", "")
        if "CAMPPets_Actor" not in e or "Debug" in e or e.lower().startswith("zzz"):
            continue
        if (r.get("FULL") or "").strip() in ("", "TBD"):
            continue
        out.append(r)
    return out


def _pd_perk_refs(actor_edids):
    """{actor EDID: [perk EDID, ...]} from the PERK export's ReferencedBy list,
    plus {perk EDID: (FULL, DESC)}."""
    by_actor, names = {e: [] for e in actor_edids}, {}
    if not PERK_PATH:
        return by_actor, names
    csv.field_size_limit(10 ** 9)
    with open(PERK_PATH, encoding="utf-8", errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter="\t")
        hdr = next(rd)
        ix = {h: i for i, h in enumerate(hdr)}
        ie, ifl, idc, irf = ix["PERK_EDID"], ix.get("FULL"), ix.get("DESC"), ix.get("Refs_Flat")
        for row in rd:
            if irf is None or irf >= len(row):
                continue
            refs = row[irf]
            if "CAMPPets_Actor" not in refs:
                continue
            pe = row[ie].strip()
            names[pe] = (row[ifl].strip() if ifl is not None else "",
                         row[idc].strip() if idc is not None else "")
            for a in actor_edids:
                if f":{a}:NPC_" in refs and pe not in by_actor[a]:
                    by_actor[a].append(pe)
    return by_actor, names


def _pd_perk_values():
    """{perk EDID: [(entry point, function, value), ...]} from PERKEP."""
    out = {}
    if not _PD_PERKEP_PATH:
        return out
    for r in load_tsv(_PD_PERKEP_PATH):
        try:
            v = float(r.get("Value") or "")
        except ValueError:
            v = None
        out.setdefault(r.get("PERK_EDID", ""), []).append(
            (r.get("EntryPoint", ""), r.get("Function", ""), v))
    return out


def _pd_fmt(n):
    return (f"{n:.2f}".rstrip("0").rstrip(".")) if n is not None else ""


def _pd_stat_line(perk, names, values):
    """One plain-English line for a perk, or "" to skip it."""
    full, desc = names.get(perk, ("", ""))
    eps = values.get(perk, [])
    if perk == "ImmuneToRadiation":
        return "Immune to Radiation"
    if perk == "crNoFallDamage":
        return "Takes no fall damage"
    if perk.endswith("_ResistantToPoison"):
        v = next((x[2] for x in eps if "Incoming Weapon Damage" in x[0] and x[2] is not None), None)
        if v is not None and v < 1:
            return f"Takes {_pd_fmt((1 - v) * 100)}% less poison damage"
        return "Resistant to Poison"
    if perk.endswith("_PetProwess"):
        return ""
    if desc:
        # e.g. Pet Healing Perk: "World Pets Heal 5x faster" -> heals from Stimpaks
        d = re.sub(r"^World Pets\s+", "", desc).strip()
        d = d[:1].upper() + d[1:]
        if "Healing" in perk:
            d = d.replace("Heal ", "Heals ") + " (Stimpaks)"
        return d
    return full


_PD_ACTORS = _pd_load_npcs()
_PD_PERKS_BY_ACTOR, _PD_PERK_NAMES = _pd_perk_refs([a["EDID"] for a in _PD_ACTORS])
_PD_PERK_VALUES = _pd_perk_values()

# ---------------------------------------------------------------------------
# PET LEGENDARY GIFTS (Pets > Pet Legendary Gifts page + the CAMP Pets stat)
# ---------------------------------------------------------------------------
# Every pet actor (CAMP and World Pets use the same CAMPPets_Actor_* records
# and CAMPPets:PetActorScript) has ItemToGiftPlayer = its species' list
# CAMPPets_LL_PetTreasurePlayerGift_<Species>01. That list is First Match
# (LVLF bit 6): Rank3 if GetRandomPercent <= 10, else Rank2 if <= 20, else
# Rank1 — a fresh roll per entry (drop-rate-engine 3f). Each Rank list is a
# pick-one of ranged weapon / melee weapon / armour. The countdown is the
# GLOB CAMPPets_PetGiftInveral (sic) in seconds.

# Every pet's gift list is found by name (CAMPPets_LL_PetTreasurePlayerGift_<Species>NN,
# zzz_ lists skipped), so a new species' list shows up without a code change. This
# order is only for display; any other species goes after it, A-Z.
_PG_GIFT_RE = re.compile(r"^CAMPPets_LL_PetTreasurePlayerGift_([A-Za-z]+?)\d*$")
_PG_SPECIES_ORDER = ["Cat", "Dog", "Radhog", "Deathclaw"]
# Friendly names for the gift item kinds (LegendaryItems_<part>_RankN). Any other kind
# (e.g. power armour, if it's ever added) gets a name made from its EDID.
_PG_LGDI_LABEL = [("Weapons_Ranged", "Ranged Weapon", "ranged"), ("Weapons_Melee", "Melee Weapon", "melee"),
                  ("Armor", "Armour", "armour")]


def _pg_kind(ref):
    """(label, key) for a gift item ref like '00417C44:LegendaryItems_Weapons_Ranged_Rank3:LGDI'."""
    edid = ref.split(":")[1] if ":" in ref else ref
    for frag, lab, key in _PG_LGDI_LABEL:
        if frag in edid and not ("Armor" == frag and "PowerArmor" in edid):
            return lab, key
    core = re.sub(r"^LegendaryItems_|_Rank\d+$", "", edid).replace("Weapons_", "")
    lab = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", core).replace("_", " ").strip() or edid
    return lab, re.sub(r"[^a-z0-9]+", "-", lab.lower()).strip("-")


def _pg_flag(flags, bit):
    f = str(flags or "")
    return len(f) > bit and f[bit] == "1"


def build_pet_gifts():
    list_path = _optional_tsv("LVLI_LIST_TSV", "LVLI_Export_*_LVLI_List.tsv", "LVLI_Export_LVLI_List.tsv")
    ent_path  = _optional_tsv("LVLI_ENTRIES_TSV", "LVLI_Export_*_LVLI_Entries.tsv", "LVLI_Export_LVLI_Entries.tsv")
    if not list_path or not ent_path:
        return {}
    lists = {r.get("LVLI_EDID", ""): r for r in load_tsv(list_path)}
    ents = {}
    for r in load_tsv(ent_path):
        ents.setdefault(r.get("LVLI_EDID", ""), []).append(r)

    glob_secs = None
    for g in glob_rows:
        if (g.get("EDID") or "") == "CAMPPets_PetGiftInveral":
            try:
                glob_secs = float(g.get("FLTV") or g.get("Value") or "")
            except ValueError:
                pass

    def grp(row):
        """The entry's GetRandomPercent gate (0-1), operator-aware, or None if it has none."""
        conds = " ".join(v for k, v in row.items() if k and k.startswith("Cond") and v)
        if "GetRandomPercent" not in conds:
            return None
        import rng76
        return rng76.parse_randompercent_multiplier(conds)

    found = []
    for e in lists:
        m = _PG_GIFT_RE.match(e or "")
        if m:
            sp = m.group(1)[:1].upper() + m.group(1)[1:].lower()
            found.append((sp, e))
    found.sort(key=lambda x: (_PG_SPECIES_ORDER.index(x[0]) if x[0] in _PG_SPECIES_ORDER else 99, x[0], x[1]))

    species, tiers, first = [], None, None
    for sp, edid in found:
        lst = lists.get(edid)
        rows = sorted(ents.get(edid, []), key=lambda r: int(r.get("EntryIndex") or 0))
        if not lst or not rows:
            continue
        species.append({"species": sp, "edid": edid, "formId": lst.get("LVLI_FormID", "")})
        if tiers is not None:
            continue
        first = _pg_flag(lst.get("LVLF_Flags"), 6)
        tiers, left = [], 1.0
        for r in rows:
            sub = (r.get("LVLO_Reference") or "").split(":")
            sub_edid = sub[1] if len(sub) > 1 else ""
            c = grp(r) if first else None
            check = c if c is not None else 1.0
            chance = check * left
            left *= (1 - check)
            m = re.search(r"Rank(\d+)", sub_edid)
            rank = int(m.group(1)) if m else None
            sub_rows = ents.get(sub_edid, [])
            kinds = []
            for sr in sub_rows:
                ref = sr.get("LVLO_Reference", "")
                lab, key = _pg_kind(ref)
                kinds.append({"label": lab, "key": key, "ref": ref})
            n = len(kinds) or 1
            for k in kinds:
                k["chance"] = round(chance / n, 6)
            tiers.append({"rank": rank, "check": c, "chance": round(chance, 6),
                          "list": sub_edid, "items": kinds})
    if not species:
        return {}
    return {
        "intervalSeconds": glob_secs,
        "intervalGlobal":  "CAMPPets_PetGiftInveral",
        "firstMatch":      bool(first),
        "tiers":           tiers or [],
        "species":         species,
        "mods":            _pg_gift_mods(tiers or []),
    }


def _pg_gift_mods(tiers):
    """Every legendary effect a pet gift can roll, by star, read from the game files.

    Each gift item is an LGDI record (LegendaryItems_<Weapons_Ranged|Weapons_Melee|Armor>_RankN).
    Its star slots point at modcol pools (LGDI_Export_*_Mods.tsv, ModPool_Refs); every OMOD in
    a pool can roll on that star. Weapon pools are shared by ranged and melee, so _Guns_/_Ranged
    mods only count for ranged and _Melee_ mods only for melee (same rule as
    build_legendary_mod_drop_chances_json.weapon_compat). Names come from the OMOD export, effect
    text from dist/legendary_mods.json when it has the mod.
    """
    mods_path = _optional_tsv("LGDI_MODS_TSV", "LGDI_Export_*_Mods.tsv", "LGDI_Export_Mods.tsv")
    try:
        omod_path = _resolve_tsv("OMOD_TSV", "OMOD_Export_*.tsv", "OMOD_Export.tsv",
                                 exclude_suffix="_Properties.tsv")
    except FileNotFoundError:
        omod_path = None
    if not mods_path:
        return []
    names = {}
    if omod_path:
        for r in load_tsv(omod_path):
            names[(r.get("OMOD_FormID") or "").upper()] = (r.get("FULL") or "").strip()
    effects = {}
    lm = Path(__file__).resolve().parent.parent / "dist" / "legendary_mods.json"
    if lm.exists():
        try:
            for grp in json.load(open(lm, encoding="utf-8")).get("groups", []):
                for m in grp.get("mods", []):
                    effects[(m.get("formid") or "").upper()] = m.get("effect") or ""
        except (ValueError, OSError):
            pass
    pools = {}
    for r in load_tsv(mods_path):
        pools.setdefault(r.get("LGDI_EDID", ""), []).append(r)

    stars = {}   # star -> name -> entry
    for t in tiers:
        for it in t.get("items", []):
            parts = (it.get("ref") or "").split(":")
            lgdi = parts[1] if len(parts) > 1 else ""
            kind = it.get("key") or _pg_kind(it.get("ref") or "")[1]
            for row in sorted(pools.get(lgdi, []), key=lambda r: int(r.get("ModIndex") or 0)):
                star = int(row.get("ModIndex") or 0) + 1
                pool_id = (row.get("OMOD_FormID") or "").upper()
                for ref in (row.get("ModPool_Refs") or "").split(" | "):
                    m = re.match(r"(.+?) \[OMOD:([0-9A-Fa-f]{8})\]$", ref.strip())
                    if not m:
                        continue
                    edid, fid = m.group(1).strip().strip('"'), m.group(2).upper()
                    if fid == pool_id or edid.lower().startswith(("modcol_", "zzz")):
                        continue
                    if kind == "ranged" and "_Melee_" in edid:
                        continue
                    if kind == "melee" and ("_Guns_" in edid or "_Ranged" in edid):
                        continue
                    name = names.get(fid) or edid
                    e = stars.setdefault(star, {}).setdefault(name, {
                        "name": name, "effect": effects.get(fid, ""), "ids": [], "on": [],
                        "ranged": False, "melee": False, "armour": False})
                    if fid not in [x["formId"] for x in e["ids"]]:
                        e["ids"].append({"formId": fid, "edid": edid})
                    if not e["effect"]:
                        e["effect"] = effects.get(fid, "")
                    e[kind] = True
                    if kind not in e["on"]:
                        e["on"].append(kind)
    return [{"star": st, "mods": sorted(stars[st].values(), key=lambda x: x["name"].lower())}
            for st in sorted(stars)]


PET_GIFTS = build_pet_gifts()


_PD_FURN_TYPES = [            # (FURN keyword fragment / name ending, label)
    ("Doghouse", "Dog House"), ("_House", "Dog House"),
    ("Deathclaw", "Cage"),      ("Cage", "Cage"),
    ("_Bed", "Bed"),
]

_PD_GENERATES_RE = re.compile(r"\s*(Generates [^.]*?Legendary Items?)\.?\s*$", re.I)


def _pd_actor_for(display_name):
    """Match the pet's store name to its actor: exact name first, else the
    longest actor name inside the store name (Gruyere Radhog / Gruyere)."""
    dn = display_name.strip().lower()
    def rank(a):
        e = a["EDID"]
        return (0 if "template" in e.lower() else 1, len(a.get("FULL", "")))
    exact = [a for a in _PD_ACTORS if a.get("FULL", "").strip().lower() == dn]
    if exact:
        return max(exact, key=rank)
    inside = [a for a in _PD_ACTORS
              if a.get("FULL", "").strip().lower() in dn or dn in a.get("FULL", "").strip().lower()]
    def rank2(a):
        return (dn.startswith(a.get("FULL", "").strip().lower()),) + rank(a)
    return max(inside, key=rank2) if inside else None


def pet_details(display_name, animal, desc, furn_row, home_name, home_img):
    """Returns (description without the legendary line, details dict)."""
    stats = []
    # The store text on some pets ends "Generates 1, 2, or 3 Star Legendary
    # Items"; that is a stat, so it comes out of the description. The stat
    # line itself comes from the gift list, which every pet has.
    m = _PD_GENERATES_RE.search(desc or "")
    if m:
        desc = desc[:m.start()].rstrip()
    if PET_GIFTS.get("tiers"):
        ranks = sorted(t["rank"] for t in PET_GIFTS["tiers"] if t.get("rank"))
        stars = ", ".join(f"{r}★" for r in ranks[:-1]) + f" or {ranks[-1]}★" if len(ranks) > 1 else f"{ranks[0]}★"
        secs = PET_GIFTS.get("intervalSeconds")
        every = f" every {_pd_fmt(secs / 3600)} hours" if secs else ""
        stats.append(f"Gives you a {stars} Legendary Item{every}")
    actor = _pd_actor_for(display_name)
    if actor:
        for p in _PD_PERKS_BY_ACTOR.get(actor["EDID"], []):
            line = _pd_stat_line(p, _PD_PERK_NAMES, _PD_PERK_VALUES)
            if line and line not in stats:
                stats.append(line)

    kws = " ".join(v for k, v in (furn_row or {}).items() if k.startswith("KW_"))
    ftype = ""
    for frag, label in _PD_FURN_TYPES:
        if frag.lower() in kws.lower() or home_name.lower().endswith(frag.strip("_").lower()):
            ftype = label
            break

    details = {
        "type":           (actor.get("SHRT") if actor else "") or animal.title(),
        "stats":          stats,
        "furniture":      home_name,
        "furnitureType":  ftype,
        "furnitureImage": home_img,
        "actorEdid":      actor["EDID"] if actor else "",
        "actorFormId":    actor["FormID"] if actor else "",
        "perks":          _PD_PERKS_BY_ACTOR.get(actor["EDID"], []) if actor else [],
    }
    return desc, details


# Which store carousel frame (_c1/_c2/_c3) shows each pet WITH its furniture.
# Key = the frame file stem without _cN. 0 = no frame shows the furniture, so
# the pet uses <stem>_furniture.avif (transparent render of its bed/house). Picked by eye from the frames, 6 Dec 2026.
PET_FURNITURE_FRAMES = {
    "atx_camp_camppets_dog_blackgermanshepherd": 2,
    "score_s19_camp_camppets_cat_blackcat": 1,
    "atx_camp_camppets_dog_cyber": 1,
    "score_s25_camp_camppets_cat_cypruscat": 2,
    "atx_camp_camppets_deathclaw_dc": 1,
    "atx_camp_camppets_cat_farm": 2,
    "atx_camp_camppets_dog_germanshepard": 2,
    "score_s24_camp_camppets_cat_glowingcat": 1,
    "score_s25_camp_camppets_dog_glowingdog": 1,
    "score_s25_camp_camppets_radhog_glowinghog": 1,
    "atx_camp_camppets_dog_goodboy": 2,
    "atx_camp_camppets_cat_greytabby": 2,
    "atx_camp_camppets_radhog_gruyere": 0,
    "atx_camp_camppets_dog_huntingdog": 0,
    "score_s23_camp_camppets_lykoi": 1,
    "atx_camp_camppets_dog_mongrel": 2,
    "atx_camp_camppets_cat_mrpebbles": 0,
    "atx_camp_camppets_radhog_standard": 1,
    "score_s22_camp_camppets_cat_vaulttec_ragdoll": 3,
    "atx_camp_camppets_dog_robopawps": 2,
    "atx_camp_camppets_cat_robopaw": 1,
    "atx_camp_camppets_dog_robopaw": 0,
    "atx_camp_camppets_radhog_rooter": 0,
    "atx_camp_camppets_dog_rottweiler": 2,
    "score_s22_camp_camppets_dog_sablegermanshepherd": 3,
    "atx_camp_camppets_cat_sphynx": 2,
    "score_s19_camp_camppets_dog_whitegermanshepherd": 1,
    "atx_camp_camppets_cat_wild": 0,
    # December 2026 pets
    "atx_camp_camppets_dog_plotthound": 1,
    "atx_camp_camppets_cat_siamese": 1,
    "atx_camp_camppets_radhog_hampshire": 2,
    "atx_camp_camppets_dog_husky": 2,
    "atx_camp_camppets_dog_robopawfreestates": 1,
    "score_s27_camp_camppets_radhog_bloodhog": 1,
    "score_s27_camp_camppets_dog_vt_robopaw": 1,
    "score_s27_camp_camppets_cat_vt_robopaw": 2,
}


def pet_furniture_frame(carousel):
    """The one carousel frame showing the pet's furniture, or "" if none.
    A brand-new pet not in PET_FURNITURE_FRAMES yet keeps its first frame
    (so it still shows a photo) until someone picks the right one."""
    import os as _os
    first = ""
    for u in carousel or []:
        stem = _os.path.splitext(u.rsplit("/", 1)[-1])[0].lower()
        m = re.match(r"(.+)_c(\d)$", stem)
        if not m:
            continue
        want = PET_FURNITURE_FRAMES.get(m.group(1))
        if want is None:
            if not first:
                print(f"  ! new pet — pick its furniture frame in PET_FURNITURE_FRAMES: {m.group(1)} (using {stem} for now)")
                first = u
            continue
        if want == 0:
            # No store frame shows the furniture: use the transparent picture
            # of the bed/house rendered from the game model (Duchess, 6 Dec
            # 2026), saved next to the frames as <stem>_furniture.avif.
            return u.rsplit("/", 1)[0] + "/" + m.group(1) + "_furniture.avif"
        if int(m.group(2)) == want:
            return u
    return first


def build_pets():
    items = []
    for furn_id, entm_id in SPAWN_FURN_TO_ENTM.items():
        # Look up FURN record
        furn     = next((r for r in furn_rows if r.get("FURN_FormID") == furn_id), {})
        furn_edid = furn.get("FURN_EDID", "")
        furn_full = furn.get("FURN_FULL", "")
        xalg      = furn.get("XALG_Flags", "")
        source    = xalg_to_source(xalg) or "Atom Shop"
        animal    = animal_from_edid(furn_edid or entm_id)

        # Look up ENTM record
        entm      = entm_by_id.get(entm_id, {})
        desc      = clean_desc(entm.get("DESC", ""))
        entm_full = entm.get("FULL", "").strip()
        carousel  = ecil_images(entm, "pets") if entm else []

        # Use ETDI for primary pet image, second carousel image for bed/home
        _etdi    = entm.get("ETDI", "").strip() if entm else ""
        pet_img  = main_image(_etdi, "pets", carousel, entm.get("EDID") if entm else "")
        # Duchess, 6 Dec 2026: a pet keeps ONLY its transparent main + ONE
        # photo that shows its furniture (bed / house). Other frames dropped.
        _furn_frame = pet_furniture_frame(carousel)
        carousel = [_furn_frame] if _furn_frame else []
        home_img = _furn_frame

        # Season number: check FURN EDID first, then ENTM EDID
        season_m   = re.match(r"SCORE_S(\d+)_", furn_edid or entm.get("EDID", ""), re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None
        if season_num is None and entm_id in _PET_SEASON_OVERRIDE:
            season_num = _PET_SEASON_OVERRIDE[entm_id]

        if season_num:
            source = "Scoreboard"
            how    = scoreboard_how(season_num)
        else:
            if is_fallout1st(furn, entm):
                source = "Fallout 1st"
            how    = ATX_F1_HOW if source == "Fallout 1st" else ATX_HOW
            # A limited-time free offer is server-side, so it can't be read from
            # the files: data/camp/pets.json "atom_shop_override".
            how    = _CFG_PETS.get("atom_shop_override", {}).get(entm_id) or how

        # Build Information + Crafting Requirements. Limits come from the
        # CAMPPets_WorkshopCount / _CAMP globals (1 pet per camp and per
        # workshop); power and CAMP budget cost from the bed/house FURN.
        _pet_build_info = camp_build_block(furn_id, "CAMPPets_WorkshopCount")
        _pet_craft      = (pet_build_list_craft(furn_id, entm_id)
                           or craft_array_for(furn_id, entm_id, edid_hint=furn_edid))

        # Pet Details sub-expand: the store's "Generates 1, 2, or 3 Star
        # Legendary Items" line moves out of the description into the stats.
        desc, _pet_details = pet_details(entm_full or furn_full or furn_edid,
                                         animal, desc, furn, furn_full, home_img)

        items.append({
            "formId":        furn_id,
            "entmFormId":    entm_id,
            "edid":          furn_edid,
            "displayName":   entm_full or furn_full or furn_edid,
            "homeName":      furn_full,
            "description":   desc,
            "animalType":    animal,
            "obtainSource":  source,
            "howToObtain":   how,
            "dropRate":      "N/A",
            "seasonNumber":  season_num,
            "tradeable":     False,
            "planName":      "",
            "obtainRoutes":  simple_obtain_routes(
                                 season_num=season_num,
                                 atom_shop=(season_num is None),
                                 tradeable=False,
                                 fallout1st=(source == "Fallout 1st"),
                                 entm_id=entm_id,
                                 atom_how=_CFG_PETS.get("atom_shop_override", {}).get(entm_id, "")),
            "imageUrl":      pet_img,
            "homeImageUrl":  home_img,
            "imageCarousel": carousel,
            "xalgFlags":     xalg,
            "buildInfo":     _pet_build_info,
            "craftingRequirements": _pet_craft,
            "craftingFree":  (not _pet_craft) and pet_build_list_free(furn_id, entm_id),
            "cutContent":    is_cut(furn_edid),
            "petDetails":    _pet_details,
        })

    items.sort(key=lambda x: x["displayName"])
    return {"items": items, "petGifts": PET_GIFTS}


# ---------------------------------------------------------------------------
# PET FURNITURE
# ---------------------------------------------------------------------------
# Idle furniture items. Sourced from PET_FURNITURE_ENTM_IDS hardcoded list
# (derived from KYWD ATX_Entitlement_Filter_Store_CAMP_Pet_Furniture + RadHog extras).
# Uses ENTM-first approach (same as pet apparel) for reliable lookup.

def pet_build_list_craft(*form_ids) -> list:
    """Components for a CAMP pet house / pet furniture item, read from the
    shared build-list recipe (FURN or ENTM -> its ATX_workshop_LL_CAMPPets_*
    list -> the COBJ whose CNAM is that list -> FVPA). [] when the item is in
    no list or the list's recipe has no components; callers then fall back to
    craft_array_for(). The lookup tables are filled in the LVLI-entries pass
    further down the file, which runs at import time before any builder."""
    for fid in form_ids:
        fid = (fid or "").strip().upper()
        lid = _PET_LIST_BY_FURN.get(fid) or _PET_LIST_BY_ENTM.get(fid)
        if lid:
            arr = fvpa_to_array(cobj_fvpa_by_cnam.get(lid, ""))
            if arr:
                return arr
    return []


def pet_build_list_free(*form_ids) -> bool:
    """True when the item's build list HAS a recipe COBJ but that recipe lists
    no components — i.e. the game files say it costs nothing to build (every
    pet house, Oct 2026 export). False when no recipe was found at all, so the
    page never claims "free" off missing data."""
    for fid in form_ids:
        fid = (fid or "").strip().upper()
        lid = _PET_LIST_BY_FURN.get(fid) or _PET_LIST_BY_ENTM.get(fid)
        if lid and cobj_by_cnam.get(lid) and not cobj_fvpa_by_cnam.get(lid):
            return True
    return False


def build_pet_furniture():
    items = []
    placeholders = _placeholder_pet_furniture()
    for entm_id in PET_FURNITURE_ENTM_IDS:
        entm = entm_by_id.get(entm_id, {})
        if not entm:
            continue

        edid      = entm.get("EDID", "")
        desc      = clean_desc(entm.get("DESC", ""))
        display   = entm.get("FULL", "")
        xalg      = entm.get("XALG", "")
        source    = xalg_to_source(xalg) or "Atom Shop"
        animal    = PET_FURNITURE_ANIMAL.get(entm_id, animal_from_edid(edid))
        carousel  = ecil_images(entm, "pet-furniture")

        # Use ETDI for primary image (icon), ECIL for carousel
        _etdi = entm.get("ETDI", "").strip()
        img   = main_image(_etdi, "pet-furniture", carousel, entm.get("EDID") if entm else "")

        season_m   = re.match(r"SCORE_S(\d+)_", edid, re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None
        if season_num:
            source = "Scoreboard"
            how    = scoreboard_how(season_num)
        else:
            how    = ATX_HOW

        items.append({
            "formId":        entm_id,
            "entmFormId":    entm_id,
            "edid":          edid,
            "displayName":   display,
            "description":   desc,
            "animalType":    animal,
            "obtainSource":  source,
            "howToObtain":   how,
            "dropRate":      "N/A",
            "seasonNumber":  season_num,
            "tradeable":     False,
            "planName":      "",
            "obtainRoutes":  simple_obtain_routes(
                                 season_num=season_num,
                                 atom_shop=(season_num is None),
                                 tradeable=False,
                                 entm_id=entm_id),
            "imageUrl":      img,
            # Pet furniture keeps ONLY the main transparent tile — no gallery
            # (_c1/_c2 scene shots). Duchess, 6 Dec 2026.
            "imageCarousel": [],
            "xalgFlags":     xalg,
            # No build rows: these records are ENTM-led (no FURN FormID, so no
            # PowerRequired / WorkshopBudgetObjectMultiplier to read), and the
            # only candidate limit global — PETS_WorkshopCount_CampObjects = 4
            # — carries neither a _CAMP nor a _Workshop suffix, so there is no
            # way to tell which cap it is. Printing it under a guessed label
            # would be worse than leaving the block out. If a suffixed global
            # ever ships, pass its token to camp_build_block here.
            "buildInfo":     "",
            "craftingRequirements": (pet_build_list_craft(entm_id)
                                     or craft_array_for(entm_id, edid_hint=edid)),
            "cutContent":    is_cut(edid) or entm_id in placeholders,
        })
        if entm_id in placeholders:
            print(f"  [cut] pet furniture {display}: still on another item's model, kept off the page")

    items.sort(key=lambda x: x["displayName"])
    return {"items": items}


# ---------------------------------------------------------------------------
# PET APPAREL
# ---------------------------------------------------------------------------
# 9 COBJ items crafted at Armor Workbench

# GENERATIVE (1 Dec 2026): membership is Bethesda's own recipe tag, not a list
# of storefront records. Every pet clothing recipe is a COBJ crafted at the
# Armor Workbench under the CAMP PETS CLOTHING filter (FNAM keyword
# RecipeFilter_Armor_CAMPPets). That catches Atom Shop and Scoreboard pieces
# AND the World Pets "Pet Progression" rewards, which have no ENTM_Apparel_
# storefront record (their ENTMs are WorldPets_ENTM_<Species>_COSM_*), so the
# old ENTM-EDID discovery never saw them.
#
#   COBJ (recipe filter)  -> ARMO (CNAM)      the item, its components (FVPA)
#   ENTM.ReferencedBy     -> that COBJ        storefront name / tile / XALG
#   ENTM.ReferencedBy     -> GMRW             a Pet Progression reward
#   GMRW / COBJ GNAM slot -> world_pet_types  the pet level that unlocks it
#
# An ENTM_Apparel_CAMPPets_ storefront record with no recipe in the export is
# still listed (old behaviour), so nothing that was on the page drops off.
PET_APPAREL_RECIPE_KW = "RecipeFilter_Armor_CAMPPets"
PET_APPAREL_ANIMAL = _CFG_PETS["pet_apparel_animal"]
_PET_SPECIES = {"cat": "Cat", "dog": "Dog", "radhog": "Radhog", "deathclaw": "Deathclaw"}
_PET_LEVEL_SLOT_RE = re.compile(r"PetLevelling_([A-Za-z]+)_(COS_PetEquipment\d+)", re.I)


def _pet_reward_levels():
    """World Pets reward track for this channel, from world_pet_types.json in
    OUT_DIR (built from PGTR/FLST/GMRW — see build_world_pet_types_json.py).
    Returns ({gmrw or ENTM edid lower: (species, level)},
             {(species, slot lower): level}). Empty when the channel's game
    files carry no World Pets tracks yet; callers then print the route
    without a level rather than guessing one."""
    by_edid, by_slot = {}, {}
    try:
        with open(OUT_DIR / "world_pet_types.json", encoding="utf-8") as fh:
            track = (json.load(fh).get("rewardTrack") or {}).get("species") or {}
    except (OSError, ValueError):
        return by_edid, by_slot
    for sp, rows in track.items():
        for r in rows or []:
            lvl = r.get("level")
            if not isinstance(lvl, int):
                continue
            for k in (r.get("gmrw"), r.get("entitlement")):
                if k:
                    by_edid[str(k).lower()] = (sp, lvl)
            if r.get("slot"):
                by_slot[(sp, str(r["slot"]).lower())] = lvl
    return by_edid, by_slot


def _pet_progression_line(species, level):
    sp = _PET_SPECIES.get(species, species.title() if species else "")
    pet = f"your {sp} pet" if sp else "your pet"
    if level:
        return (f"Pet Progression reward: reach level {level} with {pet}, then claim it "
                f"in the Pip-Boy PETS menu. The recipe unlocks at the Armor Workbench.")
    return (f"Pet Progression reward for {pet}, claimed in the Pip-Boy PETS menu. "
            f"The recipe unlocks at the Armor Workbench.")


def build_pet_apparel():
    by_edid, by_slot = _pet_reward_levels()

    # ENTM -> COBJ / GMRW links (ENTM.ReferencedBy). Cut ENTMs are skipped, so
    # zzzATX_ENTM_..._DCPlating3/4 give way to the live WorldPets_ENTM_ record
    # that points at the same recipe.
    entm_by_cobj, gmrw_by_entm = {}, {}
    for e in entm_rows:
        if is_cut(e.get("EDID", "")):
            continue
        for fid, ed, sig in _FC_REF_RE.findall(e.get("ReferencedBy") or ""):
            if sig == "COBJ":
                entm_by_cobj.setdefault(fid.upper(), e)
            elif sig == "GMRW":
                gmrw_by_entm.setdefault(e["FormID"].upper(), ed)

    # HIDE_ recipes are skipped too: Bethesda has them switched off and they have
    # no ENTM, so no picture exists. Four Ultracite ones (PTS, 18 Dec 2026) took
    # imageUrl coverage under the 90% floor and failed the whole PTS build. They
    # come back on their own once Bethesda drops the HIDE_ prefix.
    recipes = [c for c in cobj_rows
               if PET_APPAREL_RECIPE_KW.lower() in (c.get("FNAM_Keywords") or "").lower()
               and not (c.get("COBJ_EDID") or "").strip().upper().startswith("HIDE_")
               and not is_cut(c.get("COBJ_EDID", ""))
               and not is_cut(c.get("CNAM_EDID", ""))]

    # Fallback link by name when an ENTM's ReferencedBy misses its recipe
    # (Ochre Plating, Oct 2026): ATX_co_Clothes_CAMPPets_X <-> ATX_ENTM_Apparel_CAMPPets_X.
    def _appr_key(edid, marker):
        m = re.match(r"^(.*?)" + marker + r"(.+)$", edid or "", re.I)
        return (re.sub(r"_?(?:ENTM|co)$", "", m.group(1), flags=re.I).lower(), m.group(2).lower()) if m else None
    entm_by_key = {}
    for e in entm_rows:
        if not is_cut(e.get("EDID", "")):
            k = _appr_key(e.get("EDID", ""), "ENTM_Apparel_")
            if k:
                entm_by_key.setdefault(k, e)

    entries = []          # (cobj row or None, entm row or None)
    used_entm = set()
    for c in recipes:
        e = (entm_by_cobj.get((c.get("COBJ_FormID") or "").upper())
             or entm_by_key.get(_appr_key(c.get("COBJ_EDID", ""), "co_Clothes_")))
        if e:
            used_entm.add(e["FormID"].upper())
        entries.append((c, e))
    for e in entm_rows:
        if (re.search(r"ENTM_Apparel_CAMPPets_", e.get("EDID", ""), re.I)
                and not is_cut(e.get("EDID", ""))
                and e["FormID"].upper() not in used_entm):
            entries.append((None, e))

    items = []
    for c, entm in entries:
        entm      = entm or {}
        c         = c or {}
        entm_id   = entm.get("FormID", "")
        entm_edid = entm.get("EDID", "")
        cobj_edid = c.get("COBJ_EDID", "")
        desc      = clean_desc(entm.get("DESC", ""))
        if desc.strip().lower() in ("pet progression reward", "pet progression reward."):
            desc = ""     # store boilerplate, says nothing the route doesn't
        display   = (entm.get("FULL") or c.get("CNAM_FULL") or entm_edid or cobj_edid).strip()
        xalg      = entm.get("XALG", "")
        any_edid  = entm_edid or cobj_edid or c.get("CNAM_EDID", "")
        animal    = PET_APPAREL_ANIMAL.get(entm_id) or animal_from_edid(any_edid)
        carousel  = ecil_images(entm, "pet-apparel") if entm else []
        _etdi     = entm.get("ETDI", "").strip()
        img       = main_image(_etdi, "pet-apparel", carousel, entm_edid)

        # Pet Progression reward? (ENTM -> GMRW, else the recipe's
        # WorldPets_PetLevelling_<Species>_COS_PetEquipmentNN GNAM in exports
        # that do not carry the WorldPets ENTMs yet.)
        gmrw      = gmrw_by_entm.get(entm_id.upper(), "") if entm_id else ""
        pet_level, pet_species, is_progression = None, animal, False
        if gmrw or re.match(r"WorldPets_ENTM_", entm_edid, re.I):
            is_progression = True
            hit = by_edid.get(gmrw.lower()) or by_edid.get(entm_edid.lower())
            if hit:
                pet_species, pet_level = hit
        _gm = _PET_LEVEL_SLOT_RE.search(c.get("GNAM_EDID", "") or "")
        if _gm:
            is_progression = True
            pet_species = _gm.group(1).lower()
            pet_level = pet_level or by_slot.get((pet_species, _gm.group(2).lower()))
        if animal == "other" and pet_species in _PET_SPECIES:
            animal = pet_species

        season_m   = re.match(r"SCORE_S(\d+)_", entm_edid or cobj_edid, re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None
        if is_progression:
            source = "Pet Progression"
        elif season_num:
            source = "Scoreboard"
        else:
            source = xalg_to_source(xalg) or "Atom Shop"

        # Tradeable via plan book (none of the pet apparel has one today).
        _ap_edid_suffix = re.sub(
            r"^(?:SCORE_S\d+_)?(?:ATX_|SCORE_)?ENTM_(?:Apparel_)?",
            "", entm_edid, flags=re.IGNORECASE
        ).lower() if entm_edid else ""
        _ap_gnam_fid, _ap_plan_name = (plan_for_condproxy_token(_ap_edid_suffix)
                                       if _ap_edid_suffix else ("", ""))
        _ap_tradeable = tradeable_from_plan(_ap_gnam_fid)

        if is_progression:
            routes = make_obtain_routes({
                "Challenges": ([_pet_progression_line(pet_species, pet_level)], False, "N/A")})
        else:
            # Recipe unlocked from the Scoreboard (seasonal) or an Atom Shop
            # bundle (everything else) — the same route ledger as pets
            # and pet furniture. Crafting itself is under Crafting Requirements.
            routes = simple_obtain_routes(
                season_num=season_num,
                atom_shop=(season_num is None and source == "Atom Shop"),
                tradeable=_ap_tradeable,
                entm_id=entm_id)

        craft = fvpa_to_array(effective_fvpa(c)) if c else []
        if not craft:
            craft = craft_array_for(entm_id, edid_hint=_ap_edid_suffix)

        # Saved ticks are keyed on formId: storefront apparel keeps its ENTM
        # FormID (what the page has always used); a Pet Progression piece is
        # keyed on its recipe COBJ, which exists in every export — its ENTM
        # only appears once a channel carries World Pets.
        if entm_id and re.search(r"ENTM_Apparel_CAMPPets_", entm_edid, re.I):
            form_id = entm_id
        else:
            form_id = c.get("COBJ_FormID", "") or entm_id

        items.append({
            "formId":       form_id,
            "entmFormId":   entm_id,
            "cobjFormId":   c.get("COBJ_FormID", ""),
            "armoFormId":   c.get("CNAM_FormID", ""),
            "edid":         entm_edid or cobj_edid,
            "displayName":  display,
            "description":  desc,
            "animalType":   animal,
            "obtainSource": source,
            "howToObtain":  (_pet_progression_line(pet_species, pet_level) if is_progression
                             else "Craft at Armor Workbench"),
            "dropRate":     "N/A",
            "seasonNumber": season_num,
            "petLevel":     pet_level,
            "tradeable":    False if is_progression else _ap_tradeable,
            "planName":     _ap_plan_name,
            "obtainRoutes": routes,
            "imageUrl":     img,
            "imageCarousel": carousel,
            "xalgFlags":    xalg,
            # Apparel is worn, not placed — no build limit, power or budget.
            "buildInfo":    "",
            "craftingRequirements": craft,
            "cutContent":   False,
        })

    items.sort(key=lambda x: x["displayName"])
    return {"items": items}


# ---------------------------------------------------------------------------
# FRIDGES & CRYOS
# ---------------------------------------------------------------------------
# Fully generative (Sept 2026) — see data/camp/fridges_cryos.json "_note".
#
# MEMBERSHIP is Bethesda's own tagging, not an EDID pattern: every placeable
# ACTI carrying the Workbench_Crafting_Refrigerator keyword is a Fridge, every
# one carrying Workbench_Crafting_Freezer is a Cryo. That list is why the Beer
# Keg, Blue Ridge Beer Keg Set and Beer Mystery Machine are NOT on this page —
# they are drink dispensers with no spoilage property, built from the brewing
# lists — and why the old ENTM-EDID regex had them.
#
# ACTI -> ENTM, in order of authority:
#   1. the HasEntitlement condition on the ACTI's build-list LVLI entry
#      (ATX_workshop_LL_Appliances_Refrigerators — one entry per fridge);
#   2. the ENTM's ReferencedBy COBJ whose CNAM is the ACTI (the cryos);
#   3. an unlock CNDF the ENTM is referenced by, which references the COBJ
#      (Military Cryo-Freezer: SCORE_S14_COBJ_MilitaryCryofreezer_Condition);
#   4. last resort, the ENTM/ACTI EDID suffix — only for an ACTI no list or
#      recipe references at all, and the Technical block says so.
#
# Everything shown comes off those records: spoilage from the ACTI's
# SURV_FoodSpoilageRateMult property, Shelter Placement from
# ShelterWorkshopBlacklist membership (ACTI refs), build limits from the
# WorkshopCount GLOBs that reference the recipe COBJ, components from that
# COBJ's FVPA, obtain routes from the Scoreboard EDID, GMRW challenge rewards
# and the gold-vendor index. A value with no record behind it prints "—".

_CFG_FRIDGES_CRYOS = camp_config.load("fridges_cryos")
_FC_KIND = {k: v for k, v in _CFG_FRIDGES_CRYOS["kind_by_workbench_keyword"].items()
            if not k.startswith("_")}
_FC_STORAGE_GLOB = {k: v for k, v in _CFG_FRIDGES_CRYOS["storage_glob_by_workbench_keyword"].items()
                    if not k.startswith("_")}
_FC_SPOIL_AV = "SURV_FoodSpoilageRateMult"
_FC_PRIORITY_KW = "HighPriorityFoodSpoilageContainerKeyword"
_FC_SHELTER_BLACKLIST = "ShelterWorkshopBlacklist"
_FC_FOLDER = "fridges-and-cryos"


def _fc_optional_tsv(env_var, pattern, fallback):
    try:
        return _resolve_tsv(env_var, pattern, fallback)
    except FileNotFoundError:
        print(f"  [WARN] fridges/cryos: no {pattern} — dependent rows print '—'")
        return None


FC_LVLI_ENTRIES_PATH = _fc_optional_tsv("LVLI_ENTRIES_TSV", "LVLI_Export_*_LVLI_Entries.tsv",
                                        "LVLI_Export_LVLI_Entries.tsv")
FC_ACTI_REFS_PATH    = _fc_optional_tsv("ACTI_REFS_TSV", "ACTI_Export_*_Refs.tsv", "ACTI_Export_Refs.tsv")
FC_CNDF_PATH         = _fc_optional_tsv("CNDF_TSV", "CNDF_Export_*.tsv", "CNDF_Export.tsv")
FC_GMRW_PATH         = _fc_optional_tsv("GMRW_TSV", "GMRW_Export_*.tsv", "GMRW_Export.tsv")
FC_CHAL_PATH         = _fc_optional_tsv("CHAL_TSV", "CHAL_Export_*.tsv", "CHAL_Export.tsv")

_FC_REF_RE = re.compile(r"([0-9A-Fa-f]{8}):([^:|\t]+):([A-Z]{4})")
_FC_ENT_RE = re.compile(r"HasEntitlement\([^)]*\[ENTM:([0-9A-Fa-f]{8})\]")


def _fc_stream(path):
    """Stream a TSV row by row — the LVLI / CNDF exports are too wide and too
    long to hold whole just to pick out a couple of dozen records."""
    if not path:
        return
    csv.field_size_limit(2 ** 31 - 1)
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            yield row


def _fc_refs(row, prefixes=("Ref",)):
    """Every <FID>:<EDID>:<SIG> triple in a row's Ref* / ReferencedBy* cells."""
    out = []
    for k, v in row.items():
        if k and v and k.startswith(prefixes):
            for fid, ed, sig in _FC_REF_RE.findall(v):
                out.append((fid.upper(), ed, sig))
    return out


def _fc_num(raw):
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def _fc_pct(x):
    return f"{int(x)}%" if float(x).is_integer() else f"{x:g}%"


# --- 1. the ACTIs Bethesda tags as fridges / freezers ------------------------
_FC_ACTI = {}                                   # ACTI FID -> (row, workbench kw)
for _r in acti_rows:
    if is_cut(_r.get("ACTI_EDID", "")):
        continue
    for _i in range(1, 7):
        _bits = (_r.get(f"KW_{_i}") or "").split(":")
        if len(_bits) >= 2 and _bits[1] in _FC_KIND:
            _FC_ACTI[_r["ACTI_FormID"].upper()] = (_r, _bits[1])
            break

# --- 2. build-list LVLI entries (+ gold-vendor plan BOOKs, same pass) --------
_FC_LIST_BY_ACTI = {}                           # ACTI -> (LVLI fid, LVLI edid)
_FC_ENTM_BY_ACTI = {}                           # ACTI -> ENTM (HasEntitlement)
_FC_LINK_BY_ACTI = {}                           # ACTI -> how the ENTM was found
_FC_BOOK_BY_ENTM = {}                           # ENTM -> (BOOK fid, BOOK edid, vendor LVLI edid)
# CAMP pets build lists (same pass, 30 Nov 2026): every pet house and piece of
# pet furniture is a FURN entry in an ATX_workshop_LL_CAMPPets_* leveled list,
# gated by a HasEntitlement condition. The recipe that owns the components is
# the COBJ whose CNAM is that LIST (e.g. ATX_workshop_co_CAMPPets_Furniture_Cats
# -> Steel 1 / Wood 3 / Cloth 5), not a per-item COBJ — the per-item ones are
# the retired zzz* rows. See pet_build_list_craft().
_PET_LIST_BY_FURN = {}                          # FURN -> LVLI fid
_PET_LIST_BY_ENTM = {}                          # ENTM -> LVLI fid
for _row in _fc_stream(FC_LVLI_ENTRIES_PATH):
    _bits = (_row.get("LVLO_Reference") or "").split(":")
    if len(_bits) < 3:
        continue
    _fid, _sig = _bits[0].strip().upper(), _bits[-1].strip()
    if _sig == "ACTI" and _fid in _FC_ACTI:
        _conds = " ".join(_row.get(f"Cond{_i}") or "" for _i in range(1, 11))
        _FC_LIST_BY_ACTI.setdefault(_fid, (_row.get("LVLI_FormID", ""), _row.get("LVLI_EDID", "")))
        _m = _FC_ENT_RE.search(_conds)
        if _m and _fid not in _FC_ENTM_BY_ACTI:
            _FC_ENTM_BY_ACTI[_fid] = _m.group(1).upper()
            _FC_LINK_BY_ACTI[_fid] = "Build list HasEntitlement condition"
    elif _sig == "FURN" and "camppets" in (_row.get("LVLI_EDID") or "").lower() \
            and not is_cut(_row.get("LVLI_EDID", "")):
        _lid = (_row.get("LVLI_FormID") or "").strip().upper()
        _PET_LIST_BY_FURN.setdefault(_fid, _lid)
        _conds = " ".join(_row.get(f"Cond{_i}") or "" for _i in range(1, 11))
        _m = _FC_ENT_RE.search(_conds)
        if _m:
            _PET_LIST_BY_ENTM.setdefault(_m.group(1).upper(), _lid)
    elif _sig == "BOOK" and "GoldVendor" in (_row.get("LVLI_EDID") or "") \
            and not is_cut(_row.get("LVLI_EDID", "")):
        _conds = " ".join(_row.get(f"Cond{_i}") or "" for _i in range(1, 11))
        _m = _FC_ENT_RE.search(_conds)
        if _m:
            _FC_BOOK_BY_ENTM.setdefault(_m.group(1).upper(),
                                        (_fid, _bits[1], _row.get("LVLI_EDID", "")))

# --- 3. ACTI back-references (recipe COBJ, shelter blacklist) ----------------
_FC_ACTI_REFS = {}
for _row in _fc_stream(FC_ACTI_REFS_PATH):
    _fid = (_row.get("ACTI_FormID") or "").upper()
    if _fid in _FC_ACTI:
        _FC_ACTI_REFS[_fid] = _fc_refs(_row, ("Ref_",))

_FC_COBJ_BY_ID = {(r.get("COBJ_FormID") or "").upper(): r for r in cobj_rows}

# --- 4. ENTM -> COBJ / CNDF -> COBJ -> ACTI -----------------------------------
_fc_entm_refs = {e["FormID"].upper(): _FC_REF_RE.findall(e.get("ReferencedBy") or "")
                 for e in entm_rows if not is_cut(e.get("EDID", ""))}
_fc_want_cndf = {f.upper() for refs in _fc_entm_refs.values() for f, _, s in refs if s == "CNDF"}
_FC_CNDF = {}                                   # CNDF fid -> (edid, [COBJ fids that use it])
for _row in _fc_stream(FC_CNDF_PATH):
    _fid = (_row.get("FormID") or "").upper()
    if _fid in _fc_want_cndf:
        _FC_CNDF[_fid] = (_row.get("EDID", ""),
                          [f for f, _, s in _fc_refs(_row, ("Ref",)) if s == "COBJ"])

_FC_RECIPE_BY_ACTI = {}                         # ACTI -> COBJ fid
_FC_CNDF_BY_ACTI = {}                           # ACTI -> unlock CNDF (edid, fid)
for _entm_fid, _refs in _fc_entm_refs.items():
    _cands = [(f.upper(), None) for f, _, s in _refs if s == "COBJ"]
    for _cf, _, _s in _refs:
        if _s == "CNDF" and _cf.upper() in _FC_CNDF:
            _ced, _cobjs = _FC_CNDF[_cf.upper()]
            _cands += [(c, (_ced, _cf.upper())) for c in _cobjs]
    for _cobj_fid, _via in _cands:
        _cn = (_FC_COBJ_BY_ID.get(_cobj_fid) or {}).get("CNAM_FormID", "").upper()
        if _cn not in _FC_ACTI:
            continue
        _FC_RECIPE_BY_ACTI.setdefault(_cn, _cobj_fid)
        if _via:
            _FC_CNDF_BY_ACTI.setdefault(_cn, _via)
        if _cn not in _FC_ENTM_BY_ACTI:
            _FC_ENTM_BY_ACTI[_cn] = _entm_fid
            _FC_LINK_BY_ACTI[_cn] = ("Unlock condition (CNDF) references the recipe"
                                     if _via else "ENTM ReferencedBy recipe COBJ")

# --- 5. last resort: an ACTI nothing builds, matched to its ENTM by EDID -----
def _fc_suffix(edid):
    s = re.sub(r"^(?:SCORE_S\d+_|ATX_)", "", edid or "", flags=re.I)
    s = re.sub(r"^(?:ENTM_)?CAMP_Utility_", "", s, flags=re.I)
    return s.lower()


_fc_entm_by_suffix = {_fc_suffix(e["EDID"]): e["FormID"].upper() for e in entm_rows
                      if "CAMP_Utility" in e.get("EDID", "") and not is_cut(e.get("EDID", ""))}
for _afid, (_arow, _kw) in _FC_ACTI.items():
    if _afid not in _FC_ENTM_BY_ACTI:
        _hit = _fc_entm_by_suffix.get(_fc_suffix(_arow.get("ACTI_EDID", "")))
        if _hit and _hit not in _FC_ENTM_BY_ACTI.values():
            _FC_ENTM_BY_ACTI[_afid] = _hit
            _FC_LINK_BY_ACTI[_afid] = "EDID match only — no build list or recipe references this ACTI"

# --- 6. WorkshopCount / storage GLOBs ----------------------------------------
_FC_WC_BY_COBJ = {}                             # COBJ -> {"camp"|"workshop": (edid, value)}
_FC_GLOB_VAL = {}                               # EDID -> FLTV (storage groups only)
_fc_storage_names = set(_FC_STORAGE_GLOB.values())
for _g in glob_rows:
    _ed = _g.get("EDID", "")
    if _ed in _fc_storage_names:
        _FC_GLOB_VAL[_ed] = _g.get("FLTV", "")
    if "WorkshopCount" not in _ed or _ed.lower().startswith("zzz"):
        continue
    _kind = "camp" if _ed.lower().endswith("_camp") else "workshop"
    for _f, _, _s in _fc_refs(_g, ("Ref",)):
        if _s == "COBJ":
            _FC_WC_BY_COBJ.setdefault(_f, {}).setdefault(_kind, (_ed, _g.get("FLTV", "")))

# --- 7. challenge rewards (GMRW -> CHAL) -------------------------------------
_fc_want_gmrw = {f.upper() for refs in _fc_entm_refs.values() for f, _, s in refs if s == "GMRW"}
_FC_GMRW = {}                                   # GMRW fid -> (edid, [CHAL fids])
for _row in _fc_stream(FC_GMRW_PATH if _fc_want_gmrw else None):
    _fid = (_row.get("FormID") or "").upper()
    if _fid in _fc_want_gmrw and not is_cut(_row.get("EDID", "")):
        _FC_GMRW[_fid] = (_row.get("EDID", ""),
                          [f for f, _, s in _fc_refs(_row, ("Ref",)) if s == "CHAL"])
_fc_want_chal = {c for _, cs in _FC_GMRW.values() for c in cs}
_FC_CHAL_NAME = {}
for _row in _fc_stream(FC_CHAL_PATH if _fc_want_chal else None):
    _fid = (_row.get("FormID") or "").upper()
    if _fid in _fc_want_chal:
        # chal_names.display: the required count goes on the name (24 Oct 2026)
        _FC_CHAL_NAME[_fid] = chal_names.display(_row.get("FULL"), _row.get("TNAM"))


def _fc_main_image(etdi, edid, season_num, folder=_FC_FOLDER):
    """Season-first, then the ETDI tile in camp-items/fridges-and-cryos/.

    Deliberately NOT HOSTED.find(): its Atom Shop fallback returns the store's
    request-item images, which are scene shots, not the transparent tile. A
    Scoreboard item that the season manifest misses (Military Cryo-Freezer is
    listed there with no entitlement) still lives under season_images, so its
    path is derived with the season pipeline's own naming rule rather than
    pointing at a second copy under camp-items."""
    hit = HOSTED.find_season(edid=edid, texture=etdi or "")
    if hit:
        return hit
    if season_num:
        stem = re.sub(r"^zzz+_?", "", (edid or "").lower()).replace("_entm_", "_")
        return f"/wp-content/uploads/season_images/season-{season_num}/{stem}.avif"
    return storefront_img_url(etdi, folder) or ""


def _fc_int(raw):
    v = _fc_num(raw)
    return int(v) if v is not None else None


def build_fridges_cryos():
    """Both pages' items in one pass; the caller splits them by ``kind``."""
    items = []
    for acti_fid, (acti, wb_kw) in sorted(_FC_ACTI.items()):
        entm_id = _FC_ENTM_BY_ACTI.get(acti_fid)
        entm = entm_by_id.get(entm_id or "", {})
        if not entm:
            print(f"  [WARN] fridge/cryo ACTI {acti_fid} {acti.get('ACTI_EDID')}: "
                  f"no ENTM links to it — left off the page")
            continue

        kind      = _FC_KIND[wb_kw]
        edid      = entm.get("EDID", "")
        acti_edid = acti.get("ACTI_EDID", "")
        acti_kws  = [(acti.get(f"KW_{i}") or "").split(":")[1]
                     for i in range(1, 7) if (acti.get(f"KW_{i}") or "").count(":") >= 2]
        season_m   = re.match(r"SCORE_S(\d+)_", edid, re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None

        # --- recipe + build list -------------------------------------------
        list_fid, list_edid = _FC_LIST_BY_ACTI.get(acti_fid, ("", ""))
        recipe_fid = _FC_RECIPE_BY_ACTI.get(acti_fid, "")
        if not recipe_fid:
            for key in (acti_fid, list_fid.upper()):
                rows = cobj_by_cnam.get(key) or []
                if rows:
                    recipe_fid = (rows[0].get("COBJ_FormID") or "").upper()
                    break
        recipe = _FC_COBJ_BY_ID.get(recipe_fid, {})
        craft = fvpa_to_array(effective_fvpa(recipe)) if recipe else []

        # --- output: spoilage straight off the ACTI property ----------------
        spoil = _fc_num(acti_prps_value(acti_edid, _FC_SPOIL_AV))
        priority = _FC_PRIORITY_KW in acti_kws
        if spoil is None:
            spoilage, output = "—", ""
        elif priority:
            # A high-priority spoilage container SETS the rate: 0 = frozen.
            reduction = (1 - spoil) * 100
            spoilage = "100% (no spoilage)" if spoil == 0 else _fc_pct(reduction)
            output = ("Food and drink stored inside do not spoil (spoilage rate 0%)."
                      if spoil == 0 else
                      f"Food and drink stored inside spoil at {_fc_pct(spoil * 100)} of the normal rate.")
        else:
            # Worded as SPEED: "reduces spoilage by 50%" read as if food spoils
            # to 50% and then stops (Duchess, 20 Dec 2026).
            reduction = -spoil * 100
            rate = 1 + spoil
            spoilage = f"{_fc_pct(reduction)} slower"
            times = f"{1 / rate:.2f}".rstrip("0").rstrip(".") if rate > 0 else ""
            speed = "half the normal speed" if rate == 0.5 else f"{_fc_pct(rate * 100)} of the normal speed"
            lasts = "twice as long" if times == "2" else f"{times} times as long"
            output = (f"Slows spoilage. Food and drink stored inside spoil at {speed}, "
                      f"so they last {lasts}.")

        # --- build information ----------------------------------------------
        wc = _FC_WC_BY_COBJ.get(recipe_fid, {})
        camp_lim = _fc_int(wc["camp"][1]) if "camp" in wc else None
        ws_lim   = _fc_int(wc["workshop"][1]) if "workshop" in wc else None
        power_raw = acti_prps_value(acti_edid, "PowerRequired")
        power = fmt_num(power_raw) or "0"          # absent property = needs no power
        flamingo = fmt_num(acti_prps_value(acti_edid, "WorkshopBudgetObjectMultiplier")) or "—"
        refs = _FC_ACTI_REFS.get(acti_fid, [])
        no_shelter = any(ed == _FC_SHELTER_BLACKLIST for _, ed, _ in refs)
        storage_glob = _FC_STORAGE_GLOB.get(wb_kw, "")
        storage = fmt_num(_FC_GLOB_VAL.get(storage_glob, "")) or "—"
        build_lines = [
            f"Build Limit per Camp: {_limit_str(camp_lim) if wc else '—'}",
            f"Build Limit per Workshop: {_limit_str(ws_lim) if wc else '—'}",
            f"Power Required: {power}",
            f"Flamingo Units: {flamingo}",
            f"Shelter Placement: {'No' if no_shelter else 'Yes'}",
            f"Storage Capacity: {storage}",
        ]

        # --- tradeability + obtain routes -----------------------------------
        _key = re.sub(r"^(?:SCORE_S\d+_)?(?:ATX_|SCORE_)?(?:ENTM_)?CAMP_Utility_", "",
                      edid, flags=re.IGNORECASE).lower()
        gnam_fid, plan_name = plan_for_condproxy_token(_key)
        tradeable = tradeable_from_plan(gnam_fid)

        populated = {}
        if season_num:
            populated["Scoreboard"] = ([scoreboard_how(season_num)], False, "N/A")
        gold = gold_block_for(entm_id)
        if gold:
            populated["Gold Bullion"] = ([l for l in gold.split("\n") if l.strip()], tradeable, "N/A")
        chal_lines, gmrw_notes = [], []
        for f, _, s in _fc_entm_refs.get(entm_id, []):
            if s != "GMRW" or f.upper() not in _FC_GMRW:
                continue
            g_edid, chals = _FC_GMRW[f.upper()]
            gmrw_notes.append(f"Challenge Reward (GMRW): {g_edid} [{f.upper()}]")
            for c in chals:
                name = _FC_CHAL_NAME.get(c)
                if name:
                    chal_lines.append(f"Challenge: {name}")
        if chal_lines:
            populated["Challenges"] = (chal_lines, False, "N/A")
        if not populated and edid.upper().startswith("ATX_"):
            populated["Atom Shop"] = ([ATX_HOW], False, "N/A")
        routes = make_obtain_routes(populated)
        how = "\nOR\n".join("\n".join(v[0]) for k, v in
                            ((r, populated[r]) for r in OBTAIN_ROUTE_ORDER if r in populated))
        source = next((r for r in OBTAIN_ROUTE_ORDER if r in populated), "")

        # --- Technical: record trail -----------------------------------------
        notes = [
            f"ACTI EDID: {acti_edid or '—'}",
            f"ACTI FormID: {acti_fid}",
            f"Build List (LVLI) EDID: {list_edid or '—'}",
            f"Build List (LVLI) FormID: {list_fid or '—'}",
            f"Recipe (COBJ) EDID: {recipe.get('COBJ_EDID', '') or '—'}",
            f"Recipe (COBJ) FormID: {recipe_fid or '—'}",
        ]
        if acti_fid in _FC_CNDF_BY_ACTI:
            c_ed, c_fid = _FC_CNDF_BY_ACTI[acti_fid]
            notes += [f"Unlock Condition (CNDF) EDID: {c_ed}", f"Unlock Condition (CNDF) FormID: {c_fid}"]
        notes.append(f"Workbench Keyword: {wb_kw}")
        if priority:
            notes.append(f"Spoilage Priority Keyword: {_FC_PRIORITY_KW}")
        notes.append(f"Spoilage AV ({_FC_SPOIL_AV}): {fmt_num(str(spoil)) if spoil is not None else '—'}")
        for k, label in (("camp", "CAMP"), ("workshop", "Workshop")):
            if k in wc:
                notes.append(f"Build Limit GLOB ({label}): {wc[k][0]}")
        if storage_glob:
            notes.append(f"Storage GLOB: {storage_glob}")
        book = _FC_BOOK_BY_ENTM.get(entm_id)
        if book:
            notes += [f"Gold Vendor Plan (BOOK) EDID: {book[1]}",
                      f"Gold Vendor Plan (BOOK) FormID: {book[0]}",
                      f"Gold Vendor List: {book[2]}"]
        notes += gmrw_notes
        notes.append(f"ENTM Link: {_FC_LINK_BY_ACTI.get(acti_fid, '—')}")

        etdi = entm.get("ETDI", "").strip()
        # Unreleased (Duchess, 21 Dec 2026): an ACTI tied to its ENTM by EDID
        # alone has no build list and no recipe behind it, so the store item
        # can't be built (Blood Spattered Refrigerator: same model + skin as
        # the Bloody Arktos, ACTI named "Arktos Refrigerator"). House rule:
        # an entitlement with nothing in game behind it is "unreleased".
        fc_status = "unreleased" if _FC_LINK_BY_ACTI.get(acti_fid, "").startswith("EDID match only") else ""
        if fc_status:
            for r in routes:
                r.update(populated=False, lines=[], tradeable=None, dropRate=None)
            how = ""
            notes.append("Status: Unreleased - no build list or recipe references this item, so it can't be built")
        items.append({
            "formId":            entm_id,
            "entmFormId":        entm_id,
            "actiFormId":        acti_fid,
            "edid":              edid,
            "kind":              kind,
            "displayName":       entm.get("FULL", "") or acti.get("ACTI_FULL", ""),
            "description":       clean_desc(entm.get("DESC", "")),
            "obtainSource":      source,
            "howToObtain":       how,
            "dropRate":          "N/A",
            "seasonNumber":      season_num,
            "tradeable":         tradeable,
            "planName":          plan_name,
            "goldVendorFormId":  book[0] if book else "",
            "obtainRoutes":      routes,
            "imageUrl":          _fc_main_image(etdi, edid, season_num),
            # Fridges & cryos are single-image pages (no C1/C2 carousel).
            "imageCarousel":     [],
            "outputInfo":        output,
            "spoilageReduction": spoilage,
            "buildInfo":         "\n".join(build_lines),
            "craftingRequirements": craft,
            "technicalNotes":    "\n".join(notes),
            "xalgFlags":         acti.get("XALG_Flags", ""),
            "cutContent":        is_cut(edid),
            "status":            fc_status,
        })

    items.sort(key=lambda x: x["displayName"].lower())
    return items


# ---------------------------------------------------------------------------
# DISPENSERS
# ---------------------------------------------------------------------------
# Fully generative (Sept 2026) — see data/camp/dispensers.json "_note".
#
# MEMBERSHIP: every ACTI carrying PlayerDispenserKeyword (Bethesda's own
# dispenser tag: beer kegs, punch bowls, the dispenser Nuka-Cola vending
# machines, the Trick Candy Bowl), plus every ACTI an accepted-items FLST named
# in the config points at (the Halloween trick-or-treat candy bowls, which run
# their own script instead of carrying the keyword).
#
# ACCEPTED ITEMS come from the FLST that references the ACTI — PunchbowlItems,
# NukaColaVendingMachineItems, CandybowlItems, SpookyCandyBowlItems — expanded
# to every live ALCH / MISC record carrying one of its keywords (or named in it
# directly). Note the kegs point at PunchbowlItems, not BeerKegItems: the game
# lets a keg hold any alcohol, and the page says what the game does.
#
# ONE ROW PER ENTITLEMENT. A set sold as one entitlement (Blue Ridge Beer Keg
# Set = four kegs) is one row with its variants listed. A dispenser with no live
# entitlement (the St. Patrick's Nukashine kegs, unlocked by owning a mix of
# Mystery Items) is a row per ACTI, with its unlock condition spelled out.

_CFG_DISPENSERS = camp_config.load("dispensers")
_DSP_KWS = set(_CFG_DISPENSERS.get("dispenser_keywords") or [])
_DSP_MARK_LISTS = {k for k in (_CFG_DISPENSERS.get("item_lists_that_mark_a_dispenser") or {})
                   if not k.startswith("_")}
_DSP_STORAGE_GLOB = {k: v for k, v in (_CFG_DISPENSERS.get("storage_glob_by_item_list") or {}).items()
                     if not k.startswith("_")}
_DSP_FOLDER = "dispensers"

DSP_FLST_REFS_PATH = _fc_optional_tsv("FLST_REFS_TSV", "FLST_Export_*_Refs.tsv", "FLST_Export_Refs.tsv")
DSP_FLST_LIST_PATH = _fc_optional_tsv("FLST_LIST_TSV", "FLST_Export_*_List.tsv", "FLST_Export_List.tsv")
try:
    DSP_ALCH_PATH = _resolve_tsv("ALCH_TSV", "ALCH_Export_*.tsv", "ALCH_Export.tsv",
                                 exclude_suffix="_effects.tsv")
except FileNotFoundError:
    DSP_ALCH_PATH = None
    print("  [WARN] dispensers: no ALCH export — accepted items print '—'")
DSP_MISC_PATH = _fc_optional_tsv("MISC_TSV", "MISC_Export_*.tsv", "MISC_Export.tsv")
_DSP_IFC_RE = re.compile(r"IsTrueForConditionForm\([^)]*\[CNDF:([0-9A-Fa-f]{8})\]")


def _dsp_label(kw_edid):
    """Readable label for a sorting keyword: BeerAlcoholType -> Beer,
    DrinkTypeSoda -> Soda, ObjectTypeCandy -> Candy, Halloween_SpookyCandy ->
    Spooky Candy. Bethesda leaves these keywords without a FULL name, so the
    EDID is the only source; nothing is invented beyond splitting it."""
    s = re.sub(r"^(?:DrinkType|ObjectType)", "", kw_edid or "")
    s = re.sub(r"AlcoholType$", "", s)
    s = re.sub(r"^Halloween_", "", s).replace("_", " ")
    s = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s).strip()
    return s or kw_edid


# --- 1. who is a dispenser --------------------------------------------------
_DSP_FLST_REFS = {}                             # FLST fid -> (edid, [ACTI fids])
for _row in _fc_stream(DSP_FLST_REFS_PATH):
    _acts = [f for f, _, s in _fc_refs(_row, ("Ref_",)) if s == "ACTI"]
    if _acts:
        _DSP_FLST_REFS[(_row.get("FLST_FormID") or "").upper()] = (_row.get("FLST_EDID", ""), _acts)

_acti_row_by_id = {(r.get("ACTI_FormID") or "").upper(): r for r in acti_rows}
_DSP_ACTI = {}                                  # ACTI fid -> row
for _fid, _r in _acti_row_by_id.items():
    if is_cut(_r.get("ACTI_EDID", "")):
        continue
    _kws = {(_r.get(f"KW_{i}") or "").split(":")[1] for i in range(1, 7)
            if (_r.get(f"KW_{i}") or "").count(":") >= 2}
    if _kws & _DSP_KWS:
        _DSP_ACTI[_fid] = _r
for _lfid, (_led, _acts) in _DSP_FLST_REFS.items():
    if _led in _DSP_MARK_LISTS:
        for _a in _acts:
            if _a in _acti_row_by_id and not is_cut(_acti_row_by_id[_a].get("ACTI_EDID", "")):
                _DSP_ACTI.setdefault(_a, _acti_row_by_id[_a])

# accepted-items lists per ACTI
_DSP_LISTS_BY_ACTI = {}                         # ACTI -> [(FLST fid, FLST edid)]
for _lfid, (_led, _acts) in _DSP_FLST_REFS.items():
    for _a in _acts:
        if _a in _DSP_ACTI:
            _DSP_LISTS_BY_ACTI.setdefault(_a, []).append((_lfid, _led))
_dsp_want_lists = {l for ls in _DSP_LISTS_BY_ACTI.values() for l, _ in ls}

# --- 2. list contents -> keywords / direct items ------------------------------
_DSP_LIST_ENTRIES = {}                          # FLST fid -> (FULL, [(fid, edid, sig)])
for _row in _fc_stream(DSP_FLST_LIST_PATH if _dsp_want_lists else None):
    _fid = (_row.get("FLST_FormID") or "").upper()
    if _fid in _dsp_want_lists:
        _DSP_LIST_ENTRIES[_fid] = ((_row.get("FLST_FULL") or "").strip(),
                                   _fc_refs(_row, ("Entry_",)))
_dsp_want_kws = {ed for _, ents in _DSP_LIST_ENTRIES.values() for _, ed, s in ents if s == "KYWD"}
_dsp_want_items = {f for _, ents in _DSP_LIST_ENTRIES.values() for f, _, s in ents if s in ("ALCH", "MISC")}

_DSP_ITEMS_BY_KW = {}                           # keyword edid -> {item names}
_DSP_ITEM_NAME = {}                             # direct item fid -> name
for _row in _fc_stream(DSP_ALCH_PATH if (_dsp_want_kws or _dsp_want_items) else None):
    _fid = (_row.get("ALCH_FormID") or "").upper()
    _ed, _nm = _row.get("ALCH_EDID", ""), (_row.get("FULL") or "").strip()
    if is_cut(_ed) or not _nm:
        continue
    if _fid in _dsp_want_items:
        _DSP_ITEM_NAME[_fid] = _nm
    for _i in range(1, 12):
        _bits = (_row.get(f"Keyword_{_i}") or "").split(":")
        if len(_bits) >= 2 and _bits[1] in _dsp_want_kws:
            _DSP_ITEMS_BY_KW.setdefault(_bits[1], set()).add(_nm)
_dsp_misc_left = _dsp_want_items - set(_DSP_ITEM_NAME)
for _row in _fc_stream(DSP_MISC_PATH if (_dsp_misc_left or _dsp_want_kws) else None):
    _fid = (_row.get("FormID") or "").upper()
    _ed, _nm = _row.get("EDID", ""), (_row.get("FULL") or "").strip()
    if is_cut(_ed) or not _nm:
        continue
    if _fid in _dsp_misc_left:
        _DSP_ITEM_NAME[_fid] = _nm
    _kwtxt = _row.get("Keywords") or ""
    for _kw in _dsp_want_kws:
        if re.search(r"(?<![A-Za-z_])" + re.escape(_kw) + r"(?![A-Za-z_])", _kwtxt):
            _DSP_ITEMS_BY_KW.setdefault(_kw, set()).add(_nm)

# --- 3. ACTI -> ENTM (build list, recipe, CNDF) + condition-unlocked ACTIs ---
_DSP_LIST_BY_ACTI, _DSP_ENTM_BY_ACTI, _DSP_LINK = {}, {}, {}
_DSP_UNLOCK_CNDFS = {}                          # ACTI -> [CNDF fid] (IsTrueForConditionForm)
for _row in _fc_stream(FC_LVLI_ENTRIES_PATH):
    _bits = (_row.get("LVLO_Reference") or "").split(":")
    if len(_bits) < 3 or _bits[-1].strip() != "ACTI":
        continue
    _fid = _bits[0].strip().upper()
    if _fid not in _DSP_ACTI or is_cut(_row.get("LVLI_EDID", "")):
        continue
    _conds = " ".join(_row.get(f"Cond{_i}") or "" for _i in range(1, 11))
    _DSP_LIST_BY_ACTI.setdefault(_fid, (_row.get("LVLI_FormID", ""), _row.get("LVLI_EDID", "")))
    _m = _FC_ENT_RE.search(_conds)
    if _m and _fid not in _DSP_ENTM_BY_ACTI:
        _DSP_ENTM_BY_ACTI[_fid] = _m.group(1).upper()
        _DSP_LINK[_fid] = "Build list HasEntitlement condition"
    for _c in _DSP_IFC_RE.findall(_conds):
        _DSP_UNLOCK_CNDFS.setdefault(_fid, [])
        if _c.upper() not in _DSP_UNLOCK_CNDFS[_fid]:
            _DSP_UNLOCK_CNDFS[_fid].append(_c.upper())

_DSP_RECIPE_BY_ACTI = {}
for _entm_fid, _refs in _fc_entm_refs.items():
    _cands = [f.upper() for f, _, s in _refs if s == "COBJ"]
    for _cf, _, _s in _refs:
        if _s == "CNDF" and _cf.upper() in _FC_CNDF:
            _cands += _FC_CNDF[_cf.upper()][1]
    for _cobj_fid in _cands:
        _cn = (_FC_COBJ_BY_ID.get(_cobj_fid) or {}).get("CNAM_FormID", "").upper()
        if _cn in _DSP_ACTI:
            _DSP_RECIPE_BY_ACTI.setdefault(_cn, _cobj_fid)
            if _cn not in _DSP_ENTM_BY_ACTI:
                _DSP_ENTM_BY_ACTI[_cn] = _entm_fid
                _DSP_LINK[_cn] = "ENTM ReferencedBy recipe COBJ"

# Unlock CNDFs: the entitlements whose ownership unlocks the ACTI.
_dsp_want_unlock = {c for cs in _DSP_UNLOCK_CNDFS.values() for c in cs}
_DSP_UNLOCK_ENTMS = {}                          # CNDF fid -> (edid, [ENTM fids])
for _row in _fc_stream(FC_CNDF_PATH if _dsp_want_unlock else None):
    _fid = (_row.get("FormID") or "").upper()
    if _fid in _dsp_want_unlock:
        _cells = " ".join(v for k, v in _row.items() if k and k.startswith("Cond") and v)
        _DSP_UNLOCK_ENTMS[_fid] = (_row.get("EDID", ""),
                                   [m.upper() for m in re.findall(r"\[ENTM:([0-9A-Fa-f]{8})\]", _cells)])

# A condition-unlocked ACTI whose own ENTM was cut still names its texture and
# description on that (cut) ENTM — found by exact display name, used for the
# tile and DESC only, never for membership or obtain routes.
_dsp_cut_entm_by_name = {}
for _e in entm_rows:
    if is_cut(_e.get("EDID", "")) and (_e.get("FULL") or "").strip():
        _dsp_cut_entm_by_name.setdefault(_e["FULL"].strip().lower(), _e)

# ACTI back-refs (shelter blacklist) + dispenser storage GLOB values
_DSP_ACTI_REFS = {}
for _row in _fc_stream(FC_ACTI_REFS_PATH):
    _fid = (_row.get("ACTI_FormID") or "").upper()
    if _fid in _DSP_ACTI:
        _DSP_ACTI_REFS[_fid] = _fc_refs(_row, ("Ref_",))
_dsp_storage_names = set(_DSP_STORAGE_GLOB.values())
_DSP_GLOB_VAL = {g.get("EDID", ""): g.get("FLTV", "") for g in glob_rows
                 if g.get("EDID", "") in _dsp_storage_names}


# Mini-season / seasonal-event rewards already have a home on the site: the
# mini-seasons page serves them from guide-images/mini-seasons/. Pointing the
# dispenser row at that same URL means the tile is uploaded ONCE (storage is
# tight) — the same reasoning as the season-first rule for Scoreboard art.
def _dsp_mini_season_urls():
    idx = {}
    try:
        txt = (OUT_DIR / "mini_seasons" / "mini_seasons.json").read_text(encoding="utf-8")
    except OSError:
        return idx
    for u in re.findall(r"/wp-content/uploads/guide-images/mini-seasons/[^\"\s]+?\.avif", txt):
        stem = os.path.splitext(os.path.basename(u))[0].lower()
        if re.search(r"_c\d+$", stem):
            continue
        idx.setdefault(re.sub(r"_l$", "", stem), u)
    return idx


_DSP_MINI_SEASON_URL = _dsp_mini_season_urls()


def _dsp_events_line(edid):
    """Events & Activities line for mini-season / seasonal-event entitlements,
    read off the EDID prefix exactly as build_displays_json.classify_source."""
    m = re.match(r"(?i)^SCORE_MiniSeason_(\d{4})_([A-Za-z]+?)_(?:ENTM|CAMP)_", edid or "")
    if m:
        name = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", m.group(2))
        return f"Mini-season reward: {name} ({m.group(1)})"
    m = re.match(r"(?i)^DE(\d{4})_([A-Za-z]+?)_", edid or "")
    if m:
        return f"Seasonal event reward: {m.group(2)} {m.group(1)}"
    return ""


def build_dispensers():
    """One row per live entitlement (its ACTIs as variants), else per ACTI."""
    groups = {}                                 # key -> {"entm":…, "actis":[…]}
    for acti_fid in sorted(_DSP_ACTI):
        entm_id = _DSP_ENTM_BY_ACTI.get(acti_fid, "")
        entm = entm_by_id.get(entm_id, {}) if entm_id else {}
        if entm and is_cut(entm.get("EDID", "")):
            entm, entm_id = {}, ""
        key = entm_id or acti_fid
        groups.setdefault(key, {"entm_id": entm_id, "entm": entm, "actis": []})["actis"].append(acti_fid)

    items = []
    for key, grp in groups.items():
        entm, entm_id, actis = grp["entm"], grp["entm_id"], grp["actis"]
        first = _DSP_ACTI[actis[0]]
        acti_fid = actis[0]
        acti_edid = first.get("ACTI_EDID", "")
        name = (entm.get("FULL") or "").strip() or (first.get("ACTI_FULL") or "").strip() or acti_edid
        art = entm or _dsp_cut_entm_by_name.get(name.lower(), {})
        edid = entm.get("EDID", "") or acti_edid
        season_m = re.match(r"SCORE_S(\d+)_", edid, re.IGNORECASE)
        season_num = int(season_m.group(1)) if season_m else None

        # --- accepted items --------------------------------------------------
        lists = []
        for a in actis:
            for l in _DSP_LISTS_BY_ACTI.get(a, []):
                if l not in lists:
                    lists.append(l)
        accepted, labels = [], []
        for lfid, led in lists:
            full, ents = _DSP_LIST_ENTRIES.get(lfid, ("", []))
            for f, ed, s in ents:
                if s == "KYWD":
                    names = sorted(_DSP_ITEMS_BY_KW.get(ed, set()), key=str.lower)
                    grp_label = _dsp_label(ed)
                elif s in ("ALCH", "MISC") and f in _DSP_ITEM_NAME:
                    names, grp_label = [_DSP_ITEM_NAME[f]], "Other"
                else:
                    continue
                if not names:
                    continue
                hit = next((g for g in accepted if g["group"] == grp_label), None)
                if hit:
                    hit["items"] = sorted(set(hit["items"]) | set(names), key=str.lower)
                else:
                    accepted.append({"group": grp_label, "keyword": ed if s == "KYWD" else "",
                                     "items": names})
                    labels.append(grp_label)
        n_items = len({i for g in accepted for i in g["items"]})
        output = (f"Accepts {n_items} item{'s' if n_items != 1 else ''}: "
                  f"{', '.join(labels)}." if accepted else "")

        # --- recipe / build ----------------------------------------------------
        list_fid, list_edid = _DSP_LIST_BY_ACTI.get(acti_fid, ("", ""))
        recipe_fid = _DSP_RECIPE_BY_ACTI.get(acti_fid, "")
        if not recipe_fid:
            for k in (acti_fid, list_fid.upper()):
                rows = cobj_by_cnam.get(k) or []
                if rows:
                    recipe_fid = (rows[0].get("COBJ_FormID") or "").upper()
                    break
        recipe = _FC_COBJ_BY_ID.get(recipe_fid, {})
        craft = fvpa_to_array(effective_fvpa(recipe)) if recipe else []
        wc = _FC_WC_BY_COBJ.get(recipe_fid, {})
        camp_lim = _fc_int(wc["camp"][1]) if "camp" in wc else None
        ws_lim = _fc_int(wc["workshop"][1]) if "workshop" in wc else None
        power = fmt_num(acti_prps_value(acti_edid, "PowerRequired")) or "0"
        flamingo = fmt_num(acti_prps_value(acti_edid, "WorkshopBudgetObjectMultiplier")) or "—"
        no_shelter = any(ed == _FC_SHELTER_BLACKLIST
                         for a in actis for _, ed, _ in _DSP_ACTI_REFS.get(a, []))
        storage_glob = next((_DSP_STORAGE_GLOB[led] for _, led in lists if led in _DSP_STORAGE_GLOB), "")
        storage = fmt_num(_DSP_GLOB_VAL.get(storage_glob, "")) or "—"
        build_lines = [
            f"Build Limit per Camp: {_limit_str(camp_lim) if wc else '—'}",
            f"Build Limit per Workshop: {_limit_str(ws_lim) if wc else '—'}",
            f"Power Required: {power}",
            f"Flamingo Units: {flamingo}",
            f"Shelter Placement: {'No' if no_shelter else 'Yes'}",
            f"Storage Capacity: {storage}",
        ]

        # --- obtain routes -----------------------------------------------------
        _key = re.sub(r"^(?:SCORE_S\d+_)?(?:ATX_|SCORE_)?(?:ENTM_)?CAMP_Utility_", "",
                      edid, flags=re.IGNORECASE).lower()
        gnam_fid, plan_name = plan_for_condproxy_token(_key)
        tradeable = tradeable_from_plan(gnam_fid)
        populated = {}
        if season_num:
            populated["Scoreboard"] = ([scoreboard_how(season_num)], False, "N/A")
        gold = gold_block_for(entm_id) if entm_id else ""
        if gold:
            populated["Gold Bullion"] = ([l for l in gold.split("\n") if l.strip()], tradeable, "N/A")
        chal_lines, gmrw_notes = [], []
        for f, _, s in (_fc_entm_refs.get(entm_id, []) if entm_id else []):
            if s != "GMRW" or f.upper() not in _FC_GMRW:
                continue
            g_edid, chals = _FC_GMRW[f.upper()]
            gmrw_notes.append(f"Challenge Reward (GMRW): {g_edid} [{f.upper()}]")
            chal_lines += [f"Challenge: {_FC_CHAL_NAME[c]}" for c in chals if _FC_CHAL_NAME.get(c)]
        if chal_lines:
            populated["Challenges"] = (chal_lines, False, "N/A")
        ev_lines = []
        ev = _dsp_events_line(edid)
        if ev:
            ev_lines.append(ev)
        unlock_notes = []
        cndfs = [c for a in actis for c in _DSP_UNLOCK_CNDFS.get(a, [])]
        if cndfs and not entm_id:
            owned = []
            for c in cndfs:
                for e in _DSP_UNLOCK_ENTMS.get(c, ("", []))[1]:
                    nm = (entm_by_id.get(e, {}).get("FULL") or e).strip()
                    if nm not in owned:
                        owned.append(nm)
            if owned:
                ev_lines.append("Unlocked by owning a qualifying combination of: "
                                + ", ".join(sorted(owned, key=str.lower)))
            unlock_notes = [f"Unlock Condition (CNDF): {_DSP_UNLOCK_ENTMS.get(c, (c,))[0] or c} [{c}]"
                            for c in cndfs]
        if ev_lines:
            populated["Events & Activities"] = (ev_lines, False, "N/A")
        if not populated and edid.upper().startswith("ATX_"):
            populated["Atom Shop"] = ([ATX_HOW], False, "N/A")
        routes = make_obtain_routes(populated)
        how = "\nOR\n".join("\n".join(populated[r][0]) for r in OBTAIN_ROUTE_ORDER if r in populated)
        source = next((r for r in OBTAIN_ROUTE_ORDER if r in populated), "")

        # --- Technical record trail -------------------------------------------
        notes = []
        for a in actis:
            ar = _DSP_ACTI[a]
            notes += [f"ACTI EDID: {ar.get('ACTI_EDID', '')}", f"ACTI FormID: {a}"]
        notes += [
            f"Build List (LVLI) EDID: {list_edid or '—'}",
            f"Build List (LVLI) FormID: {list_fid or '—'}",
            f"Recipe (COBJ) EDID: {recipe.get('COBJ_EDID', '') or '—'}",
            f"Recipe (COBJ) FormID: {recipe_fid or '—'}",
        ]
        notes += [f"Accepted Items List (FLST): {led} [{lfid}]" for lfid, led in lists]
        for g in accepted:
            if g["keyword"]:
                notes.append(f"Accepted Keyword: {g['keyword']}")
        for k, label in (("camp", "CAMP"), ("workshop", "Workshop")):
            if k in wc:
                notes.append(f"Build Limit GLOB ({label}): {wc[k][0]}")
        if storage_glob:
            notes.append(f"Storage GLOB: {storage_glob}")
        notes += unlock_notes + gmrw_notes
        notes.append(f"ENTM Link: {_DSP_LINK.get(acti_fid, 'none — no live entitlement')}")
        if not entm_id and art:
            notes.append(f"Texture/Description ENTM (cut): {art.get('EDID', '')}")

        output_rows = []
        if len(actis) > 1:
            output_rows.append("Variants: " + ", ".join(
                (_DSP_ACTI[a].get("ACTI_FULL") or _DSP_ACTI[a].get("ACTI_EDID", "")).strip() for a in actis))

        etdi = (art.get("ETDI") or "").strip()
        items.append({
            "formId":            entm_id or acti_fid,
            "entmFormId":        entm_id,
            "actiFormId":        acti_fid,
            "edid":              edid,
            "displayName":       name,
            "description":       clean_desc(art.get("DESC", "")),
            "obtainSource":      source,
            "howToObtain":       how,
            "dropRate":          "N/A",
            "seasonNumber":      season_num,
            "tradeable":         tradeable,
            "planName":          plan_name,
            "obtainRoutes":      routes,
            "imageUrl":          (_DSP_MINI_SEASON_URL.get(os.path.splitext(etdi)[0].lower())
                                  or _fc_main_image(etdi, art.get("EDID", "") or edid, season_num, _DSP_FOLDER)),
            "imageCarousel":     [],
            "outputInfo":        output,
            "outputRows":        output_rows,
            "acceptedItems":     accepted,
            "buildInfo":         "\n".join(build_lines),
            "craftingRequirements": craft,
            "technicalNotes":    "\n".join(notes),
            "xalgFlags":         first.get("XALG_Flags", ""),
            "cutContent":        False,
        })

    items.sort(key=lambda x: x["displayName"].lower())
    return items


# ---------------------------------------------------------------------------
# RUN ALL BUILDERS
# ---------------------------------------------------------------------------

print("\nBuilding JSON files…")

weather_data = build_weather_stations()
repair_bots_data = build_repair_bots()
allies_data = build_allies()
pets_data = build_pets()
pet_furn_data = build_pet_furniture()
pet_appr_data = build_pet_apparel()
_fc_items = build_fridges_cryos()
fridges_data = {"items": [i for i in _fc_items if i["kind"] == "Fridge"]}
cryos_data = {"items": [i for i in _fc_items if i["kind"] == "Cryo"]}
dispensers_data = {"items": build_dispensers()}

# Generative Gold Bullion route, one pass per page, before anything is written.
# Every page goes through this — the route used to be decided by a per-script
# table that only grew when somebody remembered to grow it, and 24 items a gold
# vendor demonstrably sells were reading "N/A" as a result. See gold_vendor.py.
for _label, _data in [("weather station", weather_data),
                      ("repair bot",      repair_bots_data),
                      ("ally",            allies_data),
                      ("pet",             pets_data),
                      ("pet furniture",   pet_furn_data),
                      ("pet apparel",     pet_appr_data),
                      ("cryo",            cryos_data),
                      ("fridge",          fridges_data),
                      ("dispenser",       dispensers_data)]:
    _GV.apply_to_items(_data.get("items", []), _label)
    _GV.report_unstocked(_data.get("items", []), _label)

save_json("weather_stations.json", weather_data)
save_json("repair-bots.json",      repair_bots_data)
save_json("allies.json",           allies_data)
save_json("pets.json",             pets_data)
save_json("pet-furniture.json",    pet_furn_data)
save_json("pet-apparel.json",      pet_appr_data)
save_json("cryos.json",            cryos_data)
save_json("fridges.json",          fridges_data)
save_json("dispensers.json",       dispensers_data)

print("\nDone.")
