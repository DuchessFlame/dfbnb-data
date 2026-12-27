from __future__ import annotations

import argparse
import csv
import datetime as dt
import glob
import json
import os
import re
import subprocess
import sys
from typing import Any, Dict, List, Optional, Tuple

from cut_content import cut_obtain   # cut rows get the standard "Cut content" line
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import reusable_images               # season-first title art (verified-hosted uploads)

# ============================================================
# DF/BNB Titles JSON Builder (Camp + Player) — v2
#
# Implements the agreed rules:
# - Challenges:
#   - HasCompletedChallenge -> 100%, "Complete the {CNAM} Challenge {FULL}"
#   - IsTrueForConditionForm(Challenge_*_ConditionForm) -> resolve to CHAL by EDID, same output
# - Quests:
#   - GetQuestCompleted -> 100%, Complete the quest "{QuestName}".
#   - GetNumTimesCompletedQuest -> 100%, if N>1 add "{N} times."
# - Entitlements:
#   - Community_* -> "Awarded through a Bethesda community event or promotion." (DropRate N/A)
#   - SCORE_MiniSeason_* -> 100%, "Claim from the Mini Season - {Name}" (drop leading YYYY_)
#   - SCORE_S#:
#       Camp: Framed Art if EndOfSeasonArt (or "Framed" in FULL), else Gameboard (includes CorkBoard)
#       Player: "Unlock via the Season {#} - {SeasonName} Scoreboard."
#   - ATX_* -> "Can be purchased with certain bundles from the Atom Shop." (DropRate N/A)
# - COBJ proxy (any condition with [COBJ:]):
#   - how: "Complete the Event: X" / "Complete the Activity: Y" using GMRW.ParentQuest quoted label
#   - drop: GLOB+CURV first (curve-aware), LVLI fallback (100 - LVOV_ChanceNone)
# - Tradeable:
#   - Default non-tradeable; BOOK row containing keyword NonPlayerTradeable => non-tradeable; else tradeable
#
# Outputs:
#   titles_camp.json, titles_player.json, titles_manifest.json
# ============================================================

CUT_PREFIXES = ("DEL", "POST", "CUT", "ZZZ", "ZZZZ")
CUT_SUFFIXES = ("_COPY01",)

RE_HAS_ENTITLEMENT = re.compile(r"\bHasEntitlement\(", re.IGNORECASE)
RE_HAS_COMPLETED_CHAL = re.compile(r"\bHasCompletedChallenge\(", re.IGNORECASE)
RE_IS_TRUE_CNDF = re.compile(r"\bIsTrueForConditionForm\(", re.IGNORECASE)

RE_QUEST_COMPLETED = re.compile(r"\bGetQuestCompleted\(", re.IGNORECASE)
RE_NUM_TIMES_COMPLETED = re.compile(r"\bGetNumTimesCompletedQuest\(", re.IGNORECASE)

RE_SCORE_SEASON = re.compile(r"\bSCORE[_-]?S(\d+)(?:\b|_)", re.IGNORECASE)
RE_MINISEASON = re.compile(r"\bSCORE_MiniSeason(?:\b|_)", re.IGNORECASE)
RE_ATX = re.compile(r"\bATX_", re.IGNORECASE)
RE_COMMUNITY = re.compile(r"\bCommunity_", re.IGNORECASE)

RE_FORM_REF = re.compile(r"\[([A-Z]{4}):([0-9A-F]{8})\]", re.IGNORECASE)
RE_QUOTED = re.compile(r'"([^"]+)"')
RE_COBJ_REF = re.compile(r"(?:\[COBJ:|COBJ:)([0-9A-F]{8})(?:\]?)", re.IGNORECASE)

# ---- Manual howToObtain overrides (keyed by PLYT/CMPT EDID, lower-cased) ----
# Event reward titles are read from the game files (title_event_routes.py,
# 13 Oct 2026) and do NOT belong here: when the files answer, a line here is
# ignored and the build log lists it as safe to delete. Keep this table for
# what the files cannot say (paid platform bundles, pet levelling, ...).
HOW_TO_OBTAIN_OVERRIDES: Dict[str, str] = {
    # ---- Player Titles ----
    # ---- Paid Platform Store Bundles (Xbox / PlayStation / Steam) ----
    # Enclave Armory Bundle — December 3, 2024
    "atx_playertitles_prefix_gleaming":
        "Part of the Enclave Armory Bundle, available for purchase from the Xbox, PlayStation, and Steam stores (December 3, 2024).",
    "atx_playertitles_suffix_technician":
        "Part of the Enclave Armory Bundle, available for purchase from the Xbox, PlayStation, and Steam stores (December 3, 2024).",
    # Atomic Angler Bundle — June 3, 2025
    "atx_playertitles_prefix_contessa":
        "Part of the Atomic Angler Bundle, available for purchase from the Xbox, PlayStation, and Steam stores (June 3, 2025).",
    "atx_playertitles_suffix_buoy":
        "Part of the Atomic Angler Bundle, available for purchase from the Xbox, PlayStation, and Steam stores (June 3, 2025).",
    # Mojave Bundle — January 29, 2026
    "atx_playertitles_prefix_advictoriam":
        "Part of the Mojave Bundle, available for purchase from the Xbox, PlayStation, and Steam stores (January 29, 2026).",
    "atx_playertitles_prefix_tribune":
        "Part of the Mojave Bundle, available for purchase from the Xbox, PlayStation, and Steam stores (January 29, 2026).",

    # Holiday Scorched — title drops from Crafted Holiday Gifts only
    "playertitles_prefix_festive":
        "Open Crafted Holiday Gifts during the Holiday Scorched seasonal event",
    # Treasure Hunter — title drops from Crafted Mole Miner Pails only
    "playertitles_suffix_surveyor":
        "Open Crafted Mole Miner Pails during the Treasure Hunter seasonal event",
    # Spooky Scorched — title drops from Spooky Treat Bags
    "playertitles_prefix_spooky":
        "Drops from Spooky Treat Bags during the Spooky Scorched seasonal event",
    # Uranium Fever (zzz copy — likely cut content duplicate)
    "mtns06_playertitles_prefix_feverish_copy01":
        "Complete the Event: Uranium Fever",

    # ---- CAMP Titles: Activities ----
    "camptitles_lifetime_prefix_homestead":
        "Complete the Activity: Project Beanstalk",


    # ---- CAMP Titles: Challenges ----
    # (Removed — auto-resolver now correctly appends x## counts from TNAM)


    # ---- Player Titles: Shadows of the Dead ----
    "sdow_playertitles_suffix_slasher":
        "Drops from Infestations during the Shadows of the Dead seasonal event",

    # ---- Player Titles: World Pets — Pet Levelling rewards ----
    # Cat
    "worldpets_playertitles_prefix_cat01":
        "Level up your Pet Cat to Level 10",
    "worldpets_playertitles_suffix_cat01":
        "Level up your Pet Cat to Level 55",
    "worldpets_playertitles_prefix_cat02":
        "Level up your Pet Cat to Level 90",
    "worldpets_playertitles_suffix_cat02":
        "Level up your Pet Cat to Level 130",
    # Dog
    "worldpets_playertitles_prefix_dog01":
        "Level up your Pet Dog to Level 10",
    "worldpets_playertitles_suffix_dog01":
        "Level up your Pet Dog to Level 55",
    "worldpets_playertitles_prefix_dog02":
        "Level up your Pet Dog to Level 90",
    "worldpets_playertitles_suffix_dog02":
        "Level up your Pet Dog to Level 130",
    # Radhog
    "worldpets_playertitles_prefix_radhog01":
        "Level up your Pet Radhog to Level 10",
    "worldpets_playertitles_suffix_radhog01":
        "Level up your Pet Radhog to Level 55",
    "worldpets_playertitles_prefix_radhog02":
        "Level up your Pet Radhog to Level 90",
    "worldpets_playertitles_suffix_radhog02":
        "Level up your Pet Radhog to Level 130",
    # Deathclaw
    "worldpets_playertitles_prefix_deathclaw01":
        "Level up your Pet Deathclaw to Level 10",
    "worldpets_playertitles_suffix_deathclaw01":
        "Level up your Pet Deathclaw to Level 55",
    "worldpets_playertitles_prefix_deathclaw02":
        "Level up your Pet Deathclaw to Level 90",
    "worldpets_playertitles_suffix_deathclaw02":
        "Level up your Pet Deathclaw to Level 130",
}

# ---- Manual dropRate overrides (keyed by PLYT/CMPT EDID, lower-cased) ----
# Use when the auto-resolver computes incorrect rates (e.g. reading LVOV
# instead of LVOC GLOB, or using sub-list entry instead of parent entry).
DROP_RATE_OVERRIDES: Dict[str, str] = {
    # Holiday Scorched — ChanceNone on parent tier entries, not sub-list BOOK entry
    "playertitles_prefix_festive":
        "Loot Tier 1 - 0%\nLoot Tier 2 - 0%\nLoot Tier 3 - 0%\nCrafted Tier 1 - 5%\nCrafted Tier 2 - 10%\nCrafted Tier 3 - 25%",
    # Treasure Hunter — same sub-list bug, same rates as Holiday Scorched
    "playertitles_suffix_surveyor":
        "Loot Tier 1 - 0%\nLoot Tier 2 - 0%\nLoot Tier 3 - 0%\nCrafted Tier 1 - 5%\nCrafted Tier 2 - 10%\nCrafted Tier 3 - 25%",
    # Spooky Scorched — ChanceNone 80 on parent entry = 20% drop per treat bag
    "playertitles_prefix_spooky": "20%",
}


EVENT_ROUTES = None            # title_event_routes.TitleEventRoutes, set in main()
EVENT_ROUTES_USED: List[str] = []
EVENT_ROUTES_SUPERSEDED: List[str] = []


HIDDEN_UNLOCKS: Dict[str, Dict[str, Any]] = {}
# Titles on a named enemy's death list (title_enemy_drops.py, 27 Dec 2026).
ENEMY_DROPS: Dict[str, str] = {}
UNKNOWN_OBTAIN = "Complete the Event/Activity: (unknown)"


def fill_unknown(how: str, conds: List[str], extra: Dict[str, Any]) -> Tuple[str, bool]:
    """(how, cut) for a title no reward or challenge explained: the enemy that drops
    it, or cut when the only challenge that unlocks it is itself cut (zzz_)."""
    if how != UNKNOWN_OBTAIN:
        return how, False
    drop = ENEMY_DROPS.get((cobj_token_from_condition(conds) or "").upper())
    if drop:
        return drop, False
    return how, (extra.get("cobjGNAM_EDID") or "").lower().startswith("zzz")


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def today_ymd_utc() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")


def load_release_overrides(tsv_root: Optional[str]) -> Dict[str, str]:
    """
    Optional overrides file:
      tsv/title_release_overrides.json

    Accepts either:
      - "YYYY" (interpreted as "YYYY-01-01")
      - "YYYY-MM-DD"

    Format examples:
      { "00ABCDEF": "2024", "00112233": "2020-04-14" }

    Keys are FormID (8 hex). Values become YYYY-MM-DD.
    """
    if not tsv_root:
        return {}
    path = os.path.join(tsv_root, "title_release_overrides.json")
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        out: Dict[str, str] = {}
        for k, v in (data or {}).items():
            kk = (str(k) or "").strip().upper()
            vv = (str(v) or "").strip()

            if not re.fullmatch(r"[0-9A-F]{8}", kk):
                continue

            # Allow YYYY -> YYYY-01-01
            if re.fullmatch(r"\d{4}", vv):
                out[kk] = f"{vv}-01-01"
                continue

            # Allow full date
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", vv):
                out[kk] = vv
                continue

        return out
    except Exception:
        return {}


def load_previous_release_dates(dist_path: str) -> Dict[str, str]:
    """
    Read an existing dist JSON (titles_camp.json / titles_player.json) and return:
      { FORMID8: "YYYY-MM-DD" }
    """
    if not dist_path or not os.path.exists(dist_path):
        return {}
    try:
        with open(dist_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        items = data.get("items") or []
        out: Dict[str, str] = {}
        for it in items:
            fid = (str(it.get("formId") or "")).strip().upper()
            rd = (str(it.get("releaseDate") or "")).strip()
            if re.fullmatch(r"[0-9A-F]{8}", fid) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", rd):
                out[fid] = rd
        return out
    except Exception:
        return {}


# ----------------------------------------------------------------------
# TSV-history first-seen scan
# ----------------------------------------------------------------------
# Walks every CMPT_Export_*.tsv (camp titles) or PLYT_Export_*.tsv (player
# titles) in chronological order based on the Month_Year fragment in the
# filename, records the EARLIEST TSV month each FormID appears in, and
# persists the result to tsv/title_first_seen.json so the history survives
# even if older TSV files are later rotated out of the repo.
#
# Output schema for tsv/title_first_seen.json:
#   {
#     "schema": 1,
#     "oldestKnownByKind": { "camp": "YYYY-MM", "player": "YYYY-MM" },
#     "byFormId": {
#       "00ABCDEF": { "kind": "player|camp", "yearMonth": "YYYY-MM" },
#       ...
#     }
#   }
# ----------------------------------------------------------------------

_MONTH_NAMES_FULL = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
]
_MONTH_TOKEN_TO_NUM = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}


def _parse_tsv_month_year(filename: str) -> Optional[Tuple[int, int]]:
    """Given e.g. 'CMPT_Export_April_2026.tsv', return (2026, 4). None if can't parse."""
    m = re.search(r"_(?:Export_)?([A-Za-z]+)_(\d{4})\.tsv$", filename, flags=re.IGNORECASE)
    if not m:
        return None
    mon_tok = m.group(1).lower()
    year = int(m.group(2))
    month = _MONTH_TOKEN_TO_NUM.get(mon_tok)
    if month is None:
        return None
    return (year, month)


def _read_tsv_rows_min(path: str) -> List[Dict[str, str]]:
    """Tiny CSV-DictReader-style read for the first-seen scan (no aliasing)."""
    rows: List[Dict[str, str]] = []
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f, delimiter="\t")
            for r in reader:
                rows.append({(k or "").strip(): (v if v is not None else "") for k, v in r.items()})
    except Exception:
        pass
    return rows


def build_first_seen_map(
    tsv_root: str,
    prefix: str,  # "CMPT" or "PLYT"
    kind_label: str,  # "camp" or "player"
) -> Tuple[Dict[str, str], Optional[str]]:
    """
    Scan all <prefix>_Export_*.tsv files in tsv_root in chronological order.
    Returns:
      ({ "FORMID8": "YYYY-MM" }, "YYYY-MM" of oldest TSV considered)

    Handles legacy TSVs that lack a FormID column by resolving EDID->FormID
    against the union of all later TSVs that DO have FormID.
    """
    if not tsv_root or not os.path.isdir(tsv_root):
        return {}, None

    # Discover candidate files
    candidates: List[Tuple[Tuple[int, int], str]] = []
    pat = re.compile(rf"^{re.escape(prefix)}_Export_[A-Za-z]+_\d{{4}}\.tsv$", re.IGNORECASE)
    for fn in os.listdir(tsv_root):
        if not pat.match(fn):
            continue
        ym = _parse_tsv_month_year(fn)
        if not ym:
            continue
        candidates.append((ym, os.path.join(tsv_root, fn)))

    if not candidates:
        return {}, None

    candidates.sort(key=lambda x: x[0])  # chronological ascending
    oldest_ym = candidates[0][0]
    oldest_ym_str = f"{oldest_ym[0]:04d}-{oldest_ym[1]:02d}"

    # Build EDID -> FormID resolver from every TSV that has FormID.
    # (Later TSVs win on conflicts, which is fine for stable EDIDs.)
    edid_to_formid: Dict[str, str] = {}
    for _ym, path in candidates:
        rows = _read_tsv_rows_min(path)
        for r in rows:
            fid = (r.get("FormID") or "").strip().upper()
            if not re.fullmatch(r"[0-9A-F]{8}", fid):
                continue
            edid = (
                r.get("EDID")
                or r.get("EDID - Editor ID")
                or r.get("EditorID")
                or ""
            ).strip()
            if edid:
                edid_to_formid[edid] = fid

    # Walk chronologically, record FIRST month each FormID appears
    first_seen: Dict[str, str] = {}
    for ym, path in candidates:
        ym_str = f"{ym[0]:04d}-{ym[1]:02d}"
        rows = _read_tsv_rows_min(path)
        for r in rows:
            fid = (r.get("FormID") or "").strip().upper()
            if not re.fullmatch(r"[0-9A-F]{8}", fid):
                # Legacy row with no FormID column — try EDID resolve
                edid = (
                    r.get("EDID")
                    or r.get("EDID - Editor ID")
                    or r.get("EditorID")
                    or ""
                ).strip()
                fid = edid_to_formid.get(edid, "")
                if not re.fullmatch(r"[0-9A-F]{8}", fid or ""):
                    continue
            if fid not in first_seen:
                first_seen[fid] = ym_str

    return first_seen, oldest_ym_str


def load_or_merge_first_seen_store(
    tsv_root: Optional[str],
    camp_first_seen: Dict[str, str],
    camp_oldest_ym: Optional[str],
    player_first_seen: Dict[str, str],
    player_oldest_ym: Optional[str],
) -> Tuple[Dict[str, str], Dict[str, str], Optional[str], Optional[str]]:
    """
    Read tsv/title_first_seen.json (if any), merge with freshly-scanned data
    keeping the EARLIER yearMonth on conflict, and persist back to disk.

    Returns merged (camp_first_seen, player_first_seen, camp_oldest_ym, player_oldest_ym).
    The persisted store guards against history loss if older TSVs are rotated
    out of the repo later.
    """
    if not tsv_root:
        return camp_first_seen, player_first_seen, camp_oldest_ym, player_oldest_ym

    store_path = os.path.join(tsv_root, "title_first_seen.json")
    persisted: Dict[str, Any] = {}
    if os.path.exists(store_path):
        try:
            with open(store_path, "r", encoding="utf-8") as f:
                persisted = json.load(f) or {}
        except Exception:
            persisted = {}

    by_fid = persisted.get("byFormId") or {}
    oldest_known = persisted.get("oldestKnownByKind") or {}

    def _merge_one(scanned: Dict[str, str], kind: str) -> Dict[str, str]:
        out: Dict[str, str] = dict(scanned)
        for fid, rec in by_fid.items():
            if not isinstance(rec, dict):
                continue
            if (rec.get("kind") or "") != kind:
                continue
            ym = (rec.get("yearMonth") or "").strip()
            if not re.fullmatch(r"\d{4}-\d{2}", ym):
                continue
            fid_u = (fid or "").strip().upper()
            if not re.fullmatch(r"[0-9A-F]{8}", fid_u):
                continue
            cur = out.get(fid_u)
            # Keep the EARLIER yearMonth (string compare works for YYYY-MM)
            if cur is None or ym < cur:
                out[fid_u] = ym
        return out

    camp_merged = _merge_one(camp_first_seen, "camp")
    player_merged = _merge_one(player_first_seen, "player")

    # Oldest-TSV-known: earliest of scanned vs persisted
    def _earliest_ym(a: Optional[str], b: Optional[str]) -> Optional[str]:
        candidates = [x for x in (a, b) if x and re.fullmatch(r"\d{4}-\d{2}", x)]
        return min(candidates) if candidates else None

    camp_oldest_merged = _earliest_ym(camp_oldest_ym, oldest_known.get("camp"))
    player_oldest_merged = _earliest_ym(player_oldest_ym, oldest_known.get("player"))

    # Persist back so history survives TSV rotation
    out_by_fid: Dict[str, Dict[str, str]] = {}
    for fid, ym in camp_merged.items():
        out_by_fid[fid] = {"kind": "camp", "yearMonth": ym}
    for fid, ym in player_merged.items():
        out_by_fid[fid] = {"kind": "player", "yearMonth": ym}

    try:
        with open(store_path, "w", encoding="utf-8") as f:
            json.dump({
                "schema": 1,
                "oldestKnownByKind": {
                    "camp": camp_oldest_merged,
                    "player": player_oldest_merged,
                },
                "byFormId": dict(sorted(out_by_fid.items())),
            }, f, ensure_ascii=False, indent=2)
    except Exception:
        pass

    return camp_merged, player_merged, camp_oldest_merged, player_oldest_merged


def release_label_from_yearmonth(
    ym: Optional[str],
    oldest_known_ym: Optional[str],
) -> Tuple[str, Optional[str], int]:
    """
    Given a "YYYY-MM" first-seen value and the oldest TSV month we have,
    return (releaseLabel, releaseDateYYYYMMDD, releaseYear).

    If the title's first-seen month equals the oldest TSV month, the real
    release could be anywhere from then back to game launch — so we drop
    month precision and return year-only ("2025").
    Otherwise we return e.g. "April 2026" and a YYYY-MM-01 date.
    """
    if not ym or not re.fullmatch(r"\d{4}-\d{2}", ym):
        return "", None, 0
    y = int(ym[:4])
    m = int(ym[5:7])

    # If we only saw this title in the oldest TSV we have, we can't be
    # confident about the month — fall back to year-only.
    if oldest_known_ym and ym == oldest_known_ym:
        return str(y), f"{y:04d}-01-01", y

    label = f"{_MONTH_NAMES_FULL[m - 1]} {y}"
    return label, f"{y:04d}-{m:02d}-01", y


def resolve_phrase_release(
    edid: str,
    how_to_obtain: str,
    season_number: Optional[int],
    entitlement_edids: List[str],
    ltb_dates: Dict[str, str],
    seasons_start: Dict[int, str],
) -> Tuple[Optional[str], Optional[str]]:
    """
    Look at a title's identity + howToObtain + entitlements and decide if we
    can pin down a precise release date that's better than the first-seen
    TSV month. Returns (release_date YYYY-MM-DD, releaseLabel) or (None, None)
    if no rule matches.

    Rule order (mutually exclusive in practice):

      1. HTO_PlayerTitles_* / HTO_CAMPTitles_* EDID prefix
            -> Patch 68 / Infestations launch: 2026-06-02 ("June 2026")
      2. Any entitlement EDID maps to an LTB bundle in atom_shop.json
            -> bundle's released date (covers the 6 ATX bundle titles today
               and any future bundles automatically)
      3. howToObtain matches "Purchase with tickets from ... Scoreboard"
         AND we know the seasonNumber AND we have that season's StartDate
            -> season StartDate's month/year (e.g. S20 -> March 2025)

    Notes:
    - We do NOT touch "Unlocked if you have claimed the {season} Gameboard /
      Framed Art / Scoreboard / Corkboard" titles (these are back-dated
      rewards from old seasons; the user wants them left at year-only).
    - We do NOT touch generic event/activity/challenge titles either.
    """
    ed = (edid or "").lower()
    how = (how_to_obtain or "")

    # (1) HTO / Hostile Takeover / Infestations
    if ed.startswith("hto_playertitles_") or ed.startswith("hto_camptitles_"):
        return "2026-06-02", "June 2026"

    # (2) ATX limited-time bundle title -> use bundle release date
    if ltb_dates:
        for e in (entitlement_edids or []):
            d = ltb_dates.get((e or "").lower())
            if d:
                return d, release_label_from_yyyymmdd(d)

    # (3) "Purchase with tickets from the {season} Scoreboard"
    if "Purchase with tickets" in how and season_number:
        sd = seasons_start.get(int(season_number))
        if sd:
            return sd, release_label_from_yyyymmdd(sd)

    return None, None


def release_label_from_yyyymmdd(date_str: str) -> str:
    """
    Format a YYYY-MM-DD release date as 'Month YYYY' if it looks
    month-precision (day==01 or non-Jan-01), or as 'YYYY' if it's a
    bare year placeholder (YYYY-01-01).
    """
    if not date_str or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_str):
        return ""
    y = int(date_str[:4])
    m = int(date_str[5:7])
    d = int(date_str[8:10])
    # Treat YYYY-01-01 as year-only placeholder
    if m == 1 and d == 1:
        return str(y)
    return f"{_MONTH_NAMES_FULL[m - 1]} {y}"


def safe_int(s: str, default: int = 0) -> int:
    try:
        return int(str(s).strip())
    except Exception:
        return default


def safe_float(s: str, default: Optional[float] = None) -> Optional[float]:
    try:
        return float(str(s).strip())
    except Exception:
        return default


def read_tsv_rows(path: str) -> List[Dict[str, str]]:
    """
    Read TSV rows and add 'alias' keys so downstream logic can use stable names.

    Your March 2026 exports use prefixed headers like COBJ_FormID, LVLI_FormID, etc.
    The generator logic expects plain 'FormID'/'EDID' in many places.

    This function preserves original keys AND adds these aliases when missing:
      - FormID: from <TYPE>_FormID (COBJ_FormID, LVLI_FormID, BOOK_FormID, etc)
      - EDID:   from <TYPE>_EDID (COBJ_EDID, LVLI_EDID, etc)
      - FULL:   from <TYPE>_FULL when present
    """
    alias_formid_keys = (
        "CMPT_FormID", "PLYT_FormID", "BOOK_FormID", "COBJ_FormID",
        "GLOB_FormID", "GMRW_FormID", "LVLI_FormID", "CHAL_FormID",
        "ENTM_FormID",
    )
    alias_edid_keys = (
        "CMPT_EDID", "PLYT_EDID", "BOOK_EDID", "COBJ_EDID",
        "GLOB_EDID", "GMRW_EDID", "LVLI_EDID", "CHAL_EDID",
        "ENTM_EDID",
    )
    alias_full_keys = (
        "CMPT_FULL", "PLYT_FULL", "BOOK_FULL", "COBJ_FULL",
        "GLOB_FULL", "GMRW_FULL", "LVLI_FULL", "CHAL_FULL",
        "ENTM_FULL",
    )

    with open(path, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        out: List[Dict[str, str]] = []
        for row in reader:
            r = dict(row)

            # FormID alias
            if not (r.get("FormID") or "").strip():
                for k in alias_formid_keys:
                    v = (r.get(k) or "").strip()
                    if v:
                        r["FormID"] = v
                        break

            # EDID alias
            if not (r.get("EDID") or "").strip():
                for k in alias_edid_keys:
                    v = (r.get(k) or "").strip()
                    if v:
                        r["EDID"] = v
                        break

            # FULL alias (not always used, but handy)
            if not (r.get("FULL") or "").strip():
                for k in alias_full_keys:
                    v = (r.get(k) or "").strip()
                    if v:
                        r["FULL"] = v
                        break

                                    # Condition aliases (CondCount, Cond1..CondN)
            # Some exports use prefixed headers like PLYT_CondCount / PLYT_Cond1 etc.
            if not (r.get("CondCount") or "").strip():
                for k, v in r.items():
                    if k.endswith("_CondCount"):
                        vv = (v or "").strip()
                        if vv:
                            r["CondCount"] = vv
                            break

            # Alias any <TYPE>_CondN -> CondN
            for k, v in list(r.items()):
                m = re.match(r"^[A-Z]+_Cond(\d+)$", str(k))
                if not m:
                    continue
                n = m.group(1)
                base_key = f"Cond{n}"
                if not (r.get(base_key) or "").strip():
                    vv = (v or "").strip()
                    if vv:
                        r[base_key] = vv

            # -------------------------------------------------------------------
            # LVLI field aliases — newer xEdit exports prefix these columns with
            # "LVLI_" (e.g. LVLI_LVLO_Reference, LVLI_EntryIndex, etc.).
            # We alias them back to the bare names the pipeline logic expects.
            # -------------------------------------------------------------------
            _lvli_field_aliases = (
                # Entries file fields
                "LVLO_Reference",
                "EntryIndex",
                "LVOG_ChanceNoneGlobal",
                "LVOC_ChanceNoneCurve",
                "LVOV_ChanceNoneValue",
                "LVOV_ChanceNone",
                # List file fields
                "LVLG_ChanceNoneGlobal",
                "LVCT_ChanceNoneCurve",
                # Refs file classification field
                "ReferencedByCount",
            )
            for bare in _lvli_field_aliases:
                if not (r.get(bare) or "").strip():
                    candidate = "LVLI_" + bare
                    vv = (r.get(candidate) or "").strip()
                    if vv:
                        r[bare] = vv

            out.append(r)
        return out

def merge_rows_by_key(row_sets: List[List[Dict[str, str]]], key_field: str) -> List[Dict[str, str]]:
    merged: Dict[str, Dict[str, str]] = {}
    for rows in row_sets:
        for r in rows:
            k = (r.get(key_field) or "").strip()
            if not k:
                continue
            if k not in merged:
                merged[k] = dict(r)
            else:
                merged[k].update({kk: vv for kk, vv in r.items() if vv is not None})
    return list(merged.values())


def _is_pts_path(p: str) -> bool:
    """Return True if path goes through a /pts/ subdirectory (PTS channel data)."""
    norm = p.replace("\\", "/").lower()
    return "/pts/" in norm or norm.endswith("/pts")


def _autofill_paths(tsv_root: Optional[str], provided: Optional[List[str]], patterns: List[str]) -> List[str]:
    if provided:
        return provided
    if not tsv_root:
        return []
    hits: List[str] = []
    for pat in patterns:
        hits.extend(glob.glob(os.path.join(tsv_root, pat), recursive=True))
    # Exclude PTS channel TSVs — PTS builds are handled by dfbnb-pts-build.yml
    # which normalizes tsv/pts/ into tsv/ before calling this script.  When
    # running a LIVE build, PTS files must never be picked up or their
    # unreleased content leaks into the live JSON output.
    hits = [h for h in hits if not _is_pts_path(h)]
    # 15 Nov 2026 (Kat, Mia To-Finish #800): this used to return EVERY dated export of the type (29 LVLI files, 1 GB+
    # once the PTS build adds its own), which ran the GitHub runner out of memory and merged months-old rows into the
    # result. Now only the newest export of each file family is read (companions such as _LVLI_Entries / _Refs /
    # _Locations are kept, each at its newest date). TITLES_ALL_EXPORTS=1 brings the old read-everything back.
    if os.environ.get("TITLES_ALL_EXPORTS") == "1":
        return sorted(set(hits))
    return _newest_per_family(sorted(set(hits)))


_EXPORT_DATE_RE = re.compile(
    r"_(?:Full_)?(?:PTS_\d{4}-\d{2}-\d{2}(?:[_-]\d{3,6})?|"
    r"(?:september|february|november|december|january|october|august|sept|april|march|july|june|may|jan|feb|mar|apr|"
    r"jun|jul|aug|sep|oct|nov|dec)_\d{4})", re.I)


def _newest_per_family(paths: List[str]) -> List[str]:
    """Keep the newest export of each family.

    A family is the filename with its date taken out: LVLI_Export_October_2026_LVLI_Entries.tsv and
    LVLI_Export_July_2026_LVLI_Entries.tsv are one family (prefix LVLI_Export, suffix _LVLI_Entries.tsv).
    For each prefix the newest date wins; a companion family (anything with a suffix) missing from that
    date keeps its own newest file so nothing silently disappears. An old base file (suffix .tsv only)
    that the newest date no longer has is dropped (e.g. the Dec 2025 combined LVLI export). Undated files
    (e.g. CURV_POINTS.tsv) are kept as they are.
    """
    import tsv_source as _ts
    groups: Dict[str, Dict[str, List[str]]] = {}
    keep: List[str] = []
    for p in paths:
        b = os.path.basename(p)
        m = _EXPORT_DATE_RE.search(b)
        if not m:
            keep.append(p)
            continue
        groups.setdefault(b[:m.start()], {}).setdefault(b[m.end():].lower(), []).append(p)
    for pre, fams in groups.items():
        newest = {suf: max(fs, key=_ts.export_key) for suf, fs in fams.items()}
        top = max(_ts.export_key(f) for f in newest.values())
        for suf, f in newest.items():
            if _ts.export_key(f) == top or suf != ".tsv":
                keep.append(f)
    chosen = sorted(set(keep))
    if len(chosen) < len(paths):
        print(f"[titles] reading {len(chosen)} of {len(paths)} exports (newest per family): "
              + ", ".join(os.path.basename(c) for c in chosen), file=sys.stderr)
    return chosen


def starts_cut(edid: str) -> bool:
    e = (edid or "").strip().upper()
    if any(e.startswith(p) for p in CUT_PREFIXES):
        return True
    if any(e.endswith(s) for s in CUT_SUFFIXES):
        return True
    # A confirmed-cut family (Milepost Zero, The Drifter, Quickplay PvP...) is
    # cut here too - plan_sources is the one site-wide list (21 Oct 2026).
    # "Caravan Investor" (MILE_PlayerTitles_Suffix_CaravanInvestor) only came
    # from the cut Milepost Zero quest "A Bump in the Road".
    import plan_sources
    return bool(plan_sources.cut_source(edid))


# ------------------------------------------------------------
# Condition format normalization.
#
# Older xEdit exports wrote conditions in PAREN form, e.g.:
#   Top:Subject.HasEntitlement(SCORE_S20_ENTM_PlayerTitles_Prefix_Abominable """Abominable"" Player Title Prefix" [ENTM:007D2A1E]) = 1.000000
#
# Newer March 2026+ CMPT/PLYT exports write the same data in PIPE form, e.g.:
#   10000000|1.000000|HasEntitlement|00 00 00|00 00|SCORE_S25_ENTM_CAMPTitles_Prefix_Fortified """Fortified"" C.A.M.P. Title Prefix" [ENTM:008CD143]|00 00 00 00|0|-1|Subject|
#
# The downstream classifier (compute_unlock_and_rates) only knows paren form,
# which is why every newly-exported camp title falls through to
# "Unlock condition present (unclassified).". Normalize pipe -> paren at
# extract time so all existing regexes continue to work.
# ------------------------------------------------------------
def _normalize_pipe_condition(cond: str) -> str:
    if not cond:
        return cond
    s = cond.strip()
    if "|" not in s:
        return s
    parts = s.split("|")
    if len(parts) < 6:
        return s

    flags = (parts[0] or "").strip()
    value = (parts[1] or "").strip()
    fname = (parts[2] or "").strip()
    target = (parts[5] or "").strip()

    # Validate it really looks like the pipe form (flags = digits, fname = identifier)
    if not re.fullmatch(r"\d+", flags):
        return s
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", fname):
        return s
    if not target:
        return s

    # runOn is typically parts[9] ("Subject"), default to "Subject"
    run_on = ""
    if len(parts) > 9:
        run_on = (parts[9] or "").strip()
    if not run_on:
        run_on = "Subject"

    # Compose a synthetic paren-form line so the existing regex classifiers match:
    #   Top:{runOn}.{fname}({target}) = {value}
    return f"Top:{run_on}.{fname}({target}) = {value}"


def extract_conditions(row: Dict[str, str]) -> List[str]:
    c = safe_int(row.get("CondCount", "0"))
    out: List[str] = []
    for i in range(1, c + 1):
        v = (row.get(f"Cond{i}") or "").strip()
        if v:
            out.append(_normalize_pipe_condition(v))
    return out

def seasons_start_date_map(seasons_path: Optional[str]) -> Dict[int, str]:
    """
    Parse fallout76_seasons.tsv and return { season_num: "YYYY-MM-DD" } from
    the StartDate column. Input dates are DD/MM/YYYY (e.g. "18/03/2025").

    Used by the release-date resolver to give "Purchase with tickets from
    the {Season Name} Scoreboard" titles the actual season-launch month
    instead of the year-only first-seen fallback.
    """
    if not seasons_path or not os.path.exists(seasons_path):
        return {}

    try:
        with open(seasons_path, "r", encoding="utf-8-sig", errors="replace", newline="") as f:
            head = f.readline()
            f.seek(0)
            delim = "\t" if "\t" in head else ("," if "," in head else "\t")
            reader = csv.DictReader(f, delimiter=delim)
            rows = [dict(r) for r in reader]
    except Exception:
        rows = read_tsv_rows(seasons_path)

    out: Dict[int, str] = {}
    for r in rows:
        sn_s = (r.get("SeasonNumber") or r.get("Season") or r.get("Number") or "").strip()
        sd_s = (r.get("StartDate") or r.get("Start Date") or "").strip()
        n = safe_int(sn_s, 0)
        if not n or not sd_s:
            continue
        # Accept DD/MM/YYYY or D/M/YYYY (single-digit day/month)
        m = re.match(r"^\s*(\d{1,2})/(\d{1,2})/(\d{4})\s*$", sd_s)
        if not m:
            continue
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= mo <= 12 and 1 <= d <= 31:
            out[n] = f"{y:04d}-{mo:02d}-{d:02d}"
    return out


def load_ltb_title_dates(dist_dir: Optional[str]) -> Dict[str, str]:
    """
    Read dist/atom_shop.json and return { entitlement_edid_lower: "YYYY-MM-DD" }
    for every title-bearing item inside the 'ltb' (Limited Time Bundles) array.

    Used to give ATX bundle titles (Gleaming, Technician, Contessa, Buoy,
    AdVictoriam, Tribune, etc) their actual bundle-launch date instead of
    falling back to first-seen TSV month or the today fallback. The file
    auto-updates whenever new bundles ship, so no maintenance is needed
    when future bundles include titles.

    Match keys cover the item's own EDID AND any relatedEdids, lowercased.
    """
    if not dist_dir:
        return {}
    path = os.path.join(dist_dir, "atom_shop.json")
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}

    out: Dict[str, str] = {}
    for b in (data.get("ltb") or []):
        if not isinstance(b, dict):
            continue
        rel = (b.get("released") or "").strip()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", rel):
            continue
        for it in (b.get("items") or []):
            if not isinstance(it, dict):
                continue
            ed = (it.get("edid") or "").strip().lower()
            # Only map title-bearing items
            is_title = ("title" in ed) or any(
                "title" in (r or "").lower() for r in (it.get("relatedEdids") or [])
            )
            if not is_title:
                continue
            if ed:
                out[ed] = rel
            for r in (it.get("relatedEdids") or []):
                rl = (r or "").strip().lower()
                if rl:
                    out[rl] = rel
    return out


def seasons_map(seasons_path: Optional[str]) -> Dict[int, str]:
    if not seasons_path or not os.path.exists(seasons_path):
        return {}

    # Robust parse: handle TSV, CSV, and UTF-8 BOM.
    # Your file SHOULD be TSV, but CI or editors sometimes save it differently.
    try:
        with open(seasons_path, "r", encoding="utf-8-sig", errors="replace", newline="") as f:
            head = f.readline()
            f.seek(0)

            # Detect delimiter from header line
            delim = "\t" if "\t" in head else ("," if "," in head else "\t")

            reader = csv.DictReader(f, delimiter=delim)
            rows = [dict(r) for r in reader]
    except Exception:
        # Fallback to existing TSV reader
        rows = read_tsv_rows(seasons_path)

    m: Dict[int, str] = {}
    for r in rows:
        sn = (r.get("SeasonNumber") or r.get("Season") or r.get("Number") or "").strip()
        name = (r.get("SeasonName") or r.get("Name") or r.get("ScoreboardName") or "").strip()
        n = safe_int(sn, 0)
        if n and name:
            m[n] = name

    return m

def _norm_dds_path(p: str) -> str:
    """
    Normalize FO76 archive paths for case-insensitive matching later.
    Output: lowercase + forward slashes, no duplicate slashes.
    """
    if not p:
        return ""
    p = str(p).strip().replace("\\", "/")
    while "//" in p:
        p = p.replace("//", "/")
    return p.lower()

def _join_dds_path(folder: str, filename: str) -> str:
    folder = _norm_dds_path(folder)
    filename = _norm_dds_path(filename)
    if not folder and not filename:
        return ""
    if folder and not folder.endswith("/"):
        folder += "/"
    return _norm_dds_path(folder + filename)

def entm_storefront_dds_index(entm_rows: List[Dict[str, str]]) -> Dict[str, List[str]]:
    """
    Map ENTM EDID (lowercased) -> list of resolved DDS paths (lowercased).
    Uses:
      ETIP = folder
      ETDI and/or ETUI = filename (.dds)
    """
    idx: Dict[str, List[str]] = {}
    for r in entm_rows:
        edid = (r.get("EDID") or "").strip()
        if not edid:
            continue

        etip = (r.get("ETIP") or "").strip()
        etui = (r.get("ETUI") or "").strip()
        etdi = (r.get("ETDI") or "").strip()

        paths: List[str] = []

        # Preferred: ETIP + ETDI (FO76 Storefront Preview Image), but keep ETUI as fallback
        if etip and etdi:
            paths.append(_join_dds_path(etip, etdi))
        if etip and etui and _norm_dds_path(etui) != _norm_dds_path(etdi):
            paths.append(_join_dds_path(etip, etui))

        # Fallback: if exporter already included folders in ETDI/ETUI
        if not etip:
            if etdi:
                paths.append(_norm_dds_path(etdi))
            if etui and _norm_dds_path(etui) != _norm_dds_path(etdi):
                paths.append(_norm_dds_path(etui))

        # De-dupe preserving order
        seen = set()
        out: List[str] = []
        for p in paths:
            p = _norm_dds_path(p)
            if not p or p in seen:
                continue
            seen.add(p)
            out.append(p)

        if out:
            idx[edid.lower()] = out

    return idx

def _formid8_lower(s: str) -> str:
    s = (s or "").strip().lower().replace("0x", "")
    if len(s) > 8:
        s = s[-8:]
    return s.zfill(8)

def _norm_key(s: str) -> str:
    s = (s or "").strip().lower()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"[^a-z0-9 ]+", "", s)
    return s


def book_tradeable_map(book_rows: List[Dict[str, str]]) -> Dict[str, bool]:
    out: Dict[str, bool] = {}
    for r in book_rows:
        edid = (r.get("EDID") or "").strip()
        full = (r.get("FULL") or "").strip()

        row_blob = " ".join(str(v) for v in r.values() if v)
        blob = row_blob.lower()

        # Bethesda naming is inconsistent across exports:
        # - NonPlayerTradeable (common)
        # - NonPlayerTradable (also common)
        # Also treat UnsellableObject as non-tradeable
        non_trade = (
            ("nonplayertradeable" in blob) or
            ("nonplayertradable" in blob) or
            ("unsellableobject" in blob)
        )
        is_tradeable = not non_trade

        if edid:
            out[_norm_key(edid)] = is_tradeable
        if full:
            out[_norm_key(full)] = is_tradeable
    return out

def _gmrw_parentquest_from_row(row: Dict[str, str]) -> str:
    """
    Resolve the ParentQuest display label from a GMRW row.

    NEW export format (March 2026+):
      - ParentQuestDisplay column contains the label directly, e.g. "Event: Project Paradise"
      - Ref* columns contain "referenced by" backlinks (QUST records), no quoted labels.
    OLD export format (pre-2026):
      - Ref* columns contained refs with embedded quoted labels, e.g.
        '006313AF:QuestReward_...:"Event: X":GMRW'

    Priority:
      1. ParentQuestDisplay column (new format, most reliable)
      2. Ref* columns with embedded "Event:" / "Activity:" labels (old format)
      3. Ref* QUST refs with any quoted FULL (old format fallback)
    """

    _event_label_re = re.compile(
        r"^(Event|Activity|Bounty\s*Hunting)\s*:",
        re.IGNORECASE
    )
    quoted_label_re = re.compile(
        r'"(?P<label>(Event|Activity|Bounty\s*Hunting)\s*:\s*[^"]+)"',
        re.IGNORECASE
    )
    quoted_any_re = re.compile(r'"(?P<label>[^"]+)"')

    # ---------------------------------------------------------------
    # Priority 1: ParentQuestDisplay column (new March 2026 format).
    # ---------------------------------------------------------------
    pqd = (row.get("ParentQuestDisplay") or "").strip()
    if pqd and _event_label_re.search(pqd):
        return f'"{pqd}"'

    # ---------------------------------------------------------------
    # Priority 2+3: Scan Ref* columns (old format compatibility).
    # ---------------------------------------------------------------
    def _ref_keys_in_order(d: Dict[str, str]) -> List[str]:
        keys = [k for k in d.keys() if k.startswith("Ref")]
        def _n(k: str) -> int:
            m = re.match(r"Ref(\d+)$", k)
            return int(m.group(1)) if m else 10**9
        keys.sort(key=_n)
        return keys

    for k in _ref_keys_in_order(row):
        s = (row.get(k) or "").strip()
        if not s:
            continue

        # Preferred: quoted "Event:" / "Activity:" label embedded in ref string
        m = quoted_label_re.search(s)
        if m:
            return m.group(0).strip()

        # Fallback: QUST ref with any quoted FULL (skip cut-content quests)
        if s.endswith(":QUST"):
            parts = s.split(":", 3)
            quest_edid = parts[1].strip() if len(parts) >= 2 else ""
            if quest_edid and starts_cut(quest_edid):
                continue
            m2 = quoted_any_re.search(s)
            if m2:
                return f'"{m2.group("label").strip()}"'

    return ""

def gmrw_parentquest_map(gmrw_rows: List[Dict[str, str]]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for r in gmrw_rows:
        edid = (r.get("EDID") or "").strip()
        if not edid:
            continue
        token = edid.split("_", 1)[0]
        pq = _gmrw_parentquest_from_row(r)
        if token and pq:
            out[token] = pq
    return out


def gmrw_parentquest_by_any_ref_formid_map(gmrw_rows: List[Dict[str, str]]) -> Dict[str, str]:
    """
    Map any 8-hex FormID mentioned anywhere in a GMRW row -> ParentQuest label.
    Used for resolving COBJ ReferencedBy LVLI chains.
    """
    out: Dict[str, str] = {}
    hex_re = re.compile(r"\b[0-9A-F]{8}\b", re.IGNORECASE)

    for r in gmrw_rows:
        pq = _gmrw_parentquest_from_row(r)
        if not pq:
            continue

        for v in r.values():
            if not v:
                continue
            for m in hex_re.findall(str(v)):
                out[m.upper()] = pq

    return out

def _extract_formids_from_ref_fields(row: Dict[str, str], suffix: str) -> List[str]:
    """
    Rows store refs like: "006313AF:QuestReward_...:GMRW" or "0004718C:Something:LVLI"
    This returns the leading 8-hex FormID for matching suffix, preserving order.
    """
    out: List[str] = []
    for k, v in row.items():
        if not k.startswith("Ref"):
            continue
        s = (v or "").strip()
        if not s:
            continue
        if not s.endswith(suffix):
            continue
        m = re.match(r"^([0-9A-Fa-f]{8}):", s)
        if not m:
            continue
        out.append(m.group(1).upper())
    return out


def _find_row_by_formid(rows: List[Dict[str, str]], formid: str) -> Optional[Dict[str, str]]:
    fid = (formid or "").strip().upper()
    if not fid:
        return None
    for r in rows:
        if (r.get("FormID") or "").strip().upper() == fid:
            return r
    return None

def lvli_drop_rate_from_cobj_lvli(
    cobj_rows: List[Dict[str, str]],
    lvli_entry_rows: List[Dict[str, str]],
    lvli_list_rows: List[Dict[str, str]],
    glob_rows: List[Dict[str, str]],
    cobj_formid: str,
    prefer_lvli_formid: Optional[str] = None,
    lvli_parent_map: Optional[Dict[str, set]] = None,
    curv_pts_by_formid: Optional[Dict[str, List[Tuple[float, float]]]] = None,
) -> Optional[str]:
    """
    COBJ(FormID) -> GNAM_FormID (BOOK FormID)
      -> find LVLI entry rows (LVLI_Entries.tsv) where LVLO_Reference contains that BOOK
      -> apply global-first rule using entry-level globals/curves first
      -> if no entry global, allow list-level globals/curves (LVLI_List.tsv) by LVLI_FormID
      -> else fallback to LVOV_ChanceNoneValue (LVLI_Entries.tsv)

    PLUS: Tier-family support:
      - Tier_01/02/03
      - Reward_1/2/3
      - Bad/Good/Best
    Outputs multi-line tier text using:
      Tier 1 - 5%
      Tier 2 - 10%
      Tier 3 - 0%
    """
    cobj_formid = (cobj_formid or "").strip().upper()
    if not cobj_formid:
        return None

    # 1) Find exact COBJ row
    cand = None
    for r in cobj_rows:
        if (r.get("FormID") or "").strip().upper() == cobj_formid:
            cand = r
            break
    if not cand:
        return None

    # 2) BOOK FormID from GNAM_FormID
    book_formid = (cand.get("GNAM_FormID") or "").strip().upper()
    if not book_formid or not re.fullmatch(r"[0-9A-F]{8}", book_formid):
        return None

    # 3) Find LVLI entry row(s) referencing that BOOK
    matches_all = [r for r in lvli_entry_rows if book_formid in ((r.get("LVLO_Reference") or "").upper())]
    if not matches_all:
        return None

    # ------------------------------------------------------------
    # Tier-family support (Tier_01/02/03, Reward_1/2/3, Bad/Good/Best)
    # ------------------------------------------------------------

    def _lvli_edid_for(fid8: str) -> str:
        f = (fid8 or "").strip().upper()
        if not f:
            return ""
        for lr in lvli_list_rows:
            rr_f = (lr.get("LVLI_FormID") or lr.get("FormID") or "").strip().upper()
            if rr_f == f:
                return (lr.get("LVLI_EDID") or lr.get("EDID") or "").strip()
        return ""

    def _tier_info_from_edid(edid: str) -> Optional[Tuple[str, str, int]]:
        """
        Returns (family_key, tier_label, tier_order)

        family_key: EDID normalized with the tier/alt token stripped, for grouping.
        tier_label: "Tier 1" / "Mutated Tier 1" / "Bad" / etc.
        tier_order: sorting key (regular tiers 1-99, mutated/alt tiers 101-199)

        Supported patterns:
          - Bad/Good/Best          -> orders 1/2/3
          - Quest_Reward_N or Tier_N or Reward_N  -> "Tier N",   order = N
          - Quest_Reward_Alt_N or Reward_Alt_N    -> "Mutated Tier N", order = N + 100
        """
        e = (edid or "").strip()
        if not e:
            return None
        el = e.lower()

        # Bad/Good/Best style
        if "bad" in el or "good" in el or "best" in el:
            for lab, order in (("bad", 1), ("good", 2), ("best", 3)):
                if re.search(rf"(?:^|[_\-]){lab}(?:$|[_\-])", el):
                    fam = re.sub(rf"([_\-]){lab}([_\-]|$)", r"\1", el)
                    fam = re.sub(r"[_\-]+$", "", fam)
                    fam = re.sub(r"[_\-]+", "_", fam).strip("_")
                    return (fam, lab.capitalize(), order)

        # ----------------------------------------------------------------
        # Mutated/Alt tier style: reward_alt_N or tier_alt_N
        # e.g. SFS09_Habitat_LL_Quest_Reward_Alt_1 -> "Mutated Tier 1", order=101
        # Family key is the same as the regular tier (alt token stripped),
        # so Reward_1 and Reward_Alt_1 group together under the same event.
        # ----------------------------------------------------------------
        m_alt_all = list(re.finditer(r"(tier|reward)[_\-]*alt[_\-]*(0?\d{1,2})\b", el))
        if m_alt_all:
            m = m_alt_all[-1]
            n = int(m.group(2).lstrip("0") or "0")
            if n > 0:
                fam = el[:m.start()] + el[m.end():]
                fam = re.sub(r"[_\-]+", "_", fam).strip("_")
                return (fam, f"Mutated Tier {n}", n + 100)

        # Numeric tier/reward style (Tier_01, Tier02, Reward_3, Quest_Reward_3, etc)
        m_all = list(re.finditer(r"(tier|reward)[_\-]*(0?\d{1,2})\b", el))
        if m_all:
            m = m_all[-1]  # use the last tier token
            n = int(m.group(2).lstrip("0") or "0")
            if n <= 0:
                return None
            fam = el[:m.start()] + el[m.end():]
            fam = re.sub(r"[_\-]+", "_", fam).strip("_")
            return (fam, f"Tier {n}", n)

        return None

    def _compute_rate_for_entry_row(entry_row: Dict[str, str], lvli_fid: str) -> Optional[str]:
        # Helper: list row lookup
        list_row = None
        for lr in lvli_list_rows:
            rr_f = (lr.get("LVLI_FormID") or lr.get("FormID") or "").strip().upper()
            if rr_f == lvli_fid:
                list_row = lr
                break

        # Entry-level GLOB + CURV pair
        lvog = (entry_row.get("LVOG_ChanceNoneGlobal") or "").strip()
        lvoc = (entry_row.get("LVOC_ChanceNoneCurve") or "").strip()
        dr2 = _resolve_chancenone_pair_titles(lvog, lvoc, glob_rows, curv_pts_by_formid)
        if dr2:
            return dr2

        # List-level GLOB + CURV pair
        if list_row:
            lvlg = (list_row.get("LVLG_ChanceNoneGlobal") or "").strip()
            lvct = (list_row.get("LVCT_ChanceNoneCurve") or "").strip()
            dr2 = _resolve_chancenone_pair_titles(lvlg, lvct, glob_rows, curv_pts_by_formid)
            if dr2:
                return dr2

        # Fallback: LVOV ChanceNoneValue on the entry row.
        raw_cn = (entry_row.get("LVOV_ChanceNoneValue") or "").strip()

        # Blank/missing ChanceNone means the engine treats it as 0, i.e. the item
        # always appears when its tier list is selected (100% within that tier).
        # Returning None here was causing spurious "N/A" for Best/Tier-3 drops.
        if not raw_cn:
            return "100%"

        chance_none = safe_float(raw_cn, None)
        if chance_none is None:
            return None
        if abs(chance_none) < 1e-9:
            return "100%"

        pct = 100.0 - chance_none
        if pct < 0:
            return None
        if abs(pct - round(pct)) < 1e-6:
            return f"{int(round(pct))}%"
        return __import__("rate_format").fmt_pct(pct)

    # Group matches by LVLI FormID (only those LVLIs that contain THIS BOOK)
    by_lvli: Dict[str, List[Dict[str, str]]] = {}
    for r in matches_all:
        fid = (r.get("LVLI_FormID") or r.get("FormID") or "").strip().upper()
        if not fid or not re.fullmatch(r"[0-9A-F]{8}", fid):
            continue
        by_lvli.setdefault(fid, []).append(r)

    # Detect tier family among matched LVLIs.
    # If a directly-matched LVLI is itself a sub-list (no tier pattern on its own EDID),
    # look one level up via lvli_parent_map to find the tier-patterned parent.
    # The entry rows from the sub-list are carried forward for rate computation.
    _pm = lvli_parent_map or {}
    resolved_by_lvli: Dict[str, List[Dict[str, str]]] = dict(by_lvli)
    for direct_fid, entry_rows in list(by_lvli.items()):
        ed = _lvli_edid_for(direct_fid)
        if _tier_info_from_edid(ed) is not None:
            continue  # already has tier pattern, no parent lookup needed
        for parent_fid in _pm.get(direct_fid, set()):
            parent_ed = _lvli_edid_for(parent_fid)
            if _tier_info_from_edid(parent_ed) is None:
                continue  # parent also has no tier pattern
            # Parent has tier pattern — add it using sub-list's entry rows for rate
            if parent_fid not in resolved_by_lvli:
                resolved_by_lvli[parent_fid] = entry_rows

    tier_hits: List[Tuple[str, str, int, str]] = []
    for fid in resolved_by_lvli.keys():
        ed = _lvli_edid_for(fid)
        info = _tier_info_from_edid(ed)
        if not info:
            continue
        fam, lab, order = info
        tier_hits.append((fam, lab, order, fid))

    if tier_hits:
        # Choose the family key that appears most among the matched LVLIs
        fam_counts: Dict[str, int] = {}
        for fam, _lab, _ord, _fid in tier_hits:
            fam_counts[fam] = fam_counts.get(fam, 0) + 1
        best_family = sorted(fam_counts.items(), key=lambda x: (-x[1], x[0]))[0][0]

        # Discover all tiers in that family from LVLI_List
        family_tiers: Dict[int, Tuple[str, str]] = {}
        family_named: Dict[str, str] = {}

        for lr in lvli_list_rows:
            fid = (lr.get("LVLI_FormID") or lr.get("FormID") or "").strip().upper()
            ed = (lr.get("LVLI_EDID") or lr.get("EDID") or "").strip()
            info = _tier_info_from_edid(ed)
            if not info:
                continue
            fam, lab, order = info
            if fam != best_family:
                continue

            if lab.lower().startswith("tier "):
                family_tiers[order] = (lab, fid)
            else:
                family_named[lab] = fid

        parts: List[str] = []

        # Bad/Good/Best format
        if family_named:
            for lab in ("Bad", "Good", "Best"):
                fid = family_named.get(lab)
                if not fid:
                    continue
                if fid not in resolved_by_lvli:
                    parts.append(f"{lab} - 0%")
                    continue
                entry_row = resolved_by_lvli[fid][0]
                dr = _compute_rate_for_entry_row(entry_row, fid) or "N/A"
                parts.append(f"{lab} - {dr}")
            if parts:
                return "\n".join(parts)

        # Numeric tiers (including Mutated Tier N from Alt lists)
        if family_tiers:
            for order in sorted(family_tiers.keys()):
                lab, fid = family_tiers[order]
                if fid not in resolved_by_lvli:
                    parts.append(f"{lab} - 0%")
                    continue
                entry_row = resolved_by_lvli[fid][0]
                dr = _compute_rate_for_entry_row(entry_row, fid) or "N/A"
                parts.append(f"{lab} - {dr}")
            if parts:
                return "\n".join(parts)

    # ------------------------------------------------------------
    # Original single-rate logic (unchanged)
    # ------------------------------------------------------------

    prefer = (prefer_lvli_formid or "").strip().upper()
    if prefer and re.fullmatch(r"[0-9A-F]{8}", prefer):
        matches = []
        for r in matches_all:
            fid = (r.get("LVLI_FormID") or r.get("FormID") or "").strip().upper()
            if fid == prefer:
                matches.append(r)
        if not matches:
            matches = matches_all
    else:
        matches = matches_all

    # Prefer a match that has an entry-level global override
    def _rank(row: Dict[str, str]) -> int:
        eg = (row.get("LVOG_ChanceNoneGlobal") or "").strip()
        return 0 if eg else 1

    matches.sort(key=_rank)
    best = matches[0]

    # Helper: list row by LVLI_FormID (for LVLG/LVCT fallback)
    lvli_fid = (best.get("LVLI_FormID") or best.get("FormID") or "").strip().upper()
    list_row = None
    if lvli_fid:
        for lr in lvli_list_rows:
            if (lr.get("LVLI_FormID") or lr.get("FormID") or "").strip().upper() == lvli_fid:
                list_row = lr
                break

    # Entry-level GLOB + CURV pair (curve-aware resolution)
    lvog = (best.get("LVOG_ChanceNoneGlobal") or "").strip()
    lvoc = (best.get("LVOC_ChanceNoneCurve") or "").strip()
    dr = _resolve_chancenone_pair_titles(lvog, lvoc, glob_rows, curv_pts_by_formid)
    if dr:
        return dr

    # List-level GLOB + CURV pair
    if list_row:
        lvlg = (list_row.get("LVLG_ChanceNoneGlobal") or "").strip()
        lvct = (list_row.get("LVCT_ChanceNoneCurve") or "").strip()
        dr = _resolve_chancenone_pair_titles(lvlg, lvct, glob_rows, curv_pts_by_formid)
        if dr:
            return dr

    # Fallback: LVOV_ChanceNoneValue.
    # Blank/missing = engine treats as 0 = item always drops (100%).
    raw_cn = (best.get("LVOV_ChanceNoneValue") or "").strip()
    if not raw_cn:
        return "100%"

    chance_none = safe_float(raw_cn, None)
    if chance_none is None:
        return None
    if abs(chance_none) < 1e-9:
        return "100%"

    pct = 100.0 - chance_none
    if pct < 0:
        return None
    if abs(pct - round(pct)) < 1e-6:
        return f"{int(round(pct))}%"
    return __import__("rate_format").fmt_pct(pct)

def _glob_formid_from_lvli_global_field(s: str) -> Optional[str]:
    s = (s or "").strip()
    if not s:
        return None

    # Format A: "0089EA90:Something:GLOB"
    m = re.match(r"^([0-9A-Fa-f]{8}):", s)
    if m:
        return m.group(1).upper()

    # Format B: "Name [GLOB:0085AD24]"
    m2 = re.search(r"\[GLOB:([0-9A-Fa-f]{8})\]", s)
    if m2:
        return m2.group(1).upper()

    # Format C: bare 8-hex FormID (e.g. curve reference without type annotation)
    m3 = re.fullmatch(r"[0-9A-Fa-f]{8}", s)
    if m3:
        return s.upper()

    # Format D: any 8-hex FormID embedded in a longer string (bracket notation etc.)
    m4 = re.search(r"\b([0-9A-Fa-f]{8})\b", s)
    if m4:
        return m4.group(1).upper()

    return None


def _interp_curve_titles(pts: List[Tuple[float, float]], x: float) -> Optional[float]:
    """Linearly interpolate Y at X from sorted (x, y) curve points."""
    if not pts:
        return None
    if x <= pts[0][0]:
        return pts[0][1]
    if x >= pts[-1][0]:
        return pts[-1][1]
    for i in range(len(pts) - 1):
        x0, y0 = pts[i]
        x1, y1 = pts[i + 1]
        if x0 <= x <= x1:
            t = (x - x0) / (x1 - x0) if abs(x1 - x0) > 1e-9 else 0
            return y0 + t * (y1 - y0)
    return pts[-1][1]


def _glob_fltv_by_formid(glob_rows: List[Dict[str, str]], glob_formid: str) -> Optional[float]:
    """Look up GLOB FLTV value by FormID."""
    gf = (glob_formid or "").strip().upper()
    if not gf:
        return None
    for r in glob_rows:
        if (r.get("FormID") or "").strip().upper() != gf:
            continue
        return safe_float(r.get("FLTV") or "", None)
    return None


def _resolve_chancenone_pair_titles(
    glob_ref: str,
    curv_ref: str,
    glob_rows: List[Dict[str, str]],
    curv_pts_by_formid: Optional[Dict[str, List[Tuple[float, float]]]] = None,
) -> Optional[str]:
    """
    Resolve a GLOB+CURV ChanceNone pair to a drop-rate string.

    When a CURV is present, GLOB FLTV is the X index and the curve Y is the
    actual ChanceNone.  When only a GLOB is present, FLTV IS the ChanceNone.
    """
    glob_fid = _glob_formid_from_lvli_global_field(glob_ref) if glob_ref else None
    curv_fid = _glob_formid_from_lvli_global_field(curv_ref) if curv_ref else None

    glob_fltv = _glob_fltv_by_formid(glob_rows, glob_fid) if glob_fid else None
    if glob_fltv is None and curv_fid:
        # Curve slot sometimes holds a GLOB ref — try as GLOB fallback
        glob_fltv = _glob_fltv_by_formid(glob_rows, curv_fid)
        if glob_fltv is not None:
            curv_fid = None  # not a real curve

    if glob_fltv is None:
        return None

    chance_none = glob_fltv  # default: FLTV is the direct ChanceNone

    # If we have a real curve, evaluate it with the GLOB FLTV as X
    if curv_pts_by_formid and curv_fid and curv_fid in curv_pts_by_formid:
        y = _interp_curve_titles(curv_pts_by_formid[curv_fid], glob_fltv)
        if y is not None:
            chance_none = y  # Y is the actual ChanceNone

    pct = 100.0 - chance_none
    if pct < 0:
        return None
    if abs(pct - round(pct)) < 1e-6:
        return f"{int(round(pct))}%"
    return __import__("rate_format").fmt_pct(pct)


def glob_drop_rate_by_formid(glob_rows: List[Dict[str, str]], glob_formid: str) -> Optional[str]:
    """
    Straight GLOB lookup (no curve):
      pct = 100 - FLTV
    (So FLTV 98 => 2%, FLTV 95 => 5%, etc)
    """
    fv = _glob_fltv_by_formid(glob_rows, glob_formid)
    if fv is None:
        return None
    pct = 100.0 - fv
    if pct < 0:
        return None
    if abs(pct - round(pct)) < 1e-6:
        return f"{int(round(pct))}%"
    return __import__("rate_format").fmt_pct(pct)

def prettify_token_words(token: str) -> str:
    s = token.replace("_", " ").strip()
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def clean_full(full: Optional[str]) -> str:
    s = (full or "").strip()

    # Remove surrounding quotes if present
    if len(s) >= 2 and s.startswith('"') and s.endswith('"'):
        s = s[1:-1].strip()

    # Collapse whitespace
    s = re.sub(r"\s+", " ", s).strip()
    return s

def _edid_affix_token(edid: str) -> str:
    """Return the token after _Prefix_ / _Suffix_ / _Both_ in an EDID, or ''."""
    m = re.search(r"_(?:Prefix|Suffix|Both)_(.+)$", (edid or "").strip(), flags=re.IGNORECASE)
    return (m.group(1) or "").strip() if m else ""


def _prettify_camel(tok: str) -> str:
    """Convert CamelCase token to spaced display, e.g. AlienSupporter -> 'Alien Supporter'.

    Also converts underscores to spaces so compound tokens like
    LifetimeChallenge_Cat01 become 'Lifetime Challenge Cat01' instead of
    keeping the raw underscore in the display name.
    """
    # Replace underscores with spaces first
    cleaned = (tok or "").replace("_", " ")
    spaced = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", cleaned)
    spaced = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", " ", spaced)
    # Collapse multiple spaces
    spaced = re.sub(r"\s+", " ", spaced)
    return spaced.strip()


def own_entitlement_title(edid: str, conds: List[str]) -> str:
    """
    The display name of the title's OWN entitlement: the HasEntitlement
    condition whose ENTM EDID carries the same affix token as the title EDID
    (ATX_CAMPTitles_Suffix_AlienSupporter <-> ATX_ENTM_CAMPTitles_Suffix_AlienSupporter).
    Season titles that unlock off a gameboard / wall-art entitlement never
    match, so this returns "" for them. Name = first quoted phrase in the
    entitlement FULL ("Alien Supporter" from '"Alien Supporter" C.A.M.P. Title Suffix').
    """
    edid_tok = _edid_affix_token(edid)
    if not edid_tok:
        return ""
    for c in conds or []:
        if "HasEntitlement" not in c:
            continue
        m_ed = re.search(r"HasEntitlement\(\s*([A-Za-z0-9_\-]+)", c, flags=re.IGNORECASE)
        if not m_ed:
            continue
        ent_edid = m_ed.group(1)
        if "title" not in ent_edid.lower():
            continue
        ent_tok = _edid_affix_token(ent_edid)
        if not ent_tok or ent_tok.lower() != edid_tok.lower():
            continue
        m = re.search(r'"""([^"]+?)""', c)
        if m:
            return m.group(1).strip()
    return ""


def tidy_how_to_obtain(how: str) -> str:
    """
    Wording fixes on the connecting text only. Event / quest / season / bundle
    NAMES are never touched.
      - "claimed the The Big Score"   -> "claimed The Big Score"
        (season names that start with "The" doubled the article)
      - "Unlocked by Default"         -> "Unlocked by default"
      - "Party Crasher Creatures."    -> "Party Crasher creatures."
    """
    h = how or ""
    h = re.sub(r"\bclaimed the (The )", r"claimed \1", h)
    h = h.replace("Unlocked by Default", "Unlocked by default")
    h = h.replace("Drops from Party Crasher Creatures.", "Drops from Party Crasher creatures.")
    return h


def title_source(how: str, unlock_type: str, cut: bool, is_ltb: bool = False) -> str:
    """
    One short label for WHERE a title comes from -- the row's source pill and
    the poster / spreadsheet Source column. Read from the finished howToObtain
    sentence (unlockType is only a fallback: e.g. the Festive title is tagged
    "atx" but actually drops from Holiday Scorched gifts). Order matters:
    challenges and quests are checked before drop sources, so "Complete the
    Lifetime Challenge: Complete an Infestation" is a Challenge.

    Bundles: a title that ships in a Limited Time Bundle (its entitlement is in
    atom_shop.json "ltb") is "Limited Time Bundle"; any other bundle is
    "Atom Shop". Pet level-up titles count as Challenges.
    """
    if cut:
        return "Cut"
    h = (how or "").lower()
    ut = (unlock_type or "").lower()
    if is_ltb:
        return "Limited Time Bundle"
    if ("lifetime challenge" in h or "following challenges" in h or ut == "challenge"
            or "level up your pet" in h):
        return "Challenge"
    if "complete the quest" in h or "following quests" in h or ut == "quest":
        return "Quest"
    if "atom shop" in h or "bundle" in h:
        return "Atom Shop"
    if "mini season" in h or ut == "miniseason":
        return "Mini Season"
    if "scoreboard" in h or "unlocked if you have claimed" in h or ut == "season_score":
        return "Scoreboard"
    if h.startswith("drops from enemies:"):
        return "Enemy"
    if "daily ops" in h:
        return "Ops"
    if "infestation" in h:
        return "Infestation"
    if re.search(r"\bcaps\b|purveyor|vendor", h):
        return "Caps"
    if ("seasonal" in h or "crafted holiday" in h or "spooky treat" in h
            or "mole miner pail" in h or "event is running" in h):
        return "Seasonal Event"
    if "complete the activity" in h:
        return "Activity"
    if "complete the event" in h or "party crasher" in h:
        return "Event"
    if "by default" in h or ut == "default":
        return "Default"
    if ut == "community" or "community event" in h:
        return "Community"
    if ut == "pts" or re.search(r"\bpts\b", h):
        return "PTS"
    if ut == "atx":
        return "Atom Shop"
    # Read from the files (title_event_routes): "Complete Lucky Strike",
    # "Complete the Bounty Hunting: Head Hunt" - a named reward you go and do.
    if h.startswith("complete "):
        return "Event"
    if ut == "hidden_unlock" or h.startswith("eat ") or h.startswith("pick up "):
        return "Hidden Unlock"
    return "Other"


def fix_copied_title(edid: str, title: str, conds: List[str], title_counts: Dict[str, int]) -> str:
    """
    Bethesda sometimes clones a title record and never renames its ANAM, e.g.
    ATX_CAMPTitles_Suffix_AlienSupporter / _DaringSupporter / _Protector all
    carry ANAM "Diner", and ATX_PlayerTitles_Suffix_Sprinkles carries "Glazed".
    Their own entitlement still has the right name. Rule: only when the ANAM
    text is shared with another record (title_counts > 1) AND the title's own
    entitlement names it differently, use the entitlement name. The original
    record (Diner's own entitlement IS "Diner") is left alone.
    """
    if not title or title_counts.get(title.strip().casefold(), 0) < 2:
        return title
    own = own_entitlement_title(edid, conds)
    if own and own.casefold() != title.strip().casefold():
        print(f"[titles] copied ANAM fixed: {edid} {title!r} -> {own!r}", file=sys.stderr)
        return own
    return title


def derive_title_from_conditions(edid: str, conds: List[str]) -> str:
    # When ANAM (camp) / male+female ANAM/BNAM (player) are empty in the TSV,
    # extract a display title from the entitlement FULL string baked into the
    # condition row. xEdit doubles the embedded quotes when exporting TSV, so
    # the target text looks like:
    #   ..._Sharpshooters [triple-quote]Sharpshooter's[double-quote] C.A.M.P. ...
    # We pull the first quoted phrase from inside that block.
    #
    # Disambiguation rule: a CMPT row's HasEntitlement may point at a
    # DIFFERENT entitlement than its own EDID suggests (Bethesda data quirk —
    # e.g. CMPT `ATX_CAMPTitles_Suffix_Protector` references entitlement
    # `ATX_ENTM_CAMPTitles_Suffix_Diner`). Naively taking the entitlement
    # display name causes duplicate display titles in the list.
    #
    # Algorithm:
    #   1. Compute the EDID-derived name (e.g. "Protector")
    #   2. For each HasEntitlement condition, compute the entitlement-derived
    #      affix token + display name.
    #   3. If the entitlement's affix token matches the CMPT's EDID affix token,
    #      use the entitlement display name (more accurate — e.g. preserves
    #      the apostrophe in "Sharpshooter's").
    #   4. Otherwise, prefer the EDID-derived name (disambiguates).
    #   5. Fall back to entitlement display name if EDID gives nothing.

    edid_tok = _edid_affix_token(edid)
    edid_name = _prettify_camel(edid_tok) if edid_tok else ""

    entitlement_name = ""
    entitlement_matches_edid = False

    for c in conds or []:
        if "HasEntitlement" not in c:
            continue

        # Pull the entitlement EDID itself out of the condition so we can compare affix tokens
        ent_edid_match = re.search(r"HasEntitlement\(\s*([A-Za-z0-9_]+)", c, flags=re.IGNORECASE)
        if ent_edid_match:
            ent_edid = ent_edid_match.group(1)
            ent_tok = _edid_affix_token(ent_edid)
            if ent_tok and edid_tok and ent_tok.lower() == edid_tok.lower():
                entitlement_matches_edid = True

        m = re.search(r'"""([^"]+?)""', c)
        if m and not entitlement_name:
            entitlement_name = m.group(1).strip()
            continue

        m = re.search(r'"([^"]+?)"\s+[A-Za-z][A-Za-z0-9_\.\- ]*\s*Title', c, flags=re.IGNORECASE)
        if m and not entitlement_name:
            entitlement_name = m.group(1).strip()

    # Entitlement display name agrees with EDID identity -> use it (more accurate)
    if entitlement_matches_edid and entitlement_name:
        return entitlement_name

    # Otherwise prefer EDID-derived name (disambiguating)
    if edid_name:
        return edid_name

    # Last resort: entitlement display name even if it disagrees with EDID
    return entitlement_name


def affix_from_edid(edid: str) -> str:
    """Detect Prefix / Suffix / Prefix/Suffix from the EDID token.

    Used when PTPR / PTSU columns are empty in the TSV (newer March 2026+
    exports often have them blank for ATX / SCORE entries even when the
    EDID clearly contains `_Prefix_` / `_Suffix_` / `_Both_`).
    """
    s = (edid or "").upper()
    if "_BOTH_" in s:
        return "Prefix/Suffix"
    if "_PREFIX_" in s:
        return "Prefix"
    if "_SUFFIX_" in s:
        return "Suffix"
    return ""


def parse_entitlement_edid_from_condition(cond: str) -> Optional[str]:
    m = re.search(r"HasEntitlement\(\s*([^\s\)]+)", cond, flags=re.IGNORECASE)
    if not m:
        return None
    return m.group(1).strip()


# Built in main() from --outdir (the dist/ tree), so the season manifests and
# the upload checker's unpublished list are read from the same place the rest
# of the build writes to.
_HOSTED_TITLE_ART = None
# Mini-season rewards: stem -> the URL the mini-seasons page serves the same
# tile from (guide-images/mini-seasons/...). One upload serves both pages.
_MINI_SEASON_TITLE_ART: Dict[str, str] = {}


def load_mini_season_title_art(outdir: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    try:
        with open(os.path.join(outdir, "mini_seasons", "mini_seasons.json"), encoding="utf-8") as fh:
            txt = fh.read()
    except OSError:
        return out
    for u in re.findall(r"/wp-content/uploads/guide-images/mini-seasons/[^\"\s]+?\.avif", txt):
        stem = os.path.splitext(os.path.basename(u))[0].lower()
        if ("playertitles" in stem or "camptitles" in stem) and not re.search(r"_c\d+$", stem):
            out.setdefault(re.sub(r"_l$", "", stem), u)
    return out


def title_image_url(kind: str, extra: Dict[str, Any]) -> Optional[str]:
    """Main image for a title row — SEASON FIRST.

    1. The copy uploaded under /season_images/season-N/ by the season image
       sync, when the upload checker has confirmed the server serves it.
    2. A mini-season reward's tile on the mini-seasons page
       (/guide-images/mini-seasons/...), so it is uploaded once for both.
    3. Otherwise the shared /guide-images/titles/titles-{camp,player}/ folder.

    Files are named after the title ENTITLEMENT with "_ENTM_" dropped — the
    season pipeline's own rule (build_season_image_manifests.entitlement_to_avif),
    and the name every title already on the site uses in both places.
    """
    img_ent = (extra.get("imageEntitlementEdid") or "").strip()
    if not img_ent:
        return None
    folder = {"camp": "titles-camp", "player": "titles-player"}.get(kind)
    if not folder:
        return None
    stem = re.sub(r"^zzz+_?", "", img_ent.lower()).replace("_entm_", "_")
    if _HOSTED_TITLE_ART is not None:
        hit = _HOSTED_TITLE_ART.find_season_upload(edid=img_ent, stem=stem)
        if hit:
            return hit
    if stem in _MINI_SEASON_TITLE_ART:
        return _MINI_SEASON_TITLE_ART[stem]
    return "/wp-content/uploads/guide-images/titles/" + folder + "/" + stem + ".avif"


def storefront_webp_url_from_extra(kind: str, extra: Dict[str, Any]) -> Optional[str]:
    """
    Storefront WEBP URL for Titles pages.

    Uploads:
      /wp-content/uploads/storefront/titles-camp/<ent>.webp
      /wp-content/uploads/storefront/titles-player/<ent>.webp

    NOTE:
      We normalize entitlement filenames by removing "_ENTM_" token so they match your
      uploaded storefront filenames (no entm in the webp filename).
    """
    img_ent = (extra.get("imageEntitlementEdid") or "").strip()
    if not img_ent:
        return None

    if kind == "camp":
        folder = "titles-camp"
    elif kind == "player":
        folder = "titles-player"
    else:
        return None

    ent = img_ent.lower().replace("_entm_", "_")
    return "/wp-content/uploads/storefront/" + folder + "/" + ent + ".avif"

def parse_quest_name_from_condition(cond: str) -> Optional[str]:
    m = RE_QUOTED.search(cond)
    return m.group(1).strip() if m else None


def parse_rhs_number(cond: str) -> Optional[float]:
    m = re.search(r"=\s*([0-9]+(?:\.[0-9]+)?)", cond)
    return safe_float(m.group(1), None) if m else None

def chal_maps(chal_rows: List[Dict[str, str]]) -> Tuple[Dict[str, Dict[str, str]], Dict[str, Dict[str, str]]]:
    """
    Build lookups:
      - by_id:  FormID (8-hex uppercase) -> row
      - by_edid: EDID (lowercase) -> row
    """
    by_id: Dict[str, Dict[str, str]] = {}
    by_edid: Dict[str, Dict[str, str]] = {}

    for r in (chal_rows or []):
        fid = (r.get("FormID") or "").strip().upper()
        edid = (r.get("EDID") or "").strip()
        if fid and re.fullmatch(r"[0-9A-F]{8}", fid):
            by_id[fid] = r
        if edid:
            by_edid[edid.lower()] = r

    return by_id, by_edid

def parse_chal_formid_from_condition(cond: str) -> Optional[str]:
    for typ, fid in RE_FORM_REF.findall(cond):
        if typ.upper() == "CHAL":
            return fid.upper()
    return None

def parse_cobj_formid_from_condition(cond: str) -> Optional[str]:
    # 1) Prefer [COBJ:XXXXXXXX] style (RE_FORM_REF)
    for typ, fid in RE_FORM_REF.findall(cond):
        if typ.upper() == "COBJ":
            return fid.upper()

    # 2) Support COBJ:XXXXXXXX without brackets
    m = re.search(r"\bCOBJ:([0-9A-Fa-f]{8})\b", cond or "")
    if m:
        return m.group(1).upper()

    return None


def parse_cndf_formid_from_condition(cond: str) -> Optional[str]:
    m = re.search(r"\[CNDF:([0-9A-Fa-f]{8})\]", cond or "")
    if not m:
        return None
    return m.group(1).upper()


def extract_cndf_conditions_and_refs(cndf_row: Dict[str, str]) -> Tuple[List[str], List[str]]:
    """
    CNDF TSV format:
      ConditionCount, Cond01..Cond25
      ReferencedByCount, Ref01..Ref25
    Values are already pretty human-readable in your fixed export.
    """
    conds: List[str] = []
    refs: List[str] = []

    # 15 Nov 2026: the newer CNDF exports (Apr 2026 on) use CondCount / Cond1..CondN with pipe-separated fields
    # ("10000000|1.000000|HasCompletedChallenge|..|..|<param1>|<param2>|..|..|Subject|") instead of
    # ConditionCount / Cond01..Cond25 with ready-made text. Read both; the new ones are turned into the old text.
    if (cndf_row.get("ConditionCount") or "").strip():
        n_cond = safe_int((cndf_row.get("ConditionCount") or "").strip(), 0)
        for i in range(1, min(n_cond, 25) + 1):
            v = (cndf_row.get(f"Cond{i:02d}") or "").strip()
            if v:
                conds.append(v)
    else:
        n_cond = safe_int((cndf_row.get("CondCount") or "").strip(), 0)
        for i in range(1, n_cond + 1):
            v = (cndf_row.get(f"Cond{i}") or "").strip()
            if v:
                conds.append(_cndf_pipe_to_text(v))

    if any(k.startswith("Ref0") for k in cndf_row.keys() if k):
        n_ref = safe_int((cndf_row.get("ReferencedByCount") or "").strip(), 0)
        for i in range(1, min(n_ref, 25) + 1):
            v = (cndf_row.get(f"Ref{i:02d}") or "").strip()
            if v:
                refs.append(v)
    else:
        n_ref = safe_int((cndf_row.get("ReferencedByCount") or "").strip(), 0)
        for i in range(1, n_ref + 1):
            v = (cndf_row.get(f"Ref{i}") or "").strip()
            if v:
                refs.append(v)

    return conds, refs


def _cndf_pipe_to_text(v: str) -> str:
    """'10000000|1.000000|HasCompletedChallenge|..|..|P1|P2|..|N|Subject|' -> 'Subject.HasCompletedChallenge(P1, P2) = 1.000000'
    — the same text the old CNDF export wrote (it always wrote '=', and a third parameter only when N isn't -1).
    Anything that doesn't look like that is returned unchanged."""
    if "|" not in v:
        return v
    f = v.split("|")
    if len(f) < 10 or not f[2].strip():
        return v
    run_on = f[9].strip() or "Subject"
    params = [f[5].strip(), f[6].strip()]
    if f[8].strip() not in ("", "-1"):
        params.append(f[8].strip())
    return f"{run_on}.{f[2].strip()}({', '.join(params)}) = {f[1].strip()}"

# ------------------------------------------------------------
# Missing helper functions (restored)
# ------------------------------------------------------------

def parse_parentquest_label(pq: str) -> Optional[Tuple[str, str]]:
    if not pq:
        return None
    s = str(pq).strip()
    if len(s) >= 2 and s.startswith('"') and s.endswith('"'):
        s = s[1:-1].strip()
    s = re.sub(r"\s+", " ", s).strip()
    if ":" not in s:
        return None
    kind, rest = s.split(":", 1)
    kind = kind.strip()
    name = rest.strip()
    if not kind or not name:
        return None
    k_norm = kind.lower()
    if k_norm.startswith("event"):
        return ("Event", name)
    if k_norm.startswith("activity"):
        return ("Activity", name)
    if k_norm.startswith("bounty"):
        return ("Bounty Hunting", name)
    return (kind, name)


def _lvli_edid_by_formid(lvli_list_rows: List[Dict[str, str]], lvli_formid: str) -> str:
    fid = (lvli_formid or "").strip().upper()
    if not fid:
        return ""
    for r in lvli_list_rows or []:
        rf = (r.get("LVLI_FormID") or r.get("FormID") or "").strip().upper()
        if rf == fid:
            return (r.get("LVLI_EDID") or r.get("EDID") or "").strip()
    return ""


def lvli_to_gmrw_parentquest(
    lvli_refby_rows: List[Dict[str, str]],
    gmrw_by_formid: Dict[str, str],
    lvli_formid: str,
    lvli_list_rows: List[Dict[str, str]],
) -> Optional[str]:
    fid = (lvli_formid or "").strip().upper()
    if not fid:
        return None

    ed = _lvli_edid_by_formid(lvli_list_rows, fid)
    if ed and starts_cut(ed):
        return None

    row = None
    for r in lvli_refby_rows or []:
        rf = (r.get("LVLI_FormID") or r.get("FormID") or "").strip().upper()
        if rf == fid:
            row = r
            break
    if not row:
        return None

    keys = [k for k in row.keys() if str(k).startswith("Ref")]
    def _n(k: str) -> int:
        m = re.match(r"Ref(\d+)$", str(k))
        return int(m.group(1)) if m else 10**9
    keys.sort(key=_n)

    for k in keys:
        s = (row.get(k) or "").strip()
        if not s:
            continue
        # Accept both "XXXXXXXX:Edid:GMRW" (old) and "[GMRW:XXXXXXXX]" (new export format)
        gfid = None
        if s.endswith(":GMRW"):
            m = re.match(r"^([0-9A-Fa-f]{8}):", s)
            if m:
                gfid = m.group(1).upper()
        if gfid is None:
            # Try bracket notation: anything ending with [GMRW:XXXXXXXX] or containing it
            m2 = re.search(r"\[GMRW:([0-9A-Fa-f]{8})\]", s, re.IGNORECASE)
            if m2:
                gfid = m2.group(1).upper()
        if gfid is None:
            continue
        pq = gmrw_by_formid.get(gfid)
        if pq:
            return pq

    # Fallback: check gmrw_by_formid using the LVLI FormID itself
    # (works when the GMRW row directly references the LVLI)
    pq = gmrw_by_formid.get(fid)
    if pq:
        return pq

    return None


def book_lvli_gmrw_parentquest(
    book_rows: List[Dict[str, str]],
    lvli_refby_rows: List[Dict[str, str]],
    gmrw_by_formid: Dict[str, str],
    book_formid: str,
    lvli_list_rows: List[Dict[str, str]],
) -> Tuple[Optional[str], Dict[str, Any]]:
    dbg: Dict[str, Any] = {}
    bfid = (book_formid or "").strip().upper()
    if not bfid:
        return None, dbg

    brow = None
    for r in book_rows or []:
        rf = (r.get("FormID") or "").strip().upper()
        if rf == bfid:
            brow = r
            break
    if not brow:
        return None, dbg

    lvli_ids: List[str] = []
    if "_extract_formids_from_ref_fields" in globals():
        lvli_ids = _extract_formids_from_ref_fields(brow, ":LVLI")
    else:
        for k, v in brow.items():
            if not str(k).startswith("Ref"):
                continue
            s = (v or "").strip()
            if not s.endswith(":LVLI"):
                continue
            m = re.match(r"^([0-9A-Fa-f]{8}):", s)
            if m:
                lvli_ids.append(m.group(1).upper())

    seen = set()
    lvli_ids = [x for x in lvli_ids if not (x in seen or seen.add(x))]
    dbg["candidateLvliFormIdsAll"] = lvli_ids

    filtered: List[str] = []
    for fid in lvli_ids:
        ed = _lvli_edid_by_formid(lvli_list_rows, fid)
        if ed and starts_cut(ed):
            continue
        filtered.append(fid)
    dbg["candidateLvliFormIdsFiltered"] = filtered

    for fid in filtered:
        pq = lvli_to_gmrw_parentquest(lvli_refby_rows, gmrw_by_formid, fid, lvli_list_rows)
        if pq:
            dbg["pickedLvliFormId"] = fid
            dbg["pickedParentQuest"] = pq
            return pq, dbg

    return None, dbg


def book_to_gmrw_parentquest_via_lvli_entries(
    book_formid: str,
    lvli_entry_rows: List[Dict[str, str]],
    lvli_refby_rows: List[Dict[str, str]],
    gmrw_by_formid: Dict[str, str],
    lvli_list_rows: List[Dict[str, str]],
    lvli_parent_map: Optional[Dict[str, set]] = None,
) -> Tuple[Optional[str], Optional[str], Dict[str, Any]]:
    dbg: Dict[str, Any] = {}
    bfid = (book_formid or "").strip().upper()
    if not bfid:
        return None, None, dbg

    cand: List[str] = []
    for r in lvli_entry_rows or []:
        ref = (r.get("LVLO_Reference") or "").upper()
        if not ref or (bfid not in ref):
            continue
        fid = (r.get("LVLI_FormID") or r.get("FormID") or "").strip().upper()
        if fid and re.fullmatch(r"[0-9A-F]{8}", fid):
            cand.append(fid)

    seen = set()
    cand = [x for x in cand if not (x in seen or seen.add(x))]
    dbg["candidateLvliFormIdsAll"] = cand

    filtered: List[str] = []
    for fid in cand:
        ed = _lvli_edid_by_formid(lvli_list_rows, fid)
        if ed and starts_cut(ed):
            continue
        filtered.append(fid)
    dbg["candidateLvliFormIdsFiltered"] = filtered

    for fid in filtered:
        pq = lvli_to_gmrw_parentquest(lvli_refby_rows, gmrw_by_formid, fid, lvli_list_rows)
        if not pq:
            pq = gmrw_by_formid.get(fid)
        if pq:
            dbg["pickedLvliFormId"] = fid
            dbg["pickedParentQuest"] = pq
            return pq, fid, dbg

    # Sub-list parent lookup: if direct LVLI has no GMRW mapping,
    # check if it is a sub-list (entry) of a tier-patterned LVLI that IS in the GMRW map.
    _pm = lvli_parent_map or {}
    for fid in filtered:
        for parent_fid in _pm.get(fid, set()):
            pq = lvli_to_gmrw_parentquest(lvli_refby_rows, gmrw_by_formid, parent_fid, lvli_list_rows)
            if not pq:
                pq = gmrw_by_formid.get(parent_fid)
            if pq:
                dbg["pickedLvliFormId"] = fid
                dbg["pickedLvliParentFormId"] = parent_fid
                dbg["pickedParentQuest"] = pq
                return pq, fid, dbg

    return None, None, dbg

def cobj_token_from_condition(conds: List[str]) -> str:
    """Best-effort token extraction for COBJ conditions (debug only)."""
    if not conds:
        return ""

    # Prefer explicit COBJ formid extraction
    for c in conds:
        fid = parse_cobj_formid_from_condition(c or "")
        if fid:
            return fid.upper()

    # Fallback: regex capture
    joined = " ".join(str(x) for x in conds if x)
    m = RE_COBJ_REF.search(joined)
    if m:
        return m.group(1).upper()

    return ""

def compute_unlock_and_rates(
    kind: str,
    title_display: str,
    edid: str,
    conds: List[str],
    seasons: Dict[int, str],
    gmrw_by_token: Dict[str, str],
    gmrw_by_formid: Dict[str, str],
    book_rows: List[Dict[str, str]],
    lvli_refby_rows: List[Dict[str, str]],
    glob_rows: List[Dict[str, str]],
    cobj_rows: List[Dict[str, str]],
    lvli_entry_rows: List[Dict[str, str]],
    lvli_list_rows: List[Dict[str, str]],
    chal_by_id: Dict[str, Dict[str, str]],
    chal_by_edid: Dict[str, Dict[str, str]],
    cndf_by_id: Dict[str, Dict[str, str]],
    lvli_parent_map: Optional[Dict[str, set]] = None,
    curv_pts_by_formid: Optional[Dict[str, List[Tuple[float, float]]]] = None,
) -> Tuple[str, str, Optional[int], str, Dict[str, Any]]:

    extra: Dict[str, Any] = {}

    if not conds:
        return "Unlocked by Default", "N/A", None, "default", extra

    joined = " ".join(conds)

    # Expand CNDF if present in any condition line (attach into debug/extra)
    cndf_formid = None
    for c in conds:
        cndf_formid = parse_cndf_formid_from_condition(c)
        if cndf_formid:
            break

    if cndf_formid:
        extra["cndfFormId"] = cndf_formid
        row = cndf_by_id.get(cndf_formid)
        if row:
            extra["cndfEdid"] = (row.get("EDID") or "").strip()
            cc, rr = extract_cndf_conditions_and_refs(row)
            extra["cndfConditions"] = cc
            extra["cndfRefs"] = rr

            # If CNDF expands to multiple HasCompletedChallenge requirements,
            # generate a human-readable "Complete these challenges" list.
            chal_names: List[str] = []
            for s in cc:
                if "HasCompletedChallenge" not in s:
                    continue
                m = RE_QUOTED.search(s)
                if m:
                    chal_names.append(m.group(1).strip())

            # De-dupe while preserving order
            if chal_names:
                seen = set()
                ordered: List[str] = []
                for n in chal_names:
                    if n in seen:
                        continue
                    seen.add(n)
                    ordered.append(n)

                # Only use list-style output when it’s actually a list
                if len(ordered) >= 2:
                    how = "Complete the following challenges to unlock this title:\n" + "\n".join(f"- {n}" for n in ordered)
                    return how, "N/A", None, "challenge", extra

    # --- Challenges: HasCompletedChallenge -> CHAL by FormID ---
    if RE_HAS_COMPLETED_CHAL.search(joined):
        chal_fid = None
        for c in conds:
            if "HasCompletedChallenge" not in c:
                continue
            chal_fid = parse_chal_formid_from_condition(c) or chal_fid

        if chal_fid and chal_fid in chal_by_id:
            row = chal_by_id[chal_fid]

            chal_edid = (row.get("EDID") or "").strip()
            full = clean_full(row.get("FULL")) or clean_full(chal_edid) or "Challenge"
            cnam = (row.get("CNAM") or "").strip() or "Challenge"

            # Encounter counters: Enc02_01 / EncAll_05 / EncAll_76 => x01/x05/x76
            # Regex matches both Enc## and EncAll EDID patterns.
            # Guard: skip appending if the FULL already ends with an x## suffix.
            _already_has_x = bool(re.search(r"\bx\d+\s*$", full, flags=re.IGNORECASE))

            mcount = re.search(r"_Enc(?:\d+|All)_(\d+)\b", chal_edid, flags=re.IGNORECASE)
            if mcount and not _already_has_x:
                full = f"{full} x{mcount.group(1)}"
            elif not _already_has_x:
                # Generic challenge target count (Lifetime kills etc) => xN
                target = None
                for k in ("TNAM", "TargetCount", "Target Count", "DATA - Target Count", "CTDA - Comparison Value"):
                    v = (row.get(k) or "").strip() if isinstance(row.get(k), str) else row.get(k)
                    if v is None:
                        continue
                    try:
                        # allow "5.000000" etc
                        target = int(float(str(v).strip()))
                        break
                    except Exception:
                        pass

                if target and target > 1:
                    full = f"{full} x{target}"

            extra.update({
                "chalFormId": chal_fid,
                "chalEdid": chal_edid,
                "chalCNAM": cnam,
                "chalFULL": full
            })

            if cnam.lower() == "challenge":
                return f"Complete the Challenge:\n{full}", "N/A", None, "challenge", extra
            return f"Complete the {cnam} Challenge:\n{full}", "N/A", None, "challenge", extra

        return "Complete the Challenge:", "N/A", None, "challenge", extra

    # --- CNDF-based challenge: IsTrueForConditionForm(Challenge_*_ConditionForm) -> CHAL by EDID ---
    if RE_IS_TRUE_CNDF.search(joined):
        for c in conds:
            if "IsTrueForConditionForm" not in c:
                continue

            m = re.search(r"IsTrueForConditionForm\(\s*([^\s\)]+)", c, flags=re.IGNORECASE)
            if not m:
                continue

            arg = m.group(1).strip()
            if not arg.endswith("_ConditionForm"):
                continue

            chal_edid = arg[:-len("_ConditionForm")]
            row = chal_by_edid.get(chal_edid.lower())
            if not row:
                continue

            full = clean_full(row.get("FULL")) or clean_full(chal_edid) or chal_edid

            # Guard: skip appending if the FULL already ends with an x## suffix.
            _already_has_x = bool(re.search(r"\bx\d+\s*$", full, flags=re.IGNORECASE))

            mcount = re.search(r"_Enc(?:\d+|All)_(\d+)\b", chal_edid, flags=re.IGNORECASE)
            if mcount and not _already_has_x:
                full = f"{full} x{mcount.group(1)}"
            elif not _already_has_x:
                target = None
                for k in ("TNAM", "TargetCount", "Target Count", "DATA - Target Count", "CTDA - Comparison Value"):
                    v = (row.get(k) or "").strip() if isinstance(row.get(k), str) else row.get(k)
                    if v is None:
                        continue
                    try:
                        target = int(float(str(v).strip()))
                        break
                    except Exception:
                        pass

                if target and target > 1:
                    full = f"{full} x{target}"
            cnam = (row.get("CNAM") or "").strip() or "Challenge"
            extra.update({
                "chalEdid": chal_edid,
                "chalCNAM": cnam,
                "chalFULL": full
            })

            if cnam.lower() == "challenge":
                return f"Complete the Challenge:\n{full}", "N/A", None, "challenge", extra
            return f"Complete the {cnam} Challenge:\n{full}", "N/A", None, "challenge", extra
        # else: fall through (IsTrueForConditionForm used for other things)

    # --- Quests ---
    if RE_NUM_TIMES_COMPLETED.search(joined):
        for c in conds:
            if "GetNumTimesCompletedQuest" not in c:
                continue
            qname = clean_full(parse_quest_name_from_condition(c)) or "Unknown Quest"
            qname = qname.replace('"', "").strip()
            n = parse_rhs_number(c)
            if n is None:
                return f"Complete the Quest:\n{qname}", "N/A", None, "quest", extra
            n_int = int(round(n))
            if n_int <= 1:
                return f"Complete the Quest:\n{qname}", "N/A", None, "quest", extra
            return f"Complete the Quest:\n{qname} ({n_int} times)", "N/A", None, "quest", extra

    if RE_QUEST_COMPLETED.search(joined):
        # Collect ALL quest names when multiple GetQuestCompleted conditions exist
        quest_names: List[str] = []
        for c in conds:
            if "GetQuestCompleted" not in c:
                continue
            qn = clean_full(parse_quest_name_from_condition(c))
            if qn:
                qn = qn.replace('"', "").strip()
                if qn and qn not in quest_names:
                    quest_names.append(qn)

        if len(quest_names) >= 2:
            how = "Complete the following quests to unlock this title:\n" + "\n".join(f"- {n}" for n in quest_names)
            return how, "N/A", None, "quest", extra

        qname = quest_names[0] if quest_names else (clean_full(parse_quest_name_from_condition(joined)) or "Unknown Quest")
        qname = qname.replace('"', "").strip()
        return f"Complete the Quest:\n{qname}", "N/A", None, "quest", extra

    # --- Entitlements ---
    if RE_HAS_ENTITLEMENT.search(joined):
        ent_edids: List[str] = []
        for c in conds:
            if "HasEntitlement" not in c:
                continue
            ee = parse_entitlement_edid_from_condition(c)
            if ee:
                ent_edids.append(ee)
        extra["entitlementEdids"] = ent_edids

                # Pick ONLY real title entitlements.
        # Must contain camptitle or playertitle.
        # Reject gameboards, framed art, plushies, bundles, icons.

        def _is_valid_title_entitlement(edid: str, kind: str) -> bool:
            if not edid:
                return False

            e = edid.lower()

            # normalize common noise
            e = e.replace("_entm_", "_")

            # must contain correct title keyword
            if kind == "camp":
                if "camptitle" not in e:
                    return False
            elif kind == "player":
                if "playertitle" not in e:
                    return False
            else:
                return False

            # reject non-title storefront items
            blacklist = [
                "gameboard",
                "corkboard",
                "framed",
                "plushie",
                "icon",
                "bundle"
            ]

            for bad in blacklist:
                if bad in e:
                    return False

            return True

        img_ent = ""
        for e in ent_edids:
            if _is_valid_title_entitlement(e, kind):
                img_ent = e
                break

        extra["imageEntitlementEdid"] = img_ent

        # Priority: Community -> MiniSeason -> SCORE season -> ATX -> other

        # Bethesda data issue: House Finalist should be treated as Community acquisition
        if any("HOUSEFINALIST" in (e or "").upper() for e in ent_edids):
            return "Awarded through a Bethesda community event or promotion.", "N/A", None, "community", extra

        if any(RE_COMMUNITY.search(e) for e in ent_edids):
            return "Awarded through a Bethesda community event or promotion.", "N/A", None, "community", extra

        # Mini Season
        ms = next((e for e in ent_edids if RE_MINISEASON.search(e)), None)
        if ms:
            tok = ms
            idx = tok.lower().find("score_miniseason_")
            tok2 = tok[idx + len("SCORE_MiniSeason_"):] if idx != -1 else tok
            cut_idx = tok2.upper().find("_ENTM_")
            if cut_idx != -1:
                tok2 = tok2[:cut_idx]
            # Capture year BEFORE stripping it
            year = None
            my = re.match(r"^(\d{4})_", tok2)
            if my:
                year = my.group(1)

            tok2 = re.sub(r"^\d{4}_", "", tok2)  # drop leading year
            name = prettify_token_words(tok2)
            extra.update({"miniSeasonRaw": tok2, "miniSeasonName": name, "miniSeasonYear": year})

            if year:
                return f"Purchase with tickets from the {name} Mini Season board.", "N/A", None, "miniseason", extra

            return f"Purchase with tickets from the {name} Mini Season board.", "N/A", None, "miniseason", extra

        # SCORE season
        season_num: Optional[int] = None
        season_edid: Optional[str] = None

        def _is_player_title_entitlement(ed: str) -> bool:
            s = (ed or "").lower()
            return ("playertitle" in s) and ("gameboard" not in s) and ("corkboard" not in s) and ("endofseasonart" not in s)

        def _is_camp_title_entitlement(ed: str) -> bool:
            s = (ed or "").lower()
            return ("camptitle" in s) and ("gameboard" not in s) and ("corkboard" not in s) and ("endofseasonart" not in s)

        # Prefer the entitlement that is actually the title, not the gameboard/framed art gate.
        preferred = None
        for e in ent_edids:
            if kind == "player" and _is_player_title_entitlement(e):
                preferred = e
                break
            if kind == "camp" and _is_camp_title_entitlement(e):
                preferred = e
                break

        search_list = [preferred] if preferred else []
        search_list += [e for e in ent_edids if e and e != preferred]

        for e in search_list:
            m = RE_SCORE_SEASON.search(e)
            if m:
                season_num = safe_int(m.group(1), 0)
                season_edid = e
                break

        if season_num:
            sname = seasons.get(season_num, f"Season {season_num}")
            extra.update({"seasonNumber": season_num, "seasonName": sname})

            if kind == "player":
                claimed = None
                for c in conds:
                    if "HasEntitlement" in c and (season_edid or "") in c:
                        mq = RE_QUOTED.search(c)
                        if mq:
                            claimed = clean_full(mq.group(1))
                            break

                se = (season_edid or "").lower()
                cl = (claimed or "").lower()

                is_gameboard_gate = (
                    ("gameboard" in se) or ("corkboard" in se) or
                    ("gameboard" in cl) or ("corkboard" in cl)
                )

                is_framed_art_gate = (
                    ("endofseasonart" in se) or
                    (("framed art" in cl) and (not is_gameboard_gate))
                )

                if is_framed_art_gate:
                    return (
                        f"Unlocked if you have claimed the {sname} (Season {season_num}) Framed Art.",
                        "N/A",
                        season_num,
                        "season_score",
                        extra
                    )

                if is_gameboard_gate:
                    return (
                        f"Unlocked if you have claimed the {sname} (Season {season_num}) Gameboard.",
                        "N/A",
                        season_num,
                        "season_score",
                        extra
                    )

                return (
                    f"Purchase with tickets from the {sname} Scoreboard (Season {season_num})",
                    "N/A",
                    season_num,
                    "season_score",
                    extra
                )

            # Camp titles
            e_upper = (season_edid or "").upper()
            framed = ("ENDOFSEASONART" in e_upper)

            if framed:
                return f"Unlocked if you have claimed the {sname} (Season {season_num}) Framed Art.", "N/A", season_num, "season_score", extra

            # Direct title ENTM (e.g. S24: SCORE_S24_ENTM_CAMPTitles_Prefix_Alien)
            # — purchased with tickets, same as player titles from S19+
            if "_ENTM_CAMPTITLE" in e_upper and "GAMEBOARD" not in e_upper and "WALLDE" not in e_upper:
                return (
                    f"Purchase with tickets from the {sname} Scoreboard (Season {season_num})",
                    "N/A",
                    season_num,
                    "season_score",
                    extra
                )

            # Older seasons: gate on a Gameboard/Corkboard wall decoration
            if "CAMPTITLES" in e_upper and "GAMEBOARD" not in e_upper and "CORKBOARD" not in e_upper:
                return f"Unlocked if you have claimed the {sname} (Season {season_num}) Scoreboard.", "N/A", season_num, "season_score", extra

            return f"Unlocked if you have claimed the {sname} (Season {season_num}) Gameboard.", "N/A", season_num, "season_score", extra

        # ATX standard
        if any(RE_ATX.search(e) for e in ent_edids):

            # Fallout 1st titles: free claim for members
            if any(("ATX_F1_" in (e or "").upper()) for e in ent_edids):
                return "Free to claim from the Atom Shop\nfor Fallout 1st members.", "N/A", None, "atx", extra

            return "Can be purchased with certain bundles from the Atom Shop.", "N/A", None, "atx", extra

        # PTS titles: special rule
        if any(str(e).upper().startswith("PTS_") for e in ent_edids):
            return "Log into the PTS and play for 15 minutes.", "N/A", None, "pts", extra

        return "Unlocked via account entitlement.", "N/A", None, "entitlement", extra

    # --- COBJ proxy (can mean: event/activity BOOK drop OR challenge unlock via GNAM) ---
    if RE_COBJ_REF.search(joined):
        token = cobj_token_from_condition(conds)
        extra["cobjToken"] = token

        # Strict BOOK -> LVLI -> GMRW ParentQuest resolution (no token guessing)
        how_event = "Complete the Event/Activity: (unknown)"
        how_from_parentquest = None

        # Pull COBJ FormID from the condition text
        cobj_formid = None
        for c in conds:
            if ("[COBJ:" in c) or ("COBJ:" in c):
                cobj_formid = parse_cobj_formid_from_condition(c)
                if cobj_formid:
                    break

        if not cobj_formid:
            return how_event, "N/A", None, "event_activity", extra

        extra["cobjFormId"] = cobj_formid

        # Hidden unlock: the recipe is taught when the player eats / picks up an
        # item or reaches a quest step (not a plan drop, not a challenge).
        _hu = (HIDDEN_UNLOCKS or {}).get(cobj_formid.upper())
        if _hu:
            extra["learnMethod"] = _hu["learn_method"]
            extra["hiddenUnlockTrigger"] = _hu["trigger"]
            if _hu.get("gnam_full"):
                extra["cobjGNAM_FULL"] = _hu["gnam_full"]
            ut = "quest" if _hu["trigger"] == "quest" else "hidden_unlock"
            return _hu["how"], "N/A", None, ut, extra

        # Locate the COBJ row so we can inspect GNAM_* (BOOK vs CHAL)
        cobj_row = None
        for rr in cobj_rows:
            if (rr.get("FormID") or "").strip().upper() == cobj_formid:
                cobj_row = rr
                break

        # Fallback: when COBJ row is missing from the export (common for
        # newer content like WorldPets / SDOW titles), reverse-lookup via
        # BOOK rows that reference this COBJ FormID in their Ref* columns.
        # This gives us the BOOK row, from which we can extract the LVLI
        # references and continue the normal resolution chain.
        if not cobj_row:
            for br in book_rows:
                for bk, bv in br.items():
                    if not bk.startswith("Ref") or not bv:
                        continue
                    if cobj_formid in (bv or "").upper():
                        # Build a synthetic cobj_row with GNAM pointing to this BOOK
                        cobj_row = {
                            "FormID": cobj_formid,
                            "GNAM_FormID": (br.get("FormID") or "").strip(),
                            "GNAM_EDID": (br.get("EDID") or "").strip(),
                            "GNAM_FULL": (br.get("FULL") or "").strip(),
                        }
                        # Copy BOOK Ref* columns so the COBJ fallback LVLI scan
                        # (further below) can find [LVLI:...] references.
                        for rk, rv in br.items():
                            if rk.startswith("Ref") and rv:
                                cobj_row[rk] = rv
                        extra["cobjSynthFromBook"] = True
                        break
                if cobj_row:
                    break

        if cobj_row:
            gnam_edid = (cobj_row.get("GNAM_EDID") or "").strip()
            gnam_full = (cobj_row.get("GNAM_FULL") or "").strip()
            gnam_form = (cobj_row.get("GNAM_FormID") or "").strip().upper()

            # If GNAM is a BOOK FormID, resolve Event/Activity via:
            #   (1) BOOK -> LVLI_Entries (LVLO_Reference) -> LVLI -> GMRW
            #   (2) fallback to BOOK row Ref* -> LVLI -> GMRW (older shape)
            if gnam_form and re.fullmatch(r"[0-9A-F]{8}", gnam_form):

                pq = None

                # (1) Preferred: scan LVLI_Entries for BOOK refs
                pq_a, picked_lvli_a, dbg_a = book_to_gmrw_parentquest_via_lvli_entries(
                    gnam_form,
                    lvli_entry_rows,
                    lvli_refby_rows,
                    gmrw_by_formid,
                    lvli_list_rows,
                    lvli_parent_map=lvli_parent_map,
                )
                extra["bookLvliGmrwViaEntries"] = dbg_a
                if pq_a:
                    pq = pq_a
                    extra["bookLvliPickedViaEntries"] = picked_lvli_a

                # (2) Fallback: older BOOK.Ref* -> LVLI links
                if not pq:
                    pq_b, dbg_b = book_lvli_gmrw_parentquest(
                        book_rows,
                        lvli_refby_rows,
                        gmrw_by_formid,
                        gnam_form,
                        lvli_list_rows
                    )
                    extra["bookLvliGmrw"] = dbg_b
                    pq = pq_b

                if pq:
                    parsed = parse_parentquest_label(pq)
                    if parsed:
                        lk, ln = parsed
                        how_from_parentquest = f"Complete the {lk}: {ln}"
                        how_event = how_from_parentquest

                                        # ------------------------------------------------------------
                # Party Crasher creature drops (no GMRW parent quest)
                # If the BOOK is only referenced by LLD_Creature_*_PartyCrasher lists,
                # show: "Drops from Party Crasher Creatures."
                # ------------------------------------------------------------
                if not how_from_parentquest:
                    try:
                        # Candidate LVLIs come from the LVLI_Entries scan debug
                        cand_ids = []
                        dbg_a = extra.get("bookLvliGmrwViaEntries") or {}
                        for k in ("candidateLvliFormIdsFiltered", "candidateLvliFormIdsAll"):
                            v = dbg_a.get(k)
                            if isinstance(v, list):
                                cand_ids.extend([str(x).strip().upper() for x in v if str(x).strip()])

                        # De-dupe preserving order
                        seen = set()
                        cand_ids = [x for x in cand_ids if not (x in seen or seen.add(x))]

                        # Map FormID -> EDID via LVLI list rows
                        edids = []
                        for fid in cand_ids:
                            for lr in lvli_list_rows:
                                rr_f = (lr.get("LVLI_FormID") or lr.get("FormID") or "").strip().upper()
                                if rr_f == fid:
                                    ed = (lr.get("LVLI_EDID") or lr.get("EDID") or "").strip()
                                    if ed:
                                        edids.append(ed)
                                    break

                        blob = " ".join(edids).lower()
                        if ("partycrasher" in blob) and ("lld_creature" in blob):
                            how_event = "Drops from Party Crasher Creatures."
                    except Exception:
                        pass

                                    # Fallback: resolve via LVLI that references this COBJ (COBJ "Referenced By" list),
            # then map LVLI FormID -> GMRW ParentQuestDisplay.
            if not how_from_parentquest:
                # Collect all LVLI candidates and skip cut-content lists (DEL/CUT/POST/ZZZ/ZZZZ)
                lvli_candidates: List[str] = []

                # Helper: try to get LVLI EDID from:
                #  1) the string itself (often "SomeEdid [LVLI:DEADBEEF]")
                #  2) lvli_list_rows lookup by FormID
                def _lvli_edid_for(fid8: str, s: str = "") -> str:
                    # (1) parse "EDID [LVLI:XXXXXXXX]" if present
                    if s:
                        m_ed = re.search(r"\b([A-Za-z0-9_]+)\s*\[LVLI:[0-9A-Fa-f]{8}\]", s)
                        if m_ed:
                            return (m_ed.group(1) or "").strip()

                    # (2) lookup in LVLI list rows
                    f = (fid8 or "").strip().upper()
                    if not f:
                        return ""
                    for rr in lvli_list_rows:
                        rr_f = (rr.get("LVLI_FormID") or rr.get("FormID") or "").strip().upper()
                        if rr_f == f:
                            return (rr.get("LVLI_EDID") or rr.get("EDID") or "").strip()
                    return ""

                # Pull candidates from any field containing [LVLI:XXXXXXXX]
                for k, v in cobj_row.items():
                    if not v:
                        continue
                    s = str(v)

                    # Match [LVLI:XXXXXXXX] (preferred)
                    for m in re.finditer(r"\[LVLI:([0-9A-Fa-f]{8})\]", s):
                        fid = m.group(1).upper()
                        lvli_candidates.append(fid)

                    # Also support odd legacy shapes like "[XXXXXXXX]" when LVLI: token is present
                    if "LVLI:" in s:
                        m2 = re.search(r"\[([0-9A-Fa-f]{8})\]", s)
                        if m2:
                            lvli_candidates.append(m2.group(1).upper())

                # De-dupe preserving order
                seen = set()
                lvli_candidates = [x for x in lvli_candidates if not (x in seen or seen.add(x))]

                # Filter out cut-content LVLIs by EDID
                filtered: List[str] = []
                for fid in lvli_candidates:
                    ed = _lvli_edid_for(fid)
                    if ed and starts_cut(ed):
                        continue
                    filtered.append(fid)

                extra["cobjLvliCandidatesAll"] = lvli_candidates
                extra["cobjLvliCandidatesFiltered"] = filtered

                # Pick the first LVLI that resolves a ParentQuest label; otherwise keep first filtered
                lvli_formid = None
                pq2 = None

                for fid in filtered:
                    pq_try = lvli_to_gmrw_parentquest(lvli_refby_rows, gmrw_by_formid, fid, lvli_list_rows)
                    if not pq_try:
                        pq_try = gmrw_by_formid.get(fid)
                    if pq_try:
                        lvli_formid = fid
                        pq2 = pq_try
                        break

                if not lvli_formid and filtered:
                    lvli_formid = filtered[0]

                extra["cobjReferencedByLvli"] = lvli_formid
                if pq2:
                    extra["cobjLvliToGmrwParentQuest"] = pq2

                if lvli_formid:
                    pq2 = lvli_to_gmrw_parentquest(
                        lvli_refby_rows,
                        gmrw_by_formid,
                        lvli_formid,
                        lvli_list_rows
                    )

                    # Extra fallback: if LVLI_Refs has no :GMRW refs, try resolving directly from the LVLI FormID
                    # using the "any ref formid -> parentquest" map.
                    if not pq2:
                        pq2 = gmrw_by_formid.get(lvli_formid)

                    extra["cobjLvliToGmrwParentQuest"] = pq2

                    if pq2:
                        parsed2 = parse_parentquest_label(pq2)
                        if parsed2:
                            lk2, ln2 = parsed2
                            how_from_parentquest = f"Complete the {lk2}: {ln2}"
                            how_event = how_from_parentquest

            extra.update({
                "cobjGNAM_EDID": gnam_edid,
                "cobjGNAM_FULL": gnam_full,
                "cobjGNAM_FormID": gnam_form,
            })

            # --- COBJ GNAM -> CHALLENGE unlock ---
            # Example: GNAM_EDID = Challenge_Lifetime_... and GNAM_FULL = "Build decorative furnishings..."
            # Also catches namespaced challenge prefixes like HTO_Challenge_Lifetime_... (Hostile Takeover / Infestations).
            if (
                gnam_edid.startswith("Challenge_")
                or re.match(r"^[A-Za-z0-9]+_Challenge_", gnam_edid)
                or (gnam_form and gnam_full and "CHAL:" in gnam_full)
            ):
                               # Resolve CHAL strictly by EDID as exported (no prefix stripping)
                # Note: chal_by_edid uses lowercase keys
                chal_key = gnam_edid
                row = chal_by_edid.get(chal_key.lower())

                if row:
                    chal_edid2 = (row.get("EDID") or "").strip()
                    full = clean_full(row.get("FULL")) or clean_full(gnam_full) or clean_full(chal_edid2) or clean_full(chal_key) or "Challenge"
                    cnam = (row.get("CNAM") or "").strip() or "Challenge"

                    # Guard: skip appending if the FULL already ends with an x## suffix.
                    _already_has_x = bool(re.search(r"\bx\d+\s*$", full, flags=re.IGNORECASE))

                    # Encounter counters for GNAM-routed challenges too (Enc##, EncAll)
                    mcount = re.search(r"_Enc(?:\d+|All)_(\d+)\b", chal_edid2, flags=re.IGNORECASE)
                    if mcount and not _already_has_x:
                        full = f"{full} x{mcount.group(1)}"
                    elif not _already_has_x:
                        # Generic challenge target count (same logic as direct CHAL path)
                        target = None
                        for k in ("TNAM", "TargetCount", "Target Count", "DATA - Target Count", "CTDA - Comparison Value"):
                            v = (row.get(k) or "").strip() if isinstance(row.get(k), str) else row.get(k)
                            if v is None:
                                continue
                            try:
                                target = int(float(str(v).strip()))
                                break
                            except Exception:
                                pass

                        if target and target > 1:
                            full = f"{full} x{target}"

                    extra.update({"chalEdid": chal_edid2, "chalCNAM": cnam, "chalFULL": full})
                    if cnam.lower() == "challenge":
                        return f"Complete the Challenge:\n{full}", "N/A", None, "challenge", extra
                    return f"Complete the {cnam} Challenge:\n{full}", "N/A", None, "challenge", extra

                # If CHAL row not found, still treat as challenge unlock
                fallback_full = clean_full(gnam_full) or clean_full(gnam_edid) or "Challenge"
                return f"Complete the Challenge:\n{fallback_full}", "N/A", None, "challenge", extra

        # --- LVLI entry extra conditions ---
        # Some titles have additional prerequisites gated at the LVLI entry level
        # rather than the PLYT/CMPT record itself (e.g. "Gardener" requires learning
        # 3 flower crown plans before it can drop from The Big Bloom). Surface these
        # so the player knows the full unlock requirement.
        #
        # Name resolution chain: condition COBJ FormID -> COBJ row GNAM_FormID
        #   -> BOOK FormID -> BOOK FULL (e.g. "Plan: Flower Crown - Carnal Weeper")
        #
        # Filtering rules (applied per condition string):
        #   - Skip anything containing "condproxy" (the "already claimed" exclusion gate)
        #   - Skip conditions with flag 00000000 (not-equal / OR exclusion gate)
        #   - Keep positive HasLearnedRecipe conditions with flag 10000000 (AND = 1)
        _gnam_for_extra = (extra.get("cobjGNAM_FormID") or "").strip().upper()
        if _gnam_for_extra and re.fullmatch(r"[0-9A-F]{8}", _gnam_for_extra):
            _lvli_extra_raw: List[str] = []
            for _erow in lvli_entry_rows:
                if _gnam_for_extra not in (_erow.get("LVLO_Reference") or "").upper():
                    continue
                for _ec in extract_conditions(_erow):
                    _ec_lo = _ec.lower()
                    if "condproxy" in _ec_lo:
                        continue
                    if " 00000000 " in _ec:  # not-equal / OR exclusion gate
                        continue
                    if re.search(r"haslearnedrecipe\(", _ec_lo):
                        _lvli_extra_raw.append(_ec)
                if _lvli_extra_raw:
                    break  # only use the matching entry row (all 3 conditions are on it)

            if _lvli_extra_raw:
                extra["lvliExtraConditions"] = _lvli_extra_raw
                _plan_names: List[str] = []

                # Build a quick BOOK FormID -> FULL lookup (used for name resolution below)
                _book_full_by_fid: Dict[str, str] = {}
                for _br in book_rows:
                    _bfid = (_br.get("FormID") or "").strip().upper()
                    _bfull = (_br.get("FULL") or "").strip()
                    if _bfid and _bfull:
                        _book_full_by_fid[_bfid] = _bfull

                for _ec in _lvli_extra_raw:
                    _name: Optional[str] = None
                    _cobj_fid = parse_cobj_formid_from_condition(_ec)
                    if _cobj_fid:
                        # COBJ row -> GNAM_FormID (the BOOK this recipe teaches)
                        for _cr in cobj_rows:
                            if (_cr.get("FormID") or "").strip().upper() == _cobj_fid:
                                _book_fid = (_cr.get("GNAM_FormID") or "").strip().upper()
                                if _book_fid:
                                    _name = _book_full_by_fid.get(_book_fid)
                                # Final fallback: GNAM_FULL if xEdit embedded it
                                if not _name:
                                    _name = (_cr.get("GNAM_FULL") or "").strip() or None
                                break
                    if _name:
                        _plan_names.append(_name)

                if _plan_names:
                    extra["lvliExtraPlanNames"] = _plan_names
                    how_event += (
                        "\nRequires learning the following plans first:\n"
                        + "\n".join(f"- {n}" for n in _plan_names)
                    )

        # --- Otherwise: treat as BOOK-drop event/activity title recipe ---
        prefer_lvli = None
        if isinstance(extra.get("bookLvliPickedViaEntries"), str):
            prefer_lvli = extra.get("bookLvliPickedViaEntries")

        dr = lvli_drop_rate_from_cobj_lvli(
            cobj_rows, lvli_entry_rows, lvli_list_rows, glob_rows, cobj_formid,
            prefer_lvli_formid=prefer_lvli,
            lvli_parent_map=lvli_parent_map,
            curv_pts_by_formid=curv_pts_by_formid,
        )
        return how_event, (dr or "N/A"), None, "event_activity", extra

    # --- HasLearnedRecipe without [COBJ:] ---
    if "HasLearnedRecipe(" in joined:
        return "Unlocks after learning the required plan.", "N/A", None, "learned", extra

    return "Unlock condition present (unclassified).", "N/A", None, "other", extra


def git_show_json(rev: str, path: str) -> Optional[dict]:
    try:
        out = subprocess.check_output(["git", "show", f"{rev}:{path}"], stderr=subprocess.DEVNULL)
        return json.loads(out.decode("utf-8"))
    except Exception:
        return None


# LVLI entry condition that removes a title BOOK from the pool once learnt:
#   Subject.HasLearnedRecipe(00 00 00, 00 00, <proxy> [COBJ:xxxxxxxx], ...) 10000000 0.000000
# The 8-char field is xEdit's condition-type bits: char 1 = "Equal to" (1) or
# "Not equal to" (0), char 4 = OR. So the not-yet-learnt gate is written two
# ways in the files — "10000000 0.000000" (== 0) and "00000000 1.000000"
# (!= 1, e.g. The Big Bloom's Gardener). "10000000 1.000000" (== 1) is a
# PREREQUISITE ("must already know the flower crown plans"), not a gate.
# i.e. "only roll this entry while HasLearnedRecipe(<proxy COBJ>) is 0". That
# condition IS the game's "stops dropping once learnt" flag — the BOOK record
# itself carries nothing (DNAM_Flags is the same on titles that do and don't).
_HLR_ENTRY_RE = re.compile(
    r"HasLearnedRecipe\([^)]*\[COBJ:([0-9A-Fa-f]{8})\][^)]*\)\s*([01]{8})\s+(-?[\d.]+)",
    re.IGNORECASE)
_COND_COBJ_RE = re.compile(r"HasLearnedRecipe\([^)]*\[COBJ:([0-9A-Fa-f]{8})\]", re.IGNORECASE)


def book_stops_dropping_map(lvli_entry_rows, book_rows=None) -> Dict[str, bool]:
    """BOOK FormID AND proxy-COBJ FormID -> stops dropping once learnt.

    Same rule as the plan checklists (build_plan_obtain_json.resolve_stops_dropping):
      True  -> at least one leveled-list entry for the BOOK is gated on
               HasLearnedRecipe(<COBJ>) == 0, so it leaves the pool once learnt
      False -> the BOOK sits in leveled lists but no entry gates on it
      (absent -> in no leveled list: bought / quest / scoreboard, so the page
       shows "Drop: N/A" instead)

    Keyed by the proxy COBJ as well as the BOOK so a title can be looked up from
    its own PLYT/CMPT condition. That matters for titles with TWO unlock
    conditions (Festive: HasLearnedRecipe OR HasEntitlement), which the
    resolver files as "atx" and never attaches a cobjGNAM to.
    """
    out: Dict[str, bool] = {}
    for r in lvli_entry_rows:
        ref = (r.get("LVLO_Reference") or "").strip()
        if ":BOOK" not in ref.upper():
            continue
        book = ref.split(":")[0].strip().upper()
        conds = " ".join((r.get(f"Cond{i}") or "") for i in range(1, 11))
        gated = False
        for m in _HLR_ENTRY_RE.finditer(conds):
            try:
                equal = m.group(2)[0] == "1"
                val = float(m.group(3))
                if (equal and val == 0.0) or (not equal and val == 1.0):
                    gated = True
                    cobj = m.group(1).upper()
                    out[cobj] = True
            except ValueError:
                pass
        out[book] = out.get(book, False) or gated
    # BOOK refs list its proxy COBJ: carry False (in lists, never gated) onto
    # the COBJ key too, so a condition-only lookup can still answer "No".
    for r in book_rows or []:
        book = (r.get("FormID") or "").strip().upper()
        if book not in out:
            continue
        for k, v in r.items():
            if k and k.startswith("Ref") and v and ":COBJ" in v.upper():
                cobj = v.split(":")[0].strip().upper()
                out.setdefault(cobj, out[book])
    return out


def title_stops_dropping(stops_map: Dict[str, bool], conds, extra) -> Optional[bool]:
    """Look a title up by the proxy COBJ in its own conditions, then by its BOOK."""
    for c in conds or []:
        for m in _COND_COBJ_RE.finditer(c or ""):
            v = stops_map.get(m.group(1).upper())
            if v is not None:
                return v
    return stops_map.get(((extra or {}).get("cobjGNAM_FormID") or "").strip().upper())


def main() -> int:
    ap = argparse.ArgumentParser()

    ap.add_argument("--tsv-root", required=False, default=None)

    ap.add_argument("--cmpt", action="append", required=False)
    ap.add_argument("--plyt", action="append", required=False)
    ap.add_argument("--book", action="append", required=False)
    ap.add_argument("--cobj", action="append", required=False)
    ap.add_argument("--glob", action="append", required=False)
    ap.add_argument("--gmrw", action="append", required=False)
    ap.add_argument("--lvli", action="append", required=False)
    ap.add_argument("--chal", action="append", required=False)
    ap.add_argument("--cndf", action="append", required=False)
    ap.add_argument("--entm", action="append", required=False)
    ap.add_argument("--curv", action="append", required=False)

    ap.add_argument("--seasons", required=False, default=None)
    ap.add_argument("--outdir", required=True)

    args = ap.parse_args()

    global EVENT_ROUTES
    try:
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import title_event_routes
        root = args.tsv_root or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tsv")
        EVENT_ROUTES = title_event_routes.precompute(root)
        print(f"[titles] event reward routes read from the game files: {len(EVENT_ROUTES)} title recipe(s)")
    except Exception as exc:          # never block the titles build on it
        print(f"[titles] WARNING: event reward routes unavailable ({exc}); using the hand tables")
        EVENT_ROUTES = None

    # Hidden learned-recipe unlocks (eat / pick up / quest script), read from
    # COBJ2 learn methods by learn_unlocks.py. e.g. eat a Gold Axolotl -> Gillded.
    global HIDDEN_UNLOCKS
    try:
        import learn_unlocks
        _root = args.tsv_root or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tsv")
        HIDDEN_UNLOCKS = learn_unlocks.load(_root)
        print(f"[titles] hidden learned-recipe unlocks read from the game files: {len(HIDDEN_UNLOCKS)}")
    except Exception as exc:
        print(f"[titles] WARNING: hidden unlocks unavailable ({exc})")
        HIDDEN_UNLOCKS = {}

    global ENEMY_DROPS
    try:
        import title_enemy_drops
        ENEMY_DROPS = title_enemy_drops.load(args.tsv_root or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tsv"))
        print(f"[titles] titles dropped by a named enemy: {len(ENEMY_DROPS)}")
    except Exception as exc:
        print(f"[titles] WARNING: enemy drops unavailable ({exc})")
        ENEMY_DROPS = {}

    args.cmpt = _autofill_paths(args.tsv_root, args.cmpt, ["**/*CMPT*.tsv"])
    args.plyt = _autofill_paths(args.tsv_root, args.plyt, ["**/*PLYT*.tsv", "**/*Player*Title*.tsv", "**/*PlayerTitles*.tsv"])
    args.book = _autofill_paths(args.tsv_root, args.book, ["**/*BOOK*.tsv"])
    args.cobj = _autofill_paths(args.tsv_root, args.cobj, ["**/*COBJ*.tsv"])
    args.glob = _autofill_paths(args.tsv_root, args.glob, ["**/*GLOB*.tsv"])
    args.gmrw = _autofill_paths(args.tsv_root, args.gmrw, ["**/*GMRW*.tsv"])
    args.lvli = _autofill_paths(args.tsv_root, args.lvli, ["**/*LVLI*.tsv"])
    args.chal = _autofill_paths(args.tsv_root, args.chal, ["**/*CHAL*.tsv"])
    args.cndf = _autofill_paths(args.tsv_root, args.cndf, ["**/*CNDF*.tsv"])
    args.entm = _autofill_paths(args.tsv_root, args.entm, ["**/*ENTM*.tsv"])
    args.curv = _autofill_paths(args.tsv_root, args.curv, ["**/*CURV*POINTS*.tsv"])

    missing = []
    if not args.cmpt: missing.append("--cmpt (or auto via --tsv-root)")
    if not args.plyt: missing.append("--plyt (or auto via --tsv-root)")
    if not args.book: missing.append("--book (or auto via --tsv-root)")
    if not args.cobj: missing.append("--cobj (or auto via --tsv-root)")
    if not args.glob: missing.append("--glob (or auto via --tsv-root)")
    if not args.gmrw: missing.append("--gmrw (or auto via --tsv-root)")
    if not args.lvli: missing.append("--lvli (or auto via --tsv-root)")
    if not args.chal: missing.append("--chal (or auto via --tsv-root)")
    if not args.cndf: missing.append("--cndf (or auto via --tsv-root)")
    # ENTM is optional for pure title JSON, but required for images manifest
    if not args.entm: print("[WARN] No ENTM TSV provided; titles_images_manifest.json will be empty.", file=sys.stderr)
    if missing:
        raise SystemExit("Missing required TSV inputs: " + ", ".join(missing))

    os.makedirs(args.outdir, exist_ok=True)
    global _HOSTED_TITLE_ART
    _HOSTED_TITLE_ART = reusable_images.build_index(args.outdir)
    _MINI_SEASON_TITLE_ART.update(load_mini_season_title_art(args.outdir))
    print("[titles] " + _HOSTED_TITLE_ART.summary(), file=sys.stderr)

    # ------------------------------------------------------------
    # Release dates
    # Priority (highest first):
    #   1. Manual override in tsv/title_release_overrides.json
    #   2. First-seen TSV month (derived from CMPT_/PLYT_Export_<Month>_<Year>.tsv
    #      history, persisted to tsv/title_first_seen.json so old TSVs can be
    #      rotated out without losing the date)
    #   3. Previously-stored releaseDate in dist/titles_camp.json /
    #      dist/titles_player.json (persistence across runs)
    #   4. Today's date (UTC) — only hit for a brand new title that has not
    #      yet been picked up by the first-seen scan
    #
    # If a title is first seen in the OLDEST TSV available for its kind, the
    # month is dropped (year-only) because the real release could pre-date
    # our oldest snapshot — see release_label_from_yearmonth().
    # ------------------------------------------------------------
    overrides = load_release_overrides(args.tsv_root)

    # Season StartDate map (e.g. {20: "2025-03-18", 24: "2026-03-03"}) and
    # LTB bundle date map (entitlement EDID -> bundle.released). These power
    # the resolve_phrase_release() rules slotted between manual overrides
    # and the first-seen TSV scan.
    seasons_start_dates = seasons_start_date_map(args.seasons)
    ltb_title_dates = load_ltb_title_dates(args.outdir)

    # First-seen scan (chronological CMPT_/PLYT_Export_*.tsv walk)
    _camp_first_seen_raw, _camp_oldest_raw = build_first_seen_map(args.tsv_root, "CMPT", "camp")
    _player_first_seen_raw, _player_oldest_raw = build_first_seen_map(args.tsv_root, "PLYT", "player")
    (
        camp_first_seen,
        player_first_seen,
        camp_oldest_ym,
        player_oldest_ym,
    ) = load_or_merge_first_seen_store(
        args.tsv_root,
        _camp_first_seen_raw, _camp_oldest_raw,
        _player_first_seen_raw, _player_oldest_raw,
    )

    prev_camp_release = load_previous_release_dates(os.path.join(args.outdir, "titles_camp.json"))
    prev_player_release = load_previous_release_dates(os.path.join(args.outdir, "titles_player.json"))

    today_str = today_ymd_utc()

    # "New" cutoff: any item whose releaseDate is within the last 30 days
    # gets isNew=True, so the frontend can flag recent additions for easy
    # visual scanning. Rolls off automatically — no manual maintenance.
    _new_cutoff_dt = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)
    new_cutoff_str = _new_cutoff_dt.strftime("%Y-%m-%d")

    seasons = {}
    if args.seasons and os.path.isfile(args.seasons):
        seasons = seasons_map(args.seasons)

    cmpt_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.cmpt], "FormID")
    plyt_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.plyt], "FormID")
    book_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.book], "FormID")
    cobj_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.cobj], "FormID")
    glob_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.glob], "FormID")
    gmrw_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.gmrw], "FormID")
    chal_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.chal], "FormID")
    cndf_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.cndf], "FormID")

    # CURV points index: curv_formid → sorted list of (x, y) points
    curv_pts_by_formid: Dict[str, List[Tuple[float, float]]] = {}
    if args.curv:
        for curv_path in args.curv:
            for r in read_tsv_rows(curv_path):
                fid = (r.get("CURV_FormID") or r.get("FormID") or "").strip()
                x_val = safe_float(r.get("X") or "", None)
                y_val = safe_float(r.get("Y") or "", None)
                if fid and x_val is not None and y_val is not None:
                    curv_pts_by_formid.setdefault(fid, []).append((x_val, y_val))
        for fid in curv_pts_by_formid:
            curv_pts_by_formid[fid].sort(key=lambda p: p[0])
        print(f"[CURV] Loaded {len(curv_pts_by_formid)} curve tables", file=sys.stderr)

    # ------------------------------------------------------------
    # ENTM storefront DDS index (safe even if ENTM TSV missing)
    # ------------------------------------------------------------
    entm_dds_by_edid: Dict[str, List[str]] = {}
    if args.entm:
        entm_rows = merge_rows_by_key([read_tsv_rows(p) for p in args.entm], "FormID")
        entm_dds_by_edid = entm_storefront_dds_index(entm_rows)

    # LVLI split (List vs Entries vs Referenced-by).
    lvli_list_rows: List[Dict[str, str]] = []
    lvli_entry_rows: List[Dict[str, str]] = []
    lvli_refby_rows: List[Dict[str, str]] = []

    for p in args.lvli:
        rows = read_tsv_rows(p)
        if not rows:
            continue

        headers = set(rows[0].keys())

        # Refs file: LVLI_Refs.tsv
        # Substring match handles prefixed headers (e.g. LVLI_ReferencedByCount)
        # from newer xEdit exports that prefix all type-specific columns.
        if any("ReferencedByCount" in h for h in headers):
            lvli_refby_rows.extend(rows)
            continue

        # Entries file: LVLI_Entries.tsv
        # Same prefix-tolerant check for EntryIndex / LVLO_Reference
        if any("EntryIndex" in h or "LVLO_Reference" in h for h in headers):
            lvli_entry_rows.extend(rows)
            continue

        # List file: LVLI_List.tsv (everything else LVLI-ish)
        lvli_list_rows.extend(rows)

    # -----------------------------------------------------------------------
    # LVLI parent map: child LVLI FormID -> set of parent LVLI FormIDs
    # Used to resolve sub-list chaining (e.g. BOOK -> sub-list -> tier list).
    # -----------------------------------------------------------------------
    lvli_parent_map: Dict[str, set] = {}
    _hex8_colon_re = re.compile(r"([0-9A-F]{8})[^:]*:[^:]+:LVLI", re.IGNORECASE)
    for _r in lvli_entry_rows:
        _ref = (_r.get("LVLO_Reference") or "").strip()
        if not _ref or ":LVLI" not in _ref.upper():
            continue
        _parent_fid = (_r.get("LVLI_FormID") or _r.get("FormID") or "").strip().upper()
        if not _parent_fid or not re.fullmatch(r"[0-9A-F]{8}", _parent_fid):
            continue
        for _m in _hex8_colon_re.finditer(_ref):
            _child_fid = _m.group(1).upper()
            lvli_parent_map.setdefault(_child_fid, set()).add(_parent_fid)

    print(
        f"[LVLI parent map] {len(lvli_parent_map)} child->parent relationships built",
        file=sys.stderr,
    )

    # --- LVLI bucket diagnostics (always emit so CI logs are searchable) ---
    print(
        f"[LVLI split] list_rows={len(lvli_list_rows)} "
        f"entry_rows={len(lvli_entry_rows)} "
        f"refby_rows={len(lvli_refby_rows)}",
        file=sys.stderr,
    )
    if not lvli_refby_rows:
        print(
            "[LVLI WARN] lvli_refby_rows is EMPTY — event/activity name resolution will "
            "show '(unknown)'. Check that LVLI_Refs.tsv is present and its headers contain "
            "'ReferencedByCount' (exact or prefixed as LVLI_ReferencedByCount).",
            file=sys.stderr,
        )
    if not lvli_entry_rows:
        print(
            "[LVLI WARN] lvli_entry_rows is EMPTY — drop-rate calculation will fall back to N/A. "
            "Check that LVLI_Entries.tsv is present and its headers contain "
            "'EntryIndex' or 'LVLO_Reference'.",
            file=sys.stderr,
        )

    # build lookup maps AFTER all TSVs are loaded
    tradeable_by_book = book_tradeable_map(book_rows)
    stops_by_book = book_stops_dropping_map(lvli_entry_rows, book_rows)
    gmrw_by_token = gmrw_parentquest_map(gmrw_rows)
    gmrw_by_formid = gmrw_parentquest_by_any_ref_formid_map(gmrw_rows)
    gmrw_by_ref_formid = gmrw_by_formid
    chal_by_id, chal_by_edid = chal_maps(chal_rows)

    # CNDF
    cndf_by_id: Dict[str, Dict[str, str]] = {}
    for r in cndf_rows:
        fid = (r.get("FormID") or "").strip().upper()
        if fid:
            cndf_by_id[fid] = r

    # ANAM text -> how many records carry it (feeds fix_copied_title)
    camp_title_counts: Dict[str, int] = {}
    for _r in cmpt_rows:
        _t = (_r.get("ANAM - Title") or _r.get("ANAM") or "").strip().casefold()
        if _t:
            camp_title_counts[_t] = camp_title_counts.get(_t, 0) + 1
    player_title_counts: Dict[str, int] = {}
    for _r in plyt_rows:
        _t = ((_r.get("ANAM - Male Title") or "").strip() or (_r.get("BNAM - Female Title") or "").strip()).casefold()
        if _t:
            player_title_counts[_t] = player_title_counts.get(_t, 0) + 1

    # CAMP
    camp_items: List[Dict[str, Any]] = []
    for r in cmpt_rows:
        form_id = (r.get("FormID") or "").strip()
        edid = (r.get("EDID") or "").strip()
        title = (r.get("ANAM - Title") or r.get("ANAM") or "").strip()

        is_prefix_s = (r.get("PTPR - Is Prefix") or r.get("PTPR") or "").strip()
        is_suffix_s = (r.get("PTSU - Is Suffix") or r.get("PTSU") or "").strip()
        is_prefix = (is_prefix_s == "1" or is_prefix_s.lower() == "true")
        is_suffix = (is_suffix_s == "1" or is_suffix_s.lower() == "true")

        # Backfill is_prefix / is_suffix from the EDID when PTPR/PTSU are blank
        # (March 2026+ exports often leave these empty for ATX / SCORE titles
        # even though the EDID clearly carries _Prefix_ / _Suffix_ / _Both_).
        if not is_prefix and not is_suffix:
            af = affix_from_edid(edid)
            if af == "Prefix":          is_prefix = True
            elif af == "Suffix":        is_suffix = True
            elif af == "Prefix/Suffix": is_prefix = is_suffix = True

        conds = extract_conditions(r)

        # When ANAM is empty (newer March 2026+ exports), derive title from the
        # entitlement FULL embedded in the conditions (or, last resort, EDID).
        if not title:
            title = derive_title_from_conditions(edid, conds)
        else:
            title = fix_copied_title(edid, title, conds, camp_title_counts)

        how, dr, sn, unlock_type, extra = compute_unlock_and_rates(
            kind="camp",
            title_display=title,
            edid=edid,
            conds=conds,
            seasons=seasons,
            gmrw_by_token=gmrw_by_token,
            gmrw_by_formid=gmrw_by_formid,
            book_rows=book_rows,
            lvli_refby_rows=lvli_refby_rows,
            glob_rows=glob_rows,
            cobj_rows=cobj_rows,
            lvli_entry_rows=lvli_entry_rows,
            lvli_list_rows=lvli_list_rows,
            chal_by_id=chal_by_id,
            chal_by_edid=chal_by_edid,
            cndf_by_id=cndf_by_id,
            lvli_parent_map=lvli_parent_map,
            curv_pts_by_formid=curv_pts_by_formid,
        )

        # Event rewards read straight from the game files (title_event_routes,
        # 13 Oct 2026): which reward tier gives the title, that tier's own
        # conditions in words, and rng76's chance. When the files answer, the
        # hand-typed tables below are not used for this title.
        _edid_lower = edid.lower()
        _gen_how, _gen_dr = (None, None)
        if EVENT_ROUTES is not None:
            _gen_how, _gen_dr = EVENT_ROUTES.get((cobj_token_from_condition(conds) or "").upper(), (None, None))
        if _gen_how:
            how, dr = _gen_how, _gen_dr
            EVENT_ROUTES_USED.append(edid)
            if _edid_lower in HOW_TO_OBTAIN_OVERRIDES or _edid_lower in DROP_RATE_OVERRIDES:
                EVENT_ROUTES_SUPERSEDED.append(edid)
        else:
            # Manual overrides (howToObtain + dropRate) - only where the files
            # cannot answer yet.
            if _edid_lower in HOW_TO_OBTAIN_OVERRIDES:
                how = HOW_TO_OBTAIN_OVERRIDES[_edid_lower]
            if _edid_lower in DROP_RATE_OVERRIDES:
                dr = DROP_RATE_OVERRIDES[_edid_lower]

        how, _cut_unlock = fill_unknown(how, conds, extra)
        is_cut = starts_cut(edid) or _cut_unlock

        tradeable = False  # camp default
        k_edid = _norm_key(edid)
        k_title = _norm_key(title)
        if k_edid in tradeable_by_book:
            tradeable = tradeable_by_book[k_edid]
        elif k_title in tradeable_by_book:
            tradeable = tradeable_by_book[k_title]

        image_url = title_image_url("camp", extra)

        fid8 = (form_id or "").strip().upper()

        # Priority chain:
        #   1. Manual override in tsv/title_release_overrides.json
        #   2. Phrase / EDID rules (HTO -> June 2026, ATX bundle -> ltb date,
        #      "Purchase with tickets from {season}" -> season StartDate)
        #   3. First-seen TSV month (year-only if first seen in oldest TSV)
        #   4. Previous dist date (persistence)
        #   5. Today (truly new, not yet picked up by the first-seen scan)
        release_label = ""
        _phrase_date, _phrase_label = (None, None)
        if fid8 not in overrides:
            _phrase_date, _phrase_label = resolve_phrase_release(
                edid=edid,
                how_to_obtain=how,
                season_number=sn,
                entitlement_edids=(extra.get("entitlementEdids") or []),
                ltb_dates=ltb_title_dates,
                seasons_start=seasons_start_dates,
            )

        if fid8 in overrides:
            release_date = overrides[fid8]
            release_label = release_label_from_yyyymmdd(release_date)
        elif _phrase_date:
            release_date = _phrase_date
            release_label = _phrase_label or release_label_from_yyyymmdd(_phrase_date)
        elif fid8 in camp_first_seen:
            release_label, _rd, _ry = release_label_from_yearmonth(
                camp_first_seen[fid8], camp_oldest_ym
            )
            release_date = _rd or today_str
        elif fid8 in prev_camp_release:
            release_date = prev_camp_release[fid8]
            release_label = release_label_from_yyyymmdd(release_date)
        else:
            release_date = today_str
            release_label = release_label_from_yyyymmdd(release_date)

        release_year = int(release_date[:4])

        camp_items.append({
            "formId": form_id,
            "edid": edid,
            "title": title,
            "imageUrl": image_url,
            "isPrefix": is_prefix,
            "isSuffix": is_suffix,
            "affixType": (
                "Prefix/Suffix" if (is_prefix and is_suffix)
                else "Prefix" if is_prefix
                else "Suffix" if is_suffix
                else (affix_from_edid(edid) or "-")
            ),
            "conditions": conds,
            "condCount": len(conds),
            "howToObtain": tidy_how_to_obtain(cut_obtain(how, is_cut)),
            "source": title_source(tidy_how_to_obtain(cut_obtain(how, is_cut)), unlock_type, is_cut,
                                   any((e or "").lower() in ltb_title_dates for e in (extra.get("entitlementEdids") or []))),
            "images": [image_url] if image_url else [],
            "dropRate": dr,
            "releaseDate": release_date,
            "releaseYear": release_year,
            "releaseLabel": release_label,
            "isNew": (release_date >= new_cutoff_str),
            "tradeable": tradeable,
            "stopsDropping": title_stops_dropping(stops_by_book, conds, extra),
            "unlockType": unlock_type,
            "seasonNumber": sn,
            "cutContent": is_cut,
            "debug": extra,
        })

    # PLAYER
    player_items: List[Dict[str, Any]] = []
    for r in plyt_rows:
        form_id = (r.get("FormID") or "").strip()
        edid = (r.get("EDID - Editor ID") or r.get("EDID") or "").strip()
        title_m = (r.get("ANAM - Male Title") or "").strip()
        title_f = (r.get("BNAM - Female Title") or "").strip()
        title_display = title_m or title_f

        is_prefix_s = (r.get("PTPR - Is Prefix") or "").strip()
        is_suffix_s = (r.get("PTSU - Is Suffix") or "").strip()
        is_prefix = (is_prefix_s == "1" or is_prefix_s.lower() == "true")
        is_suffix = (is_suffix_s == "1" or is_suffix_s.lower() == "true")

        # Same backfill as camp — see camp loop above for rationale.
        if not is_prefix and not is_suffix:
            af = affix_from_edid(edid)
            if af == "Prefix":          is_prefix = True
            elif af == "Suffix":        is_suffix = True
            elif af == "Prefix/Suffix": is_prefix = is_suffix = True

        conds = extract_conditions(r)

        # When ANAM/BNAM are empty, derive title from the entitlement FULL in conditions.
        if not title_display:
            title_display = derive_title_from_conditions(edid, conds)
            if not title_m:
                title_m = title_display
            if not title_f:
                title_f = title_display
        else:
            _fixed = fix_copied_title(edid, title_display, conds, player_title_counts)
            if _fixed != title_display:
                if title_m == title_display: title_m = _fixed
                if title_f == title_display: title_f = _fixed
                title_display = _fixed

        how, dr, sn, unlock_type, extra = compute_unlock_and_rates(
            kind="player",
            title_display=title_display,
            edid=edid,
            conds=conds,
            seasons=seasons,
            gmrw_by_token=gmrw_by_token,
            gmrw_by_formid=gmrw_by_formid,
            book_rows=book_rows,
            lvli_refby_rows=lvli_refby_rows,
            glob_rows=glob_rows,
            cobj_rows=cobj_rows,
            lvli_entry_rows=lvli_entry_rows,
            lvli_list_rows=lvli_list_rows,
            chal_by_id=chal_by_id,
            chal_by_edid=chal_by_edid,
            cndf_by_id=cndf_by_id,
            lvli_parent_map=lvli_parent_map,
            curv_pts_by_formid=curv_pts_by_formid,
        )

        # Event rewards read straight from the game files (title_event_routes,
        # 13 Oct 2026): which reward tier gives the title, that tier's own
        # conditions in words, and rng76's chance. When the files answer, the
        # hand-typed tables below are not used for this title.
        _edid_lower = edid.lower()
        _gen_how, _gen_dr = (None, None)
        if EVENT_ROUTES is not None:
            _gen_how, _gen_dr = EVENT_ROUTES.get((cobj_token_from_condition(conds) or "").upper(), (None, None))
        if _gen_how:
            how, dr = _gen_how, _gen_dr
            EVENT_ROUTES_USED.append(edid)
            if _edid_lower in HOW_TO_OBTAIN_OVERRIDES or _edid_lower in DROP_RATE_OVERRIDES:
                EVENT_ROUTES_SUPERSEDED.append(edid)
        else:
            # Manual overrides (howToObtain + dropRate) - only where the files
            # cannot answer yet.
            if _edid_lower in HOW_TO_OBTAIN_OVERRIDES:
                how = HOW_TO_OBTAIN_OVERRIDES[_edid_lower]
            if _edid_lower in DROP_RATE_OVERRIDES:
                dr = DROP_RATE_OVERRIDES[_edid_lower]

        how, _cut_unlock = fill_unknown(how, conds, extra)
        is_cut = starts_cut(edid) or _cut_unlock

        tradeable = False  # player default
        k_edid = _norm_key(edid)
        k_title = _norm_key(title_display)
        if k_edid in tradeable_by_book:
            tradeable = tradeable_by_book[k_edid]
        elif k_title in tradeable_by_book:
            tradeable = tradeable_by_book[k_title]

        image_url = title_image_url("player", extra)

        fid8 = (form_id or "").strip().upper()

        # See camp-titles loop above for full notes on the priority chain.
        release_label = ""
        _phrase_date, _phrase_label = (None, None)
        if fid8 not in overrides:
            _phrase_date, _phrase_label = resolve_phrase_release(
                edid=edid,
                how_to_obtain=how,
                season_number=sn,
                entitlement_edids=(extra.get("entitlementEdids") or []),
                ltb_dates=ltb_title_dates,
                seasons_start=seasons_start_dates,
            )

        if fid8 in overrides:
            release_date = overrides[fid8]
            release_label = release_label_from_yyyymmdd(release_date)
        elif _phrase_date:
            release_date = _phrase_date
            release_label = _phrase_label or release_label_from_yyyymmdd(_phrase_date)
        elif fid8 in player_first_seen:
            release_label, _rd, _ry = release_label_from_yearmonth(
                player_first_seen[fid8], player_oldest_ym
            )
            release_date = _rd or today_str
        elif fid8 in prev_player_release:
            release_date = prev_player_release[fid8]
            release_label = release_label_from_yyyymmdd(release_date)
        else:
            release_date = today_str
            release_label = release_label_from_yyyymmdd(release_date)

        release_year = int(release_date[:4])

        player_items.append({
            "formId": form_id,
            "edid": edid,
            "titleMale": title_m,
            "imageUrl": image_url,
            "titleFemale": title_f,
            "title": title_display,
            "isPrefix": is_prefix,
            "isSuffix": is_suffix,
            "affixType": (
                "Prefix/Suffix" if (is_prefix and is_suffix)
                else "Prefix" if is_prefix
                else "Suffix" if is_suffix
                else (affix_from_edid(edid) or "-")
            ),
            "conditions": conds,
            "condCount": len(conds),
            "howToObtain": tidy_how_to_obtain(cut_obtain(how, is_cut)),
            "source": title_source(tidy_how_to_obtain(cut_obtain(how, is_cut)), unlock_type, is_cut,
                                   any((e or "").lower() in ltb_title_dates for e in (extra.get("entitlementEdids") or []))),
            "images": [image_url] if image_url else [],
            "dropRate": dr,
            "releaseDate": release_date,
            "releaseYear": release_year,
            "releaseLabel": release_label,
            "isNew": (release_date >= new_cutoff_str),
            "tradeable": tradeable,
            "stopsDropping": title_stops_dropping(stops_by_book, conds, extra),
            "unlockType": unlock_type,
            "seasonNumber": sn,
            "cutContent": is_cut,
            "debug": extra,
        })

    camp_items.sort(key=lambda x: (x.get("cutContent", False), (x.get("title") or "").lower()))
    player_items.sort(key=lambda x: (x.get("cutContent", False), (x.get("title") or "").lower()))

    camp_json = {"generatedAt": now_iso(), "type": "camp_titles", "items": camp_items}
    player_json = {"generatedAt": now_iso(), "type": "player_titles", "items": player_items}

    camp_path = os.path.join(args.outdir, "titles_camp.json")
    player_path = os.path.join(args.outdir, "titles_player.json")
    data_path = os.path.join(args.outdir, "titles_data.json")

    with open(camp_path, "w", encoding="utf-8") as f:
        json.dump(camp_json, f, ensure_ascii=False, separators=(",", ":"), indent=2)
    with open(player_path, "w", encoding="utf-8") as f:
        json.dump(player_json, f, ensure_ascii=False, separators=(",", ":"), indent=2)

    # Back-compat: combined file for older pages that still fetch titles_data.json
    combined_items = []
    for it in camp_items:
        x = dict(it)
        x["titleType"] = "camp"
        combined_items.append(x)
    for it in player_items:
        x = dict(it)
        x["titleType"] = "player"
        combined_items.append(x)

    combined_json = {
        "generatedAt": now_iso(),
        "type": "titles_combined",
        "items": combined_items,
    }
    with open(data_path, "w", encoding="utf-8") as f:
        json.dump(combined_json, f, ensure_ascii=False, separators=(",", ":"), indent=2)

    # ============================================================
    # NEW: titles_images_manifest.json (ENTM storefront DDS tasks)
    # ============================================================
    images_tasks: List[Dict[str, Any]] = []

    def _add_image_tasks(title_type: str, items: List[Dict[str, Any]]) -> None:
        for it in items:
            formid = _formid8_lower(it.get("formId") or "")
            edid = (it.get("edid") or "").strip()

            dbg = it.get("debug") or {}


            # Only use the selected title image entitlement
            img_ent = dbg.get("imageEntitlementEdid")
            if not img_ent:
                continue

            ent_edids = [img_ent]

            dds_paths: List[str] = []
            for e in ent_edids:
                e2 = (str(e) or "").strip()
                if not e2:
                    continue
                dds_paths.extend(entm_dds_by_edid.get(e2.lower(), []))

            # de-dupe paths
            seen = set()
            dds_out: List[str] = []
            for p in dds_paths:
                p2 = _norm_dds_path(p)
                if not p2 or p2 in seen:
                    continue
                seen.add(p2)
                dds_out.append(p2)

            if not dds_out:
                continue

            images_tasks.append({
                "titleType": title_type,
                "formId": formid,
                "edid": edid,
                "entitlementEdids": [str(x) for x in ent_edids if str(x).strip()],
                "ddsPaths": dds_out,
            })

    _add_image_tasks("camp", camp_items)
    _add_image_tasks("player", player_items)

    images_manifest = {
        "generatedAt": now_iso(),
        "tasks": images_tasks,
    }

    images_manifest_path = os.path.join(args.outdir, "titles_images_manifest.json")
    with open(images_manifest_path, "w", encoding="utf-8") as f:
        json.dump(images_manifest, f, ensure_ascii=False, separators=(",", ":"), indent=2)

    manifest = {
        "generatedAt": now_iso(),
        "outputs": {
            "camp": {"file": "titles_camp.json", "count": len(camp_items)},
            "player": {"file": "titles_player.json", "count": len(player_items)},
            "imagesManifest": {"file": "titles_images_manifest.json", "count": len(images_tasks)},
        },
        "sources": {
            "cmpt": [os.path.basename(p) for p in args.cmpt],
            "plyt": [os.path.basename(p) for p in args.plyt],
            "book": [os.path.basename(p) for p in args.book],
            "cobj": [os.path.basename(p) for p in args.cobj],
            "glob": [os.path.basename(p) for p in args.glob],
            "gmrw": [os.path.basename(p) for p in args.gmrw],
            "lvli": [os.path.basename(p) for p in args.lvli],
            "chal": [os.path.basename(p) for p in args.chal],
            "cndf": [os.path.basename(p) for p in args.cndf],
            "entm": [os.path.basename(p) for p in args.entm] if args.entm else [],
            "seasons": os.path.basename(args.seasons) if args.seasons else None,
        },
    }

    # ------------------------------------------------------------
    # Storefront index (derived from images_tasks instead of filesystem)
    # CI-safe: does not depend on export/storefront existing.
    # ------------------------------------------------------------

    titles_player_webps: List[str] = []
    titles_camp_webps: List[str] = []

    for task in images_tasks:
        ent_ids = task.get("entitlementEdids") or []
        if not ent_ids:
            continue

        # Normalize entitlement -> filename
        ent = str(ent_ids[0]).strip().lower().replace("_entm_", "_")
        filename = f"{ent}.avif"

        tt = (task.get("titleType") or "").strip().lower()
        if tt == "player":
            titles_player_webps.append(filename)
        elif tt == "camp":
            titles_camp_webps.append(filename)

    manifest["storefront"] = {
        "titlesPlayer": sorted(set(titles_player_webps)),
        "titlesCamp": sorted(set(titles_camp_webps)),
    }
    
    manifest_path = os.path.join(args.outdir, "titles_manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, separators=(",", ":"), indent=2)

    print(f"[titles] event rewards read from the game files: {len(EVENT_ROUTES_USED)} title(s)")
    if EVENT_ROUTES_SUPERSEDED:
        print(f"[titles]   hand-typed lines no longer used (safe to delete): {sorted(set(EVENT_ROUTES_SUPERSEDED))}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
