#!/usr/bin/env python3
"""
build_upcoming_rewards_json.py
------------------------------
Generative "Upcoming Rewards" builder for the DF scoreboard pages.

Discovers every SCORE_S{N}_ENTM_* entitlement in the ENTM export and emits a
flat, A-Z "upcoming rewards" catalogue per PTS season — one file per season
that is NOT yet curated in season_rewards.tsv. This is the datamined preview
that feeds /df/scoreboards/season-{N}/upcoming-rewards/ (df-bnb-upcoming-rewards.js).

Season assignment is FULLY AUTOMATIC from the EDID pattern
    SCORE_S{N}_ENTM_{Category}_{Name}   (regex: SCORE_S(\\d+)_ENTM_(.+))
group 1 = season number. No hand-tagging, no per-season pool config, so future
seasons auto-populate the moment their entitlements appear in a PTS export.

Per item it resolves, straight from the ENTM record (never fabricated):
    name          FULL (fallback NNAM, fallback EDID suffix)
    description   DESC (raw; the renderer cleans Bethesda's "- ... -" bullets)
    category      KEYWORDS ATX_Entitlement_Category_Store_* (display-mapped)
    subCategory   KEYWORDS ATX_Entitlement_Filter_Store_*   (display-mapped)
    rarity        KEYWORDS ATX_ItemRarity_*  (Superior|Rare|Standard; "None" -> "")
    falloutFirst  XALG_Flags == "Premium"
    formId        FormID
    ddsHandle     ETIP + ETDI  (texture path + .dds display icon)
    edid          full EDID

Optional (only where the game actually shows one — never invented):
    output        item output for resource generators, taken VERBATIM from the
                  in-game DESC ("Generates ..." / "Produces ..." sentence) or
                  from tsv/score_buff_output_overrides.tsv if present.
    buff          buff effect, only from the overrides TSV (LVLI/rng76 hook).

Weight/value and true LVLI-resolved Buff/Output apply to a tiny handful of
cosmetics; rather than guess, they are left to the optional overrides TSV so
nothing is ever fabricated. A per-item DISPLAY image is hand-authored later
(the game only gives the .dds name) — the JSON carries ddsHandle + formId so
the .webp can be mapped/uploaded afterwards; the renderer shows a placeholder
until then.

STATUS: active
INPUT:  ENTM export TSV  (tsv/ENTM_Export_*.tsv  or  tsv/pts/ENTM_Export_PTS_*.tsv)
        fallout76_seasons.tsv     (tsv/fallout76_seasons.tsv  -- season names/meta)
        season_rewards.tsv        (tsv/season_rewards.tsv     -- detect curated seasons)
        score_buff_output_overrides.tsv (tsv/, OPTIONAL -- curated buff/output)
OUTPUT: dist/calculators/upcoming_rewards_s{N}.json
USAGE:  python src/build_upcoming_rewards_json.py
        python src/build_upcoming_rewards_json.py --season 26
        python src/build_upcoming_rewards_json.py --entm-tsv tsv/pts/ENTM_Export_PTS_...tsv
"""

import argparse
import csv
import json
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import tsv_source          # one resolver for every export selection

# The one routing rule, shared with the renderers. See src/asset_paths.py.
from asset_paths import fill_emote_images, tent_url

# Shared drop-rate engine — SAME source of truth used by build_drop_rates.py and
# build_camp_items_json.py. Resource-generator OUTPUT lists are resolved through
# this (never a standalone re-implementation, per the drop-rate-engine skill's
# "Standalone Copy Rule"). Import is best-effort: if rng76 can't load, the build
# still runs and simply omits the resolved output drop list.
try:
    from rng76 import Rng76Data
except Exception:  # pragma: no cover - resolver is optional
    Rng76Data = None

REPO_ROOT = Path(__file__).resolve().parents[1]
TSV_DIR = REPO_ROOT / "tsv"
DIST_DIR = REPO_ROOT / "dist" / "calculators"
SEASONS_TSV = TSV_DIR / "fallout76_seasons.tsv"
REWARDS_TSV = TSV_DIR / "season_rewards.tsv"
LEGACY_TSV = TSV_DIR / "legacy_seasons.tsv"
OVERRIDES_TSV = TSV_DIR / "score_buff_output_overrides.tsv"
TAG = "[build_upcoming_rewards]"

# SCORE_S27_LegacyS10_ENTM_... = a reward added to the Season 10 legacy re-run
# that ships with Season 27. It belongs to the LEGACY season (group 2).
# ANY other word between the season and ENTM (SCORE_S28_F1_ENTM_ tents,
# SCORE_S28_Shelters_ENTM_, _Moon_, _Valentines_, whatever Bethesda adds next) is a
# normal reward of that season; before 20 Dec 2026 they were silently dropped.
EDID_RE = re.compile(r"^(?:zzz_?|ZZZ_?)?SCORE_S(\d+)(?:_LegacyS(\d+)|_[A-Za-z0-9]+)?_ENTM_(.+)$", re.IGNORECASE)
# Cut content. Bethesda does not always type the underscore ("zzzSCORE_S28_...").
DISABLED_RE = re.compile(r"^zzz_?", re.IGNORECASE)

# ------- Category display names (from ATX_Entitlement_Category_Store_*) -------
CATEGORY_DISPLAY = {
    "CAMP": "C.A.M.P.",
    "Skin": "Skin",
    "Apparel": "Apparel",
    "Emotes": "Emote",
    "Rewards": "Reward",
    "AvatarIcons": "Player Icon",
    "Photomode": "Photomode",
    "Music": "Music",
}

# ------- EDID-suffix fallback for entitlements with no Category keyword -------
EDID_CATEGORY_FALLBACK = [
    ("Account_ScoreBoost",        "S.C.O.R.E. Booster"),
    ("Account_PremiumBattlePass", "Season Access"),
    ("Account_",                  "Account Reward"),
    ("PlayerIcon_",               "Player Icon"),
    ("PlayerTitles_",             "Player Title"),
    ("CAMPTitles_",               "C.A.M.P. Title"),
    ("Emotes_",                   "Emote"),
    ("Apparel_",                  "Apparel"),
    ("Skin_",                     "Skin"),
    ("Weapons_",                  "Reward"),
    ("CAMP_",                     "C.A.M.P."),
]

# ------- Non-collectible entitlements EXCLUDED from the upcoming pages --------
# The Fallout First "Season Pass" entitlement (Season Access) and the S.C.O.R.E.
# multiplier boosts are account perks, not collectible scoreboard rewards, so
# they are dropped from /upcoming-rewards/ (the ticket-calculator / scoreboard
# builders still keep them). This is applied to the UPCOMING build only.
#
# Matched by EDID stem first (most robust + future-proof: any SCORE_S{N}_ENTM_
# season auto-drops these), then by resolved display category, then a display-
# name fallback in case a future export changes the category/EDID signal.
EXCLUDE_EDID_STEMS = (
    "Account_ScoreBoost",         # 5% / 10% S.C.O.R.E. Boost multipliers
    "Account_PremiumBattlePass",  # Fallout First Season Pass (Season Access)
)
EXCLUDE_CATEGORIES = {
    "S.C.O.R.E. Booster",
    "Season Access",
}
EXCLUDE_NAME_RE = re.compile(
    r"(S\.?C\.?O\.?R\.?E\.?\s*Boost|Season\s*Pass|Season\s*Access)",
    re.IGNORECASE,
)

# ------- Sub-category prettifier (from ATX_Entitlement_Filter_Store_*) --------
SUBCAT_WORD_FIX = {
    "PowerArmor": "Power Armor",
    "WeaponSkin": "Weapon Skin",
    "Weapons": "Weapon Skin",
    "FloorDecor": "Floor Decor",
    "WallDecor": "Wall Decor",
    "AvatarIcons": "Player Icons",
    "Headwear": "Headwear",
    "Outfits": "Outfits",
    "Machinery": "Machinery",
    "Structures": "Structures",
    "Decorations": "Decorations",
    "Utility": "Utility",
    "Furniture": "Furniture",
    "Doors": "Doors",
    "Kits": "C.A.M.P. Kit",
}

# ------- Rarity ordering (for optional secondary sort / reference) ------------
RARITY_RANK = {"Superior": 0, "Rare": 1, "Standard": 2, "": 3}

# ------- Output detection (verbatim, from the game's own DESC) ----------------
OUTPUT_SENTENCE_RE = re.compile(
    r"((?:Generates|Produces|Creates|Yields)\b[^-.!]*[.!]?)", re.IGNORECASE
)

NOTES = {
    "purpose": (
        "Upcoming (PTS) scoreboard reward preview for TheDuchessFlame.com. "
        "Auto-generated from PTS ENTM exports by build_upcoming_rewards_json.py. "
        "Rendered A-Z by df-bnb-upcoming-rewards.js on "
        "/df/scoreboards/season-{N}/upcoming-rewards/."
    ),
    "pts_notice": (
        "This list is datamined from the current PTS build. Items, rarities, "
        "images, and even which rewards appear can be added, removed, or changed "
        "by Bethesda before the season goes live. Nothing here is final until "
        "release."
    ),
    "generated_by": "build_upcoming_rewards_json.py -- do not hand-edit.",
}


def legacy_rerun_seasons(path):
    """Season numbers that have a legacy re-release listed in legacy_seasons.tsv."""
    out = set()
    if not path.exists():
        return out
    for row in read_tsv(path):
        try:
            out.add(int((row.get("SeasonNumber") or "").strip()))
        except (TypeError, ValueError):
            continue
    return out


def rerun_label(season_num, path=LEGACY_TSV):
    """The most recent re-run label for a season, e.g. 'Sep 2026'. '' if none.

    Same derivation as apply_legacy_additions.rerun_labels() so the label written
    into season_rewards.tsv and the label shown on the page cannot disagree.
    """
    labels = []
    if not path.exists():
        return ""
    for row in read_tsv(path):
        try:
            if int((row.get("SeasonNumber") or "").strip()) != season_num:
                continue
            start = datetime.strptime((row.get("StartDate") or "").strip(), "%d/%m/%Y")
        except (TypeError, ValueError):
            continue
        labels.append(start.strftime("%b %Y"))
    return labels[-1] if labels else ""


def read_quoted_tsv(path):
    """A TSV that is real, minimally-quoted CSV — read it as such.

    read_tsv() above uses QUOTE_NONE deliberately: the game's own ENTM/RESO
    exports carry unbalanced double quotes inside DESC fields, and asking the csv
    module to interpret them swallows whole rows.

    season_rewards.tsv is not one of those. It is hand-curated and properly
    escaped, and its title rewards are named with quotes in them, so on disk the
    name field is a quoted CSV field with its inner quotes doubled. Reading THAT
    with QUOTE_NONE hands the escaping back as if it were part of the name, and
    the page ends up displaying the doubled quotes and the wrapping quotes
    instead of  Player Title Suffix: "Icebreaker".
    """
    for enc in ("utf-8-sig", "latin-1"):
        try:
            with path.open("r", encoding=enc, newline="") as f:
                return list(csv.DictReader(f, delimiter="\t",
                                           quoting=csv.QUOTE_MINIMAL))
        except UnicodeDecodeError:
            continue
    raise RuntimeError(f"Cannot decode {path} with any known encoding")


def curated_rows(season_num, path=REWARDS_TSV):
    """Every curated reward row for a season, straight from season_rewards.tsv."""
    if not path.exists():
        return []
    return [r for r in read_quoted_tsv(path)
            if safe_int(r.get("seasonNumber", ""), -1) == season_num]


def _curated_item(row, season_num):
    """A curated season_rewards.tsv row as an upcoming-rewards item.

    Most of a board's rewards are not entitlements at all — supply packages,
    boosters, caps, scrip — so they never appear in the ENTM export and carry no
    category, rarity, form ID or texture. Those fields are left EMPTY rather than
    guessed; the renderer simply omits the pills it has nothing for.
    """
    ent = (row.get("storefrontEntitlement") or "").strip()
    rank = safe_int(row.get("rank") or "", 0)
    item = {
        "id": (row.get("id") or make_item_id(season_num, ent or row.get("name", ""))).strip(),
        "name": (row.get("name") or "").strip(),
        "description": (row.get("description") or "").strip(),
        "category": "",
        "subCategory": "",
        "rarity": "",
        "falloutFirst": str(row.get("isFirst") or "").strip().lower() in ("1", "true", "yes"),
        "formId": "",
        "ddsHandle": "",
        "edid": ent,
    }
    img = (row.get("imageUrl") or "").strip()
    if img:
        item["imageUrl"] = img
    if rank:
        item["originalRank"] = rank
    return item


def collapse_repeats(items):
    """One line per reward on a re-run's A-Z list (Duchess, 20 Dec 2026).

    season_rewards.tsv holds a returning reward twice - its original rank row and
    its re-run page row - and a board hands out the same consumable at many ranks
    (Atoms x 150 at ten of them). The Scoreboard page needs every row; this page
    has no ranks, pages or costs, so each extra row just looked like a double.

    Rows with the same name become one. Every original rank is kept in
    `originalRanks` and blanks are filled from the other rows. The 1st badge comes
    from the re-run board when the reward is on it, else from the original rows;
    mixed copies (some 1st, some free) count as not 1st.
    """
    groups = {}
    for item in items:
        key = " ".join((item.get("name") or "").lower().split()) or item["id"]
        groups.setdefault(key, []).append(item)

    out = []
    for group in groups.values():
        item = dict(group[0])
        for other in group[1:]:
            for k, v in other.items():
                if item.get(k) in (None, "", []):
                    item[k] = v
        onboard = [g for g in group if g.get("_rerunPage")] or group
        item["falloutFirst"] = all(g.get("falloutFirst") for g in onboard)
        item.pop("_rerunPage", None)
        ranks = sorted({g["originalRank"] for g in group if g.get("originalRank")})
        if ranks:
            item["originalRank"] = ranks[0]
            if len(ranks) > 1:
                item["originalRanks"] = ranks
        out.append(item)
    return out


def merge_original_run(season_num, pts_items, label):
    """Fold the season's ORIGINAL board into its re-run Upcoming Rewards list.

    A legacy season is not a new season — it is an old board coming back — so a
    page that shows only the PTS export answers the wrong question. A player
    opening it wants one A-Z list of everything the re-released board holds, with
    the handful of rewards that were NOT there the first time called out.

    Sources, joined on entitlement (never on name — the curated board calls a
    title reward 'Icebreaker' where the export calls it 'Icebreaker Player Title
    Suffix', so a name join silently duplicates them):

      season_rewards.tsv        the curated original board, every reward, with
                                its rank, artwork and in-game description
      the PTS ENTM export       this re-run's entitlements, with category,
                                rarity, form ID and texture

    A reward is marked NEW — permanently, the pill never expires — when it was
    not on the original board: either the curated row carries addedInRerun, or
    the entitlement is in the export with no curated row behind it at all.

    Curated names win on a join so this page and the season's Scoreboard page
    call the same reward the same thing; the export's name is kept as `ptsName`
    so searching for either still finds it.
    """
    by_ent = {}
    for item in pts_items:
        ent = (item.get("edid") or "").strip().lower()
        if ent:
            by_ent[ent] = item

    merged = []
    matched = set()
    counts = {"board": 0, "added": 0, "pts_only": 0}

    for row in curated_rows(season_num):
        ent = (row.get("storefrontEntitlement") or "").strip().lower()
        added = (row.get("addedInRerun") or "").strip()
        pts = by_ent.get(ent) if ent else None

        if pts is not None:
            matched.add(ent)
            item = dict(pts)
            pts_name = (item.get("name") or "").strip()
            curated_name = (row.get("name") or "").strip()
            if curated_name:
                item["name"] = curated_name
                if pts_name and pts_name != curated_name:
                    item["ptsName"] = pts_name
            if not item.get("description"):
                item["description"] = (row.get("description") or "").strip()
            # Curated artwork wins, for the same reason curated names do. The
            # curated row records what was actually UPLOADED; the PTS side only
            # guesses a filename from the source texture. Those diverge whenever
            # a reward's art does not live in the season folder at all - every
            # S4 Player Icon is served from /guide-images/atom-shop/player-icons/
            # as atx_playericon_score_NN.avif, so preferring the PTS guess put
            # seven 404s on this page that the Scoreboard page did not have.
            curated_img = (row.get("imageUrl") or "").strip()
            if curated_img:
                item["imageUrl"] = curated_img
        else:
            item = _curated_item(row, season_num)

        # The board's own 1st badge beats the export's Premium flag, so this page
        # agrees with the Scoreboard page (Catacombs Wallpaper: badge yes, flag no).
        item["falloutFirst"] = str(row.get("isFirst") or "").strip().lower() in ("1", "true", "yes")
        if (row.get("page") or "").strip():
            item["_rerunPage"] = True

        rank = safe_int(row.get("rank") or "", 0)
        if rank:
            item["originalRank"] = rank

        kind = (row.get("kind") or "").strip()
        value = (row.get("value") or "").strip()
        if kind:
            item["kind"] = kind
        if value:
            item["value"] = value

        if added:
            item["addedInRerun"] = added
            item["isNew"] = True
            counts["added"] += 1
        else:
            # On the original board when it has a rank on it. A curated row with
            # neither a rank nor an addedInRerun label is a reward we hold data
            # for but cannot place on the published list — say neither.
            if rank:
                item["originalRun"] = True
                counts["board"] += 1

        merged.append(item)

    # Entitlements in this re-run's export with no curated row behind them: brand
    # new rewards Bethesda has put on the re-released board. apply_legacy_additions
    # normally promotes these into season_rewards.tsv first, so this is the
    # safety net for a fresh export that has not been through that step yet.
    for ent, item in by_ent.items():
        if ent in matched:
            continue
        item = dict(item)
        item["isNew"] = True
        if label:
            item["addedInRerun"] = label
        counts["pts_only"] += 1
        merged.append(item)

    print(TAG + " S%d: merged original run -- %d on the original board, "
          "%d added for the re-run, %d export-only, %d total"
          % (season_num, counts["board"], counts["added"], counts["pts_only"],
             len(merged)))
    rows = len(merged)
    merged = collapse_repeats(merged)
    print(TAG + " S%d: %d repeated row(s) folded, %d rewards listed"
          % (season_num, rows - len(merged), len(merged)))
    return merged


def load_uploaded_images(season_num):
    """Entitlement (lowercased) -> the artwork URL actually uploaded for it.

    Read from dist/season_images/season_{N}_images.json, which
    build_season_reward_images.py writes when it resolves each reward's texture.
    That file records the OUTPUT filename, which is named after the curated
    reward row rather than the source .dds - so it is the only reliable map from
    an entitlement to the image that exists on the site.
    """
    path = REPO_ROOT / "dist" / "season_images" / f"season_{season_num}_images.json"
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    out = {}
    for img in data.get("images", []):
        ent = (img.get("entitlement") or "").strip().lower()
        name = (img.get("outAvif") or "").strip()
        upload = (img.get("uploadTo") or "").strip()
        if ent and name and upload:
            out[ent] = upload + name
    return out


def read_tsv(path):
    for enc in ("utf-8-sig", "latin-1"):
        try:
            with path.open("r", encoding=enc, newline="") as f:
                reader = csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
                return list(reader)
        except UnicodeDecodeError:
            continue
    raise RuntimeError(f"Cannot decode {path} with any known encoding")


def parse_date_dmy(s):
    if not s:
        return ""
    try:
        return datetime.strptime(s.strip(), "%d/%m/%Y").strftime("%Y-%m-%d")
    except ValueError:
        return s


def safe_int(val, default=0):
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


def find_entm_tsv(tsv_dir):
    hit = tsv_source.newest(str(Path(tsv_dir) / "ENTM_Export_*.tsv"), required=False)
    return Path(hit) if hit else None


def parse_keywords(kw):
    """Return (category_raw, subcat_raw, rarity_raw) parsed from KEYWORDS."""
    cat = sub = rar = None
    for tok in (kw or "").split("|"):
        parts = tok.split(":")
        name = parts[1] if len(parts) > 1 else tok
        if "Entitlement_Category_Store_" in name:
            cat = name.split("Category_Store_", 1)[1]
        elif "Entitlement_Filter_Store_" in name:
            sub = name.split("Filter_Store_", 1)[1]
        elif "ItemRarity_" in name:
            rar = name.split("ItemRarity_", 1)[1]
    return cat, sub, rar


def display_category(cat_raw, edid_suffix):
    if cat_raw and cat_raw in CATEGORY_DISPLAY:
        return CATEGORY_DISPLAY[cat_raw]
    if cat_raw:
        return cat_raw
    for prefix, label in EDID_CATEGORY_FALLBACK:
        if edid_suffix.startswith(prefix):
            return label
    return "Other"


def is_excluded(edid_suffix, category, name):
    """True for non-collectible entitlements that must NOT appear on the
    Upcoming Rewards pages (season pass + S.C.O.R.E. boosts).

    Robust, future-proof and layered so a single changed signal can't leak an
    item through:
      1. EDID stem  (primary; season-agnostic, so S27/28+ auto-drop)
      2. resolved display category
      3. display-name fallback
    """
    stem = (edid_suffix or "")
    for s in EXCLUDE_EDID_STEMS:
        if stem.lower().startswith(s.lower()):
            return True
    if category in EXCLUDE_CATEGORIES:
        return True
    if name and EXCLUDE_NAME_RE.search(name):
        return True
    return False


def display_subcategory(sub_raw, cat_raw):
    """Strip the leading '{Category}_' scope and prettify what's left."""
    if not sub_raw:
        return ""
    tail = sub_raw
    if cat_raw and tail.startswith(cat_raw + "_"):
        tail = tail[len(cat_raw) + 1:]
    if tail in SUBCAT_WORD_FIX:
        return SUBCAT_WORD_FIX[tail]
    # Split CamelCase / underscores into spaced words
    tail = tail.replace("_", " ")
    tail = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", tail)
    return tail.strip()


def clean_rarity(rar_raw):
    if not rar_raw:
        return ""
    r = rar_raw.strip()
    if r.lower() in ("none", "standardnone"):
        return ""
    # Guard against a truncated "Standa" style token from long KEYWORDS strings
    if r.lower().startswith("standa"):
        return "Standard"
    if r.lower().startswith("super"):
        return "Superior"
    if r.lower().startswith("rare"):
        return "Rare"
    return r


# =====================================================================
# Resource-generator OUTPUT drop-list resolution
# ---------------------------------------------------------------------
# A resource generator (Altar of Bones, Creepy Cultist Well, ...) is a
# workshop object backed by a RESO (resource generator) record. The RESO's
# NAM2_Produce field points at the PRODUCTION leveled list (LVLI); that list
# is resolved through the shared rng76 engine — exactly the way the activity /
# reward / camp-item builders do it — to a full per-item drop-rate list.
#
# Linkage:  ENTM entitlement  --(EDID name key + season)-->  RESO record
#           RESO.NAM2_Produce --(LVLI FormID)-->  rng76.resolve_deep()  -> drops
#
# Never bare ChanceNone, never hardcoded FormIDs. Where rng76 cannot resolve a
# list to clean (non-negative) rates — e.g. a First-Match graduated production
# list whose cascade goes non-monotonic — the drops are still listed but with
# chance=None and ratesResolved=False so the renderer shows the produced items
# honestly WITHOUT fabricating a percentage.
# =====================================================================

_LVLI_REF_RE = re.compile(r"\[LVLI:([0-9A-Fa-f]{8})\]")
_GLOB_REF_RE = re.compile(r"\[GLOB:([0-9A-Fa-f]{8})\]")
_SEASON_RE = re.compile(r"SCORE[_-]?S(\d+)[_-]", re.IGNORECASE)
_RESO_NOISE = set((
    "score workshop co camp entm reso resource resources collector collectron "
    "utility generators generator decorations decoration containers container "
    "empty atx community f1 the copy default all blood bones morbid"
).split())


def _reso_name_key(edid):
    """Distinctive lower-case name key for a RESO/ENTM EDID: split camelCase,
    drop structural/category words and numeric tokens, keep the rest joined.
    Mirrors build_camp_items_json.recipe_name_key so matching agrees."""
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", edid or "")
    s = re.sub(r"[^A-Za-z0-9]", " ", s).lower()
    out = []
    for w in s.split():
        if w in _RESO_NOISE:
            continue
        if re.fullmatch(r"s?\d+|w\d+|\d+", w):
            continue
        if len(w) >= 3:
            out.append(w)
    return "".join(out)


def _season_of_edid(edid):
    m = _SEASON_RE.search(edid or "")
    return int(m.group(1)) if m else None


def _extract_lvli_formid(field):
    if not field:
        return None
    m = _LVLI_REF_RE.search(field)
    if m:
        return m.group(1).upper()
    m = re.match(r"^([0-9A-Fa-f]{8}):", field.strip())
    return m.group(1).upper() if m else None


def _extract_glob_formid(field):
    if not field:
        return None
    m = _GLOB_REF_RE.search(field)
    if m:
        return m.group(1).upper()
    m = re.match(r"^([0-9A-Fa-f]{8}):", field.strip())
    return m.group(1).upper() if m else None


def _interval_display(hours):
    """Human production-interval string from a float hours value."""
    if hours is None:
        return None
    total_seconds = hours * 3600.0
    if total_seconds <= 0:
        return None
    if total_seconds % 3600 == 0:
        h = int(total_seconds // 3600)
        return "{} hour{}".format(h, "" if h == 1 else "s")
    mins = int(total_seconds // 60)
    secs = int(round(total_seconds % 60))
    if mins == 0:
        return "{} sec".format(secs)
    if secs == 0:
        return "{} min".format(mins)
    return "{} min {} sec".format(mins, secs)


def _consolidate_output_drops(drops):
    """Merge duplicate FormIDs (duplicate entry = quantity, not extra
    probability — use max), sort by chance desc then name. Identical convention
    to build_camp_items_json.consolidate_drops so the two pages agree."""
    merged = {}
    for d in drops:
        key = d["formId"]
        if key in merged:
            merged[key]["chance"] = round(max(merged[key]["chance"], d["chance"]), 5)
        else:
            merged[key] = dict(d)
    return sorted(merged.values(), key=lambda x: (-x["chance"], (x.get("name") or "").lower()))


def find_reso_tsv(tsv_dir):
    hit = tsv_source.newest(str(Path(tsv_dir) / "RESO_Export_*.tsv"), required=False)
    return Path(hit) if hit else None


# Only these C.A.M.P. groups hold things that produce items (every real match from
# S4 to S28 is in one of them).
_PRODUCER_RE = re.compile(r"^CAMP_(?:Utility|Collector)_", re.IGNORECASE)


def reso_match_score(entm_suffix, reso_key):
    """0 = this RESO record does not belong to this reward.

    The producer must carry the item's WHOLE name, optionally followed by what it
    makes (SlimeCake -> SlimeCake_Cake). Finding a producer's short name somewhere
    INSIDE an item's name is not a match: that is how "stASH box" got the
    AshResource list and "GOLD desk fan" the Gold Collectron's (20 Dec 2026).
    When in doubt this returns 0: no Output list beats a wrong one."""
    if not _PRODUCER_RE.match(entm_suffix or ""):
        return 0
    key = _reso_name_key(entm_suffix)
    if len(key) < 4 or not (reso_key or "").startswith(key):
        return 0
    return len(key) + (500 if reso_key == key else 0)


# Real cases that have gone wrong before. Checked at the start of EVERY build; if a
# later edit breaks one, the build stops instead of publishing the mistake.
_REWARD_CASES = [
    # (entitlement, season it belongs to, or None = must be skipped)
    ("SCORE_S28_ENTM_CAMP_FloorDecor_SOJ", 28),
    ("SCORE_S28_F1_ENTM_SurvivalTent_Skin_PrisonBus", 28),
    ("SCORE_S28_Shelters_ENTM_ShelterEntrance_BountyHunter", 28),
    ("SCORE_S15_Valentines_ENTM_Apparel_Headwear_HeartGlasses", 15),
    ("SCORE_S28_LegacyS09_ENTM_CAMP_WallDecor_EndOfSeasonArt", 9),
    ("zzzSCORE_S28_ENTM_CAMP_Lights_Wall_HangingForeverFarm", None),
    ("ZZZ_SCORE_S28_ENTM_DisplayCase_BeerSteins_SOJDisplay", None),
]
_OUTPUT_CASES = [
    # (entitlement suffix, RESO record, must it match?)
    ("CAMP_StashBox_BankSafe", "AshResource", False),
    ("CAMP_AmmoStashBox_FullyLoaded", "AshResource", False),
    ("CAMP_FloorDecor_GoldDeskfan", "ATX_Resource_Collectron_Gold", False),
    ("CAMP_Structure_RaiderTavern", "ATX_Resource_Raider_Collectron", False),
    ("CAMP_Utility_NukaQuantumCandyMachine", "SCORE_S11_Resource_Collectron_NukaQuantum", False),
    ("CAMP_Utility_Collectron_Farmworker", "SCORE_S28_Resource_Collectron_Farmworker", True),
    ("CAMP_Utility_SlimeCake", "SCORE_S20_Resource_SlimeCake_Cake", True),
    ("CAMP_Utility_Collectron_NukaCola", "ATX_Resource_Collectron_NukaCola", True),
    ("CAMP_Collector_Beehive", "SCORE_S4_Beehive", True),
]


def season_of_reward(edid):
    """The season a reward is listed under, or None when it is cut / not a reward."""
    m = EDID_RE.match(edid or "")
    if not m or DISABLED_RE.match(edid):
        return None
    return int(m.group(2) or m.group(1))


def self_check():
    bad = ["%s -> %s, expected %s" % (e, season_of_reward(e), want)
           for e, want in _REWARD_CASES if season_of_reward(e) != want]
    bad += ["%s + %s should%s match" % (e, r, "" if want else " NOT")
            for e, r, want in _OUTPUT_CASES
            if bool(reso_match_score(e, _reso_name_key(r))) != want]
    if bad:
        raise SystemExit(TAG + " [ERROR] self-check failed, nothing written:\n  "
                         + "\n  ".join(bad))
    print(TAG + " Self-check: %d cases pass" % (len(_REWARD_CASES) + len(_OUTPUT_CASES)))


def report_unlisted(entm_tsv, seasons):
    """Name every SCORE_S{N} entitlement the pattern did not recognise, so a new
    naming style shows up in the build log (yellow warning on GitHub)."""
    missed = []
    for row in read_tsv(entm_tsv):
        edid = (row.get("EDID") or "").strip()
        m = re.search(r"SCORE_S0*(\d+)_", edid, re.IGNORECASE)
        if (m and int(m.group(1)) in seasons and not DISABLED_RE.match(edid)
                and not EDID_RE.match(edid)):
            missed.append(edid)
    for edid in missed:
        print("::warning::" + TAG + " not listed, unknown name pattern: " + edid)


class GeneratorOutputResolver:
    """Resolves a resource-generator ENTM to its production drop list via rng76.

    Built once per build from the same TSV directory the ENTM export came from
    (so PTS builds resolve PTS production lists). Degrades gracefully: if rng76
    or the RESO export is unavailable, match() returns None for everything and
    the build falls back to the DESC-derived prose output only.
    """

    def __init__(self, entm_tsv_path):
        self.ok = False
        self._reso_by_key = {}    # (season, name_key) -> reso row dict
        self._reso_keys = []      # [(season, name_key, reso_row)] for containment match
        self._resolver = None
        self._globs = None
        tsv_dir = Path(entm_tsv_path).parent
        if Rng76Data is None:
            print(TAG + " [WARN] rng76 unavailable -- output drop lists will be omitted.")
            return
        reso_tsv = find_reso_tsv(tsv_dir)
        if reso_tsv is None:
            print(TAG + " [WARN] No RESO_Export_*.tsv in " + str(tsv_dir)
                  + " -- output drop lists will be omitted.")
            return
        try:
            data = Rng76Data.from_tsv_root(str(tsv_dir))
            self._resolver = data.resolver
            self._globs = getattr(data, "globs", None)
        except Exception as exc:  # pragma: no cover
            print(TAG + " [WARN] rng76 failed to load (" + str(exc)
                  + ") -- output drop lists will be omitted.")
            return
        for row in read_tsv(reso_tsv):
            edid = (row.get("EDID") or "").strip()
            if not edid:
                continue
            key = _reso_name_key(edid)
            if not key:
                continue
            season = _season_of_edid(edid)
            self._reso_keys.append((season, key, row))
        print(TAG + " Loaded RESO: " + reso_tsv.name + " (" + str(len(self._reso_keys))
              + " producers) + rng76 engine for output drops")
        self.ok = True

    def _find_reso(self, entm_edid):
        """Best RESO match for an ENTM EDID: prefer same season, then longest
        shared name-key containment (a specific producer wins over a generic)."""
        suffix = re.sub(r"^(?:zzz_?|ZZZ_?)?SCORE_S\d+(?:_[A-Za-z0-9]+)?_ENTM_", "", entm_edid or "",
                        flags=re.IGNORECASE)
        want_season = _season_of_edid(entm_edid)
        best, best_score = None, 0
        for season, rk, row in self._reso_keys:
            if want_season is not None and season is not None and season != want_season:
                continue
            score = reso_match_score(suffix, rk)
            if not score:
                continue
            if season == want_season:
                score += 1000          # this season's own producer always wins
            if score > best_score:
                best, best_score = row, score
        return best

    def match(self, entm_edid):
        """Return an output-drops payload for a resource-generator ENTM, or None
        when the ENTM is not backed by a resolvable production list."""
        if not self.ok:
            return None
        reso = self._find_reso(entm_edid)
        if not reso:
            return None
        lvli_fid = _extract_lvli_formid(reso.get("NAM2_Produce") or "")
        if not lvli_fid:
            return None
        raw = []
        for it in self._resolver.resolve_deep(lvli_fid):
            raw.append({
                "name":   it.get("name") or it.get("edid") or it.get("formid") or "",
                "formId": (it.get("formid") or "").upper(),
                "chance": round(float(it.get("dropRate") or 0.0) * 100.0, 5),
                "qty":    it.get("qty") or 1,
            })
        if not raw:
            return None
        drops = _consolidate_output_drops(raw)
        rates_ok = all(d["chance"] >= 0 for d in drops)
        # Honest display: never surface a fabricated / non-monotonic negative
        # rate. When the list can't be resolved cleanly, list the produced items
        # with chance=None so the renderer shows them WITHOUT a percentage.
        if not rates_ok:
            for d in drops:
                d["chance"] = None
        # Production interval (NAM4 GLOB -> hours), best-effort.
        interval_display = None
        gfid = _extract_glob_formid(reso.get("NAM4_Interval") or "")
        if gfid and self._globs is not None:
            try:
                fltv = self._globs.value(gfid)
            except Exception:
                fltv = None
            interval_display = _interval_display(fltv)
        return {
            "produceEdid": (reso.get("EDID") or "").strip(),
            "produceLvli": lvli_fid,
            "drops": drops,
            "ratesResolved": rates_ok,
            "intervalDisplay": interval_display,
        }


def detect_output(desc):
    """Verbatim item-output sentence from the game's DESC (resource generators).
    Never invents text — returns '' when the DESC states no output."""
    if not desc:
        return ""
    m = OUTPUT_SENTENCE_RE.search(desc)
    if not m:
        return ""
    return re.sub(r"\s+", " ", m.group(1)).strip()


def load_overrides(path):
    """Optional curated buff/output map keyed by EDID (LVLI/rng76 hook).
    Columns: EDID, Buff, Output (any missing -> '')."""
    if not path.exists():
        return {}
    rows = read_tsv(path)
    out = {}
    for r in rows:
        e = (r.get("EDID") or "").strip()
        if not e:
            continue
        out[e] = {
            "buff": (r.get("Buff") or "").strip(),
            "output": (r.get("Output") or "").strip(),
        }
    return out


def load_season_metadata(path):
    if not path.exists():
        return {}
    rows = read_tsv(path)
    meta = {}
    for row in rows:
        num = safe_int(row.get("SeasonNumber", ""), -1)
        if num < 1:
            continue
        meta[num] = {
            "seasonName": (row.get("SeasonName") or "").strip(),
            "startDate": parse_date_dmy(row.get("StartDate", "")),
            "endDate": parse_date_dmy(row.get("EndDate", "")),
            "unlockRequiredCount": safe_int(row.get("UnlockRequiredCount") or "", 0),
            "unlockRankRequired": safe_int(row.get("UnlockRankRequired") or "", 0),
            "unlockLineText": (row.get("UnlockLineText") or "").strip(),
        }
    return meta


def curated_seasons(path):
    if not path.exists():
        return set()
    rows = read_tsv(path)
    return {safe_int(r.get("seasonNumber", ""), -1) for r in rows} - {-1}


def is_past_season(season_num, meta):
    """An 'upcoming' page only makes sense for a season that has NOT started yet.
    A season whose StartDate is today-or-earlier is live or finished, so skip it
    (those already have curated season_tickets + a /rewards/ page). Seasons with
    no metadata (future seasons not yet in fallout76_seasons.tsv) are treated as
    upcoming so they auto-populate the moment their entitlements appear."""
    sm = meta.get(season_num)
    if not sm:
        return False
    start = sm.get("startDate", "")
    if not start:
        return False
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return start <= today


def starts_in_future(season_num, meta):
    """A season with a KNOWN start date still ahead of us. Distinct from
    'not is_past_season', which is also true for a season with no metadata or no
    start date at all. Used to protect the /upcoming-rewards/ page of a season
    that has been curated ahead of launch: S26 had its board transcribed from
    screenshots weeks before release, which put it in season_rewards.tsv and made
    the curated skip below fire — the prune then deleted its file and the live
    page 404'd, even though the season genuinely was still upcoming."""
    sm = meta.get(season_num)
    if not sm:
        return False
    start = sm.get("startDate", "")
    if not start:
        return False
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    return start > today


def make_item_id(season_num, edid_suffix):
    slug = re.sub(r"[^a-z0-9]+", "_", edid_suffix.lower()).strip("_")
    return "S" + str(season_num) + "_" + slug


def extract_seasons(entm_tsv, overrides, target_season=None, gen_resolver=None):
    rows = read_tsv(entm_tsv)
    seasons = defaultdict(list)
    excluded = defaultdict(int)
    generators = []          # (season, name, edid, payload) for the build summary

    for row in rows:
        edid = (row.get("EDID") or "").strip()
        m = EDID_RE.match(edid)
        if not m or DISABLED_RE.match(edid):
            continue

        snum = int(m.group(2) or m.group(1))
        suffix = m.group(3)
        if target_season is not None and snum != target_season:
            continue

        # Register the season the moment a valid entitlement is seen, so a
        # season whose every item is excluded (e.g. a future season that only
        # has the pass + S.C.O.R.E. boosts so far) still emits an empty-items
        # file rather than leaving a stale one behind.
        seasons.setdefault(snum, [])

        full_name = (row.get("FULL") or "").strip()
        nnam = (row.get("NNAM") or "").strip()
        desc = (row.get("DESC") or "").strip()
        xalg = (row.get("XALG_Flags") or "").strip()
        form_id = (row.get("FormID") or "").strip()
        etip = (row.get("ETIP") or "").strip()
        etdi = (row.get("ETDI") or "").strip()

        cat_raw, sub_raw, rar_raw = parse_keywords(row.get("KEYWORDS"))
        name = full_name or nnam or suffix

        item = {
            "id": make_item_id(snum, suffix),
            "name": name,
            "description": desc,
            "category": display_category(cat_raw, suffix),
            "subCategory": display_subcategory(sub_raw, cat_raw),
            "rarity": clean_rarity(rar_raw),
            "falloutFirst": xalg.lower() == "premium",
            "formId": form_id,
            "ddsHandle": (etip + etdi),
            "edid": edid,
        }
        # Tent skins are one shared file named after the tent (asset_paths.tent_url).
        if suffix.startswith("SurvivalTent_"):
            item["imageUrl"] = tent_url(name)

        # Drop non-collectible entitlements (season pass + S.C.O.R.E. boosts)
        # from the upcoming pages. Kept out here so nothing downstream sees them.
        if is_excluded(suffix, item["category"], name):
            excluded[snum] += 1
            continue

        # Optional buff/output — overrides win; else derive output verbatim
        ov = overrides.get(edid, {})
        buff = ov.get("buff", "")
        output = ov.get("output", "") or detect_output(desc)
        if buff:
            item["buff"] = buff
        if output:
            item["output"] = output

        # Resource-generator OUTPUT drop list (rng76-resolved). Only attached
        # where the ENTM is backed by a resolvable production LVLI. The prose
        # `output`/`description` above are left untouched — this adds the full
        # per-item drop list the renderer shows in the Output expand.
        if gen_resolver is not None:
            payload = gen_resolver.match(edid)
            if payload:
                item["outputDrops"] = payload["drops"]
                item["outputRatesResolved"] = payload["ratesResolved"]
                item["outputProduceEdid"] = payload["produceEdid"]
                item["outputProduceLvli"] = payload["produceLvli"]
                if payload["intervalDisplay"]:
                    item["outputInterval"] = payload["intervalDisplay"]
                generators.append((snum, name, edid, payload))

        seasons[snum].append(item)

    if excluded:
        summ = ", ".join("S%d (%d)" % (n, excluded[n]) for n in sorted(excluded))
        print(TAG + " Excluded non-collectible entitlements: " + summ)

    if generators:
        print(TAG + " Resource generators with resolved OUTPUT lists:")
        for snum, name, _edid, payload in generators:
            n = len(payload["drops"])
            state = "clean %d-entry rate list" % n if payload["ratesResolved"] \
                else "%d items listed WITHOUT rates (rng76 non-monotonic)" % n
            print(TAG + "   S%d  %-32s %s" % (snum, name, state))

    return dict(seasons)


def build_season_json(season_num, items, meta, source_name, observed,
                      rerun_label=""):
    sm = meta.get(season_num, {})

    # Resolve each item's real uploaded artwork.
    #
    # The renderer used to build the image path from the .dds basename, which is
    # wrong whenever Bethesda reuses a texture: the Tree Branch Chandelier ships
    # under score_s1_camp_lights_treebranchchandelier.dds, and Season 4's upload
    # is named score_s4_camp_lights_treebranchchandelier.avif after the curated
    # row. The guess 404s and the reward shows "Image not yet uploaded" while
    # the scoreboard page displays it fine.
    #
    # The season image manifest is the only thing that knows the uploaded name,
    # so take it from there, keyed on entitlement. Items with no manifest entry
    # keep no imageUrl and the renderer falls back to the .dds guess.
    #
    # A curated imageUrl already on the item WINS, and this only fills the gaps.
    # The manifest records what the texture export WOULD name a file if it wrote
    # it into the season folder; it is not a record of what was uploaded. Art
    # that lives in a shared folder was never exported that way, so overwriting
    # here pointed all seven S4 Player Icons at
    # season-4/score_s4_playericon_*.avif when the real files are
    # /guide-images/atom-shop/player-icons/atx_playericon_score_NN.avif - seven
    # 404s on this page that the Scoreboard page did not have. Same reason
    # merge_original_run() lets the curated row win the join.
    # Emotes are resolved BEFORE the season manifest, not after. The manifest
    # would otherwise claim them for the season folder under their editor ID,
    # and the gap-fill below would then leave that wrong path in place. See
    # asset_paths.load_emote_images() for why no filename rule can reach these.
    fill_emote_images(items, key="edid", repo_root=REPO_ROOT)

    art = load_uploaded_images(season_num)
    for item in items:
        url = art.get((item.get("edid") or "").lower())
        if url and not (item.get("imageUrl") or "").strip():
            item["imageUrl"] = url

    # A-Z by name (case-insensitive); rarity as a stable secondary key
    items.sort(key=lambda x: (x["name"].lower(), RARITY_RANK.get(x["rarity"], 9)))

    output = {
        "_notes": NOTES,
        "seasonNumber": season_num,
        "seasonName": sm.get("seasonName") or ("Season " + str(season_num)),
        "generated": observed,
        "sourceFile": source_name,
        "count": len(items),
    }

    # A legacy re-run file is NOT purely datamined — most of it is the curated
    # original board, which is settled fact. The renderer keys its warning
    # wording off this so the page does not tell a reader that a reward from
    # 2021 is "subject to change".
    if rerun_label:
        output["isLegacyRerun"] = True
        output["rerunLabel"] = rerun_label
        output["newCount"] = sum(1 for i in items if i.get("isNew"))
    if sm.get("startDate"):
        output["startDate"] = sm["startDate"]
    if sm.get("endDate"):
        output["endDate"] = sm["endDate"]
    if sm.get("unlockRequiredCount"):
        output["unlockRequiredCount"] = sm["unlockRequiredCount"]
    if sm.get("unlockRankRequired"):
        output["unlockRankRequired"] = sm["unlockRankRequired"]
    if sm.get("unlockLineText"):
        output["unlockLineText"] = sm["unlockLineText"]

    output["items"] = items
    return output


def main():
    parser = argparse.ArgumentParser(
        description="Generate Upcoming (PTS) scoreboard reward JSON from ENTM exports."
    )
    parser.add_argument("--season", type=int, default=None,
        help="Only build a specific season number (default: auto-discover all).")
    parser.add_argument("--force", action="store_true",
        help="Build even if the season already has curated data in season_rewards.tsv.")
    parser.add_argument("--entm-tsv", type=str, default=None,
        help="Path to the ENTM export TSV (default: auto-detect in tsv/ then tsv/pts/).")
    parser.add_argument("--pts", action="store_true",
        help="Prefer the PTS ENTM export (tsv/pts/) over the live export. Upcoming "
             "(PTS) reward previews are datamined from PTS builds, so future-season "
             "SCORE_S{N}_ENTM entitlements (e.g. S26) only appear in the PTS export "
             "-- the live export carries just the pass + S.C.O.R.E. boosts.")
    parser.add_argument("--out-dir", type=str, default=None,
        help="Output directory (default: dist/calculators/).")
    args = parser.parse_args()

    out_dir = Path(args.out_dir) if args.out_dir else DIST_DIR

    print(TAG + " Starting Upcoming Rewards build...")
    self_check()

    if args.entm_tsv:
        entm_tsv = Path(args.entm_tsv)
        if not entm_tsv.exists():
            raise SystemExit(TAG + " [ERROR] Specified ENTM TSV not found: " + str(entm_tsv))
    elif args.pts:
        # PTS channel: read tsv/pts/ first (that's where upcoming-season
        # entitlements land). Fall back to the live export only if no PTS
        # export is present, so the step still no-ops instead of erroring.
        pts_dir = TSV_DIR / "pts"
        entm_tsv = find_entm_tsv(pts_dir) if pts_dir.exists() else None
        if entm_tsv is None:
            entm_tsv = find_entm_tsv(TSV_DIR)
        if entm_tsv is None:
            print(TAG + " [WARN] No ENTM_Export_*.tsv found -- nothing to do.")
            return
    else:
        # Default to the PTS export, falling back to the live one.
        #
        # These pages exist to show what is coming, and only the PTS export has
        # it. Preferring the live export here silently rebuilt every upcoming
        # page from shipped data: Season 26 dropped from 66 rewards to 0, and
        # Season 4's re-release lost the five titles Bethesda added to it — the
        # exact rewards the page is there to reveal. Defaulting the other way
        # costs nothing, because a season with no PTS entitlements simply has no
        # rows to emit.
        pts_dir = TSV_DIR / "pts"
        entm_tsv = find_entm_tsv(pts_dir) if pts_dir.exists() else None
        if entm_tsv is None:
            entm_tsv = find_entm_tsv(TSV_DIR)
        if entm_tsv is None:
            print(TAG + " [WARN] No ENTM_Export_*.tsv found -- nothing to do.")
            return
    print(TAG + " Using ENTM: " + entm_tsv.name)

    observed = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    meta = load_season_metadata(SEASONS_TSV)
    print(TAG + " Loaded metadata for " + str(len(meta)) + " season(s)")

    overrides = load_overrides(OVERRIDES_TSV)
    if overrides:
        print(TAG + " Loaded " + str(len(overrides)) + " buff/output override(s)")

    curated = curated_seasons(REWARDS_TSV)
    if curated:
        clist = ", ".join("S" + str(n) for n in sorted(curated))
        print(TAG + " Curated seasons in season_rewards.tsv: " + clist)

    print(TAG + " Loading resource-generator output resolver (rng76 + RESO)...")
    gen_resolver = GeneratorOutputResolver(entm_tsv)

    season_items = extract_seasons(entm_tsv, overrides, target_season=args.season,
                                   gen_resolver=gen_resolver)
    if not season_items:
        print(TAG + " [WARN] No SCORE_S*_ENTM entries found -- nothing to do.")
        return

    found_list = ", ".join(
        "S" + str(n) + " (" + str(len(items)) + ")"
        for n, items in sorted(season_items.items())
    )
    print(TAG + " Found ENTM entries for: " + found_list)

    out_dir.mkdir(parents=True, exist_ok=True)
    built = 0
    written = set()

    # Seasons queued for a legacy re-release. A re-run is genuinely upcoming even
    # though the season is curated and finished years ago: it has a live
    # /upcoming-rewards/ page showing what the re-released board will hold, and
    # that page is how players spot the rewards Bethesda ADDED to the re-run.
    # Without this both skips below would fire and the page would be served a
    # stale file forever.
    relegacy = legacy_rerun_seasons(LEGACY_TSV)
    if relegacy:
        print(TAG + " Legacy re-runs (built despite being curated/past): "
              + ", ".join("S" + str(n) for n in sorted(relegacy)))

    for snum in sorted(season_items):
        rerun = snum in relegacy

        if (snum in curated and not starts_in_future(snum, meta)
                and not args.force and not rerun):
            print(TAG + " S" + str(snum) + ": skipped (curated data exists; use --force to override)")
            continue

        if is_past_season(snum, meta) and not args.force and not rerun:
            print(TAG + " S" + str(snum) + ": skipped (season already started/finished -- not upcoming)")
            continue

        items = season_items[snum]

        # A legacy re-run page lists the WHOLE re-released board, not just this
        # PTS export: the original run's rewards folded in, A-Z, with the ones
        # added for the re-run flagged. See merge_original_run().
        label = rerun_label(snum) if rerun else ""
        if rerun:
            items = merge_original_run(snum, items, label)

        output = build_season_json(snum, items, meta, entm_tsv.name, observed,
                                   rerun_label=label)
        out_path = out_dir / ("upcoming_rewards_s" + str(snum) + ".json")

        with out_path.open("w", encoding="utf-8") as f:
            json.dump(output, f, indent=2, ensure_ascii=False)
            f.write("\n")

        print(TAG + " S" + str(snum) + ": written " + out_path.name
              + "  (" + str(len(items)) + " items, A-Z)")
        written.add(snum)
        built += 1

    report_unlisted(entm_tsv, {n for n in written if season_items[n]})

    # ---- prune ----
    #
    # Delete every upcoming_rewards_s*.json this run did not write. Without this
    # the output is append-only: a season keeps whatever file it had the day it
    # was last built, forever. dist/ was still serving S1-S23 upcoming pages from
    # a one-off build months after those seasons launched, so /upcoming-rewards/
    # showed a "coming soon" reward list for a season that had already been and
    # gone.
    #
    # Deleting is safe because this file is entirely generated: if a season
    # should have one, this run just wrote it. The renderer treats a missing file
    # as "nothing upcoming", which is the honest answer for a launched season.
    #
    # Skipped when --season narrows the run, because then "not written" only
    # means "not asked for".
    if args.season:
        print(TAG + " Prune skipped (--season limits this run to one season).")
    else:
        removed, blocked = [], []
        for path in sorted(out_dir.glob("upcoming_rewards_s*.json")):
            m = re.match(r"upcoming_rewards_s(\d+)\.json$", path.name)
            if not m or int(m.group(1)) in written:
                continue
            try:
                path.unlink()
                removed.append(path.name)
            except OSError:
                # A local checkout inside OneDrive refuses deletes until the
                # folder is granted permission. Report and carry on rather than
                # failing the build: CI runs on a plain filesystem and prunes
                # for real, so the committed output still ends up correct.
                blocked.append(path.name)
        if removed:
            print(TAG + " Pruned " + str(len(removed)) + " stale file(s): "
                  + ", ".join(removed))
        if blocked:
            print(TAG + " [WARN] Could not delete " + str(len(blocked))
                  + " stale file(s) -- no permission to delete here: "
                  + ", ".join(blocked))

    if built == 0:
        print(TAG + " No seasons built (all are curated or no data found).")
    else:
        print(TAG + " Done -- built " + str(built) + " season(s).")


if __name__ == "__main__":
    main()
