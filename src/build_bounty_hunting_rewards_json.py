#!/usr/bin/env python3
"""
build_bounty_hunting_rewards_json.py
Build Bounty Hunting reward JSON for buffsnbrew.com.

Reads GLOB values from TSV for numeric accuracy, structures the reward tree
manually based on confirmed xEdit data.  Output consumed by the upcoming
df-bnb-bounty-hunting.js (Phase 2).

Covers these pages:
  - grunt-hunt-rewards                (Burning Springs Grunt Hunt — daily, solo)
  - skyline-valley-grunt-hunt-rewards (Skyline Valley Grunt Hunt — PTS until it ships)
  - head-hunt-rewards                 (Burning Springs Head Hunt — public event, generative)
  - skyline-valley-head-hunt-rewards  (Skyline Valley Head Hunt — generative, PTS until it ships)

GRUNT HUNTS ARE GENERATIVE (Nov 2026). Both regions share one reward list,
BountyHunt_GruntHunt_LL_QuestRewards [LVLI:007D6A6D]; on the Skyline Valley
PTS it switches on the bounty's region (LocationHierarchyHasKeyword). The
grunt pages are walked from the TSVs by bounty_trees.py through rng76, so the
Legendary Modules, Bounty Sniffer and Hideout Lead entries the PTS added show
up by themselves, and the Skyline Valley page only exists on a channel whose
tree has a Skyline Valley branch. The Outlaw's own loot is its death item list
(NPC INAM, LL_BountyDrop_Grunt) - the Outlaw is the only enemy the hunt spawns
with bounty loot; the support wave enemies keep their normal loot.
HEAD HUNTS ARE GENERATIVE TOO (6 Dec 2026): both regions are walked the same way.

KEY DIFFERENCE FROM INFESTATIONS (HTO):
  Bounty hunts have three separate reward tiers that fire:
    1. Event Rewards   — GMRW quest-completion LVLI (star-level gated)
    2. Boss Loot       — LL_BountyDrop_BIG (enemy death items from the target)
    3. Mob Loot        — LL_BountyDrop_REG (regular enemy death items)
    4. Support Loot    — LL_BountyDrop_SML (minor creature death items)

Output: dist/bounty-hunting/bounty_hunting_rewards.json
"""

import argparse, json, os, glob, csv, re, sys
from pathlib import Path
import tsv_source          # one resolver for every export selection

# ── Paths ───────────────────────────────────────────────────────────────────
# CI (both channels) runs it bare: tsv/ is already the channel's exports there
# and the PTS workflow relocates dist/ -> dist/pts/. --tsv-dir / --dist are for
# a local PTS run:  python src/build_bounty_hunting_rewards_json.py --pts
_REPO_ROOT = Path(__file__).resolve().parent.parent
TSV_DIR    = _REPO_ROOT / "tsv"
DIST_DIR   = _REPO_ROOT / "dist" / "bounty-hunting"

sys.path.insert(0, str(Path(__file__).resolve().parent))


def newest(pattern):
    """Pick the chronologically newest TSV matching a glob pattern."""
    return tsv_source.newest(str(TSV_DIR / pattern), required=False)


def read_tsv(path):
    """Read a TSV file, return list of dicts."""
    if not path or not os.path.exists(path):
        return []
    for enc in ("utf-8-sig", "cp1252"):
        try:
            with open(path, encoding=enc, newline="") as f:
                return list(csv.DictReader(f, delimiter="\t"))
        except (UnicodeDecodeError, KeyError):
            continue
    return []


def load_globs():
    """Load GLOB FormID → FLTV mapping."""
    path = newest("GLOB_Export_*.tsv")
    globs = {}
    for row in read_tsv(path):
        fid = (row.get("FormID") or "").strip()
        fltv = row.get("FLTV", "0")
        try:
            globs[fid] = float(fltv)
        except (ValueError, TypeError):
            globs[fid] = 0.0
    return globs


# ── Constants ───────────────────────────────────────────────────────────────

TOGGLE_WARNING = (
    "This reward is enabled or disabled at Bethesda's discretion "
    "and may not always be active."
)


# ════════════════════════════════════════════════════════════════════════════
# GRUNT HUNTS — generative, one page per region (bounty_trees.py + rng76)
# ════════════════════════════════════════════════════════════════════════════

GRUNT_REWARD_ROOT = "007D6A6D"   # BountyHunt_GruntHunt_LL_QuestRewards (GMRW 007D6A81)
GRUNT_DEATH_FALLBACK = "007CFA78"  # LL_BountyDrop_Grunt, if the NPC export has no INAM

GRUNT_PAGES = {
    # slug: (region id, quest FormID, page name)
    "grunt-hunt-rewards": ("burning-springs", "007D6A80", "Burning Springs: Grunt Hunt"),
    "skyline-valley-grunt-hunt-rewards": ("skyline-valley", "008A8998", "Skyline Valley: Grunt Hunt"),
}


def _outlaws():
    """The Grunt Hunt targets (BountyHunt_GruntHunt_Grunt_*): names + death list."""
    rows = read_tsv(newest("NPC_Export_*.tsv"))
    names, death = [], {}
    for r in rows:
        ed = (r.get("EDID") or "").strip()
        # PTS: BountyHunt_GruntHunt_Grunt_*; live: Burn_BountyTarget_SML_* (same Outlaws)
        if not re.match(r"^(BountyHunt_GruntHunt_Grunt_|Burn_BountyTarget_SML_)", ed):
            continue
        full = (r.get("FULL") or "").strip()
        if not full.endswith("Outlaw"):          # skip the template / debug actors
            continue
        if full and full not in names:
            names.append(full)
        inam = (r.get("INAM_FormID") or "").strip().upper()[-8:]
        if inam:
            death[inam] = death.get(inam, 0) + 1
    death_fid = max(death, key=death.get) if death else GRUNT_DEATH_FALLBACK
    return sorted(names), death_fid


def _tree_has_region(walker, list_id, kw, depth=0):
    """Does this reward tree switch on region keyword `kw` anywhere near the top?"""
    for e in walker.L.entries_by_list.get(list_id, []):
        conds = walker.R._entry_conditions(e)
        if any("LocationHierarchyHasKeyword" in c and kw in c for c in conds):
            return True
        ref = (e.get("LVLO_Reference") or "")
        if depth < 2 and ref.upper().endswith(":LVLI"):
            if _tree_has_region(walker, ref.split(":")[0], kw, depth + 1):
                return True
    return False


HEAD_REWARD_ROOT = "007EBDF3"   # BountyHunt_HeadHunt_LL_QuestRewards (GMRW 007EBDEE)

# Generative Head Hunt pages - every region is walked from the game files.
# slug: (region, quest FormID, page name, NPC EDID regex for Boss|Lackey).
# A region whose bosses aren't on a channel yet is simply not written.
HEAD_PAGES = {
    "head-hunt-rewards": ("burning-springs", "007EBDF4", "Bounty Hunting: Head Hunt",
                          r"^BountyHunt_HeadHunt_Burn_(Boss|Lackey)_"),
    "skyline-valley-head-hunt-rewards": ("skyline-valley", "008A8999", "Skyline Valley: Head Hunt",
                                         r"^BountyHunt_HeadHunt_Skyline_(Boss|Lackey)_"),
}

# SDOW Slasher party crasher: its own death list replaces the boss list.
SLASHER_DEATH_LIST = "008E071A"   # SDOW_LL_BountyDrop_BIG
SLASHER_LABELS = {                # nicer names for the two Slasher-only pools
    "0090FC46": "Slasher Legendary Rewards",
    "008E06F6": "Slasher Rare Recipes",
}


def _head_cast(edid_re):
    """{'Boss'|'Lackey': {death list FormID: [names]}} for one region's Head Hunt NPCs."""
    out = {"Boss": {}, "Lackey": {}}
    for r in read_tsv(newest("NPC_Export_*.tsv")):
        m = re.match(edid_re, (r.get("EDID") or "").strip())
        full = (r.get("FULL") or "").strip()
        if not m or not full:
            continue
        inam = (r.get("INAM_FormID") or "").strip().upper()[-8:]
        names = out[m.group(1)].setdefault(inam, [])
        if full not in names:
            names.append(full)
    return out


def _slasher_group(walker, event_pools, mob_pools, slasher):
    """Seasonal Slasher group, walked from the files (SDOW_LL_BountyDrop_BIG)."""
    boss = walker.death_pools(SLASHER_DEATH_LIST)
    for pool in boss:
        fid = (pool.get("formid") or "").upper()
        if fid in SLASHER_LABELS:
            pool["label"] = SLASHER_LABELS[fid]
            pool.setdefault("conditions", []).append("Only from The Reborn Pint-Sized Slasher")
            if fid == "0090FC46":
                pool["warningNote"] = TOGGLE_WARNING
    spawn = slasher["spawnPct"]
    return {
        "id": "slasher",
        "label": "Seasonal — Slasher Party Crasher",
        "blurb": (
            (f"{spawn}% chance per Head Hunt for The Reborn Pint-Sized Slasher to replace "
             f"the normal bounty target · Level 100 seasonal boss with its own loot pool · "
             f"requires Shadows of the Dead of Winter")
            if spawn > 0 else
            ("Seasonal Shadows of the Dead of Winter encounter · when active, The Reborn "
             "Pint-Sized Slasher can replace the normal bounty target with a Level 100 boss "
             "carrying its own loot pool · spawn rate currently set to 0%")
        ),
        "open": False,
        "lists": [
            {"tier": "event", "title": "Event Rewards",
             "rosterBlurb": "Same quest-completion rewards as a standard Head Hunt.",
             "pools": event_pools},
            {"tier": "boss", "title": "Boss Loot", "pools": boss},
            {"tier": "mob", "title": "Mob Loot",
             "rosterBlurb": "Same as the standard Head Hunt — the adds are unchanged.",
             "pools": mob_pools},
        ],
    }


def build_head_pages(walker, head_xp, caps, ltt_status, slasher=None):
    import bounty_trees as bt
    pages = {}
    for slug, (region, quest_fid, name, edid_re) in HEAD_PAGES.items():
        cast = _head_cast(edid_re)
        if not cast["Boss"]:
            print(f"[Bounty] {slug}: no bosses on this channel - not written")
            continue
        region_name = bt.REGION_NAMES.get(region, region)
        boss_list = max(cast["Boss"], key=lambda k: len(cast["Boss"][k]))
        kick_list = max(cast["Lackey"], key=lambda k: len(cast["Lackey"][k])) if cast["Lackey"] else ""
        other_bosses = sorted(n for k, v in cast["Boss"].items() if k != boss_list for n in v)
        other_kicks = sorted(n for k, v in cast["Lackey"].items() if k != kick_list for n in v)
        event_pools = walker.grunt_event_pools(HEAD_REWARD_ROOT, region)
        mob_pools = walker.death_pools(kick_list) if kick_list else []
        pages[slug] = {
            "name": name, "region": region, "regionName": region_name,
            "questFormID": quest_fid, "gmrwFormID": "007EBDEE", "rewardListFormID": HEAD_REWARD_ROOT,
            "type": "bountyhunt", "hunt": "head", "generative": True,
            "description": (
                f"Public {region_name} bounty - a high-value target appears on the map for "
                "all players. Defeat the boss and its sidekicks to earn the rewards below. "
                "Multiple players can take part."
            ),
            "xp": head_xp, "caps": caps,
            "eventRewards": event_pools,
            "bossLoot": walker.death_pools(boss_list),
            "mobLoot": mob_pools,
            "supportLoot": [],
            "bosses": sorted(cast["Boss"].get(boss_list, [])),
            "bossesOwnLoot": other_bosses,
            "sidekicks": sorted(cast["Lackey"].get(kick_list, [])),
            "sidekicksOwnLoot": other_kicks,
            "bossDeathList": boss_list, "sidekickDeathList": kick_list,
            "seasonalGroups": [_slasher_group(walker, event_pools, mob_pools, slasher)] if slasher else [],
            "lttStatus": ltt_status,
        }
    return pages


def build_grunt_pages(globs, grunt_xp, caps, ltt_status):
    import rng76
    import bounty_trees as bt
    data = rng76.Rng76Data.from_tsv_root(str(TSV_DIR))
    walker = bt.GruntTreeWalker(data)
    outlaws, death_fid = _outlaws()
    death = walker.death_pools(death_fid)
    pages = {}
    for slug, (region, quest_fid, name) in GRUNT_PAGES.items():
        kw = bt.REGION_KEYWORDS[region]
        if region != "burning-springs" and not _tree_has_region(walker, GRUNT_REWARD_ROOT, kw):
            print(f"[Bounty] {slug}: no {bt.REGION_NAMES[region]} branch on this channel - not written")
            continue
        pages[slug] = {
            "name": name,
            "region": region,
            "regionName": bt.REGION_NAMES[region],
            "questFormID": quest_fid,
            "gmrwFormID": "007D6A81",
            "rewardListFormID": GRUNT_REWARD_ROOT,
            "type": "bountyhunt",
            "hunt": "grunt",
            "generative": True,
            "description": (
                f"Solo {bt.REGION_NAMES[region]} bounty - pick up a Grunt Hunt, track down the "
                "Outlaw and kill it. The star level of the hunt decides the legendary rank "
                "of the reward. Only one Grunt Hunt can be active at a time."
            ),
            "xp": grunt_xp,
            "caps": caps,
            "eventRewards": walker.grunt_event_pools(GRUNT_REWARD_ROOT, region),
            "outlawLoot": death,
            "outlawDeathList": death_fid,
            "outlaws": outlaws,
            "lttStatus": ltt_status,
        }
    return pages, walker


# ── Build reward structure ──────────────────────────────────────────────────

def build_bounty_hunting_rewards():
    globs = load_globs()

    def g(fid, fallback=0.0):
        return globs.get(fid, fallback)

    # ────────────────────────────────────────────────────────────────────────
    # Shared GLOB lookups
    # ────────────────────────────────────────────────────────────────────────
    grunt_xp     = int(g("007D6A68", 1000))     # XP_Burn_BountyHuntDaily
    head_xp      = int(g("007EBDED", 1500))     # XP_Burn_BountyHuntPublic
    caps         = int(g("007D6A67", 5000))      # zzzBurn_BountyHunty_CapsPrice1Star

    # LTT toggle GLOBs (0 = OFF, 1 = ON)
    ltt_grunt_toggle = g("0085712D", 0.0)        # LTT_GruntHuntBonusStarDrops_Toggle
    ltt_head_toggle  = g("008553A3", 0.0)        # LTT_HeadHunt4StarDrops_Toggle

    # LTT ChanceNone GLOBs (100 = 0% drop when toggled on)
    ltt_grunt_cn = g("008553A2", 100.0)           # LTT_GruntHuntBonusStarDrops_ChanceNoneDropRate
    ltt_head_cn  = g("0085712E", 100.0)           # LTT_HeadHunt4StarDrops_ChanceNoneDropRate

    # Camp Title ChanceNone (75 → 25% drop)
    camp_title_cn = g("0089EA90", 75.0)           # SpawnChance_Cnone_ActivityCampTitle

    # Improved Repair Kit 3rd-entry ChanceNone (50 → 50% for the 3rd kit)
    repair_kit_cn = g("00421776", 50.0)           # Econ_ImprovedRepairKitLoot_3_ChanceNone

    # Computed rates
    ltt_grunt_active   = ltt_grunt_toggle >= 1.0
    ltt_grunt_drop_pct = round(100 - ltt_grunt_cn, 1) if ltt_grunt_active else 0
    ltt_head_active    = ltt_head_toggle >= 1.0
    ltt_head_drop_pct  = round(100 - ltt_head_cn, 1) if ltt_head_active else 0
    camp_title_pct     = round(100 - camp_title_cn, 1)  # 25%

    # ── SDOW / Slasher seasonal integration (Head Hunt only) ────────────────
    # Gated on the presence of the SDOW Head Hunt toggle GLOB. On the live
    # channel this GLOB is absent from the TSV, so the whole seasonal block is
    # omitted; on PTS (and on live once the records land) it is present, so the
    # Slasher party-crasher group is emitted.
    slasher_present      = "008E0671" in globs            # LCP_SDOW_LTC_HeadHuntsToggle
    slasher_headhunt_on  = g("008E0671", 0.0) >= 1.0      # master toggle state
    slasher_axe_override = g("0090FC28", 0.0) >= 1.0      # LCP_SDOW_LTC_SlasherAxeLootOverride
    slasher_axe_pct      = 5 if slasher_axe_override else 0
    slasher_spawn_rate   = g("008FADB5", 0.0)         # LCP_SDOW_HeadHuntPartyCrasherSpawnRate
    slasher_spawn_pct    = round(slasher_spawn_rate, 1)

    # NOTE: the SDOW records ship dormant in the live game files, so mere
    # presence isn't enough to decide visibility. Show the Slasher group when
    # the Head Hunt toggle is actually enabled (live activation) OR when we're
    # building the PTS preview channel (DFBNB_CHANNEL=pts).
    is_pts_channel = os.environ.get("DFBNB_CHANNEL", "").strip().lower() == "pts"
    show_slasher   = slasher_present and (slasher_headhunt_on or is_pts_channel)

    # GRUNT HUNT pages are built by build_grunt_pages() (generative, see top).

    # HEAD HUNT pages (both regions) are built by build_head_pages() - walked
    # from the game files, like the Grunt Hunts. The old hand-checked Burning
    # Springs tree was retired 6 Dec 2026 (Duchess: "this should be
    # generative") - it had missed the 75% Hideout Lead entry.
    head_ltt = {
        "toggleGlob": "008553A3",
        "toggleValue": ltt_head_toggle,
        "active": ltt_head_active,
        "chanceNoneGlob": "0085712E",
        "chanceNoneValue": ltt_head_cn,
        "dropPct": ltt_head_drop_pct,
    }
    slasher = None
    if show_slasher:
        slasher = {
            "spawnPct": slasher_spawn_pct,
            "axeOverride": slasher_axe_override,
        }

    grunt_ltt = {
        "toggleGlob": "0085712D",
        "toggleValue": ltt_grunt_toggle,
        "active": ltt_grunt_active,
        "chanceNoneGlob": "008553A2",
        "chanceNoneValue": ltt_grunt_cn,
        "dropPct": ltt_grunt_drop_pct,
    }
    grunt_pages, walker = build_grunt_pages(globs, grunt_xp, caps, grunt_ltt)
    head_pages = build_head_pages(walker, head_xp, caps, head_ltt, slasher)
    return {"byPage": {**grunt_pages, **head_pages}}


# ── Entry point ─────────────────────────────────────────────────────────────

def main():
    global TSV_DIR, DIST_DIR
    ap = argparse.ArgumentParser()
    ap.add_argument("--tsv-dir", default=None, help="exports folder (default tsv/)")
    ap.add_argument("--dist", default=None, help="dist folder to write into (default dist/)")
    ap.add_argument("--pts", action="store_true", help="local PTS run: tsv/pts -> dist/pts")
    a = ap.parse_args()
    if a.pts:
        TSV_DIR = _REPO_ROOT / "tsv" / "pts"
        DIST_DIR = _REPO_ROOT / "dist" / "pts" / "bounty-hunting"
        os.environ.setdefault("DFBNB_CHANNEL", "pts")
    if a.tsv_dir:
        TSV_DIR = Path(a.tsv_dir).resolve()
    if a.dist:
        DIST_DIR = Path(a.dist).resolve() / "bounty-hunting"
    os.makedirs(DIST_DIR, exist_ok=True)
    data = build_bounty_hunting_rewards()
    out_path = DIST_DIR / "bounty_hunting_rewards.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

    print(f"[Bounty] Wrote {out_path}")
    for slug, page in data["byPage"].items():
        print(
            f"[Bounty] {slug}: XP={page['xp']}, Caps={page['caps']}, "
            f"Event pools={len(page['eventRewards'])}, "
            + (f"Outlaw loot pools={len(page.get('outlawLoot') or [])}"
               if page.get("hunt") == "grunt" else
               f"Boss pools={len(page['bossLoot'])}, Mob pools={len(page['mobLoot'])}, "
               f"Support pools={len(page['supportLoot'])}")
        )


if __name__ == "__main__":
    main()
