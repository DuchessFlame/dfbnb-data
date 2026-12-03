#!/usr/bin/env python3
"""Build dist/axolotl_page.json for the Axolotl Guide (/df/fishing/axolotl-guide/).

Drawn by the shared challenge-checklist renderer, the same layout as the
Seasonal Fish & Local Legends Guide (df-bnb-fishing-equipment.js, PAGES.axolotl).

Everything comes from files the patch build already makes from the game files:
  - dist/fish_journal.json   the 12 monthly axolotls + the Gold Axolotl: month,
                             regions, picture, value, Fish Bits, recipes, challenges
  - dist/fishing.json        per-cast odds of the Axolotl step (spawnRatesNoLegend,
                             i.e. away from a Local Legend spot) and the Gold
                             Axolotl roll (goldAxolotl.chance =
                             Fishing_Odds_GoldAxolotl_CatchRate)
  - dist/axolotl_guide.json  the "Catch All Monthly Axolotls" meta challenge

Game-file facts (checked 3 Dec 2026, SeventySix.esm 1 Dec):
  Fishing_LLS_FishCollection_Axolotls [LVLI:00800714], First Match:
    1. Fishing_LLS_FishCollection_GoldAxolotls [LVLI:0091391D]
       if MonthlyIndex > 0 AND GetRandomPercent <= Fishing_Odds_GoldAxolotl_CatchRate (2)
       (its 12 entries copy the monthly region + MonthlyIndex conditions)
    2-13. the monthly axolotl whose MonthlyIndex matches, in either of its 2 regions
    14. Fishing_LLS_AxolotlFallback (region uncommon list / sawgills)
  The rotation changes on the first Tuesday of each month at 12:00 US Eastern
  (same rule as the home page card, axolotl-rotations.json rollover).

Usage: python3 src/build_axolotl_page_json.py [--pts]
"""
import json
import os
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PTS = "--pts" in sys.argv
DIST = os.path.join(ROOT, "dist", "pts") if PTS else os.path.join(ROOT, "dist")
LIVE = os.path.join(ROOT, "dist")

# The journal uses short region names for axolotls; the site writes these two with "The".
REGION_NAMES = {"Forest": "The Forest", "Mire": "The Mire"}

MONTHS = ["January", "February", "March", "April", "May", "June",
          "July", "August", "September", "October", "November", "December"]

REGION_KW = {"LocRegionMTR": "Ash Heap", "LocRegionBurningSprings": "Burning Springs",
             "LocRegionCranberryBog": "Cranberry Bog", "LocRegionForestFloodlands": "The Forest",
             "LocRegionSwampForest": "The Mire", "LocRegionMountain": "Savage Divide",
             "LocRegionStorm": "Skyline Valley", "LocRegionToxicValley": "Toxic Valley"}
GROUP_LABEL = {"lifetime": "Lifetime", "daily": "Daily", "weekly": "Weekly"}


def axolotl_challenges(chk, fish_regions, month_label, is_gold):
    """Every challenge an axolotl catch counts toward, read from
    fishing_challenges_checklist.json (CHAL conditions):
      - axolotl ones (Fishing_FishType_Axolotl keyword), Fish Quest III's
        "Catch Any Axolotl" step, and the monthly one (META Catch All Monthly Axolotls)
      - any-fish ones (ObjectTypeFish keyword), kept only when their region /
        weather condition can be met where this axolotl lives
    Cooking / selling / item-ID challenges are left out."""
    out = []
    meta_monthly = None
    quest3 = None
    for g in (chk or {}).get("groups", []):
        gk = g.get("key")
        if gk not in GROUP_LABEL:
            continue
        for it in g.get("items", []):
            name = it.get("name") or ""
            if it.get("edid") == "Challenge_Lifetime_Fishing_Axolotls_META":
                meta_monthly = it
                continue
            if it.get("edid") == "Challenge_Lifetime_Fishing_Progress_03_META":
                quest3 = it
                continue
            conds = " ".join(it.get("conditions_display") or [])
            if "GetIsID" in conds or "IsInList" in conds:
                continue
            if "Fishing_FishType_Axolotl" not in conds and "ObjectTypeFish" not in conds:
                continue
            regs = [v for k, v in REGION_KW.items() if k + " " in conds]
            if regs:
                if is_gold or not set(regs) & set(fish_regions):
                    continue
            if "s_wt_Sandstorm" in conds and (is_gold or "Burning Springs" not in fish_regions):
                continue
            out.append({"group": GROUP_LABEL[gk], "name": name, "required": it.get("required"),
                        "reward": it.get("reward") or ""})
    # Lifetime, axolotl-specific first.
    first = []
    if quest3:
        first.append({"group": "Lifetime", "name": "Catch Any Axolotl", "required": 1, "reward": "",
                      "note": "Step of " + quest3["name"] + (" (" + quest3["reward"] + ")" if quest3.get("reward") else "")})
    if month_label and meta_monthly:
        first.append({"group": "Lifetime", "name": month_label, "required": None, "reward": "",
                      "note": "Counts toward: " + meta_monthly["name"] + " (" + str(meta_monthly.get("required") or 12) + ")" +
                              (" - " + meta_monthly["reward"] if meta_monthly.get("reward") else "")})
    axo = [c for c in out if c["group"] == "Lifetime" and "Axolotl" in c["name"]]
    rest = [c for c in out if c not in axo]
    order = {"Daily": 0, "Weekly": 1, "Lifetime": 2}
    return sorted(axo + first + rest, key=lambda c: order.get(c["group"], 9))


def load(name, pts_first=True):
    for d in ([DIST, LIVE] if pts_first else [LIVE]):
        p = os.path.join(d, name)
        if os.path.exists(p):
            with open(p, encoding="utf-8") as f:
                return json.load(f)
    return None


def main():
    journal = load("fish_journal.json")
    fishing = load("fishing_pts.json" if PTS else "fishing.json", pts_first=False) or load("fishing.json", False)
    chk = load("fishing_challenges_checklist.json")
    guide = load("axolotl_guide_pts.json" if PTS else "axolotl_guide.json", pts_first=False) or {}
    if not journal or not fishing:
        sys.exit("[axolotl-page] fish_journal.json / fishing.json missing - run their builders first")

    casc = next((c for c in journal.get("cascades", []) if c.get("id") == "axolotl"), None)
    if not casc:
        sys.exit("[axolotl-page] no axolotl cascade in fish_journal.json")

    gold = fishing.get("goldAxolotl") or {}
    gold_chance = gold.get("chance")
    has_gold = any(f.get("isGoldAxolotl") for f in fishing.get("fish", [])) or \
        any(f.get("followsMonthlyAxolotl") for f in casc.get("fish", []))
    if has_gold and gold_chance is None:
        gold_chance = 2.0  # GLOB not in the export yet; same as the live files

    # Axolotl step, per cast, away from Local Legend spots.
    odds = {}
    for w, by_bait in (fishing.get("spawnRatesNoLegend") or {}).items():
        for b, steps in by_bait.items():
            if "Axolotl" in steps:
                odds.setdefault(w, {})[b] = steps["Axolotl"]

    fish = []
    for f in casc.get("fish", []):
        is_gold = bool(f.get("followsMonthlyAxolotl")) or f.get("edid") == "Fishing_Fish_Small_Axolotl_Gold"
        month_name = None if is_gold else f.get("month")
        month = (MONTHS.index(month_name) + 1) if month_name in MONTHS else None
        lifetime = (f.get("challenges") or {}).get("lifetime") or []
        fish.append({
            "id": f.get("id"),
            "edid": f.get("edid"),
            "name": f.get("name"),
            "isGold": is_gold,
            "month": month,
            "monthName": month_name,
            "regions": [] if is_gold else [REGION_NAMES.get(r, r) for r in (f.get("regions") or [])],
            "image": f.get("image"),
            "size": f.get("size"),
            "value": f.get("value"),
            "fishBits": f.get("fishBits"),
            "weather": f.get("weather") or [],
            "bait": f.get("bait") or [],
            "recipes": f.get("recipes") or [],
            "challenges": axolotl_challenges(
                chk, [REGION_NAMES.get(r, r) for r in (f.get("regions") or [])],
                (lifetime[0].get("name") if lifetime else None), is_gold),
            "description": f.get("description") if is_gold else None,
            # KWDA on the FISH record (checked 3 Dec 2026: only these three; no region keywords).
            "keywords": [k.get("name") if isinstance(k, dict) else k for k in (f.get("keywords") or [])],
            # Regions are checked on the player's location by the catch list
            # (Fishing_LLS_FishCollection_Axolotls: GetInCurrentLocRegion-style conditions).
            "regionKeywords": [] if is_gold else [
                {"keyword": k, "region": v} for k, v in REGION_KW.items()
                if v in [REGION_NAMES.get(r, r) for r in (f.get("regions") or [])]],
        })
    if not has_gold:
        fish = [f for f in fish if not f["isGold"]]
    fish.sort(key=lambda f: (f["month"] or 0))

    out = {
        "version": 1,
        "generated": datetime.now(timezone.utc).isoformat(),
        "isPts": PTS,
        "timezone": "America/New_York",
        "rollover": {"rule": "first_tuesday", "timeLocal": "12:00:00",
                     "description": "The axolotl changes on the first Tuesday of each month at 12:00 US Eastern."},
        "goldChance": gold_chance if has_gold else None,
        "axolotlStepOdds": odds,
        "metaChallenges": guide.get("challenges") or [],
        "fish": fish,
    }
    os.makedirs(DIST, exist_ok=True)
    path = os.path.join(DIST, "axolotl_page.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, ensure_ascii=False)
        fh.write("\n")
    print(f"[axolotl-page] {len(fish)} axolotls (gold {'yes' if has_gold else 'no'}) -> {os.path.relpath(path, ROOT)}")


if __name__ == "__main__":
    main()
