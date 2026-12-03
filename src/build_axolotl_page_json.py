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
            "challenges": [{"name": c.get("name"), "reward": (c.get("reward") if c.get("reward") not in ("—", "-") else ""),
                            "note": c.get("note")} for c in lifetime],
            "description": f.get("description") if is_gold else None,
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
