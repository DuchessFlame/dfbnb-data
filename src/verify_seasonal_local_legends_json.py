#!/usr/bin/env python3
"""Contract check for dist[/pts]/seasonal_local_legends.json
(Seasonal Fish & Local Legends Guide, /df/fishing/seasonal-fish-local-legends-guide/).

Cross-checks the page against a DIFFERENT source than the one its builder uses:
the builder reads challenges from the Fish Journal + the CHAL/CNDF exports, this
reads dist[/pts]/fishing_challenges_checklist.json. If the two ever disagree the
build fails, so a fish can't quietly ship with a challenge missing (15 Dec 2026:
Fastenfisch had lost its winter challenges and every Local Legend was missing
"Catch Any Local Legend").

Checks, per channel:
  1. Every lifetime fishing challenge whose condition is
     HasKeyword(Fishing_FishType_Seasonal_<Season>) is on every fish of that season.
  2. Every one whose condition is HasKeyword(Fishing_FishType_LocalLegend) is on
     every Local Legend.
  3. Every one whose condition is GetIsID(<fish name> [ALCH:...]) is on that fish.
  4. Every fish has at least one recipe and at least one challenge.
  5. Fish of the same season share the same recipe list (one filet per season).
  6. Every challenge row has a reward.

Usage: python src/verify_seasonal_local_legends_json.py [--pts]
Exit code 1 (with the list of problems) if anything fails.
"""
import json
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PTS = "--pts" in sys.argv
DIST = os.path.join(REPO, "dist", "pts") if PTS else os.path.join(REPO, "dist")
TAG = "[verify_seasonal_local_legends" + (" pts" if PTS else "") + "]"

KW_RE = re.compile(r"HasKeyword\((Fishing_FishType_(?:LocalLegend|Seasonal_([A-Za-z]+)))\s*\[KYWD")
ID_RE = re.compile(r"GetIsID\((.+?)\s*\[ALCH:")


def load(name):
    p = os.path.join(DIST, name)
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as fh:
        return json.load(fh)


def walk_items(o):
    if isinstance(o, dict):
        if o.get("edid") and "conditions_display" in o:
            yield o
        for v in o.values():
            yield from walk_items(v)
    elif isinstance(o, list):
        for v in o:
            yield from walk_items(v)


def main():
    page = load("seasonal_local_legends.json")
    chk = load("fishing_challenges_checklist.json")
    if page is None:
        print(f"{TAG} no seasonal_local_legends.json in {DIST} - nothing to check")
        return 0
    if chk is None:
        print(f"{TAG} FAIL: fishing_challenges_checklist.json missing in {DIST}")
        return 1

    fish = page.get("fish") or []
    problems = []
    has = {f["name"]: {(c.get("name") or "").strip().lower() for c in f.get("challenges") or []}
           for f in fish}
    # A step of a META is shown under the META's name with the note "Step: <step name>"
    # (Catch Fish From Every Season / Step: Any Winter Fish), so that counts as listed.
    for f in fish:
        for c in f.get("challenges") or []:
            note = (c.get("note") or "").strip()
            if note.lower().startswith("step: "):
                has[f["name"]].add(note[6:].strip().lower())
    by_name = {f["name"].lower(): f for f in fish}

    def need(f, item, why):
        if item["name"].strip().lower() not in has[f["name"]]:
            problems.append(f'{f["name"]}: missing challenge "{item["name"]}" ({why})')

    for it in walk_items(chk):
        if (it.get("edid") or "").lower().startswith("zzz") or it.get("group_key") != "lifetime":
            continue
        conds = it.get("conditions_display") or []
        if len(conds) != 1:
            continue
        m = KW_RE.search(conds[0])
        if m:
            kw, season = m.group(1), m.group(2)
            for f in fish:
                if season and (f.get("season") or "").lower() == season.lower():
                    need(f, it, f"counts every {season} seasonal fish")
                elif not season and f.get("isLocalLegend"):
                    need(f, it, "counts every Local Legend")
            continue
        m = ID_RE.search(conds[0])
        if m and m.group(1).strip().lower() in by_name:
            need(by_name[m.group(1).strip().lower()], it, "names this fish")

    recipes_by_season = {}
    for f in fish:
        if not f.get("recipes"):
            problems.append(f'{f["name"]}: no recipes')
        if not f.get("challenges"):
            problems.append(f'{f["name"]}: no challenges')
        for c in f.get("challenges") or []:
            if not c.get("reward"):
                problems.append(f'{f["name"]}: challenge "{c.get("name")}" has no reward')
        if f.get("season"):
            names = tuple(sorted(r.get("name") or "" for r in f.get("recipes") or []))
            recipes_by_season.setdefault(f["season"], {})[f["name"]] = names
    for season, per in recipes_by_season.items():
        if len(set(per.values())) > 1:
            problems.append(f"{season}: fish have different recipe lists: " +
                            "; ".join(f"{n} = {', '.join(r) or 'none'}" for n, r in per.items()))

    if problems:
        print(f"{TAG} FAIL - {len(problems)} problem(s):")
        for p in problems:
            print("  - " + p)
        return 1
    print(f"{TAG} OK - {len(fish)} fish, every challenge and recipe accounted for")
    return 0


if __name__ == "__main__":
    sys.exit(main())
