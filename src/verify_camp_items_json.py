#!/usr/bin/env python3
"""Contract check for the CAMP-items JSON family.

Every /bnb/camp-items/ and /df/camp/ page is rendered by ONE module
(df-bnb-camp-items.js) with ONE stylesheet, so all twelve JSONs have to agree
on a shape. Before the Aug 2026 unification they didn't: collectrons and the
resource producers carried build info, images and a station block while the
buff stations, allies, pets, fridges and cryos quietly shipped without them,
and the only symptom was a page that looked thinner than the others.

This script fails the build when that starts happening again. It checks the
things the renderer actually reads, and nothing else:

  * the file parses and has a non-empty items array
  * every item has an id (formId) and a displayName
  * per-page REQUIRED_FIELDS are present and non-empty on every item
  * per-page EXPECTED_COVERAGE fields are present on at least N% of items —
    a soft floor that catches "the join broke and 90% lost their images"
    without failing on the handful of records Bethesda genuinely leaves blank
  * every CAMP ally in the ENTM export has a row in data/camp/allies.json —
    membership comes from a hand-kept table, so a well-formed JSON can still
    be missing a whole ally (see check_ally_roster)

Run with --dist dist (live) or --dist dist/pts (PTS preview).
Exit code 1 on any violation, with every problem printed — not just the first.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tsv_source          # one resolver for every export selection

# _C1 / _C2 / _C3 immediately before the extension — a carousel frame, never a
# main tile. See the camp-item-expands skill, "Item Image".
CAROUSEL_FRAME = re.compile(r"_c\d+\.(?:avif|webp|png|jpg|jpeg)$", re.IGNORECASE)

# ---------------------------------------------------------------------------
# Per-page contract
# ---------------------------------------------------------------------------
# required:  must be present and truthy on EVERY item, or the page breaks.
# coverage:  {field: minimum fraction of items that must carry it}. These are
#            deliberately loose — they exist to catch a broken join, not to
#            demand data Bethesda has not shipped.

CONTRACT = {
    "buff-stations.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buffTypes"],
        "coverage": {"imageUrl": 0.90, "buildInfo": 0.80, "outputInfo": 0.90},
        "groups":   True,   # root expand per buff type comes from data.groups
    },
    "allies.json": {
        "required": ["formId", "displayName"],
        "coverage": {"buildInfo": 0.90, "buffsAndEffects": 0.50},
    },
    "collectrons.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo"],
        "coverage": {"production": 0.90, "station": 0.90, "craftingRequirements": 0.80},
    },
    "resource_producers.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo", "bucket"],
        "coverage": {"production": 0.90, "station": 0.90},
    },
    # Every Build Menu object no other builder covers (Services / Water /
    # Producers) — build_build_menu_items_json.py. Base-game items have no
    # entitlement art, so the image floor is lower than the Atom Shop pages.
    "build_menu_items.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo", "bucket", "pages"],
        "coverage": {"imageUrl": 0.75, "craftingRequirements": 0.50},
    },
    # Storage > Displays, with what each one holds - build_camp_displays_json.py.
    "camp_displays.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo", "displays", "pages"],
        "coverage": {"imageUrl": 0.90, "craftingRequirements": 0.80},
    },
    "repair-bots.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo"],
        "coverage": {"imageUrl": 0.90, "craftingRequirements": 0.90},
    },
    "weather_stations.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo"],
        "coverage": {"imageUrl": 0.90, "craftingRequirements": 0.90},
    },
    "cryos.json": {
        # "kind" (Fridge / Cryo) is the row pill on the combined flat page.
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo", "kind"],
        "coverage": {"imageUrl": 0.90, "spoilageReduction": 0.90},
    },
    "fridges.json": {
        # "kind" (Fridge / Cryo) is the row pill on the combined flat page.
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo", "kind"],
        "coverage": {"imageUrl": 0.90, "spoilageReduction": 0.90},
    },
    "dispensers.json": {
        "required": ["formId", "displayName", "obtainRoutes", "buildInfo"],
        # acceptedItems is the whole point of the Output sub-expand; a broken
        # FLST/ALCH join empties it on every row at once.
        "coverage": {"imageUrl": 0.90, "acceptedItems": 0.90, "craftingRequirements": 0.80},
    },
    "pets.json": {
        "required": ["formId", "displayName", "animalType", "buildInfo"],
        "coverage": {"imageUrl": 0.90},
    },
    "pet-furniture.json": {
        "required": ["formId", "displayName", "animalType"],
        "coverage": {"imageUrl": 0.90},
    },
    "pet-apparel.json": {
        "required": ["formId", "displayName", "animalType"],
        "coverage": {"imageUrl": 0.90, "craftingRequirements": 0.80},
    },
}


def check_file(dist: Path, name: str, spec: dict) -> list[str]:
    problems: list[str] = []
    path = dist / name

    if not path.exists():
        return [f"{name}: MISSING"]

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:                      # noqa: BLE001 - report, don't raise
        return [f"{name}: not valid JSON — {exc}"]

    items = data.get("items") if isinstance(data, dict) else data
    if not isinstance(items, list) or not items:
        return [f"{name}: no items array (or it is empty)"]

    if spec.get("groups") and not (isinstance(data, dict) and data.get("groups")):
        problems.append(f"{name}: missing the 'groups' array the root expands are built from")

    for field in spec.get("required", []):
        missing = [
            (it.get("formId") or it.get("edid") or "?")
            for it in items
            if not it.get(field)
        ]
        if missing:
            shown = ", ".join(missing[:5]) + (" …" if len(missing) > 5 else "")
            problems.append(
                f"{name}: {len(missing)}/{len(items)} items missing required '{field}' ({shown})"
            )

    # --- the main image must be the single-item transparent tile ---------------
    # The image at the top of an item expand (and the row thumbnail) is what the
    # reader identifies the item by, so it has to be the item cut out on a
    # transparent background — the ETDI texture. Carousel frames are _C1/_C2/_C3
    # scene shots of the thing placed in a CAMP: fine further down the expand,
    # useless at 40px. This check exists because several builders used to take
    # carousel[0] as the main image whenever ECIL happened to be populated,
    # which silently turned whole pages into thumbnails of shacks.
    frames = [
        (it.get("formId") or it.get("edid") or "?", it["imageUrl"])
        for it in items
        if isinstance(it.get("imageUrl"), str) and CAROUSEL_FRAME.search(it["imageUrl"])
    ]
    if frames:
        shown = ", ".join(f"{fid} -> {os.path.basename(u)}" for fid, u in frames[:4])
        problems.append(
            f"{name}: {len(frames)}/{len(items)} items use a carousel frame as their "
            f"main image instead of the single-item tile ({shown}"
            f"{' …' if len(frames) > 4 else ''})"
        )

    for field, floor in spec.get("coverage", {}).items():
        have = sum(1 for it in items if it.get(field))
        frac = have / len(items)
        if frac < floor:
            problems.append(
                f"{name}: '{field}' present on {have}/{len(items)} "
                f"({frac:.0%}) — below the {floor:.0%} floor"
            )

    return problems


def resolve_entm(tsv_dir: Path):
    """The ENTM export the BUILDER reads — resolved exactly the way it does.

    Three rules, in order, and none of them is mtime:

      1. $ENTM_TSV when it is set and present. Every workflow picks the export
         once in its "resolve TSVs" step and writes it to $GITHUB_ENV, so
         honouring it here guarantees this check and
         build_allies_pets_weather_json.py read the SAME file.
      2. the newest ENTM_Export_*.tsv by the DATE IN THE FILENAME, via
         tsv_source.export_key — the repo's one resolver.
      3. None. An empty checkout is not a failure.

    Rule 2 used to be max(..., key=os.path.getmtime), which is the whole reason
    this function exists. actions/checkout stamps every file with the checkout
    time, so CI picked an arbitrary ENTM export while a dev box picked the
    genuinely newest one. Only the current export carries a ReferencedBy column,
    so CI resolved no COBJs at all, matched nothing in drift_exclude, and failed
    the build over the cut Doberman ally — green locally, red in Actions. See
    tsv_source.py's module docstring: mtime selection is the second flavour of
    the bug that module was written to end.
    """
    env = os.environ.get("ENTM_TSV", "").strip()
    if env and Path(env).exists():
        return Path(env)
    hits = sorted(tsv_dir.glob("ENTM_Export_*.tsv"), key=tsv_source.export_key)
    return hits[-1] if hits else None


def check_ally_roster(tsv_dir: Path, dist: Path) -> list[str]:
    """Every storefront ally in the TSVs must be EMITTED by the generative
    allies builder — checked against the built dist/allies.json, not a
    hand-maintained list.

    The roster is DISCOVERED in build_allies_pets_weather_json.py
    (discover_allies): any COBJ matching COMP_Constructible_CampObject / LiteAlly,
    minus drift_exclude, is built automatically, with furn/name/obtain/buff/ally
    all derived. So a new seasonal ally (Mr. Moore, Cambot Nine, ...) needs NO
    entry in data/camp/allies.json — that file is now an overrides/exceptions
    table, not a roster. This check therefore confirms the builder actually
    produced every ENTM ally: it still catches a genuinely-dropped ally, but no
    longer fails on one that simply has no override row (which is what broke the
    build when Mr. Moore shipped).

    The ENTM EDID marker "ENTM_CAMP_Ally" is an exact key for storefront allies;
    the store CATEGORY keyword is NOT (CAMP Pets share it). Quest allies (Beckett,
    Daguerre, Raider Punk, the two Settlers) have no ENTM, so this only checks one
    direction: every ENTM ally is present in the built output.
    """
    import csv

    entm = resolve_entm(tsv_dir)
    if entm is None:
        return []  # no TSVs in this checkout — not an error
    print(f"  ..   roster source: {os.path.basename(str(entm))}")

    # drift_exclude (cut allies that never shipped) still lives in the overrides
    # file — ONE list, shared with the builder's own skip. Keyed by COBJ FormID,
    # so each ENTM is resolved to its COBJ through ReferencedBy before testing.
    table_path = tsv_dir.parent / "data" / "camp" / "allies.json"
    try:
        with open(table_path, encoding="utf-8") as fh:
            doc = json.load(fh)
    except Exception:
        doc = {}
    drift_exclude = {k for k in (doc.get("drift_exclude") or {}) if not k.startswith("_")}

    # KNOWN = what the generative builder actually emitted this run. Match an ENTM
    # ally by its FormID first (exact), then by display name.
    allies_path = dist / "allies.json"
    try:
        with open(allies_path, encoding="utf-8") as fh:
            built = json.load(fh)
    except Exception:
        return []  # allies.json not built here (e.g. --allow-missing) — nothing to check
    items = built.get("items", []) if isinstance(built, dict) else (built or [])
    known_entm = {(it.get("entmFormId") or "").strip().upper()
                  for it in items if it.get("entmFormId")}
    known_names = {(it.get("displayName") or "").strip().lower()
                   for it in items if it.get("displayName")}

    missing = []
    with open(entm, encoding="utf-8", errors="replace") as fh:
        reader = csv.DictReader(fh, delimiter="\t")

        # ReferencedBy is the ONLY column that maps an ENTM to its COBJ, and
        # drift_exclude is keyed by COBJ FormID. Without the column every exclusion
        # silently misses and the cut allies get reported as missing — so name the
        # real problem instead of an innocent ally. Old exports (Dec 2025 - May
        # 2026) have no such column; only the current one does.
        if "ReferencedBy" not in (reader.fieldnames or []):
            return [
                f"allies.json roster: {os.path.basename(str(entm))} has no "
                f"'ReferencedBy' column, so an ENTM cannot be resolved to its "
                f"COBJ and drift_exclude cannot be applied. Re-export ENTM with "
                f"ReferencedBy, or point $ENTM_TSV at an export that has it."
            ]

        for row in reader:
            edid = row.get("EDID") or ""
            if not re.search(r"ENTM_CAMP_Ally", edid, re.I):
                continue
            if edid.lower().startswith("zzz"):      # cut content
                continue
            refs = row.get("ReferencedBy") or ""
            cobjs = {m.group(1).upper() for m in
                     re.finditer(r"([0-9A-Fa-f]{8}):[^:|]*:COBJ", refs)}
            if cobjs & drift_exclude:
                continue
            fid = (row.get("FormID") or "").strip().upper()
            name = (row.get("FULL") or "").replace("Lite Ally: ", "").strip()
            if fid and fid in known_entm:
                continue
            if name and name.lower() in known_names:
                continue
            missing.append(
                f"allies.json: {edid} ({name}) is a CAMP ally in the TSVs but is "
                f"not in the built dist/allies.json — the generative builder did not "
                f"emit it. Check discover_allies (COBJ EDID match), or add its COBJ "
                f"to drift_exclude in data/camp/allies.json if it is cut content."
            )
    return missing

def check_ally_scoreboard(tsv_dir: Path, dist: Path) -> list[str]:
    """Every "Lite Ally:" on a Scoreboard (tsv/season_rewards.tsv) must show a
    Scoreboard route for its first season on the allies page.

    Six allies once shipped as "Atom Shop" / "Companion Quest" because the
    builder read the season off the FURN EDID, which for Yasmin, Solomon,
    Katherine, Xerxo, Sam and Dottie carries no SCORE_S prefix. This is the
    official list, so it is what the page is checked against. The first season
    wins, which also sidesteps the cut S8_P8 row that reuses Xerxo's name.
    """
    rewards = tsv_dir / "season_rewards.tsv"
    allies = dist / "allies.json"
    if not rewards.exists() or not allies.exists():
        return []
    want: dict[str, int] = {}
    with open(rewards, encoding="utf-8", errors="replace", newline="") as fh:
        for row in csv.DictReader(fh, delimiter="\t"):
            name = (row.get("name") or "").strip()
            num = (row.get("seasonNumber") or "").strip()
            if name.lower().startswith("lite ally:") and num.isdigit():
                ally = name.split(":", 1)[1].strip()
                want[ally] = min(int(num), want.get(ally, 10**6))
    items = {i.get("displayName"): i for i in json.loads(allies.read_text(encoding="utf-8")).get("items", [])}
    problems = []
    for ally, season in sorted(want.items()):
        it = items.get(ally)
        if not it:
            continue  # the roster check owns missing allies
        routes = {r.get("route"): r for r in it.get("obtainRoutes") or [] if r.get("populated")}
        if it.get("seasonNumber") != season or "Scoreboard" not in routes:
            problems.append(
                f"allies.json: {ally} is a Season {season} Scoreboard reward "
                f"(season_rewards.tsv) but the page says season={it.get('seasonNumber')} "
                f"routes={sorted(routes)}")
    return problems


def check_plan_routes(dist: Path) -> list[str]:
    """Every source the plan checklist resolves, and every Limited Time Bundle,
    must already be on the CAMP page. Re-runs camp_plan_routes.enrich() over a
    copy of each built page: anything it would still add is a gap a builder let
    through (12 Dec 2026 - 15 pet items said "Atom Shop" for a bundle, Weenie
    Wagon / Butter Churn / Beer Keg showed N/A for sources the plan page had)."""
    import copy, json as _json
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import camp_plan_routes
    problems = []
    for name in sorted(CONTRACT):
        f = dist / name
        try:
            data = _json.load(open(f, encoding="utf-8"))
        except Exception:
            continue
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list) or not any(
                isinstance(i, dict) and i.get("obtainRoutes") for i in items):
            continue
        import io, contextlib
        with contextlib.redirect_stdout(io.StringIO()):
            gaps = camp_plan_routes.enrich(copy.deepcopy(items), dist, f.name)
        problems.extend(f"{g} - missing on the built page (rebuild; see camp_plan_routes.py)"
                        for g in gaps)
    return problems


def check_scoreboard_rows(dist: Path) -> list[str]:
    """A season item always shows its Scoreboard in How to Obtain, also when a
    gold vendor sells the plan too (20 Dec 2026: seven collectrons showed only
    Gold Bullion)."""
    problems = []
    for name in sorted(CONTRACT):
        try:
            items = json.loads((dist / name).read_text(encoding="utf-8")).get("items", [])
        except (OSError, ValueError, AttributeError):
            continue
        for it in items:
            routes = {r.get("route"): r for r in it.get("obtainRoutes") or []}
            if (it.get("seasonNumber") and "Scoreboard" in routes
                    and not routes["Scoreboard"].get("populated")
                    and not it.get("cutContent")):
                problems.append(f"{name}: {it.get('displayName')} is a Season "
                                f"{it['seasonNumber']} item with no Scoreboard source")
    return problems


def check_ally_romance(dist: Path) -> list[str]:
    """How to Romance (16 Dec 2026): every romanceable ally has steps and a
    benefit, and every quoted line still exists in its dialogue export.
    A line Bethesda reworded shows up here as missingQuotes rather than as a
    step on the page the reader can't find in game."""
    allies = dist / "allies.json"
    if not allies.exists():
        return []
    out = []
    for i in json.loads(allies.read_text(encoding="utf-8")).get("items", []):
        name = i.get("displayName")
        rom = i.get("romance")
        if (i.get("buffsAndEffects") or {}).get("romanceable") and not rom:
            out.append(f"allies.json: {name} is romanceable but has no How to Romance block")
        if not rom:
            continue
        if not rom.get("steps"):
            out.append(f"allies.json: {name} How to Romance has no steps")
        if not (rom.get("benefit") or {}).get("name"):
            out.append(f"allies.json: {name} How to Romance has no Romance Benefit")
        for q in rom.get("missingQuotes") or []:
            out.append(f"allies.json: {name} romance line not in the dialogue export "
                       f"(fix data/camp/allies.json romance_lead_in / romance_avoid): {q!r}")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dist", default="dist", help="Folder holding the built JSON")
    ap.add_argument("--tsv", default="tsv", help="Folder holding the xEdit TSV exports")
    ap.add_argument(
        "--allow-missing",
        action="store_true",
        help="Skip files that aren't present (PTS runs that build a subset)",
    )
    args = ap.parse_args()

    dist = Path(args.dist)
    all_problems: list[str] = []
    checked = 0

    for name, spec in CONTRACT.items():
        if args.allow_missing and not (dist / name).exists():
            print(f"  SKIP {name} (not built)")
            continue
        found = check_file(dist, name, spec)
        checked += 1
        if found:
            all_problems.extend(found)
        else:
            print(f"  OK   {name}")

    # Roster check: the dist JSON can be perfectly well-formed and still be
    # missing a whole ally, because membership comes from a hand-kept table.
    roster = check_ally_roster(Path(args.tsv), dist)
    if roster:
        all_problems.extend(roster)
    else:
        print("  OK   allies.json roster (every TSV ally is in the built dist/allies.json)")

    sb = check_ally_scoreboard(Path(args.tsv), dist)
    if sb:
        all_problems.extend(sb)
    else:
        print("  OK   allies.json Scoreboard routes match season_rewards.tsv")

    rm = check_ally_romance(dist)
    if rm:
        all_problems.extend(rm)
    else:
        print("  OK   allies.json How to Romance (steps, benefit, every quoted line in the dialogue)")

    sb = check_scoreboard_rows(dist)
    if sb:
        all_problems.extend(sb)
    else:
        print("  OK   every season item shows its Scoreboard source")

    pr = check_plan_routes(dist)
    if pr:
        all_problems.extend(pr)
    else:
        print("  OK   every plan-checklist source and Limited Time Bundle is on its CAMP page")

    if all_problems:
        print(f"\nCamp-items JSON contract FAILED ({len(all_problems)} problem(s)):",
              file=sys.stderr)
        for p in all_problems:
            print(f"  - {p}", file=sys.stderr)
        return 1

    print(f"\nCamp-items JSON contract OK ({checked} file(s) checked in {dist}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
