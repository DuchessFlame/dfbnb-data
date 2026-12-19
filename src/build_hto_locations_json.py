#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
build_hto_locations_json.py
Build HTO (Infestations) location JSON for buffsnbrew.com.

Source of truth (live AND PTS, since 19 Dec 2026): the game's own list of
places an infestation can start,
  HTO_HostileTakeOver_Master_EventPlayList_AllRegions [TEPF:00897401].
It is the only infestation playlist switched on (EventToggle_AllRegions = 1;
the region-only and "sans region" ones are 0). Read from the LCTN exports: the
Refs sheet lists every record pointing at a location, so each location whose
refs include 00897401 is on the list. Names and regions come from the LCTN
sheet, coordinates from data/mappalachia_coords.json.

Not used as the source, on purpose:
  - A hand-kept list. It was one until 19 Dec 2026 and went stale: it still had
    The Whitespring Golf Club and Morgantown after they left the playlist.
  - The LocTypeHostileTakeover keyword (008A1490). Morgantown still carries the
    tag but has been off the playlist since the September 2026 export.
    Differences between the two are printed in the build log.

Output paths:
  (default / live)  -> dist/infestations/hto_locations.json
  --pts             -> dist/pts/infestations/hto_locations.json

The global PTS toggle (df-bnb-pts.js) redirects fetches from dist/ to dist/pts/,
so the renderer loads the right twin automatically.

Flags:
  --pts          PTS mode (tsv/pts/ input, dist/pts/ output)
  --generative   Accepted for the PTS workflow; every build is generative now.
"""

import json, os, sys, glob, csv, sqlite3
from pathlib import Path
from collections import Counter
import tsv_source          # one resolver for every export selection

PTS = "--pts" in sys.argv

_REPO_ROOT  = Path(__file__).resolve().parent.parent
TSV_DIR     = _REPO_ROOT / "tsv" / ("pts" if PTS else "")
DIST_DIR    = (_REPO_ROOT / "dist" / "pts" / "infestations") if PTS \
              else (_REPO_ROOT / "dist" / "infestations")
COORDS_JSON = _REPO_ROOT / "data" / "mappalachia_coords.json"

_MAPPALACHIA_CANDIDATES = [
    Path(r"D:\Mappalachia\data\mappalachia.db"),
    _REPO_ROOT.parent / "Mappalachia" / "data" / "mappalachia.db",
]

PLAYLIST_FORMID = "00897401"  # HTO_HostileTakeOver_Master_EventPlayList_AllRegions
KEYWORD_FORMID = "008A1490"   # LocTypeHostileTakeover (cross-check only)
WORKSHOP_KEYWORD = "000234F1"  # LocTypeWorkshop

EDID_REGION_MAP = {
    "LocForest":     "The Forest",
    "SubForest":     "The Forest",
    "LocToxic":      "Toxic Valley",
    "LocSwamp":      "The Mire",
    "LocMountains":  "Savage Divide",
    "LocMountain":   "Savage Divide",
    "LocMTR":        "Ash Heap",
    "LocCranberry":  "Cranberry Bog",
    "LocWhitespring":"Savage Divide",
}

PNAM_REGION_MAP = {
    "Mire":          "The Mire",
    "The Ash Heap":  "Ash Heap",
}

REGION_ORDER = ["Ash Heap","Cranberry Bog","Savage Divide","The Forest","The Mire","Toxic Valley","Unknown"]


def newest(pattern):
    return tsv_source.newest(str(TSV_DIR / pattern), required=False)

def read_tsv(path):
    if not path or not os.path.exists(path):
        return []
    for enc in ("utf-8-sig", "cp1252"):
        try:
            with open(path, encoding=enc, newline="") as f:
                return list(csv.DictReader(f, delimiter="\t"))
        except (UnicodeDecodeError, KeyError):
            continue
    return []

def region_from_edid(edid):
    for prefix, region in EDID_REGION_MAP.items():
        if edid.startswith(prefix):
            return region
    return "Unknown"


def build_from_lctn():
    """Every location on the infestation playlist [TEPF:00897401]."""
    lctn_path = newest("LCTN_Export_*_LCTN.tsv")
    if not lctn_path:
        print(f"ERROR: No LCTN_Export_*_LCTN.tsv found in {TSV_DIR}")
        sys.exit(1)

    rows = read_tsv(lctn_path)
    print(f"Read {len(rows)} LCTN records from {os.path.basename(lctn_path)}")

    # The Refs sheet of the SAME export says which locations the playlist uses
    refs_path = lctn_path.replace("_LCTN.tsv", "_Refs.tsv")
    if not os.path.exists(refs_path):
        print(f"ERROR: missing {os.path.basename(refs_path)}")
        sys.exit(1)
    playlist = set()
    with open(refs_path, encoding="utf-8-sig", errors="replace") as f:
        for line in f:
            cells = line.rstrip("\r\n").split("\t")
            if any(c.startswith(PLAYLIST_FORMID + ":") for c in cells[1:]):
                playlist.add(cells[0])
    if not playlist:
        print(f"ERROR: nothing references the infestation playlist {PLAYLIST_FORMID}")
        sys.exit(1)

    locations = []
    skipped_workshops = []
    tag_only = []

    for row in rows:
        # Scan keyword columns (KW_1 .. KW_13) for HTO and Workshop keywords
        has_hto = False
        has_workshop = False
        for i in range(1, 14):
            kw = row.get(f"KW_{i}", "")
            if KEYWORD_FORMID in kw:
                has_hto = True
            if WORKSHOP_KEYWORD in kw:
                has_workshop = True

        edid   = row.get("LCTN_EDID", "")
        name   = row.get("LCTN_FULL", "")
        formid = row.get("LCTN_FormID", "")

        if formid not in playlist:
            if has_hto:
                tag_only.append(f"{name} [{formid}]")
            continue

        # Skip records with no display name (test/debug stubs)
        if not name:
            continue

        # Exclude workshops -- keyword, EDID, or display name
        if has_workshop or "Workshop" in edid or "Workshop" in name:
            skipped_workshops.append(f"{name} [{formid}] ({edid})")
            continue

        # Determine region from EDID prefix
        region = region_from_edid(edid)
        if region == "Unknown":
            # Fallback: parse PNAM_ParentLocation
            # Format: "FormID:EDID:DisplayRegion" e.g. "002F706D:SubRegionSwamp06Location:Mire"
            pnam = row.get("PNAM_ParentLocation", "")
            if ":" in pnam:
                pnam_region = pnam.rsplit(":", 1)[-1].strip()
                region = PNAM_REGION_MAP.get(pnam_region, pnam_region)

        locations.append({
            "formid": formid,
            "name":   name,
            "region": region,
            "workshop": False,
        })

    print(f"Playlist locations: {len(playlist)}, kept: {len(locations)}")
    if tag_only:
        print(f"Tagged for infestations but NOT on the playlist (left out): {', '.join(tag_only)}")
    if skipped_workshops:
        print(f"Workshops excluded ({len(skipped_workshops)}):")
        for w in skipped_workshops:
            print(f"  {w}")

    return locations


def load_coords():
    """Load coordinate lookup. Prefer static JSON; fall back to Mappalachia DB."""
    if COORDS_JSON.exists():
        print(f"Using coords lookup: {COORDS_JSON.name}")
        with open(COORDS_JSON, encoding="utf-8") as f:
            lookup = json.load(f)
        print(f"  {len(lookup)} map markers loaded")
        return lookup

    # Fallback: regenerate from Mappalachia DB
    for p in _MAPPALACHIA_CANDIDATES:
        if p.exists():
            print(f"Coords JSON missing -- rebuilding from {p}")
            db = sqlite3.connect(str(p))
            cur = db.cursor()
            cur.execute("SELECT label, x, y FROM MapMarker WHERE label != '' ORDER BY label")
            lookup = {}
            for label, x, y in cur.fetchall():
                if label not in lookup:
                    lookup[label] = {"x": round(x), "y": round(y)}
            db.close()
            COORDS_JSON.parent.mkdir(parents=True, exist_ok=True)
            with open(COORDS_JSON, "w", encoding="utf-8") as f:
                json.dump(lookup, f, indent=1, ensure_ascii=False)
            print(f"  Wrote {len(lookup)} markers to {COORDS_JSON.name}")
            return lookup

    env = os.environ.get("MAPPALACHIA_DB")
    if env and os.path.exists(env):
        print(f"Coords JSON missing -- rebuilding from {env}")
        db = sqlite3.connect(env)
        cur = db.cursor()
        cur.execute("SELECT label, x, y FROM MapMarker WHERE label != '' ORDER BY label")
        lookup = {}
        for label, x, y in cur.fetchall():
            if label not in lookup:
                lookup[label] = {"x": round(x), "y": round(y)}
        db.close()
        COORDS_JSON.parent.mkdir(parents=True, exist_ok=True)
        with open(COORDS_JSON, "w", encoding="utf-8") as f:
            json.dump(lookup, f, indent=1, ensure_ascii=False)
        print(f"  Wrote {len(lookup)} markers to {COORDS_JSON.name}")
        return lookup

    print("WARNING: No coords source found. Coordinates will be 0,0.")
    return {}


def build():
    mode = "PTS" if PTS else "LIVE"
    print(f"build_hto_locations_json.py  [{mode}]")
    print(f"  TSV_DIR:  {TSV_DIR}")
    print(f"  DIST_DIR: {DIST_DIR}")
    print("=" * 60)

    locations = build_from_lctn()

    coords_lookup = load_coords()
    coords_found = 0
    for loc in locations:
        name = loc["name"]
        match = coords_lookup.get(name)
        if not match:
            for label, coords in coords_lookup.items():
                if label.startswith(name) or name in label:
                    match = coords
                    break
        if match:
            loc["x"] = match["x"]
            loc["y"] = match["y"]
            coords_found += 1
        else:
            loc["x"] = 0
            loc["y"] = 0
            print(f"  WARNING: No coords for '{name}'")

    print(f"Coordinates matched: {coords_found}/{len(locations)}")

    locations.sort(key=lambda l: (
        REGION_ORDER.index(l["region"]) if l["region"] in REGION_ORDER else 99,
        l["name"]
    ))

    output = {
        "_meta": {
            "generator": "build_hto_locations_json.py",
            "source": "HTO_HostileTakeOver_Master_EventPlayList_AllRegions [TEPF:00897401] via LCTN Refs",
            "total_locations": len(locations),
            "coords_source": "Mappalachia" if coords_found else "none",
            "detection_radius": 18000,
            "isPts": PTS,
        },
        "locations": [
            {"id": i+1, "formid": l["formid"], "name": l["name"],
             "region": l["region"], "x": l["x"], "y": l["y"],
             "workshop": l["workshop"]}
            for i, l in enumerate(locations)
        ],
    }

    DIST_DIR.mkdir(parents=True, exist_ok=True)
    out_path = DIST_DIR / "hto_locations.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(f"\nOutput: {out_path}")
    rc = Counter(l["region"] for l in locations)
    print(f"  {len(locations)} locations, {len(rc)} regions")
    for r in REGION_ORDER:
        if r in rc:
            print(f"  {r}: {rc[r]}")
    print("Done.")


if __name__ == "__main__":
    build()
