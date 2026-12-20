#!/usr/bin/env python3
"""
src/build_seasonal_local_legends_json.py
----------------------------------------
Data feed for the merged "Seasonal Fish & Local Legends Guide" page
(/df/fishing/seasonal-fish-local-legends-guide/, drawn by df-bnb-fishing-equipment.js through
the shared challenge-checklist module).

    python src/build_seasonal_local_legends_json.py          -> dist/seasonal_local_legends.json
    python src/build_seasonal_local_legends_json.py --pts    -> dist/pts/seasonal_local_legends.json

Everything is generated; nothing about a fish is typed here:
  * Which fish     every seasonal fish (Fishing_FishType_Seasonal_* keyword) and
                   every Local Legend (Fishing_FishType_LocalLegend keyword) in
                   dist[/pts]/fish_journal.json.
  * Fish details   size, value, fish bits, weather, bait, picture, recipes (with
                   effects) and lifetime challenges (with the real reward), all
                   from the Field Journal feed.
  * Season         the fish's Fishing_FishType_Seasonal_<Season> keyword.
  * Legend spot    the GetInCurrentLocation condition on the fish's entry in
                   Fishing_LLS_FishCollection_LocalLegends (LVLI 00804F7F), plus
                   the GetGlobalValue(LCP_Fishing_SeasonalFish_SeasonIndex) season
                   lock when there is one (1 Spring, 2 Summer, 3 Fall, 4 Winter).
  * Rewards        a challenge's reward + required count from
                   dist[/pts]/fishing_challenges_checklist.json when the journal
                   has none.
  * Regions        a seasonal fish's Uncommon Region pools, from
                   dist/seasonal_fish_guide.json (built from the same exports).
  * Dates          the season rollover schedule from dist/seasonal_fish_guide.json.
  * Pictures       Duchess's map / location photos for each Local Legend from
                   guide-images/fishing/duchess-secret-fishing-spots/, only when
                   they are on the server listing (<slug>.avif = map,
                   <slug>-photo.avif = location photo).
"""

import json
import os
import re
import sys
from datetime import datetime, timezone

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
sys.path.insert(0, SCRIPT_DIR)

import tsv_source            # noqa: E402
import image_index as ii     # noqa: E402

TAG = "[seasonal_local_legends]"
PTS = "--pts" in sys.argv
DIST = os.path.join(REPO, "dist", "pts") if PTS else os.path.join(REPO, "dist")
LIVE_DIST = os.path.join(REPO, "dist")
OUT = os.path.join(DIST, "seasonal_local_legends.json")

SEASONS = [("spring", "Spring"), ("summer", "Summer"), ("fall", "Fall"), ("winter", "Winter")]
SEASON_BY_INDEX = {1: "spring", 2: "summer", 3: "fall", 4: "winter"}
LEGEND_LVLI = "00804F7F"     # Fishing_LLS_FishCollection_LocalLegends
SPOTS_DIR = "guide-images/fishing/fishing-guide-images/duchess-secret-fishing-spots/"


def load(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def walk_fish(node, out):
    """Every fish record (has id + edid + keywords) anywhere in the journal."""
    if isinstance(node, dict):
        if node.get("edid") and node.get("id") and isinstance(node.get("keywords"), list):
            out.setdefault(node["edid"], node)
        for v in node.values():
            walk_fish(v, out)
    elif isinstance(node, list):
        for v in node:
            walk_fish(v, out)


def kw_names(fish):
    return {k.get("name", "") for k in fish.get("keywords") or []}


# Challenge name -> (reward text, required count) straight from the CHAL export
# (MNAM / TNAM). Filled by keyword_challenges(). Fallback only: the PTS Fishing
# Challenges checklist is built on the LIVE challenge list, so a challenge that only
# exists on the PTS (the Spring ones, Dec 2026) is not in it and came out with no
# reward, which failed the verify step and the whole Patch Build / Refresh Images.
CHAL_RAW = {}


def keyword_challenges():
    """Lifetime fishing challenges that count ANY fish carrying a keyword
    (Seasonal_<Season> / LocalLegend), read from the CHAL + CNDF exports.
    Returns [(challenge name, keyword, note)]. A _SUB step is listed under
    its _META parent, with the step name as the note (e.g. "Catch Fish From
    Every Season" / "Any Winter Fish")."""
    import csv
    csv.field_size_limit(10 ** 9)
    ch = "pts" if PTS else "live"
    chal_p = tsv_source.newest("CHAL_Export_*.tsv", channel=ch, required=False)
    cndf_p = tsv_source.newest("CNDF_Export_*.tsv", channel=ch, required=False)
    if not chal_p:
        return []
    kw_re = re.compile(r"HasKeyword\|[^|]*\|[^|]*\|(Fishing_FishType_(?:LocalLegend|Seasonal_[A-Za-z]+)) \[KYWD")
    cndf_kw = {}
    if cndf_p:
        with open(cndf_p, encoding="utf-8", errors="replace", newline="") as fh:
            for r in csv.DictReader(fh, delimiter="\t"):
                conds = [v for k, v in r.items() if k and k.startswith("Cond") and k != "CondCount" and v]
                kws = {m.group(1) for c in conds for m in [kw_re.search(c)] if m}
                if len(conds) == 1 and len(kws) == 1:
                    cndf_kw[(r.get("FormID") or "").upper()] = kws.pop()
    rows = []
    with open(chal_p, encoding="utf-8", errors="replace", newline="") as fh:
        rows = list(csv.DictReader(fh, delimiter="\t"))
    by_edid = {r.get("EDID") or "": r for r in rows}
    for r in rows:
        nm = (r.get("FULL") or "").strip().lower()
        if (nm and r.get("ENAM") == "Fishing" and r.get("CNAM") == "Lifetime"
                and not (r.get("EDID") or "").lower().startswith("zzz")):
            need = (r.get("TNAM") or "").strip()
            CHAL_RAW.setdefault(nm, ((r.get("MNAM") or "").strip(),
                                     int(need) if need.isdigit() else None))
    out = []
    for r in rows:
        edid = r.get("EDID") or ""
        if edid.lower().startswith("zzz") or r.get("ENAM") != "Fishing" or r.get("CNAM") != "Lifetime":
            continue
        conds = [v for k, v in r.items() if k and k.startswith("Cond") and k != "CondCount" and v]
        if len(conds) != 1:
            continue
        m = kw_re.search(conds[0])
        kw = m.group(1) if m else None
        if not kw:
            m2 = re.search(r"IsTrueForConditionForm\|.*?\[CNDF:([0-9A-Fa-f]{8})\]", conds[0])
            kw = cndf_kw.get(m2.group(1).upper()) if m2 else None
        if not kw:
            continue
        name, note = (r.get("FULL") or "").strip(), ""
        if edid.endswith("_SUB"):
            parent = by_edid.get(re.sub(r"_[^_]+_SUB$", "_META", edid))
            if not parent or (parent.get("EDID") or "").lower().startswith("zzz"):
                continue
            name, note = (parent.get("FULL") or "").strip(), "Step: " + name
        if name:
            out.append((name, kw, note))
    return out


def legend_spots():
    """FISH EDID -> {location, seasonIndex} from the Local Legend LVLI conditions."""
    path = tsv_source.newest("LVLI_Export_*_LVLI_Entries.tsv",
                             channel="pts" if PTS else "live", required=False)
    out = {}
    if not path:
        print(f"{TAG} no LVLI entries export", file=sys.stderr)
        return out
    import csv
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            if (r.get("LVLI_FormID") or "").upper() != LEGEND_LVLI:
                continue
            ref = r.get("LVLO_Reference") or ""
            m = re.match(r"[0-9A-Fa-f]+:([^:]+):FISH", ref)
            if not m:
                continue
            conds = " ".join(v for k, v in r.items() if k and k.startswith("Cond") and v)
            loc = re.search(r'GetInCurrentLocation\([^"]*"([^"]+)"', conds)
            sea = re.search(r"SeasonIndex \[GLOB:[0-9A-Fa-f]+\][^)]*\)\s*\S+\s+([0-9.]+)", conds)
            out[m.group(1)] = {
                "location": loc.group(1) if loc else "",
                "seasonIndex": int(float(sea.group(1))) if sea else 0,
            }
    return out


def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")


def camel_slug(s):
    return slug(re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s or ""))


def main():
    journal = load(os.path.join(DIST, "fish_journal.json"))
    if not journal:
        sys.exit(f"{TAG} {os.path.join(DIST, 'fish_journal.json')} is missing - build the Field Journal first")
    guide = load(os.path.join(LIVE_DIST, "seasonal_fish_guide.json"), {}) or {}

    fish_by_edid = {}
    walk_fish(journal, fish_by_edid)
    spots = legend_spots()

    # Seasonal-fish regions (Uncommon pools) from the seasonal guide, by EDID.
    guide_regions = {}
    for s in guide.get("seasons") or []:
        for f in s.get("fish") or []:
            if f.get("edid"):
                guide_regions[f["edid"]] = f.get("regions") or []

    # Challenge name -> (reward, required) from the Fishing Challenges feed.
    chal_info = {}

    def walk_chal(o):
        if isinstance(o, dict):
            if o.get("name") and "reward" in o and "required" in o:
                chal_info.setdefault(o["name"].strip().lower(), (o.get("reward") or "", o.get("required")))
            for v in o.values():
                walk_chal(v)
        elif isinstance(o, list):
            for v in o:
                walk_chal(v)
    walk_chal(load(os.path.join(DIST, "fishing_challenges_checklist.json"), {}) or {})

    def chal_row(c):
        name = (c.get("name") or "").strip()
        reward = c.get("reward") or ""
        info = chal_info.get(name.lower()) or CHAL_RAW.get(name.lower())
        if info and (not reward or reward in ("—", "-")):
            reward = info[0]
        if reward in ("—", "-"):
            reward = ""
        return {"name": name, "required": info[1] if info else None,
                "reward": reward, "note": c.get("note") or ""}

    kw_chals = keyword_challenges()

    listing = {rel.lower(): rel for rel, _size in (ii._listing_cached(ii.LISTING_PATH) or [])}

    def spot_pics(fish, location):
        """Map + location photo for a Local Legend, if uploaded."""
        tail = fish["edid"].split("_")[-1]
        cands = []
        for c in (slug(fish["name"]), slug(fish["name"].split(",")[-1]), camel_slug(tail),
                  camel_slug(re.sub(r"^(Summer|Fall|Winter|Spring)", "", tail)), slug(location)):
            if c and c not in cands:
                cands.append(c)
        pics = []
        for kind, suffix, cap in (("map", "", "Map"), ("photo", "-photo", "Location")):
            for c in cands:
                rel = listing.get((SPOTS_DIR + c + suffix + ".avif").lower())
                if rel:
                    pics.append({"kind": kind, "url": ii.to_url(rel),
                                 "caption": f"{location} - {cap.lower()}" if location else cap})
                    break
        return pics

    def with_kw_chals(rows, kws):
        """Add every keyword-wide challenge this fish counts towards (e.g. the
        season's Catch A <Season> Seasonal Fish, Catch Any Local Legend)."""
        have = {r["name"].lower() for r in rows}
        for name, kw, note in kw_chals:
            if kw in kws and name.lower() not in have:
                have.add(name.lower())
                rows.append(chal_row({"name": name, "note": note}))
        return rows

    out_fish = []
    for edid, f in fish_by_edid.items():
        kws = kw_names(f)
        season = next((k for k, lab in SEASONS if f"Fishing_FishType_Seasonal_{lab}" in kws), None)
        is_legend = "Fishing_FishType_LocalLegend" in kws
        if not (season or is_legend):
            continue
        spot = spots.get(edid) or {}
        if is_legend and spot.get("seasonIndex"):
            season = SEASON_BY_INDEX.get(spot["seasonIndex"], season)
        location = spot.get("location") or f.get("hole") or ""
        region = f.get("region") if f.get("region") not in (None, "", "Special") else ""
        regions = [region] if (is_legend and region) else (guide_regions.get(edid) or ([region] if region else []))
        life = ((f.get("challenges") or {}).get("lifetime")) or []
        out_fish.append({
            "id": f["id"],
            "edid": edid,
            "name": f.get("name") or edid,
            "season": season,
            "isLocalLegend": is_legend,
            "size": f.get("size") or "",
            "value": f.get("value"),
            "fishBits": f.get("fishBits"),
            "location": location if is_legend else "",
            "regions": regions,
            "image": f.get("image") or "",
            "pictures": spot_pics(f, location) if is_legend else [],
            "weather": f.get("weather") or [],
            "bait": f.get("bait") or [],
            "recipes": [{"name": r.get("name"), "effect": r.get("effect") or "",
                         "ingredients": r.get("ingredients") or []} for r in f.get("recipes") or []],
            "challenges": with_kw_chals([chal_row(c) for c in life], kws),
        })

    order = {k: i for i, (k, _l) in enumerate(SEASONS)}
    out_fish.sort(key=lambda x: (order.get(x["season"], 9), x["isLocalLegend"], x["name"].lower()))

    rule = guide.get("seasonRule") or {}
    out = {
        "version": 1,
        "generated": datetime.now(timezone.utc).isoformat(),
        "isPts": PTS,
        "seasons": [{"key": k, "label": lab} for k, lab in SEASONS],
        "seasonRule": {"description": rule.get("description", ""),
                       "rolloverDates": rule.get("rolloverDates") or []},
        "weekendEvent": (guide.get("weekendEvent") or {}).get("note", ""),
        "fish": out_fish,
    }
    os.makedirs(DIST, exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, ensure_ascii=False)
        fh.write("\n")
    legends = [x["name"] for x in out_fish if x["isLocalLegend"]]
    print(f"{TAG} {len(out_fish)} fish ({len(legends)} Local Legends) -> {os.path.relpath(OUT, REPO)}")
    for x in out_fish:
        if not x["image"]:
            print(f"{TAG} no fish picture yet: {x['name']}")
        if x["isLocalLegend"] and not x["pictures"]:
            print(f"{TAG} no map / location photo yet: {x['name']} ({x['location']})")


if __name__ == "__main__":
    main()
