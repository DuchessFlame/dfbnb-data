#!/usr/bin/env python3
"""strange_encounters.py - where and when the Mothman, the Flatwoods Monster and The Drifter
spawn at the "strange encounter" spots (Duchess, 29 Dec 2026).

They share one set of placed spots. Each spot picks one of them, then that one's own list
decides if it turns up (night only, or an event). The Mothman also has his own cultist spots.
Everything is read from STRANGE_Export (tools/export_from_esm.py STRANGE); nothing is typed.

Used by  build_cryptid_guide_docs.py (Mothman, Flatwoods Monster pages)
         build_hideouts_json.py      (Drifter Random Encounter page)
         render_strange_encounter_maps.py (the maps)

NIGHT is the game's clock (the Pip-Boy time), not how dark it looks. The hours are the exe
settings fTimeSpanNightStart (21) and fTimeSpanMidnightEnd (6), from dist/exe_settings.tsv.
6 PM to 9 PM is a separate span, "sunset". IsTimeSpanAnyNight's own code can't be read, so
that it leaves sunset out is from the names of the spans, not tested in game.
"""
import csv
import json
import math
import os
import subprocess

import tsv_source

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
UNITS_PER_METRE = 70.0
NEAR_METRES = 100          # "close to fast travel" (Toxic Dried Lakebed, her example, is 84)
SHARED, CULTIST = "LvlStrangeEncounterPOI", "LvlCultistMothmanEncounterPOI"
WHO = {"mothman": "LCharMothmanPOISpecial", "flatwoods-monster": "LCharFlatwoodsMonsterPOISpecial",
       "drifter": "LChar_Drifter_POISpecial"}
DIRS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]


def _rows(channel):
    p = tsv_source.newest("STRANGE_Export_*.tsv", channel=channel, required=False)
    if not p:
        return []
    with open(p, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def night_hours():
    want = {"fTimeSpanNightStart": 21, "fTimeSpanMidnightEnd": 6}
    p = os.path.join(REPO, "dist", "exe_settings.tsv")
    if os.path.exists(p):
        with open(p, encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh, delimiter="\t"):
                if r["name"] in want:
                    want[r["name"]] = int(float(r["esm_value"] or r["exe_default"]))
    return want["fTimeSpanNightStart"], want["fTimeSpanMidnightEnd"]


def clock(h):
    return f"{(h % 12) or 12} {'AM' if h % 24 < 12 else 'PM'}"


def places():
    """[(x, y, name, region, icon)] of every location on the map, cut ones left out. Early in a
    PTS build dist/ is empty, so the last committed copy is read instead."""
    for rel in ("dist/locations/all_locations.json", "dist/pts/locations/all_locations.json"):
        doc = None
        if os.path.exists(os.path.join(REPO, rel)):
            doc = json.load(open(os.path.join(REPO, rel), encoding="utf-8"))
        else:
            r = subprocess.run(["git", "show", "HEAD:" + rel], cwd=REPO, capture_output=True)
            if r.returncode == 0:
                doc = json.loads(r.stdout.decode("utf-8"))
        if doc:
            return [(l["x"], l["y"], l["name"], reg["name"], l.get("icon") or "") for reg in doc["regions"]
                    for l in reg["locations"] if l.get("x") is not None and not l.get("cut")]
    return []


def _passes(cond, night, event):
    """One condition: True, False, or None when it can never work (no setting named)."""
    fn, param, op, value, now = (cond.split("|") + [""] * 5)[:5]
    if fn == "IsTimeSpanAnyNight":
        return night
    if fn == "GetGlobalValue":
        if not param:
            return None
        if param.startswith("Spotlight_"):
            return event
        return float(now or 0) == float(value or 0)
    raise SystemExit(f"strange_encounters: condition not handled: {cond}")


def _own_chance(rows, lst, night, event):
    """% chance this one turns up once its spot has picked it (first entry that passes)."""
    for r in rows:
        if r["Kind"] == "LIST" and r["Parent"] == lst:
            conds = [c for c in r["Conditions"].split(" & ") if c]
            if all(_passes(c, night, event) for c in conds):
                return 100.0 - float(r["Value"] or 0)
    return 0.0


def load(channel="live"):
    rows = _rows(channel)
    if not rows:
        return None
    lists = [r for r in rows if r["Kind"] == "LIST"]
    top = {r["Parent"]: r["EDID"] for r in lists if r["Parent"] in (SHARED, CULTIST)}
    picks = [r["EDID"] for r in lists if r["Parent"] == top[SHARED]]
    cult = [r["EDID"] for r in lists if r["Parent"] == top[CULTIST]]
    marks = places()
    spots = [{"ref": r["FormID"], "kind": "cultist" if r["Parent"] == CULTIST else "shared",
              "x": float(r["X"]), "y": float(r["Y"])} for r in rows if r["Kind"] == "SPOT"]
    land = []
    for r in rows:
        if r["Kind"] != "LAND" or not marks:
            continue
        x, y = float(r["X"]), float(r["Y"])
        m = min(marks, key=lambda q: math.hypot(q[0] - x, q[1] - y))
        if math.hypot(m[0] - x, m[1] - y) <= 60:       # else not on the map (cut, or never named)
            land.append((float(r["X2"]), float(r["Y2"]), m))
    for s in spots:
        s["near"] = None
        if land:
            a = min(land, key=lambda q: math.hypot(q[0] - s["x"], q[1] - s["y"]))
            m = math.hypot(a[0] - s["x"], a[1] - s["y"]) / UNITS_PER_METRE
            deg = math.degrees(math.atan2(s["x"] - a[0], s["y"] - a[1])) % 360
            s["near"] = {"m": round(m), "exact": m, "dir": DIRS[int((deg + 22.5) // 45) % 8],
                         "place": a[2][2], "region": a[2][3], "land": a[:2], "at": a[2]}
    try:
        import crossref_mappalachia_markers as xref
        geo = json.load(open(os.path.join(REPO, "data", "mappalachia_geo.json"), encoding="utf-8"))
        for s in spots:
            s["region"] = xref.region_for_xy(geo["rings"], s["x"], s["y"], nearest=True)
    except Exception as e:                              # a map outline is missing: no region split
        print("[strange-encounters] no regions:", e)
    return {"rows": rows, "picks": picks, "cultistPicks": cult, "spots": spots}


def for_creature(who, channel="live", data=None):
    """The page block for one of WHO, or None when the export isn't there."""
    d = data or load(channel)
    if not d or WHO[who] not in d["picks"]:
        return None
    lst, rows = WHO[who], d["rows"]
    on = [p for p in d["picks"] if p != WHO["drifter"]]
    n_all, n_without = len(d["picks"]), len(on)
    kinds = ["shared"] + (["cultist"] if lst in d["cultistPicks"] else [])

    def pct(kind, night, event):
        own = _own_chance(rows, lst, night, event)
        if kind == "cultist":
            v = [own / len(d["cultistPicks"])]
        elif who == "drifter":
            v = [own / n_all]
        else:
            v = [own / n_all, own / n_without]     # with The Drifter switched on, and without
        return sorted({round(x, 4) for x in v})
    has_event = any(r["Parent"] == lst and "|Spotlight_" in r["Conditions"] and "GetGlobalValue||" not in r["Conditions"] for r in rows)
    broken = any(r["Parent"] == lst and "GetGlobalValue||" in r["Conditions"] for r in rows)
    ns, ne = night_hours()
    mine = [s for s in d["spots"] if s["kind"] in kinds]
    regions = {}
    for s in mine:
        c = regions.setdefault(s.get("region") or "Unknown", {"shared": 0, "cultist": 0})
        c[s["kind"]] += 1
    near = sorted((s for s in mine if s["near"] and s["near"]["exact"] <= NEAR_METRES), key=lambda s: s["near"]["exact"])
    out = {"night": [clock(ns), clock(ne)], "nightRealMinutes": round(((ne - ns) % 24) * 60 / 20),
           "nearMetres": NEAR_METRES, "sharedWith": n_all, "brokenEvent": broken,
           "kinds": [{"kind": k, "spots": sum(s["kind"] == k for s in mine),
                      "near": sum(s["kind"] == k for s in near),
                      "day": pct(k, False, False), "night": pct(k, True, False),
                      "event": pct(k, False, True) if has_event else None} for k in kinds],
           "regions": [{"region": r, **c} for r, c in sorted(regions.items(), key=lambda kv: -sum(kv[1].values()))],
           "near": [{"region": s["near"]["region"], "place": s["near"]["place"], "m": s["near"]["m"],
                     "dir": s["near"]["dir"], "kind": s["kind"], "ref": s["ref"]} for s in near]}
    if who == "drifter":
        out["vanishMetres"] = 29       # DrifterWatcherScript RangeToDisappear, 2000 units
    return out


if __name__ == "__main__":
    for ch in ("live", "pts"):
        data = load(ch)
        for w in WHO:
            b = for_creature(w, ch, data)
            print(ch, w, json.dumps({k: v for k, v in b.items() if k != "near"}) if b else None, b and b["near"][:2])
