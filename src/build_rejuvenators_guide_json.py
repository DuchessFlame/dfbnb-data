#!/usr/bin/env python3
"""Rejuvenator's Mod Guide -> dist/legendary_rejuvenators.json   (Duchess, 22 Dec 2026)
Page: /bnb/legendary-mods/rejuvenators-mod-guide/   (df-bnb-rejuvenators-guide.js)

Every number on the page comes from the game files on every live and PTS build:
  SPEL SURV_Hunger_Ability / SURV_Thirst_Ability   regen rows (curve + LGND_RejuvenatorTier),
       the Rejuvenated perk's own bonuses, and every condition (fullness, perk rank, Rads, Ghoul)
  CURV CT_Legendary_Armor_RejuvenatorT1..T5        regen per piece
  GLOB SURV_New(Hunger|Thirst)Threshold_*          how full each level is
  OMOD Properties                                  does the mod still carry a team aura?
  PCRD RejuvenatedCard                             S.P.E.C.I.A.L., level, ranks, who can use it
  dist/legendary_star_pages/4-star.json            crafting, attaching, how to get it
  dist/legendary_mod_index.json                    history (run that builder first)

usage: build_rejuvenators_guide_json.py [--pts | --pts-in-place]
If the game changes how the mod works, the build prints a warning and keeps the last good file.
"""
import argparse
import csv
import datetime
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

TAG = "[rejuvenators_guide]"
MOD, STAR = "Rejuvenator's", 4
COUNTER = "LGND_RejuvenatorTier"
CURVES = os.path.join(REPO, "data", "curvetables", "json")
STATS = {  # what the Rejuvenated perk raises (effect EDID -> label, unit)
    "AbFortifyStrength": ("Strength", ""), "AbFortifyEndurance": ("Endurance", ""),
    "AbFortifyHealth": ("Max Health", ""), "SURV_ThirstWellHydrated_FortifyActionPointRegen": ("Action Point regeneration", "%"),
    "SURV_FortifyDiseaseResistance_HungerThirst_Effect": ("Disease Resistance", ""),
}


class Changed(Exception):
    pass


def need(ok, why):
    if not ok:
        raise Changed(why)


def rows(tsv, live, pattern, exclude=()):
    for d in (tsv, live):
        c = [p for p in glob.glob(os.path.join(d, pattern)) if not any(x in os.path.basename(p) for x in exclude)]
        if c:
            p = max(c, key=tsv_source.export_key)
            with open(p, encoding="utf-8-sig", errors="replace", newline="") as f:
                return list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))
    raise Changed(f"no {pattern}")


def load(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def num(v):
    v = float(v)
    return int(v) if v == int(v) else round(v, 2)


def words(s):
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s)


def side(spel, glob_, curve, name, meter):
    """One meter: its levels (fullest first), the regen rows and the perk's own bonuses."""
    lim = {}
    for k, v in glob_.items():
        m = re.match(rf"SURV_New{name}Threshold_(\d)_(\w+)$", k)
        if m:
            lim[k] = (int(m.group(1)), words(m.group(2)), float(v))
    top = float(glob_[f"SURV_{name}Threshold_5_Max"])
    levels, regen, bonus, ghoul = {}, {}, [], False
    for r in spel:
        if r["SPEL_EDID"] != f"SURV_{name}_Ability":
            continue
        c, eff = r["Conditions"], r["EFID_MGEF_EDID"]
        is_regen = r.get("MAGA_AVIF_EDID") == COUNTER
        if not is_regen and eff not in STATS:
            continue
        lo = next((k for k in lim if re.search(rf">= {k}\b", c)), None)
        hi = next((k for k in lim if re.search(rf"< {k}\b", c)), None)
        need(lo and hi, f"{name} row {r['EffectIndex']}: no fullness range")
        i = lim[lo][0]
        levels.setdefault(i, {}).update({"name": lim[lo][1], "from": num(100 - lim[hi][2] / top * 100), "to": num(100 - lim[lo][2] / top * 100)})
        has = dict(re.findall(r"HasPerk\(Rejuvenated0(\d)[^)]*\) = (\d)", c))
        rad = re.search(r"\(Rads [^)]*\) (<=|>) (\d+)", c)
        rank = None if not has else 2 if has.get("2") == "1" else 1 if has.get("1") == "1" else 0
        if is_regen:
            pts = curve(r["CVTO_CURV_EDID"])
            need(pts and all(k in pts for k in range(1, 6)), f"curve {r['CVTO_CURV_EDID']}")
            key = (i, rank)
            need(key not in regen, f"{name}: two regen rows for level {i} rank {rank}")
            regen[key] = [num(pts[k]) for k in range(1, 6)]
            ghoul = ghoul or "GetIsPlayerGhoul" not in c
        else:
            bonus.append({"stat": STATS[eff][0], "unit": STATS[eff][1], "level": i, "rank": rank, "value": num(r["EFIT_Magnitude"])})
        if rank == 2:
            need(rad and rad.group(1) == "<=", f"{name}: rank 2 Rads limit")
            levels[i]["rads"] = int(rad.group(2))
    need(regen, f"{name}: no {COUNTER} rows")
    return {"levels": [dict(levels[i], id=i) for i in sorted(levels)], "bonus": bonus,
            "regen": [{"level": i, "rank": rk, "perPieces": v} for (i, rk), v in sorted(regen.items(), key=lambda kv: (kv[0][0], -(kv[0][1] or 0)))]}, ghoul


def build(tsv, live, dist, channel):
    G = {r["EDID"]: r["FLTV"] for r in rows(tsv, live, "GLOB_Export_*.tsv") if r["EDID"].startswith("SURV_")}
    files = {r["EDID"]: r for r in rows(tsv, live, "CURV_Export_*_CURV.tsv")}

    def curve(edid):
        r = files.get(edid)
        path = next((v for v in (r or {}).values() if isinstance(v, str) and v.lower().endswith(".json")), None)
        p = os.path.join(CURVES, (path or "-").replace("\\", "/").lower())
        return {q["x"]: q["y"] for q in load(p)["curve"]} if os.path.isfile(p) else None

    spel = rows(tsv, live, "SPEL_Export_*_EFFECTS.tsv")
    hunger, g1 = side(spel, G, curve, "Hunger", "Health")
    thirst, g2 = side(spel, G, curve, "Thirst", "Action Points")
    need(hunger["regen"] == thirst["regen"], "Hunger and Thirst regen no longer match")
    rads = {x["rads"] for s in (hunger, thirst) for x in s["levels"] if "rads" in x}
    need(len(rads) == 1, "Rads limit")

    item = next((i for i in load(os.path.join(dist, "legendary_star_pages", f"{STAR}-star.json"))["items"] if i["name"] == MOD), None)
    need(item, f"{MOD} is not in the {STAR} star page")
    omod = re.search(r"\[OMOD:(\w{8})\]", json.dumps(item["outputs"])).group(1)
    team = any("Enchantments" == r.get("PropertyName") and re.search("Cloak|Team", r.get("Value1") or "", re.I)
               for r in rows(tsv, live, "OMOD_Export_*_Properties.tsv") if (r.get("OMOD_FormID") or "").upper() == omod)
    card = next((r for r in rows(tsv, live, "PCRD_Export_*.tsv") if r["PCRD_EDID"] == "RejuvenatedCard"), None)
    need(card, "RejuvenatedCard")
    idx = next(m for m in load(os.path.join(dist, "legendary_mod_index.json"))["mods"] if m["id"] == item["id"])
    ob = item["obtain"]
    return {
        "version": 1, "generated": datetime.date.today().isoformat(), "channel": channel,
        "mod": {"name": MOD, "star": STAR, "appliesTo": item["appliesTo"], "gameText": item["headline"]},
        "hunger": hunger, "thirst": thirst, "radsLimit": rads.pop(), "worksForGhouls": bool(g1 or g2), "team": team,
        "card": {"name": card["MNAM_MaleName"], "special": card["DATA_Special"], "minLevel": int(float(card["DATA_MinLevel"])),
                 "ranks": int(card["RankCount"]), "humanOnly": card["DATA_RaceRestriction"] == "Human"},
        "craft": idx["craft"], "attach": idx["attach"], "attachUnique": idx["attachUnique"],
        "obtain": {"learn": ob.get("learn"), "boxDrops": [{k: d[k] for k in ("group", "source", "rateText", "note")} for d in ob.get("boxDrops") or []],
                   "randomRoll": [{"item": r["item"], "pool": r["pool"], "star": r["star"], "rateText": r["rateText"]} for r in ob.get("randomRoll") or []],
                   "purveyor": [{"item": p["item"], "cost": p.get("cost", ""), "rateText": p["rateText"]} for p in ob.get("purveyor") or []]},
        "history": [{"when": h["when"], "what": h["what"]} for h in idx["history"]],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--pts-in-place", action="store_true", help="CI: tsv/ and dist/ already hold the PTS build")
    a = ap.parse_args()
    live = os.path.join(REPO, "tsv")
    tsv, dist = (os.path.join(live, "pts"), os.path.join(REPO, "dist", "pts")) if a.pts else (live, os.path.join(REPO, "dist"))
    try:
        out = build(tsv, live, dist, "pts" if a.pts or a.pts_in_place else "live")
    except (Changed, KeyError, StopIteration, OSError) as e:
        print(f"::warning::{TAG} not rebuilt, the last good file stays: {type(e).__name__} {e}")
        return
    op = os.path.join(dist, "legendary_rejuvenators.json")
    with open(op, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"{TAG} {out['channel']}: {len(out['hunger']['regen'])} regen levels, team={out['team']}, ghouls={out['worksForGhouls']} -> {os.path.relpath(op, REPO)}")


if __name__ == "__main__":
    main()
