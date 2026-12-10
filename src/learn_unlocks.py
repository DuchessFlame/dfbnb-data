#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
src/learn_unlocks.py
--------------------
Finds "hidden" unlocks: titles, icons, photo mode frames and poses that are
NOT given by a CHAL (challenge) record but by a recipe the game teaches when
the player does something:

  * eats an item              COBJ2 LRNM = "Learned when ingested"
                              e.g. eat a Gold Axolotl -> "Gillded" title
  * picks up an item          "Learned when picked up or by script" + a real GNAM item
                              e.g. pick up Stable Cobalt Flux -> Nukes photo frame
  * reaches a quest step      "... by script" + the recipe is referenced by a QUST
                              e.g. "Chasing A Lead" -> "Bloodhound" title
  * visits a place            "... by script" + referenced only by the Player
                              (location photo mode frames)

Everything is read from the newest COBJ / COBJ2 / QUST2 / ALCH / PMFT / PLYT /
IDLE exports, so new unlocks of these kinds are picked up on the next build with
no hand-made entries. Used by:
  build_challenges_json_v3.py  -> "Lifetime - Hidden Unlocks" rows (fishing etc.)
  build_titles_json.py         -> howToObtain for these titles
  build_locations_json.py      -> photo mode frames / poses on location pages

stdlib only.
"""
import csv
import glob
import os
import re

csv.field_size_limit(2 ** 31 - 1)

try:
    import tsv_source as _ts
except Exception:  # pragma: no cover
    _ts = None

DUMMY_GNAM = re.compile(r"^recipe_Dummy_", re.I)
DEAD_EDID = re.compile(r"^(zzz|cut_|CUT|ZZZ|xxx|Test|DEBUG)", re.I)
_REF = re.compile(r"([0-9A-Fa-f]{8}):([^:|]+):([A-Z_0-9]{4})")


def _newest(tsv_dir, pattern, exclude=None):
    path = os.path.join(tsv_dir, pattern)
    if _ts is not None:
        hits = _ts.all_matching(path, exclude=exclude)
    else:
        hits = sorted(glob.glob(path))
        if exclude:
            hits = [h for h in hits if exclude.lower() not in os.path.basename(h).lower()]
    return hits[-1] if hits else None


def _all(tsv_dir, pattern):
    path = os.path.join(tsv_dir, pattern)
    if _ts is not None:
        return _ts.all_matching(path)
    return sorted(glob.glob(path))


def _read(path):
    if not path or not os.path.exists(path):
        return []
    for enc in ("utf-8-sig", "cp1252"):
        try:
            with open(path, encoding=enc, newline="") as f:
                return list(csv.DictReader(f, delimiter="\t"))
        except UnicodeDecodeError:
            continue
    return []


def _col(row, *names):
    for n in names:
        v = row.get(n)
        if v:
            return v.strip()
    return ""


def _article(name):
    if not name:
        return ""
    if re.match(r"^(the|a|an)\s", name, re.I):
        return name
    return ("an " if name[0].lower() in "aeiou" else "a ") + name


def load(tsv_dir):
    """Return {cobj_formid: unlock dict} for every hidden learned-recipe unlock."""
    cobj = _read(_newest(tsv_dir, "COBJ_Export_*.tsv", exclude="COBJ2"))
    cobj2 = {(_col(r, "COBJ_FormID", "FormID")).upper(): r
             for r in _read(_newest(tsv_dir, "COBJ2_Export_*.tsv"))}
    # Quest names: some monthly QUST2 exports are partial, so merge every
    # Quests / Stages export oldest -> newest (newest name wins).
    quests = {}
    for pat in ("QUST2_Export_*_Stages.tsv", "QUST2_Export_*_Quests.tsv", "QUEST_Export_*.tsv"):
        for path in _all(tsv_dir, pat):
            for r in _read(path):
                q, n = _col(r, "FormID", "QuestFormID").upper(), _col(r, "FULL", "FULL - Name", "QuestName", "QuestFULL")
                if q and n:
                    quests[q] = n
    alch = {_col(r, "FormID").upper(): r for r in _read(_newest(tsv_dir, "ALCH_Export_*.tsv", exclude="_Effects"))}
    plyt = {}
    for r in _read(_newest(tsv_dir, "PLYT_Export_*.tsv")):
        plyt[_col(r, "FormID").upper()] = _col(r, "ANAM - Male Title", "FULL")

    out = {}
    for r in cobj:
        fid = _col(r, "COBJ_FormID", "FormID").upper()
        edid = _col(r, "COBJ_EDID", "EDID")
        if not fid or "CondProxy" not in edid or DEAD_EDID.match(edid):
            continue
        c2 = cobj2.get(fid, {})
        lrnm = _col(c2, "LRNM_LearnMethod")
        if not lrnm or lrnm.startswith("Learned from plan") or lrnm.startswith("Learned from challenge") \
                or lrnm.startswith("Known by default"):
            continue
        gnam_fid = _col(r, "GNAM_FormID").upper()
        gnam_edid = _col(r, "GNAM_EDID")
        gnam_full = _col(r, "GNAM_FULL")
        refs = _REF.findall(_col(r, "ReferencedBy_Flat"))
        unlocks = [(f.upper(), e, t) for f, e, t in refs if t in ("PLYT", "PMFT", "IDLE", "CMPT", "AVTR")]
        quest_refs = [(f.upper(), e) for f, e, t in refs if t == "QUST"]
        by_player = any(t == "NPC_" and e == "Player" for f, e, t in refs)

        if lrnm.startswith("Learned when ingested"):
            how, trigger = f"Eat {_article(gnam_full or gnam_edid)}.", "ingest"
        elif gnam_fid and not DUMMY_GNAM.match(gnam_edid):
            how, trigger = f"Pick up {_article(gnam_full or gnam_edid)}.", "pickup"
        elif quest_refs:
            names = [quests.get(q) or e for q, e in quest_refs]
            how, trigger = "Complete the quest: " + " / ".join(names) + ".", "quest"
        elif by_player:
            how, trigger = "Discover the location.", "location"
        else:
            continue
        if not unlocks:
            continue   # workshop / weapon recipes: not a title, icon, frame or pose

        a = alch.get(gnam_fid, {})
        kw = " ".join(a.values()) if a else ""
        is_fish = gnam_edid.startswith("Fishing_") or "ObjectTypeFish" in kw
        out[fid] = {
            "cobj_formid": fid,
            "cobj_edid": edid,
            "learn_method": lrnm,
            "trigger": trigger,
            "how": how,
            "gnam_formid": gnam_fid,
            "gnam_edid": gnam_edid,
            "gnam_full": gnam_full,
            "is_fish": is_fish,
            "unlocks": [{"form_id": f, "edid": e, "type": t,
                         "name": plyt.get(f, "") if t == "PLYT" else ""} for f, e, t in unlocks],
            "quests": [{"form_id": q, "edid": e, "name": quests.get(q, "")} for q, e in quest_refs],
        }
    return out


def how_to_obtain(unlocks, cobj_formid):
    u = unlocks.get((cobj_formid or "").upper())
    return u["how"] if u else None


if __name__ == "__main__":
    import sys, json, collections
    d = load(sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "..", "tsv"))
    print(collections.Counter(v["trigger"] for v in d.values()))
    for v in d.values():
        if v["trigger"] in ("ingest", "quest") and any(x["type"] == "PLYT" for x in v["unlocks"]):
            print(v["cobj_edid"], "->", v["how"], [x["name"] for x in v["unlocks"]])
