#!/usr/bin/env python3
r"""
build_daily_rotation_json.py
/df/quests/when-will-i-get-this-daily/  ->  dist/calculators/daily_rotation.json
                                   (--pts  ->  dist/pts/calculators/daily_rotation.json)
Kat 13 Dec 2026 (moved over from the old Wix "When will I get this Daily?" post).

Reads tsv/DAILYROT_Export_*.tsv (tools/export_daily_rotation_from_esm.py, run on the PC
on patch / PTS days). Everything about WHICH dailies a region has, their order, what
each one needs and how long it stays in the Pip-Boy comes from the game files:
  - order: the region's master list (FLST DailyQuestMasterList*)
  - which day starts which daily: the Story Manager node that tests the region's ID
  - needs: the other conditions on that node (done it once, reputation, a quest, an item)
  - Pip-Boy time: the quest's expire setting (QuestExpireGlobal_*)
  - Biv: Tipsy / Wasted chance and the most Tipsy in a row (brewing script defaults)

NOT in the game files (Bethesda's servers do it), so kept here and flagged in _meta:
  - the time of day the regions move on to their next daily (RESET_UTC_HOUR)
  - that each region moves on by one a day and starts again after the last one
"""
from __future__ import annotations

import argparse
import csv
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

# Daily reset (UTC hour). Server-side: not in SeventySix.esm or Fallout76.exe (checked 13 Dec 2026).
# 0 = midnight UTC = 7 PM EST / 8 PM EDT. Matches Kat's old Wix post and player reports
# (GameFAQs "8pm east coast", SegmentNext "7 PM EST", Steam threads), checked 13 Dec 2026.
# Daily CHALLENGES reset at a different time (16:00 UTC) - not this.
RESET_UTC_HOUR = 0
RESET_CONFIRMED = True

# Export group -> page id + the game's own name for the place (LCTN FULL), in page order.
GROUPS = [
    ("RegionForest", "forest", "The Forest"),
    ("RegionToxicValley", "toxic-valley", "Toxic Valley"),
    ("RegionMTR", "ash-heap", "Ash Heap"),
    ("RegionMountain", "savage-divide", "Savage Divide"),
    ("RegionSwampForest", "the-mire", "The Mire"),
    ("RegionCranberryBog", "cranberry-bog", "Cranberry Bog"),
    ("SettlementCrater", "crater", "The Crater"),
    ("SettlementFoundation", "foundation", "Foundation"),
    ("OverseersHome", "overseers-home", "Overseer's Home"),
]
REP_FACTION = {"Crater": "Raiders", "Foundation": "Settlers"}
TOKEN = re.compile(r'^(>=|<=|!=|=|>|<) (\S+) (\S+?)(?:="(.*?)")? (\S+)(?: (.*))?$')


def clean_name(full: str) -> str:
    n = re.sub(r"^(Daily|Repeatable):\s*", "", full or "").strip()
    n = re.sub(r"\s*<Alias=[^>]*>", "", n).strip()
    if n.lower() == "wasted on":
        n = "Wasted On"
    return n


def reqs_for(cond_text: str, self_edid: str):
    """Player-facing needs from an SMQN's conditions. Unknown ones are reported, not guessed."""
    out = []
    for part in [p.strip() for p in (cond_text or "").split(" ; ") if p.strip()]:
        m = TOKEN.match(part)
        if not m:
            print(f"[daily_rotation] WARN can't read condition: {part}", file=sys.stderr)
            continue
        op, func, link, name, comp = m.group(1), m.group(2), m.group(3), m.group(4), m.group(5)
        if func in ("GetEventData", "IsDailyCooldownExpired"):
            continue                       # how the server triggers it, not a player need
        if func in ("GetNumTimesCompletedQuest", "GetQuestCompleted") and op in (">=", ">"):
            if link == self_edid:
                out.append({"type": "once"})
            else:
                out.append({"type": "quest", "id": "quest:" + link, "name": clean_name(name or link)})
            continue
        if func == "GetValue" and link.startswith("Reputation_AV_") and op == ">=":
            fac = link[len("Reputation_AV_"):]
            tier = comp.rsplit("_", 1)[-1] if comp.startswith("Rep_Tier_") else comp
            out.append({"type": "rep", "id": "rep:%s:%s" % (fac, tier),
                        "faction": REP_FACTION.get(fac, fac), "tier": tier})
            continue
        if func == "GetItemCount" and op in ("!=", ">") and comp == "0":
            out.append({"type": "item", "id": "item:" + link, "name": name or link})
            continue
        print(f"[daily_rotation] WARN condition not shown on the page: {part}", file=sys.stderr)
    return out


def hours(sec: str):
    try:
        return round(float(sec) / 3600)
    except (TypeError, ValueError):
        return None


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    a = ap.parse_args(argv)
    ch = "pts" if a.pts else "live"
    src = tsv_source.newest("DAILYROT_Export_*.tsv", channel=ch)
    with open(src, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))

    by_group = {}
    for r in rows:
        if r["Kind"] == "ROT":
            by_group.setdefault(r["Group"], []).append(r)

    groups, unlocks = [], {}
    known = {g[0] for g in GROUPS}
    for key in by_group:
        if key not in known:
            print(f"[daily_rotation] WARN new daily group {key} in the files - add it to GROUPS", file=sys.stderr)
    for key, gid, gname in GROUPS:
        rs = by_group.get(key)
        if not rs:
            print(f"[daily_rotation] WARN {key}: no dailies in the export - left out", file=sys.stderr)
            continue
        n = int(rs[0]["Slots"])
        slots = []
        for slot in range(n):
            hit = [r for r in rs if int(r["Slot"]) == slot]
            if not hit:
                raise SystemExit(f"{key} slot {slot} missing from the export")
            r = hit[0]
            starts = bool(r["Node_EDID"].strip())
            reqs = reqs_for(r["Conditions"], r["QUST_EDID"]) if starts else []
            for q in reqs:
                if q["type"] != "once":
                    unlocks[q["id"]] = q
            slots.append({
                "slot": slot,
                "id": r["QUST_EDID"],
                "name": clean_name(r["QUST_FULL"]),
                "starts": starts,
                "needs": reqs,
                "pipboyHours": hours(r["ExpireSeconds"]),
            })
        groups.append({"id": gid, "name": gname, "rotates": n > 1, "slots": slots})

    cooldown = []
    for r in rows:
        if r["Kind"] == "CD":
            cooldown.append({"id": r["QUST_EDID"], "name": clean_name(r["QUST_FULL"]),
                             "pipboyHours": hours(r["ExpireSeconds"])})

    biv = {"tipsy": None, "wasted": None, "dailyChance": None, "maxTipsyInARow": None}
    for r in rows:
        if r["Kind"] != "BIV":
            continue
        if r["Conditions"] == "quest":
            k = "tipsy" if r["QUST_EDID"] == "D01A_Tipsy" else "wasted" if r["QUST_EDID"] == "D01A_Wasted" else None
            if k:
                biv[k] = {"id": r["QUST_EDID"], "name": clean_name(r["QUST_FULL"]),
                          "pipboyHours": hours(r["ExpireSeconds"])}
        elif r["Conditions"] == "DailyChance":
            biv["dailyChance"] = float(r["Value"])
        elif r["Conditions"] == "NumConsecutiveTipsyAllowed":
            biv["maxTipsyInARow"] = int(float(r["Value"]))
    # the ESM can override a script default on the quest record (VMAD) - check it didn't
    sp = tsv_source.newest("QUST2_Export_*_ScriptProps.tsv", channel=ch, required=False)
    if sp:
        with open(sp, encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                if r.get("QuestEDID") == "D01A_Brewing_MasterQuest" and r.get("Property") in ("DailyChance", "NumConsecutiveTipsyAllowed"):
                    v = r.get("Value") or r.get("GlobValue")
                    print(f"[daily_rotation] Biv {r['Property']} set on the quest record: {v}", file=sys.stderr)
                    if r["Property"] == "DailyChance":
                        biv["dailyChance"] = float(v)
                    else:
                        biv["maxTipsyInARow"] = int(float(v))
    if not biv["tipsy"] or not biv["wasted"] or biv["dailyChance"] is None or biv["maxTipsyInARow"] is None:
        print("[daily_rotation] WARN Biv data incomplete - Biv left off the page", file=sys.stderr)
        biv = None

    if not groups:
        raise SystemExit("no daily groups - not writing an empty calculator")

    out = {
        "_meta": {
            "page": "/df/quests/when-will-i-get-this-daily/",
            "channel": ch,
            "built": datetime.date.today().isoformat(),
            "sources": [os.path.basename(src)] + ([os.path.basename(sp)] if sp else []),
            "notInGameFiles": "reset time and one-step-a-day rotation are server-side",
        },
        "reset": {"utcHour": RESET_UTC_HOUR, "confirmed": RESET_CONFIRMED},
        "groups": groups,
        "unlocks": sorted(unlocks.values(), key=lambda q: q["id"]),
        "cooldown": cooldown,
        "biv": biv,
    }
    od = os.path.join(ROOT, "dist", "pts" if a.pts else "", "calculators")
    os.makedirs(od, exist_ok=True)
    p = os.path.join(od, "daily_rotation.json")
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"[daily_rotation] {len(groups)} places, {sum(len(g['slots']) for g in groups)} slots, "
          f"{len(cooldown)} daily-timer dailies -> {p}")


if __name__ == "__main__":
    main()
