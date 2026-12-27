#!/usr/bin/env python3
"""Public Teams guide (Kat, 27 Dec 2026).

/df/data-mining/public-teams/  ->  dist/public_teams.json
(df-bnb-data-mining.js initPublicTeams() draws it.)

Every bonus, drop and amount is read from the exports; data/public_teams.json only
holds the words. A new team shows up by itself, live or PTS.

How the game does it:
  PERK PT_PublicTeamBonuses_Perk (on every player) -> one SPEL per team. Each effect
  has two conditions: GetTeamType = the team, GetTeammateBondScore = 1 to 4.
  Score 1 is you with no bonds yet; each bonded teammate adds 1, so 4 is a full team
  (Bethesda, Inside the Vault 18 Jun 2020: a base bonus for being on the team, and
  another stack for each bonded teammate).
  The bonus itself is one of:
    stat        the effect raises Intelligence / Endurance / Charisma
    xp          the effect applies a perk: Mod Exp x 1.25 to 2 for one kind of XP
    durability  the effect applies a perk: Mod Item Condition Loss x 0.75 to 0
    loot        the effect sets an actor value that LVLI entries check (Hideouts):
                entry chance = 100 - ChanceNone, rolls = the quantity GLOB

Usage:  python src/build_public_teams_json.py [--pts]
        (the PTS workflow puts the PTS exports in tsv/ and runs it with no flag)
"""
from __future__ import annotations

import csv
import datetime
import json
import os
import re
import sys

csv.field_size_limit(10 ** 9)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import tsv_source  # noqa: E402

CHANNEL = tsv_source.channel_of()
DIST = os.path.join(ROOT, "dist", "pts") if CHANNEL == "pts" else os.path.join(ROOT, "dist")
OUT = os.path.join(DIST, "public_teams.json")
TEAM_PERK = "PT_PublicTeamBonuses_Perk"
warnings: list[str] = []


def rows(pattern):
    with open(tsv_source.newest(pattern, channel=CHANNEL), encoding="utf-8", errors="replace", newline="") as f:
        yield from csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)


def num(v):
    v = round(float(v or 0), 4)
    return int(v) if v == int(v) else v


def ref(v):
    """'005DC32F:EDID:LVLI' -> (formid, edid, sig)"""
    p = (v or "").split(":")
    return (p + ["", "", ""])[:3]


def cond_value(text, func):
    m = re.search(re.escape(func) + r"\([^)]*\)\s*(?:=|10000000)\s*([\d.]+)", text)
    return num(m.group(1)) if m else None


def loot_bonus(av, cfg):
    """Everything the LVLI entries that check `av` can drop."""
    entries = {}
    for r in rows("LVLI_Export_*_LVLI_Entries.tsv"):
        entries.setdefault(r["LVLI_FormID"], []).append(r)

    def conds(r):
        return [r.get("Cond%d" % i) or "" for i in range(1, 11)]

    globs = {r["EDID"]: num(r["FLTV"]) for r in rows("GLOB_Export_*.tsv")}
    groups, chance, ammo_list = {}, {}, None
    for lid, es in entries.items():
        for e in es:
            hit = next((c for c in conds(e) if av in c), None)
            if not hit:
                continue
            step = num(re.search(r"10000000 ([\d.]+)", hit).group(1))
            chance.setdefault(step, set()).add(num(100 - float(e["LVOV_ChanceNoneValue"] or 0)))
            glob = ref(e["LVIG_QuantityGlobal"])[1]
            rolls = globs[glob] if glob else num(e["LVIV_Quantity"])
            g = groups.setdefault(glob or e["LVLI_EDID"], {"rolls": rolls, "lists": {}})
            g["lists"][lid] = e["LVLI_EDID"]
            ammo_list = ref(e["LVLO_Reference"])
            always = [x for x in es if x["LVLO_Reference"] == e["LVLO_Reference"] and not any(conds(x))]
            if not always:
                warnings.append("%s: no always-on ammo drop beside the bonus one" % e["LVLI_EDID"])
    if not groups:
        warnings.append("no leveled list checks %s" % av)
        return None
    for step, c in chance.items():
        if len(c) > 1:
            warnings.append("%s = %s has more than one chance: %s" % (av, step, sorted(c)))

    npcs = {}
    for r in rows("NPC_Export_*.tsv"):
        if r["FULL"] and r["INAM_FormID"]:
            npcs.setdefault(r["INAM_FormID"], set()).add(r["FULL"])
    enemies = []
    for glob, g in groups.items():
        c = cfg["loot_groups"].get(glob)
        if not c:
            warnings.append("loot group %s has no label in data/public_teams.json" % glob)
            c = {"order": 99, "label": glob, "names": True}
        names = sorted({n for lid in g["lists"] for n in npcs.get(lid, ())})
        enemies.append({"label": c["label"], "order": c["order"], "rolls": g["rolls"],
                        "names": names if c["names"] else [], "count": len(names), "lists": sorted(g["lists"].values())})
    enemies.sort(key=lambda x: x["order"])

    # what one roll gives, by the gun you hold; rows with the same amounts share a line
    menu = {r["AMMO_EDID"]: r["AMMO_FULL"] for r in rows("AMMOCONV_Export_*.tsv")}
    menu.update(cfg["ammo_names"])
    amounts = {}
    for e in entries[ammo_list[0]]:
        if not any("WornHasKeyword" in c for c in conds(e)):
            continue                       # the fallback: no gun out
        opts = [x for x in entries.get(ref(e["LVLO_Reference"])[0], [])
                if not any("GetIsInExpedition" in c or "GetIsInDailyOps" in c for c in conds(x))]
        if not opts:
            continue
        aedid = ref(opts[0]["LVLO_Reference"])[1]
        amounts[aedid] = (min(num(x["LVIV_Quantity"]) for x in opts), max(num(x["LVIV_Quantity"]) for x in opts),
                          num(100 - float(opts[0]["LVOV_ChanceNoneValue"] or 0)))
    table, ultra_same = {}, True
    for aedid, a in amounts.items():
        base = re.sub(r"_(AntiScorchBeast|AntiScorched)$", "", aedid, flags=re.I)
        if base != aedid:                  # ultracite: only listed when it differs
            twin = amounts.get(base) or amounts.get({"Ammo_Arrow": "Ammo_Arrow_Broadhead", "Ammo50Cal": "Ammo50Caliber"}.get(base, ""))
            if twin == a:
                continue
            name = "Ultracite " + (menu.get(base) or base)
        else:
            name = menu.get(aedid)
        if not name:
            warnings.append("ammo %s has no name" % aedid)
            name = aedid
        table.setdefault(a, []).append(name)
    ammo = [{"names": sorted(n), "min": a[0], "max": a[1], "chance": a[2]} for a, n in table.items()]
    ammo.sort(key=lambda x: (-x["chance"], -x["max"], x["names"][0]))
    return {"chance": {str(k): sorted(v)[0] for k, v in sorted(chance.items())}, "enemies": enemies, "ammo": ammo,
            "ammoList": {"edid": ammo_list[1], "formid": ammo_list[0]}}


def first_seen(edid):
    """'Dec 2026' when a live export after the first one is the first to have this spell."""
    if CHANNEL == "pts":
        return ""
    files = tsv_source.all_matching("SPEL_Export_*_EFFECTS.tsv", channel="live")
    for i, path in enumerate(files):
        with open(path, encoding="utf-8", errors="replace") as f:
            if any("\t" + edid + "\t" in line for line in f):
                return tsv_source.export_date(path).strftime("%b %Y") if i else ""
    return ""


def build():
    with open(os.path.join(ROOT, "data", "public_teams.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    spells = [r["Ability_EDID"] for r in rows("PERKEP_Export_*.tsv") if r["PERK_EDID"] == TEAM_PERK and r["Ability_EDID"]]
    if not spells:
        raise SystemExit("ERROR: %s has no team spells - not writing an empty page" % TEAM_PERK)
    # Bethesda leaves the spells of removed teams in the files (Hunting and Building are even
    # still on the perk), so a spell alone doesn't mean the team exists: "cut" in
    # data/public_teams.json moves those to Cut Public Teams at the bottom of the page. A spell for any other team that no player gets
    # is still listed, but marked as not working.
    effects, attached = {}, set(spells)
    for r in rows("SPEL_Export_*_EFFECTS.tsv"):
        if r["SPEL_EDID"] in attached or re.match(r"PT_\w+TeamBonus$", r["SPEL_EDID"]):
            effects.setdefault(r["SPEL_EDID"], []).append(r)
    spells += [sp for sp in effects if sp not in attached]
    wanted = {r["EFID_MGEF_EDID"] for e in effects.values() for r in e}
    mgef = {r["EDID"]: r for r in rows("MGEF_Export_*.tsv") if r["EDID"] in wanted}
    perk_of = {m: r["PerkToApply"] for m, r in mgef.items() if r["PerkToApply"]}
    entry = {}
    for r in rows("PERKEP_Export_*.tsv"):
        if r["PERK_EDID"] in perk_of.values():
            entry.setdefault(r["PERK_EDID"], []).append(r)
    gmst = {r["EDID"]: float(r["Value"]) for r in rows("GMST_Export_*.tsv")
            if r["EDID"] in ("fXPModMult", "fAVDHealthStartEndMult", "fSprintActionPointsEndMult")}
    quests = [(r["Quest Type"], r["FULL - Name"], r["EDID"]) for r in rows("QUEST_Export_*.tsv")]
    qtypes = {q[0] for q in quests}

    per_point = {
        "Intelligence": [("Extra XP on everything", lambda n: "+%g%%" % (n * gmst["fXPModMult"] * 100))],
        "Endurance": [("Extra max HP", lambda n: "+%g" % (n * gmst["fAVDHealthStartEndMult"])),
                      ("AP used when sprinting", lambda n: "%g%%" % (-n * abs(gmst["fSprintActionPointsEndMult"]) * 100))],
        "Charisma": [],
    }

    teams, cut = [], []
    for sp in spells:
        fx = effects.get(sp)
        if not fx:
            warnings.append("%s has no effects" % sp)
            continue
        ttype = cond_value(fx[0]["Conditions"], "GetTeamType")
        gone = cfg["cut"].get(str(ttype))
        w = gone or cfg["teams"].get(str(ttype))
        if not w:
            name = re.sub(r"\s*Team Bonus$", "", fx[0]["SPEL_FULL"])
            warnings.append("team type %s (%s) has no words in data/public_teams.json" % (ttype, name))
            w = {"name": name, "slug": re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-"), "what": ""}
        m = mgef[fx[0]["EFID_MGEF_EDID"]]
        steps = {cond_value(r["Conditions"], "GetTeammateBondScore"): num(r["EFIT_Magnitude"]) for r in fx}
        t = {"type": ttype, "name": w["name"], "slug": w["slug"], "what": w["what"], "best": w.get("best", ""), "short": w.get("short", ""), "link": w.get("link"),
             "working": sp in attached, "counts": list(w.get("works", [])), "notCounts": w.get("not", []), "added": first_seen(sp)}
        perk = perk_of.get(m["EDID"])
        tech = [["Bonus spell", sp, fx[0]["SPEL_FormID"]], ["Effect", m["EDID"], m["MGEF_FormID"]]]

        if perk:
            ent = entry[perk]
            tech.append(["Perk it applies", perk, ent[0]["PERK_FormID"]])
            mult = {cond_value(r["Conditions"], "GetTeammateBondScore"): float(r["Value"]) for r in ent}
            point, c = ent[0]["EntryPoint"], ent[0]["Conditions"]
            if any(cond_value(r["Conditions"], "GetTeamType") != ttype for r in ent):
                warnings.append("%s checks a different team type to its spell" % perk)
            if point == "Mod Exp":
                t["kind"] = "xp"
                t["columns"] = ["Bonus XP", "1,000 XP becomes"]
                t["steps"] = [[s - 1, "+%g%%" % ((v - 1) * 100), format(round(1000 * v), ",")] for s, v in sorted(mult.items())]
                qt = cond_value(c, "GetQuestFormType")
                if "EpicCreaturePerk" in c:
                    t["counts"] = ["Legendary enemies of any star rating"]
                elif qt is not None:
                    label = {9: "Daily Ops", 10: "Expedition"}.get(qt)
                    if not label:
                        warnings.append("%s: unknown quest type %s" % (perk, qt))
                    names = [n for q, n, e in quests if q == label and not re.search(r"template|test", n + e, re.I)]
                    t["counts"] = sorted({re.sub(r":\s*<Alias.*$", "", n) for n in names})
                elif "GetVATSValue" in c or "IsQuestFormEvent" in c:
                    t["counts"] = [v for k, v in cfg["event_types"].items() if k != "_readme" and k in qtypes]
                else:
                    warnings.append("%s: XP condition not understood: %s" % (perk, c))
                if any(abs((mult[s] - 1) * 100 - steps[s]) > .01 for s in mult):
                    warnings.append("%s: menu number and real bonus differ" % sp)
            elif point == "Mod Item Condition Loss":
                t["kind"] = "durability"
                t["columns"] = ["Weapon wear"]
                t["steps"] = [[s - 1, "No wear at all" if v == 0 else "%g%% less" % ((1 - v) * 100)] for s, v in sorted(mult.items())]
                fl = re.search(r"FLST:([0-9A-F]{8})", c)
                if fl:
                    inside = flst_items(fl.group(1))
                    locs = [x for x in rows("LCTN_Export_*_LCTN.tsv") if x["LCTN_FormID"] in inside]
                    t["counts"] = ["Any weapon you use in %s" % x["LCTN_FULL"] for x in locs]
            else:
                warnings.append("%s: entry point %s not understood" % (perk, point))
        elif m["ActorValue"] in per_point:
            stat = m["ActorValue"]
            t["kind"], t["stat"] = "stat", stat
            t["columns"] = [stat] + [p[0] for p in per_point[stat]]
            t["steps"] = [[s - 1, "+%g" % v] + [p[1](v) for p in per_point[stat]] for s, v in sorted(steps.items())]
            t["statNote"] = cfg["stats"][stat]
        else:
            loot = loot_bonus(m["ActorValue"], cfg)
            if loot:
                t["kind"], t["loot"] = "loot", loot
                t["columns"] = ["Chance of a second ammo drop"]
                t["steps"] = [[s - 1, "%g%%" % loot["chance"].get(str(v), 0)] for s, v in sorted(steps.items())]
                tech += [["Value the drop lists check", m["ActorValue"], ""],
                         ["Ammo list", loot["ammoList"]["edid"], loot["ammoList"]["formid"]]]
                tech += [["Drop lists, " + g["label"].lower(), ", ".join(g["lists"]), ""] for g in loot["enemies"]]
        if "steps" not in t:
            warnings.append("%s: bonus not understood, page shows no table" % sp)
            t.update(kind="unknown", columns=[], steps=[])
        elif len(t["steps"]) != 4:
            warnings.append("%s has %d steps, not 4" % (sp, len(t["steps"])))
        if gone:
            t["cut"] = {k: gone[k] for k in ("added", "cut", "replaced", "story")}
        elif not t["working"]:
            t["what"], t["best"] = w.get("off", "This team's bonus isn't switched on in the game files, so you don't get it."), w.get("bestOff", "")
            warnings.append("%s is not on the player: shown as not working" % sp)
        t["technical"] = tech
        (cut if gone else teams).append(t)

    for t in cut:
        t["sameAs"], t["added"] = [], ""
    # teams that give exactly the same thing
    for t in teams:
        t["sameAs"] = [o["name"] for o in teams if o is not t and t["steps"] and
                       (o["working"], o["kind"], o.get("stat"), o["steps"], o["counts"]) == (t["working"], t["kind"], t.get("stat"), t["steps"], t["counts"])]
    teams.sort(key=lambda t: t["name"].lower())
    cut.sort(key=lambda t: t["name"].lower())
    return {"generated": datetime.date.today().isoformat(), "channel": CHANNEL, "count": len(teams), "teams": teams, "cut": cut}


def flst_items(formid):
    """FormIDs on a form list (Entries file: one row per list, 'formid:edid:SIG' cells)."""
    out = set()
    for r in rows("FLST_Export_*_List.tsv"):
        v = [x for x in r.values() if isinstance(x, str)]
        if v and v[0] == formid:
            out |= {x.split(":")[0] for x in v[1:] if re.match(r"[0-9A-F]{8}(:|$)", x)}
    return out


def main():
    data = build()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    print("%s: %d teams (%s)" % (os.path.relpath(OUT, ROOT), data["count"], ", ".join(t["name"] for t in data["teams"])))
    print("  cut: %s" % ", ".join(t["name"] for t in data["cut"]))
    for w in dict.fromkeys(warnings):
        print("  WARNING:", w)


if __name__ == "__main__":
    main()
