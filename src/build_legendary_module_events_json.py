#!/usr/bin/env python3
"""Events That Reward Legendary Modules -> dist/legendary_module_events.json   (Duchess, 23 Dec 2026)
Page: /bnb/legendary-mods/legendary-module-events/   (df-bnb-legendary-module-events.js)

Every number comes from the game files on every live and PTS build:
  GMRW   every reward row a quest hands out, with its conditions
  LVLI   the reward lists behind them (flags, amounts, chances, list switches)
  GLOB   switches and chances the lists point at
  dist/activities/by_page/*.json   the event's page name and link (matched on the quest's FormID)
An event can hand out several module payouts at once (Project Paradise, Lode Baring), so all the
rows that apply together are added up. dist/currency_guides keeps only the biggest one.

How many you get is worked out as a full spread (chance of 1, 2, 3 ...). The list rules are the
drop-rate-engine ones, and chances come from rng76 (_entry_pick_and_cn, first_match_rates).
Pick-one lists whose entries carry their own GetRandomPercent use the exact formula in
drop-rate-engine 3e (rng76 itself still shows those as an even split).

MUTATED AND DOUBLE  The mutated version of each public event, and the double mutation Daily Op, are
rows of their own (Duchess, 25 Dec 2026). Which events can mutate comes from the reward rows that
check GetPublicEventHasMutation. They are added after the history snapshot, so splitting a row
never shows up as a change.

HISTORY  data/legendary_module_events_history/<YYYY-MM>.json is one small snapshot per live export.
The page's "What Has Changed" list and NEW pills are the differences between them. A PTS build
is compared with the newest live snapshot, and never writes one.

usage: build_legendary_module_events_json.py [--pts | --pts-in-place]
       --snapshot-only <tsv folder> <YYYY-MM>    (seed the history from an old export)
"""
import argparse
import collections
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
import rng76       # noqa: E402
import tsv_source  # noqa: E402

csv.field_size_limit(10 ** 9)
TAG = "[legendary_module_events]"
MODULE = "005652F9"
MUTATED_URL = "/df/mutated-events/mutated-events-all-rewards/"
MUTATED = "0067F389"              # LL_MutatedEvents_Rewards
HIST = os.path.join(REPO, "data", "legendary_module_events_history")
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
CUT = re.compile(r"^(zzz|del_|debug)|_TEMPLATE_|^P62_", re.I)   # P62 = the Drifter quest that never went live

GROUPS = ["Public Events", "Mutated Events", "Seasonal Events", "Bounty Hunting", "Hideouts", "Daily Ops", "Expeditions", "Raids", "Bosses"]
GROUP_BY_URL = [("/df/public-events/", "Public Events"), ("/df/seasonal-events/", "Seasonal Events"), ("/df/hideouts/", "Hideouts"),
                ("/df/daily-ops/", "Daily Ops"), ("/df/activities/", "Activities")]
# Bounty hunts are found from the quest's own EDID (BountyHunt_<Region>_GruntHunt / _Headhunt),
# so a new region's hunt shows up by itself (28 Dec 2026). The links below are wording only:
# a hunt with no page yet links to the Bounty Hunting hub.
BOUNTY_RE = re.compile(r"BountyHunt_([A-Za-z]+?)_(GruntHunt|Headhunt)\b", re.I)
BOUNTY_KIND = {"grunthunt": ("GruntHunt", "Grunt Hunt"), "headhunt": ("Headhunt", "Head Hunt")}
BOUNTY_PAGES = {
    "BurningSprings_GruntHunt": "/df/bounty-hunting/grunt-hunts/grunt-hunt-rewards/",
    "SkylineValley_GruntHunt": "/df/bounty-hunting/grunt-hunts/skyline-valley-grunt-hunt-rewards/",
    "BurningSprings_Headhunt": "/df/bounty-hunting/head-hunts/head-hunt-rewards/",
    "SkylineValley_Headhunt": "/df/bounty-hunting/head-hunts/skyline-valley-head-hunt-rewards/",
}
BOUNTY_HUB = "/df/bounty-hunting/"
EXPO = {"Atlantic City": "/df/expos/atlantic-city/atlantic-city-expos-all-rewards/", "The Pitt": "/df/expos/the-pitt/pitt-expos-all-rewards/"}
RAID = {"RD01": ("Gleaming Depths", "/df/raids/gleaming-depths/gleaming-depths-all-rewards/")}
# Bosses: every loot list a creature drops when it dies (crLLD in its EDID) that is not
# inside another list and can give a Legendary Module. Found on every build (28 Dec 2026).
# Wording for the known ones: (name, page, what to do). A new one gets a plain name.
BOSS_WORDS = {
    "HTO_crLLD_Boss": ("Infestation Boss", "/df/infestations/infestations-guide/", "Kill the infestation boss and loot it"),
    "HIDE_crLLD_Drifter_Rewards": ("The Drifter", "/df/hideouts/drifter-guide/", "Kill the Drifter and open the loot bag"),
}
HIDEOUT_STAGE = {1000: "Easy hideout", 1010: "Medium hideout", 1020: "Hard hideout", 1030: "Marked hideout"}

DOUBLE = "Double mutation op, "       # daily ops results that move to the double mutation row

warnings = []


def warn(msg):
    if msg not in warnings:
        warnings.append(msg)


def rows(path):
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))


def fid(tok):
    m = re.match(r"\s*([0-9A-Fa-f]{8})", tok or "")
    return m.group(1).upper() if m else ""


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


# ── spreads: {how many modules: chance} ─────────────────────────────────────
NONE = {0: 1.0}


def add(a, b):
    out = collections.defaultdict(float)
    for x, p in a.items():
        for y, q in b.items():
            out[x + y] += p * q
    return dict(out)


def mix(parts):
    """[(chance, spread)]; whatever is left over gives none."""
    out, left = collections.defaultdict(float), 1.0
    for w, s in parts:
        left -= w
        for n, p in s.items():
            out[n] += w * p
    if left > 1e-9:
        out[0] += left
    return {n: p for n, p in out.items() if p > 1e-9}


def avg(s):
    return sum(n * p for n, p in s.items())


class Game:
    def __init__(self, tsv, channel, fallback=None):
        self.tsv, self.channel, self.fallback = tsv, channel, fallback
        d = rng76.Rng76Data()
        d.lvli.load_from_tsv_root(tsv)
        d.globs.load_from_tsv_root(tsv)
        d.curvs.load_from_tsv_root(tsv)
        self.lvli = d.lvli
        self.res = rng76.Rng76Resolver(d.lvli, d.globs, d.names, d.curvs)
        self.glob = {fid(r["FormID"]): num(r["FLTV"]) for r in rows(self.pick("GLOB_Export_*.tsv"))}
        self.lists = {fid(r["LVLI_FormID"]): r for r in rows(self.pick("LVLI_Export_*LVLI_List.tsv"))}
        self.edid = {k: r["LVLI_EDID"] for k, r in self.lists.items()}
        self.entries = collections.defaultdict(list)
        parents = collections.defaultdict(set)
        for e in rows(self.pick("LVLI_Export_*LVLI_Entries.tsv")):
            self.entries[fid(e["LVLI_FormID"])].append(e)
            parents[fid(e["LVLO_Reference"])].add(fid(e["LVLI_FormID"]))
        self.closure, todo = {MODULE}, [MODULE]
        while todo:
            for p in parents[todo.pop()]:
                if p not in self.closure:
                    self.closure.add(p)
                    todo.append(p)

    def pick(self, pat):
        p = tsv_source.newest(os.path.join(self.tsv, pat), channel=self.channel, required=False)
        if not p and self.fallback:
            p = tsv_source.newest(os.path.join(self.fallback, pat), channel="live", required=False)
        if not p:
            raise FileNotFoundError(pat)
        return p

    # one condition: True / False / a chance 0-1 / None when it can't be read
    def cond(self, text, state):
        m = re.match(r"(?:Subject\.)?(\w+)\((.*)\)\s+(\d{8})\s+(.+)$", text.strip())
        if not m:
            return None
        fn, args, op, val = m.groups()
        g = re.search(r"\[GLOB:(\w{8})\]", val)
        want = self.glob.get(g.group(1).upper(), 0.0) if g else num(val)
        if fn == "GetRandomPercent":
            return min(1.0, max(0.0, (want if op[:3] in ("101", "100") else 100 - want) / 100.0))
        if fn == "GetGlobalValue":
            g = re.search(r"\[GLOB:(\w{8})\]", args)
            have = self.glob.get(g.group(1).upper()) if g else None
            if "DailyOps_Mutation_Mode_Index" in args:
                have = state.get("double", 0)
        elif fn == "GetValue" and "DailyOpsRewardReceivedTierHigh" in args:
            have = state.get("received", 0)
        else:
            return None
        if have is None:
            return None
        return {"100": have == want, "010": have != want, "001": have > want, "101": have <= want,
                "011": have < want, "110": have >= want}.get(op[:3], have == want)

    def spread(self, lid, state, depth=0):
        """How many modules one roll of a leveled list gives."""
        if lid == MODULE:
            return {1: 1.0}
        if lid not in self.closure or depth > 20 or lid not in self.lists:
            return NONE
        chance = 1.0
        for i in range(1, 5):
            c = self.lists[lid].get(f"ListCond{i}") or ""
            if not c.strip():
                continue
            r = self.cond(c, state)
            if r is None:
                warn(f"{self.edid[lid]}: list condition not read: {c[:90]}")
            elif r is False:
                return NONE
            elif r is not True:
                chance *= r
        fl = self.lvli.flags_for(lid)
        live = []
        for e in self.entries[lid]:
            conds = [e[f"Cond{i}"] for i in range(1, 11) if (e.get(f"Cond{i}") or "").strip()]
            ref, p, off = fid(e["LVLO_Reference"]), 1.0, False
            for c in conds:
                r = self.cond(c, state)
                if r is None:
                    if ref in self.closure:
                        warn(f"{self.edid[lid]} entry {e['EntryIndex']}: condition not read: {c[:90]}")
                elif r is False:
                    off = True
                elif r is not True:
                    p *= r
            if off:
                continue
            math = self.lvli.math_by_entry.get((lid, e["EntryIndex"])) or self.lvli.math_by_entry.get((e["LVLI_FormID"], e["EntryIndex"])) or {}
            if math:
                w, cn = self.res._entry_pick_and_cn(math, e, lid)
            else:                                   # exports from before March 2026 have no _Math split
                gl = fid(e.get("LVOG_ChanceNoneGlobal")) or fid(e.get("LVOC_ChanceNoneCurve"))
                w, cn = 1.0, 1 - (self.glob.get(gl, 0.0) if gl else num(e.get("LVOV_ChanceNoneValue"))) / 100
            q = int(num(e.get("LVIV_Quantity")) or 0)
            if e.get("LVIG_QuantityGlobal"):
                q = int(self.glob.get(fid(e["LVIG_QuantityGlobal"]), q) or q)
            q = max(1, q)
            s = self.spread(ref, state, depth + 1)
            if s != NONE:
                if ref != MODULE and self.lvli.flags_for(ref).get("for_each"):
                    one = s
                    for _ in range(q - 1):
                        s = add(s, one)
                else:
                    s = {n * q: v for n, v in s.items()}
            live.append((p, w, cn, s))
        if not live:
            return NONE
        if fl.get("use_all"):
            cap = int(self.lvli.max_count_for(lid) or 0)
            if not cap:
                out = NONE
                for p, _w, cn, s in live:
                    out = add(out, mix([(p * cn, s)]))
            else:                                   # stops once `cap` entries have passed
                at = {(0, 0): 1.0}
                for p, _w, cn, s in live:
                    nxt = collections.defaultdict(float)
                    for (k, n), pr in at.items():
                        if k >= cap:
                            nxt[(k, n)] += pr
                            continue
                        nxt[(k, n)] += pr * (1 - p * cn)
                        for m, q in s.items():
                            nxt[(k + 1, n + m)] += pr * p * cn * q
                    at = nxt
                out = collections.defaultdict(float)
                for (_k, n), pr in at.items():
                    out[n] += pr
        elif fl.get("first_match"):                 # each check rolls its own number
            parts, reach = [], 1.0
            for p, _w, cn, s in live:
                parts.append((reach * p * cn, s))
                reach *= 1 - p
            out = mix(parts)
        elif fl.get("weighted"):
            tot = sum(w for _p, w, _c, _s in live)
            out = mix([(w / tot * cn, s) for _p, w, cn, s in live])
        elif all(p == 1.0 for p, *_ in live):       # pick one
            out = mix([(cn / len(live), s) for _p, _w, cn, s in live])
        else:                                       # pick one, entries that may not turn up
            got = [0.0] * len(live)
            for bits in range(1, 1 << len(live)):
                pr = 1.0
                for i, x in enumerate(live):
                    pr *= x[0] if bits >> i & 1 else 1 - x[0]
                k = bin(bits).count("1")
                for i in range(len(live)):
                    if bits >> i & 1:
                        got[i] += pr / k
            out = mix([(g * x[2], x[3]) for g, x in zip(got, live)])
        return mix([(chance, dict(out))])


# ── reward rows -> what the player has to do ────────────────────────────────
def read_conditions(g, r):
    """({variable: value the row needs}, chance) for one GMRW row."""
    need, chance = {}, 1.0
    for c in filter(None, (r.get("ConditionsFull") or r.get("Conditions") or "").split("|")):
        m = re.match(r"(?:Subject\.)?(\w+)\((.*)\)\s+(\d{8})\s+(.+)$", c.strip())
        if not m:
            warn(f"{r['EDID']}: condition not read: {c[:90]}")
            continue
        fn, args, _op, val = m.groups()
        v = int(num(val)) if re.match(r"-?[\d.]+$", val.strip()) else None
        if fn in ("IsActivePlayer", "GetIsAliasRef"):
            if fn == "IsActivePlayer" and v == 0:
                return None, 0                       # teammates who weren't taking part
        elif fn == "GetVMQuestVariableUnique" and "NumAlive" in args:
            need["alive"] = v
        elif fn == "GetGlobalValue" and "MainframePower" in args:
            need["power"] = v
        elif fn == "GetGlobalValue" and "DailyOps_Mutation_Mode" in args:
            need["double"] = v
        elif fn == "GetValue" and "DailyOpsRewardReceivedTierHigh" in args:
            need["received"] = v
        elif fn == "GetRemainingQuestTimeSeconds" and "Tier_High" in val:
            need["elder"] = 1
        elif fn == "GetInCell":
            need["inside"] = v
        elif fn.startswith("GetStageDone"):
            plain = re.sub(r"\b00(?: 00)+\b", "", re.sub(r'^.*\[QUST:\w{8}\]', "", args))
            st = int(re.search(r"\d+", plain).group(0))
            if "HIDE_" in r["EDID"]:
                need["stage"] = st
            elif v == 0 and "TWZ05" in args:
                need["queen"] = 0
            elif v == 1 and "TWZ05" in args:
                need["queen"] = 1
            # any other stage check only means "the event was finished / not failed"
        elif fn == "GetRandomPercent":
            chance *= g.cond(c, {})
        elif fn == "GetPublicEventHasMutation":
            need["mutated"] = v
        elif fn == "GetGlobalValue":
            if g.cond(c, {}) is False:
                return None, 0                       # a switch that is off
        else:
            warn(f"{r['EDID']}: condition not known: {c[:90]}")
            need["other"] = c
    return need, chance


def scenarios(seen):
    """[(what to do, state)] for the variables an event's rows use."""
    keys = {k for k in seen if k not in ("power", "mutated", "other")}
    if keys == {"alive"}:
        return [(f"{n} creature{'' if n == 1 else 's'} left alive", {"alive": n}) for n in sorted(seen["alive"], reverse=True)]
    if keys == {"inside"}:
        return [("Get out of the mine before it collapses", {"inside": 0}), ("Still in the mine when it collapses", {"inside": 1})]
    if keys == {"queen"}:
        return [("Kill the Mirelurks before the Queen arrives", {"queen": 0}), ("The Mirelurk Queen arrives, even if you kill her", {"queen": 1})]
    if keys == {"stage"}:
        return [(HIDEOUT_STAGE.get(n, f"Stage {n}"), {"stage": n}) for n in sorted(seen["stage"], reverse=True)]
    if "elder" in keys:
        return [(DOUBLE + "every Elder clear", {"elder": 1, "double": 1, "received": 1}),
                ("Elder rank, first time each day", {"elder": 1, "double": 0, "received": 0}),
                ("Elder rank again the same day", {"elder": 1, "double": 0, "received": 1}),
                ("Paladin or Knight rank", {"elder": 0, "double": 0, "received": 0})]
    if keys:
        warn(f"no wording for conditions on {sorted(keys)}")
    return [("Finish the event", {})]


def text(s):
    ns = sorted(n for n in s if n)
    if not ns:
        return "None"
    if 0 in s and s[0] > 1e-6:
        return f"{round((1 - s[0]) * 100, 1):g}% chance of {ns[0]}" + (f" to {ns[-1]}" if ns[-1] != ns[0] else "")
    return str(ns[0]) if ns[0] == ns[-1] else f"{ns[0]} to {ns[-1]}"


def way(label, s):
    return {"do": label, "modules": text(s), "average": round(avg(s), 2), "max": max(s),
            "odds": [{"n": n, "pct": round(p * 100, 2)} for n, p in sorted(s.items())]}


def pages(dist):
    out = {}
    for p in glob.glob(os.path.join(dist, "activities", "by_page", "*.json")):
        if os.path.basename(p).startswith("_") or "-Sally" in p:
            continue
        with open(p, encoding="utf-8") as f:
            d = json.load(f)
        q = (d["page"].get("questFormID") or "").upper()
        if q:
            out[q] = (d["page"]["name"], "/" + d["keys"][0].strip("/") + "/")
    return out


def collect(g, dist):
    page = pages(dist)
    by_name = {n.lower(): (n, u) for n, u in page.values()}
    quest = {fid(r["FormID"]): ((r.get("FULL - Name") or "").strip(), r.get("EDID") or "") for r in rows(g.pick("QUEST_Export_*.tsv"))}
    by_quest, skipped = collections.defaultdict(list), set()
    gmrw = rows(g.pick("GMRW_Export_*.tsv"))
    g.full = "ConditionsFull" in gmrw[0]            # exports before Sep 2026 only hold the function names
    g.mutates = {fid(r["ParentQuestLink"]) for r in gmrw if fid(r.get("RewardedItem")) == MUTATED and not CUT.search(r["EDID"])
                 and "GetPublicEventHasMutation(" in (r.get("ConditionsFull") or "")}
    for r in gmrw:
        lid = fid(r.get("RewardedItem"))
        if lid not in g.closure or CUT.match(r["EDID"]) or r["EDID"].startswith("ChallengeReward"):
            continue
        need, chance = read_conditions(g, r) if g.full else ({}, 1.0)
        if need is None:
            continue
        refs = [r.get(f"Ref{i}") or "" for i in range(1, 21)]
        qs = {fid(x) for x in refs if x.endswith(":QUST") and not CUT.search(x.split(":")[1])}
        if not qs and not any(refs) and fid(r.get("ParentQuestLink")):
            qs = {fid(r["ParentQuestLink"])}
        for q in qs:
            by_quest[q].append((need, chance, lid, max(1, int(num(r.get("RewardedItemCount")) or 1)), r["EDID"]))
        if not qs:
            skipped.add(r["EDID"])

    g.mutated_ways = {}
    events, raids, expos = {}, collections.defaultdict(dict), collections.defaultdict(list)
    def payouts(rws, seen, mutated):
        """The ways to finish one quest and what each gives."""
        ways = []
        for label, state in scenarios(seen):
            totals = []
            for power in sorted(seen.get("power") or {None}, key=str):
                st, s = dict(state, power=power, mutated=mutated), NONE
                for need, chance, lid, count, _e in rws:
                    if "other" not in need and all(st.get(k) == v for k, v in need.items()):
                        one = g.spread(lid, st)
                        for _ in range(count):
                            s = add(s, mix([(chance, one)]))
                totals.append(s)
            if any(text(t) != text(totals[0]) for t in totals):
                warn(f"{rws[0][4]}: payout depends on the mainframe power")
            ways.append(way(label, totals[-1]))
        return ways

    for q, rws in by_quest.items():
        seen = collections.defaultdict(set)
        for need, *_ in rws:
            for k, v in need.items():
                seen[k].add(v)
        unsure = not g.full and len(rws) > 1
        ways = payouts(rws, seen, 0)
        if all(w["modules"] == "None" for w in ways):
            continue
        # difficulties that all pay the same are one line
        if len(ways) > 1 and len({w["modules"] for w in ways}) == 1:
            ways = [dict(ways[0], do="Any difficulty" if "stage" in seen else "Finish the event")]
        full, edid = quest.get(q, ("", ""))
        rd = re.match(r"(RD\d+)_QuestReward_Enc(\d+)$", rws[0][4])
        ex = next((k for k in EXPO if full.startswith(k + ":")), None)
        edid = edid.replace("Burn_BountyHunt_", "BountyHunt_BurningSprings_")   # their names before Dec 2026
        m = BOUNTY_RE.search(edid)
        bh = f"{m.group(1)}_{BOUNTY_KIND[m.group(2).lower()][0]}" if m else None
        if rd:
            raids[rd.group(1)][int(rd.group(2))] = ways[0]
        elif ex:
            expos[ex].append((full.split(":", 1)[1].strip(), ways))
        elif bh:
            region = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", m.group(1))
            name = f"{region} {BOUNTY_KIND[m.group(2).lower()][1]}"
            if bh not in BOUNTY_PAGES:
                warn(f"new bounty hunt {bh}: no page yet, linked to the hub")
            events[bh] = {"id": bh, "name": name, "url": BOUNTY_PAGES.get(bh, BOUNTY_HUB), "group": "Bounty Hunting",
                          "ways": [dict(w, do="Finish the bounty") for w in ways], "unsure": unsure}
        elif q in page or re.match(r"Event:", full):
            bare = re.sub(r"^Event:\s*", "", full)
            name, url = page.get(q) or by_name.get(bare.lower()) or (bare, "")
            grp = next((n for u, n in GROUP_BY_URL if url.startswith(u)), "Public Events")
            events[q] = {"id": q, "name": name, "url": url, "group": grp, "ways": ways, "unsure": unsure}
            if q in g.mutates:
                g.mutated_ways[q] = payouts(rws, seen, 1)
        else:
            skipped.add(full or edid)
    for k, v in expos.items():
        kinds = {json.dumps(w) for _n, w in v}
        if len(kinds) > 1:
            warn(f"{k}: expeditions no longer pay the same")
        w = max((w for _n, w in v), key=lambda w: w[0]["average"])
        events[k] = {"id": k, "name": f"{k} Expeditions", "url": EXPO[k], "group": "Expeditions",
                     "ways": [dict(w[0], do="Finish any mission, with or without the optional objectives")], "missions": sorted(n for n, _w in v)}
    for k, v in raids.items():
        one = {w["modules"] for w in v.values()}
        tot = NONE
        for w in v.values():
            tot = add(tot, {o["n"]: o["pct"] / 100 for o in w["odds"]})
        ways = [way(f"All {len(v)} stages", tot)]
        ways += [dict(next(iter(v.values())), do="Each stage")] if len(one) == 1 else [dict(w, do=f"Stage {n}") for n, w in sorted(v.items())]
        events[k] = {"id": k, "name": RAID[k][0] if k in RAID else k, "url": RAID[k][1] if k in RAID else "", "group": "Raids", "ways": ways}
    inside = {fid(e["LVLO_Reference"]) for l in g.closure for e in g.entries.get(l, ())}
    bosses = sorted(l for l in g.closure if "crLLD" in g.edid.get(l, "") and l not in inside
                    and not CUT.search(g.edid[l]))
    for lid in bosses:
        ed = g.edid[lid]
        if ed not in BOSS_WORDS:
            warn(f"new boss loot list {ed}: plain name used")
        name, url, do = BOSS_WORDS.get(ed) or (re.sub(r"^[A-Z0-9]+_crLLD_|_Rewards?$", "", ed).replace("_", " "), "", "Kill it and loot it")
        s = g.spread(lid, {})
        if max(s):
            events[ed] = {"id": ed, "name": name, "url": url, "group": "Bosses", "ways": [way(do, s)]}
    have = {e["name"] for e in events.values()}
    none = sorted(n for q, (n, u) in page.items() if n not in have and re.match(r"/df/(public-events/|seasonal-events/meat-week/)", u))
    return list(events.values()), none, sorted(skipped)


def snap(events):
    """An old export that can't tell which reward rows apply together is kept as unknown, never guessed."""
    return {e["id"]: {"name": e["name"], "ways": None if e.get("unsure") else [[w["do"], w["modules"]] for w in e["ways"]]} for e in events}


def split_versions(g, events):
    """Rows of their own for mutated public events and the double mutation Daily Op."""
    out = []
    for e in events:
        double = [w for w in e["ways"] if w["do"].startswith(DOUBLE)]
        if double:
            out.append(dict(e, id=e["id"] + "-double", name=e["name"] + " - Double Mutation",
                            ways=[dict(w, do=w["do"][len(DOUBLE):][0].upper() + w["do"][len(DOUBLE) + 1:]) for w in double]))
            e = dict(e, ways=[w for w in e["ways"] if w not in double])
        out.append(e)
        if e["id"] in g.mutated_ways:
            m = dict(e, id=e["id"] + "-mutated", name=e["name"] + " - Mutation Invasion", group="Mutated Events", url=MUTATED_URL, ways=g.mutated_ways[e["id"]])
            m.pop("changed", None)
            out.append(m)
    missing = g.mutates - {e["id"] for e in events}
    if missing:
        warn(f"can mutate, but not on the page: {sorted(missing)}")
    return out


def label(ym):
    y, m = ym.split("-")
    return f"{MONTHS[int(m) - 1]} {y}"


def differences(old, new):
    """[{from, to, events}] between two snapshots; events that moved the same way share a line."""
    def short(e):
        ws = e["ways"]
        return ws[0][1] if len(ws) == 1 else "; ".join(f"{t} ({d[0].lower() + d[1:]})" for d, t in ws)
    out = collections.OrderedDict()
    for k in sorted(set(old) | set(new), key=lambda k: (new.get(k) or old.get(k))["name"]):
        if (k in old and old[k]["ways"] is None) or (k in new and new[k]["ways"] is None):
            continue
        if k in old and k in new:                   # an old export only knew "finish the event"
            ta, tb = [w[1] for w in old[k]["ways"]], [w[1] for w in new[k]["ways"]]
            if ta == tb or (len(ta) == 1 and ta[0] in tb) or (len(tb) == 1 and tb[0] in ta):
                continue
        a, b = short(old[k]) if k in old else "", short(new[k]) if k in new else ""
        if a != b:
            out.setdefault((a, b), []).append((k, (new.get(k) or old[k])["name"]))
    return [{"from": a, "to": b, "ids": [i for i, _n in v], "events": [n for _i, n in v]} for (a, b), v in sorted(out.items(), key=lambda kv: -len(kv[1]))]


def month_of(path):
    m = re.search(r"_([A-Z][a-z]{2})[a-z]*_(\d{4})", os.path.basename(path))
    return f"{m.group(2)}-{MONTHS.index(m.group(1)) + 1:02d}" if m else None


def load_history():
    out = {}
    for p in sorted(glob.glob(os.path.join(HIST, "20*.json"))):
        with open(p, encoding="utf-8") as f:
            out[os.path.basename(p)[:-5]] = json.load(f)["events"]
    return out


def write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.write("\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--pts-in-place", action="store_true", help="CI: tsv/ and dist/ already hold the PTS build")
    ap.add_argument("--snapshot-only", nargs=2, metavar=("TSV", "YYYY-MM"))
    a = ap.parse_args()
    live = os.path.join(REPO, "tsv")
    pts = a.pts or a.pts_in_place
    tsv = os.path.join(live, "pts") if a.pts else live
    dist = os.path.join(REPO, "dist", "pts") if a.pts else os.path.join(REPO, "dist")
    if a.snapshot_only:
        events, _n, _s = collect(Game(a.snapshot_only[0], "live"), dist)
        write(os.path.join(HIST, a.snapshot_only[1] + ".json"), {"events": snap(events)})
        print(f"{TAG} snapshot {a.snapshot_only[1]}: {len(events)} events", *warnings, sep="\n  ")
        return
    try:
        g = Game(tsv, "pts" if a.pts else "live", live if a.pts else None)
        events, none, skipped = collect(g, dist)
        if len(events) < 20:
            raise ValueError(f"only {len(events)} events found")
    except (FileNotFoundError, KeyError, ValueError, StopIteration, AttributeError) as e:
        print(f"::warning::{TAG} not rebuilt, the last good file stays: {type(e).__name__} {e}")
        return
    hist, now = load_history(), snap(events)
    if not pts:
        ym = month_of(g.pick("GMRW_Export_*.tsv"))
        if ym:
            if hist.get(ym) != now:
                write(os.path.join(HIST, ym + ".json"), {"events": now})
            hist[ym] = now
    keys = sorted(hist)
    history = []
    for x, y in zip(keys, keys[1:]):
        d = differences(hist[x], hist[y])
        if d:
            history.append({"when": label(y), "month": y, "changes": d})
    if pts and keys:
        d = differences(hist[keys[-1]], now)
        if d:
            history.append({"when": "PTS", "month": "", "changes": d})
    history.reverse()
    latest = collections.defaultdict(dict)
    for h in history:
        for c in h["changes"]:
            for i in c["ids"]:
                latest[i].setdefault("when", h["when"])
                latest[i].setdefault("month", h["month"])
                latest[i].setdefault("from", c["from"])
    for e in events:
        e.pop("unsure", None)
        if e["id"] in latest:
            e["changed"] = latest[e["id"]]
    events = split_versions(g, events)
    for e in events:
        e["best"] = max(e["ways"], key=lambda w: w["average"])["modules"]
        e["bestAverage"] = max(w["average"] for w in e["ways"])
    events.sort(key=lambda e: (GROUPS.index(e["group"]) if e["group"] in GROUPS else 99, -e["bestAverage"], e["name"].lower().replace("the ", "", 1)))
    for h in history:
        for c in h["changes"]:
            del c["ids"]
    out = {"version": 1, "generated": datetime.date.today().isoformat(), "channel": "pts" if pts else "live",
           "count": len(events), "groups": [x for x in GROUPS if any(e["group"] == x for e in events)], "events": events,
           "noModules": none, "activitiesGiveNone": not any(e["group"] == "Activities" for e in events),
           "mutatedSame": MUTATED not in g.closure, "history": history}
    op = os.path.join(dist, "legendary_module_events.json")
    write(op, out)
    print(f"{TAG} {out['channel']}: {len(events)} events, {len(history)} history entries -> {os.path.relpath(op, REPO)}")
    print(f"{TAG} not events, left out: {', '.join(skipped)}")
    for w in warnings:
        print(f"::warning::{TAG} {w}")


if __name__ == "__main__":
    main()
