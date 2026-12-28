#!/usr/bin/env python3
"""
build_raid_cache_guide.py - /df/raids/gleaming-depths/gleaming-depths-reward-cache/
(22 Dec 2026)

The Gleaming Depths Reward Cache: how to craft it, what is inside with the chance of
each, and the stage items it is made from. Drawn by the farming renderer
(data.layout "blocks", same as Fossilised Scorched).

  python src/build_raid_cache_guide.py            # live
  python src/build_raid_cache_guide.py --pts      # PTS

out: dist/farming_spawns/gleaming-depths-reward-cache_spawns.json (+ dist/pts/...)

All maths is rng76. The one thing done here: the raid plan list is First Match with a
90% ChanceNone on every plan. rng76 returns which plan is picked (the first one you
don't know) without its ChanceNone, so the plan chance is that x rng76's own chance
factor for the entry (drop-rate-engine 3f: a pick that comes up empty does NOT pass
the turn down the list). So: 10% for the next unknown plan, Scrip only when all known.
"""
import collections
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import creature_inventory as CI
import rng76

SLUG = "gleaming-depths-reward-cache"
NAME = "Gleaming Depths Reward Cache"
CACHE = "0085A887"                    # RD01_LL_Raids_Rewards_WeeklyLegendaryReward
RECIPE = "0095F7C9"                   # co_RD01_cache
STAGES = {f"007965E{n}": n for n in range(1, 6)}
# Words for the legendary item types in the cache's own LGDI entries (wording only:
# the items themselves are read from the cache list on every build, 28 Dec 2026).
LGDI_WORDS = [("PowerArmor", "Power Armour"), ("Armor", "Armour"),
              ("Weapons_Melee", "Melee Weapon"), ("Weapons_Ranged", "Ranged Weapon")]


def ref(e):
    p = (e.get("LVLO_Reference") or "").split(":")
    return p[0].upper(), p[1] if len(p) > 1 else "", p[-1]


def conds(e):
    return [e[f"Cond{i}"] for i in range(1, 11) if e.get(f"Cond{i}")]


class Cache:
    def __init__(self, tsv):
        self.d = rng76.Rng76Data.from_tsv_root(tsv)
        self.lv, self.r = self.d.lvli, self.d.resolver
        self.tsv = tsv
        if not self.entries(CACHE):
            sys.exit(f"[{SLUG}] cache list {CACHE} not in {tsv}")

    def entries(self, lid):
        return self.lv.entries_by_list.get(lid, [])

    def chance(self, lid, e):
        """rng76's own 1 - ChanceNone for an entry."""
        m = self.lv.math_by_entry[(lid, e["EntryIndex"])]
        return self.r._entry_pick_and_cn(m, e, lid)[1]

    def name(self, fid, edid):
        n = self.d.names.resolve(fid, edid)
        m = re.match(r"^(¬+)\s*(.*)$", n)
        return f"{len(m.group(1))}★ {m.group(2)}" if m else n

    def fixed(self):
        """{fid: name} of the legendary items the cache always lists itself (its LGDI entries)."""
        out = {}
        for e in self.entries(CACHE):
            fid, edid, sig = ref(e)
            if sig != "LGDI" or fid in out:
                continue
            m = re.search(r"_Rank(\d)$", edid)
            kind = next((w for k, w in LGDI_WORDS if f"_{k}_Rank" in edid), None)
            if not kind:
                kind = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", re.sub(r"^.*Reward_|_Rank\d$", "", edid)).replace("_", " ")
                print(f"[{SLUG}] new legendary item type in the cache: {edid} -> {kind}")
            out[fid] = (f"{m.group(1)}★ " if m else "") + f"Legendary {kind}"
        return out

    def pools(self):
        """[(stage, mod list, [chance of each roll])] in stage order."""
        out = collections.OrderedDict()
        for e in self.entries(CACHE):
            fid, edid, _s = ref(e)
            m = re.search(r"Enc0(\d)_LegendaryShards$", edid)
            if m:
                out.setdefault((int(m.group(1)), fid), []).append(self.chance(CACHE, e))
        return [(n, fid, c) for (n, fid), c in sorted(out.items())]

    def mods(self, pool):
        """({mod fid: (name, stars)}, {fids of the bonus legendary item}) of a stage pool."""
        mods, other = {}, set()
        for i in self.r.resolve_deep(pool):
            fid = i["formid"].upper()
            if "LegendaryShard_" in i["edid"]:
                n = self.name(fid, i["edid"])
                mods[fid] = (n, int(n[0]))
            else:
                other.add(fid)
        return mods, other

    def plans(self):
        """(ordered plan names, chance, Scrip when all are known)."""
        lid = next(ref(e)[0] for e in self.entries(CACHE) if ref(e)[1].endswith("_AllPlans"))
        rows = self.entries(lid)
        sel = self.r.first_match_rates([conds(e) for e in rows])
        names, rates, scrip = [], set(), 0
        for i, e in enumerate(rows):
            fid, edid, sig = ref(e)
            if sig == "BOOK":
                names.append(re.sub(r"^Plan:\s*", "", self.name(fid, edid)))
                rates.add(round(sel[i] * self.chance(lid, e), 6))
            else:
                scrip = int(self.r._entry_qty(e))
        assert len(rates) == 1 and scrip, (rates, scrip)
        return names, rates.pop(), scrip

    def caps(self):
        e = next(e for e in self.entries(CACHE) if "CapsStash" in ref(e)[1])
        rolls = int(self.r._entry_qty(e))
        q = [int(self.r._entry_qty(x)) for x in self.entries(ref(e)[0])]
        return rolls * min(q), rolls * max(q)

    def stage_items(self):
        """[(stage, item name, first clear, later clears)]"""
        out = []
        for lid, n in STAGES.items():
            first = later = None
            for e in self.entries(lid):
                fid, edid, _s = ref(e)
                if edid != f"RD01_Stage{n}_Item":
                    continue
                op = re.search(r"PerDiem_Reward.*\) (\d{8}) 1\.0", conds(e)[0]).group(1)
                if op == "10000000":          # today's reward still to come
                    first = self.chance(lid, e)
                else:
                    later = self.chance(lid, e)
                name = self.name(fid, edid)
            out.append((n, name, first, later))
        return out

    def recipe(self):
        path = rng76.newest(os.path.join(self.tsv, "COBJ_Export_*.tsv"))
        for row in rng76.read_tsv_columns(path, ["COBJ_FormID", "FVPA"]):
            if (row.get("COBJ_FormID") or "").upper() == RECIPE:
                return {int(s): int(q) for s, q in
                        re.findall(r"RD01_Stage(\d)_Item:(\d+)", row["FVPA"])}
        sys.exit(f"[{SLUG}] recipe {RECIPE} missing")


def build(pts):
    c = Cache(os.path.join(REPO, "tsv", "pts") if pts else os.path.join(REPO, "tsv"))
    fmt = CI.pct
    prob = lambda f, l=CACHE: c.r.appearance_prob(l, f)

    pools, mods, bonus, per_stage = c.pools(), {}, set(), []
    for stage, lid, rolls in pools:
        m, other = c.mods(lid)
        mods.update(m)
        bonus |= other
        per_stage.append((stage, sorted(((n, prob(f, lid)) for f, (n, _s) in m.items()),
                                        key=lambda r: (-round(r[1], 6), r[0].lower())),
                          prob(other, lid)))
    rolls = [x for _s, _l, r in pools for x in r]
    sure, avg = sum(1 for x in rolls if x > 0.999), sum(rolls)
    plan_names, plan_rate, scrip = c.plans()
    lo, hi = c.caps()
    need = c.recipe()
    items = c.stage_items()
    each = set(need.values())
    assert len(each) == 1 and sorted(need) == [1, 2, 3, 4, 5], need
    each = each.pop()
    first, later = {i[2] for i in items}, {i[3] for i in items}
    assert first == {1.0} and len(later) == 1, items
    later = later.pop()

    rows = [(n, prob(f)) for f, n in c.fixed().items()]
    rows += [(f"Caps ({lo:,} to {hi:,})", 1.0),
             ("Legendary item (any type)", prob(bonus)),
             ("The next raid plan you don't know", plan_rate)]
    rows += [(n, prob(f)) for f, (n, _s) in mods.items()]
    rows.sort(key=lambda r: (-round(r[1], 6), r[0].lower()))
    stars = [(f"Any {s}★ mod", prob({f for f, (_n, x) in mods.items() if x == s}))
             for s in (4, 3, 2, 1)]
    bonus_roll = {round(b, 6) for _s, _r, b in per_stage}
    assert len(bonus_roll) == 1

    blocks = [
        {"title": "How to Get It", "parts": [
            {"text": "You craft this cache yourself from items you get in the raid. There is one "
                     "cache for the whole raid, not a different one for each stage."},
            {"list": [
                "Finish the raid stages. Each stage gives its own item.",
                f"Your first clear of a stage each day always gives its item. Clearing that stage "
                f"again the same day has a {fmt(later)} chance.",
                f"One cache takes {each} of each stage item, so {each * 5} items in total.",
                "Craft it at a Tinker's Workbench, under Gift.",
                "The recipe shows up once you have finished Stage 1."]},
            {"text": f"If you clear all five stages once a day, you will have enough for a cache "
                     f"every {each} days. The items and the cache can't be traded."}]},
        {"title": "What's Inside", "parts": [
            {"text": "Every cache uses the same loot pool."},
            {"list": [
                "Four 4★ legendary items: armour, Power Armour, a melee weapon and a ranged weapon.",
                f"{lo:,} to {hi:,} Caps.",
                f"{sure} to {len(rolls)} legendary rolls, {avg:g} on average. Each one is usually a "
                f"legendary mod, with a {fmt(bonus_roll.pop())} chance of being a legendary item.",
                f"A {fmt(plan_rate)} chance of a raid plan. If you already know them all, you get "
                f"{scrip} Legendary Scrip instead."]},
            {"text": "This is the chance of getting at least one of each when you open a cache, "
                     "highest first."},
            {"table": {"heads": ["Item", "Chance"], "rows": [[n, fmt(r)] for n, r in rows]}},
            {"sub": {"title": "Chance by star", "parts": [
                {"text": "The chance of at least one mod of that star in a cache."},
                {"table": {"heads": ["Mod", "Chance"], "rows": [[n, fmt(r)] for n, r in stars]}}]}},
            {"sub": {"title": "Raid plans", "pill": str(len(plan_names)), "parts": [
                {"text": f"You can get one plan at most, and it is always the first one on this "
                         f"list that you don't know. The chance is {fmt(plan_rate)} per cache."},
                {"table": {"heads": ["Order", "Plan"],
                           "rows": [[str(i), n] for i, n in enumerate(plan_names, 1)]}}]}}]},
        {"title": "Stage Items", "parts": [
            {"text": f"You need {each} of each item for a cache. First is the chance on your "
                     "first clear of that stage each day. Then is every clear after that."},
            {"table": {"heads": ["Stage", "Item", "First", "Then"],
                       "rows": [[str(n), name, fmt(a), fmt(b)]
                                for n, name, a, b in items]}},
            {"text": "Every cache rolls mods from all five stages. These are the mods each stage "
                     "adds, with the chance per roll. The same mods drop from the stage itself."}]
            + [{"sub": {"title": f"Stage {s} mods", "pill": str(len(m)), "parts": [
                {"table": {"heads": ["Mod", "Chance per roll"],
                           "rows": [[n, fmt(r)] for n, r in m]
                           + [["Legendary item (any type)", fmt(b)]]}}]}} for s, m, b in per_stage]},
    ]
    doc = collections.OrderedDict([
        ("_meta", {"generated": datetime.date.today().isoformat(),
                   "source": "src/build_raid_cache_guide.py"}),
        ("slug", SLUG), ("name", NAME), ("page_title", NAME), ("layout", "blocks"),
        ("blocks", blocks), ("regions", [])])
    out = os.path.join(REPO, "dist", *(["pts"] if pts else []), "farming_spawns",
                       f"{SLUG}_spawns.json")
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    print(f"[{SLUG}] {'PTS' if pts else 'live'}: {len(mods)} mods, {len(plan_names)} plans, "
          f"rolls {sure}-{len(rolls)} avg {avg:g}, {each} of each item")
    return doc


if __name__ == "__main__":
    build("--pts" in sys.argv)
