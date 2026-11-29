r"""
plan_reward_tiers.py - rows that one reward pays out in several tiers.

Used by build_plan_obtain_json.resolve_routes, so the plan checklists, Apparel
Without Plans and every page built on resolve_routes show the same thing.

1. DAILY OPS: ONE LINE PER RANK (house rule, 17 Oct 2026)
   The chase lists LL_DailyOps_Rewards_Chase_Tier01/02/03 are each paid out by
   the Daily Ops GMRW behind a GetRemainingQuestTimeSeconds >= timer GLOB
   (DailyOps_Timer_Tier_High/Medium/Low = Elder 8:00 / Paladin 12:00 /
   Knight 16:00), and each list has its own list-level GetRandomPercent gate
   (DailyOps_RareRoll_Tier_High/Medium/Low = 100 / 10 / 5). The ranks are
   cumulative: an Elder clear also passes the Paladin and Knight timers.
   resolve_routes used to print the three lists as one "Daily Ops - Chase" row
   at the per-roll rate, ignoring the gates, so a Knight clear showed the same
   chance as an Elder clear. Now:
       chance at a rank = 1 - prod(1 - app(list) * gate(list))
   over every timed list whose timer that rank beats. Same model as
   uwa_entries.split_ranks / uwa_rates (Unique Weapons & Armour page). The
   rank NAMES are not in the files (the GLOBs say High/Medium/Low); they are
   the in-game names, the same table the Daily Ops page uses.

2. GMRW TIER CONDITIONS (Event: Project Paradise)
   Project Paradise pays one of six lists, picked by the GMRW conditions:
   how many friendly creatures survived (quest variable NumAlive_var 1/2/3)
   and whether ARIC-4 was shut down (SFS09_Habitat_MainframePower 0) or not (1).
   The rows printed as "Event: Project Paradise" three times and
   "Event: Project Paradise - Alt" three times with nothing to tell them apart.
   The suffix is read from the GMRW ConditionsFull; TIER_WORDS only says what
   the two switches mean in game words (the files only hold their names).

This module owns no rate maths beyond combining rng76's own per-list rates.
"""
import collections
import re

RANK_NAME = {"high": "Elder", "medium": "Paladin", "low": "Knight"}

# GMRW condition switches -> game words. Key: the variable / GLOB EditorID as
# it appears in ConditionsFull. Value: function(value) -> words ("" = default,
# not worth saying).
TIER_WORDS = {
    # Event: Project Paradise - friendly creatures still alive at the end.
    "NumAlive_var": lambda v: ("{} friendly creature{} survived".format(
        int(v), "" if int(v) == 1 else "s")),
    # Event: Project Paradise - ARIC-4 shut down with the code (Quercus runs
    # the experiment) = power 0; ARIC-4 left in charge = power 1.
    "SFS09_Habitat_MainframePower": lambda v: ("ARIC-4 shut down" if int(v) == 0
                                                else "ARIC-4 left on"),
}

def _f(v):
    return re.sub(r"[^0-9A-Fa-f]", "", str(v or "").split(":")[0])[-8:].upper()


def _q(v):
    return str(v or "").strip()


class Tiers:
    """Everything read once per export root."""

    def __init__(self, newest, read_rows, resolver):
        self.res = resolver
        secs, gname = {}, {}
        p = newest("GLOB_Export_*.tsv")
        for r in read_rows(p) if p else []:
            try:
                secs[_f(r.get("FormID"))] = float(_q(r.get("FLTV")))
            except ValueError:
                continue
            gname[_f(r.get("FormID"))] = _q(r.get("EDID"))
        self.timed = {}                 # list fid -> (rank, seconds)
        self.gmrw_words = {}            # list fid -> "words" from its GMRW conditions
        p = newest("GMRW_Export_*.tsv")
        for r in read_rows(p) if p else []:
            item = _q(r.get("RewardedItem"))
            if not item.endswith(":LVLI"):
                continue
            fid = _f(item)
            conds = r.get("Conditions") or ""
            if "GetRemainingQuestTimeSeconds" in conds:
                g = _f(_q(r.get("ConditionGlobs")))
                m = re.search(r"_Timer_Tier_(High|Medium|Low)$", gname.get(g, ""), re.I)
                if m and g in secs:
                    self.timed[fid] = (RANK_NAME[m.group(1).lower()], secs[g])
            words = self._words(r.get("ConditionsFull") or "")
            if words:
                self.gmrw_words[fid] = words
        # list-level GetRandomPercent gates (LVLI_List ListCondN)
        self.gate = {}
        p = newest("LVLI_Export_*_LVLI_List.tsv")
        for r in read_rows(p) if p else []:
            conds = [v for k, v in r.items() if k and re.match(r"^ListCond\d+$", k) and v]
            if not conds or not any("GetRandomPercent" in c for c in conds):
                continue
            c = self.res.extract_grp_chance(conds)
            if c is not None:
                self.gate[_f(r.get("LVLI_FormID"))] = c

    @staticmethod
    def _words(full):
        """Game words for the switches TIER_WORDS knows, in a fixed order."""
        out = []
        for part in full.split("|"):
            for key, fn in TIER_WORDS.items():
                if key not in part:
                    continue
                m = re.search(r"\)\s+([01]{8})\s+(-?[\d.]+)\s*$", part.strip())
                if not m or m.group(1)[:3] != "100":     # "equal to" only
                    continue
                try:
                    w = fn(float(m.group(2)))
                except (ValueError, TypeError):
                    w = ""
                if w:
                    out.append((list(TIER_WORDS).index(key), w))
        out.sort(key=lambda t: -t[0])                   # switch first, count after
        return ", ".join(w for _i, w in out)


def _fmt(p):
    import build_farming_used_for as bfu
    return bfu._fmt_rate(p)


def split_ranks(routes, tiers, app):
    """Daily Ops chase rows -> one row per rank. `app(list)` is the row's own
    rng76 per-list rate for the target (resolve_routes' memoised app())."""
    out = []
    for r in routes:
        lists = sorted(r.get("_lvli") or ())
        timed = [L for L in lists if _f(L) in tiers.timed]
        if not timed:
            out.append(r)
            continue
        rest = [L for L in lists if _f(L) not in tiers.timed]
        if rest:                       # lists that are not rank-timed keep the row
            keep = dict(r)
            keep["_lvli"] = set(rest)
            out.append(keep)
        ranks = sorted({tiers.timed[_f(L)] for L in timed}, key=lambda t: t[1])
        label = re.sub(r"\s*-\s*Chase$", "", r["route"]) or r["route"]
        for name, sec in ranks:
            miss, used = 1.0, set()
            for L in timed:
                if tiers.timed[_f(L)][1] >= sec:
                    p = (app(L) or 0.0) * tiers.gate.get(_f(L), 1.0)
                    miss *= (1.0 - p)
                    used.add(L)
            rate = 1.0 - miss
            if rate <= 0:
                continue
            m, s = divmod(int(sec), 60)
            row = dict(r)
            row["route"] = f"{label} - {name} rank (cleared in {m}:{s:02d} or less)"
            row["rate"] = round(rate, 10)
            row["rate_display"] = _fmt(rate)
            row["_lvli"] = used
            row["rank"] = name
            out.append(row)
    return out


def label_gmrw_tiers(routes, tiers):
    """Same-label rows told apart by their GMRW conditions (Project Paradise).
    Only when every row of the label has words and they all differ."""
    # Rows of one tiered reward at the same rate are one line for a reader
    # (ARIC-4 on or off pays the Lab Coat at the same 80%): merge them first,
    # then keep only the words every list behind the row agrees on.
    merged, seen = [], {}
    for r in routes:
        lists = r.get("_lvli") or ()
        if lists and all(tiers.gmrw_words.get(_f(L)) for L in lists):
            base = re.sub(r"\s*-\s*Alt$", "", r["route"])
            k = (base, r.get("source_type"), round(r.get("rate") or 0, 6))
            if k in seen:
                seen[k]["_lvli"] = set(seen[k]["_lvli"]) | set(lists)
                continue
            r = dict(r, route=base)
            seen[k] = r
        merged.append(r)
    routes = merged
    groups = collections.defaultdict(list)
    for r in routes:
        base = re.sub(r"\s*-\s*Alt$", "", r["route"])
        groups[base].append(r)
    for base, rows in groups.items():
        if len(rows) < 2:
            continue
        words = []
        for r in rows:
            # The words every list behind the row agrees on: a row that
            # collapse_routes merged (same rate with ARIC-4 on or off) keeps
            # only "3 friendly creatures survived".
            per = [tiers.gmrw_words.get(_f(L), "") for L in (r.get("_lvli") or ())]
            if not per or not all(per):
                words.append("")
                continue
            parts = [w.split(", ") for w in per]
            common = [w for w in parts[0] if all(w in p for p in parts[1:])]
            words.append(", ".join(common))
        if not all(words) or len(set(words)) < len(words):
            continue
        for r, w in zip(rows, words):
            r["route"] = f"{base} ({w})"
            r["_tiered"] = True        # expand_payers keeps this label
    return routes


def merge_sub_rows(routes, c2p):
    """"Event: Fasnacht Day" 3% and "Event: Fasnacht Day - Headwear" 3% are one
    reward: the Headwear list sits inside the Fasnacht reward list (and the
    event's script hands it out too). Two rows read like two chances. A row
    named "<other row> - <words>" at the same rate, whose lists all sit inside
    that row's lists, folds into it (29 Nov 2026)."""
    by_label = {}
    for r in routes:
        by_label.setdefault(r["route"], []).append(r)
    out, gone = [], set()
    for r in routes:
        m = re.match(r"^(.*\S)\s+-\s+[^-]+$", r["route"])
        lists = r.get("_lvli") or ()
        if m and lists:
            for p in by_label.get(m.group(1), ()):
                if (p is not r and p.get("source_type") == r.get("source_type")
                        and round(p.get("rate") or 0, 6) == round(r.get("rate") or 0, 6)
                        and p.get("_lvli")
                        and all(set(c2p.get(str(L).upper(), ())) & {str(x).upper() for x in p["_lvli"]}
                                for L in lists)):
                    p["_lvli"] = set(p["_lvli"]) | set(lists)
                    gone.add(id(r))
                    break
        if id(r) not in gone:
            out.append(r)
    return out
