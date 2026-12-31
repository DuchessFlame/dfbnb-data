#!/usr/bin/env python3
"""
build_legendary_mod_index_json.py  ->  dist/legendary_mod_index.json  (dist/pts/... with --pts)

Data for the BnB page  Legendary Mods - Legendary Mod Index
(/bnb/legendary-mods/legendary-mod-index/, renderer assets/df-bnb-legendary-mod-index.js).
Every legendary mod A-Z with: what it does, what it goes on, trade codes, what the
slayer mods work against, crafting, attach cost, the uniques that carry it, and a
History timeline (renames, stat changes, reworks) dated by real game builds.

WHERE EVERYTHING COMES FROM (all game files, nothing typed by hand unless said)
  mod list, goes on, effects, crafting, attach recipes
        dist[/pts]/legendary_star_pages/N-star.json   (build_legendary_star_pages_json.py,
        which runs just before this in both workflows)
  attach scrip
        curve COBJ_Legendary_Attach_Scrip read at the mod's star (shared.scripCurve in the
        star-page json): 1-3 star = 50, 4 star = 100.  The attach recipes themselves pass
        x = 1 for every star; the curve's 99999 at x = 5 shows the game feeds it the star.
        Unique items cost 10x (curve x = star x 10: 500 / 1,000; Bethesda's Slasher notes
        say the same) -> attachUnique.
  uniques
        dist[/pts]/unique_weapons_armour/unique_weapons_armour.json  (starEffects formIds)
  works against (slayer mods)
        newest tsv/KYWD_Export_<Month>_Refs.tsv  (RACE + NPC_ records carrying each ActorType
        keyword).  SLAYER below maps each mod to the keywords its perk conditions test
        (STAT_DamageVsPerk on weapons, Legendary_Armor_<X> perks on armour).
  history
        data/legendary_mod_history/<build>.json  - one file per old game build (Legacy ESM
        Archive: OMOD names / descriptions / properties with ENCH magnitudes, and the
        legendary curve tables from SeventySix - Startup.ba2), dated by the build's real
        build date.  Made once on the PC (the old game files are not in CI).
        The CURRENT files are compared with the newest cached build every run (names from
        the star pages, OMOD properties from tsv/OMOD_Export_<Month>_Properties.tsv, curves
        from data/curvetables/json).  A change found there is dated with the month of the
        export it first showed up in and remembered in tsv/legendary_mod_index_first_seen.json
        (live only; the patch workflow already commits tsv/*_first_seen.json).
        Each new live patch month the current files are also saved as a new snapshot
        (data/legendary_mod_history/<YYYY-MM>.json, committed by the patch workflow), so the
        next patch is compared with it and every change keeps its own month.
  hand-kept (data/legendary_mod_index/wording.json)
        - desc:     the full "What it does" wording.  EVERY number in it is checked against
                    the mod's numbers in the current game files; if one no longer matches,
                    the game's own text is shown instead and a warning is printed.
        - history:  nicer wording for history lines, keyed "star|name|build".  It replaces
                    the generated lines for that build.  Lines for changes that can only be
                    seen in PERK records (traced by hand) are kept here too.
        - codes:    trade codes (Duchess's sheet + Market76; no codes exist for 4 star mods yet)
        - creatureNotes / hideNpcs: plain-English notes for the slayer mods.

Usage:
    python src/build_legendary_mod_index_json.py          # live
    python src/build_legendary_mod_index_json.py --pts    # PTS from tsv/pts -> dist/pts (no first-seen writes)
    python src/build_legendary_mod_index_json.py --pts-in-place   # PTS workflow (tsv/ already holds PTS)
"""
from __future__ import annotations

import argparse
import collections
import csv
import datetime
import glob
import json
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402
import legendary_mod_values  # noqa: E402
import legendary_mod_effects as mod_effects  # noqa: E402

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))
TAG = "[legendary_mod_index]"
HIST_DIR = os.path.join(REPO, "data", "legendary_mod_history")
WORDING = os.path.join(REPO, "data", "legendary_mod_index", "wording.json")
CURVE_ROOT = os.path.join(REPO, "data", "curvetables", "json")
FIRST_SEEN = os.path.join(REPO, "tsv", "legendary_mod_index_first_seen.json")
MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()

# ---------------------------------------------------------------------------
# Slayer keywords: which ActorType keywords each mod's perk conditions test.
# W = weapon (STAT_DamageVsPerk), A = armour (Legendary_Armor_<X> perks).
# ---------------------------------------------------------------------------
SLAYER = {
    "Hunter's":         {"W": ["ActorTypeAnimal"], "A": ["ActorTypeAnimal"]},
    "Exterminator's":   {"W": ["ActorTypeBug", "ActorTypeRadScorpion", "ActorTypeMirelurk", "ActorTypeMirelurkHunter",
                               "ActorTypeMirelurkKing", "ActorTypeMirelurkQueen"],
                         "A": ["ActorTypeBug", "ActorTypeMirelurk"]},
    "Ghoul Slayer's":   {"W": ["ActorTypeFeralGhoul", "ActorTypeGhoul"], "A": ["ActorTypeFeralGhoul", "ActorTypeGhoul"]},
    "Mutant Slayer's":  {"W": ["ActorTypeSuperMutant", "ActorTypeSuperMutantBehemoth"], "A": ["ActorTypeSuperMutant"]},
    "Troubleshooter's": {"W": ["ActorTypeRobot"], "A": ["ActorTypeRobot"]},
    "Zealot's":         {"W": ["ActorTypeScorched", "ActorTypeScorchbeast"], "A": ["ActorTypeScorched"]},
    # weapon: the perk tests GetIsRace(HumanRace) only, so just the Human race
    "Assassin's":       {"W": None, "A": ["ActorTypeHuman"]},
}
BAD_RACE = re.compile(r"(?i)^(cut_|zzz|del_|dev|sq_|atx_comp_unused|dummy|campPets|catpet|dogmeat|dogcollectron|redrocket|"
                      r"ghl_player|humanchild|ghoulchild|score_s5|fisherman|powerarmorrace|.*armorrack|.*subgraph|.*workshop|"
                      r"dlc01handycreate)|test|donotuse")
DROP_NPC = re.compile(r"(?i)^crane$|feral ghoul|glowing one|^ghoul$")

# Curves that no current mod uses any more, but did in old builds (by file name).
RETIRED_CURVES = {
    "legendarymods/weapon_dmgvsanimals.json": "Hunter's|1",
    "legendarymods/weapon_dmgvsbugs.json": "Exterminator's|1",
    "legendarymods/weapon_dmgvsghouls.json": "Ghoul Slayer's|1",
    "legendarymods/weapon_dmgvsplayers.json": "Assassin's|1",
    "legendarymods/weapon_dmgvsrobots.json": "Troubleshooter's|1",
    "legendarymods/weapon_dmgvsscorched.json": "Zealot's|1",
    "legendarymods/weapon_dmgvssupermutants.json": "Mutant Slayer's|1",
    "legendarymods/armor_healthregen.json": "Regenerating|1",
    "legendarymods/armor_radsregen.json": "Dissipating|3",
    "legendarymods/armor_lessfalldamage.json": "Acrobat's|3",
    "legendarymods/armor_resistancesinversehealth.json": "Bolstering|1",
    "legendarymods/armor_resistancesproportionalhealth.json": "Vanguard's|1",
    "legendarymods/armor_resistancesproportionalcaps.json": "Aristocrat's|1",
    "legendarymods/armor_damageresistviacaps.json": "Aristocrat's|1",
    "legendarymods/armor_weightless.json": "Heavyweight|1",
    "legendarymods/weapon_damagenight.json": "Nocturnal|1",
    "legendarymods/armor_sane.json": "Lucid|1",
}

# Property names -> words for generated history lines.
AV_WORDS = {"dtCryo": "Cryo Resistance", "dtFire": "Fire Resistance", "dtPoison": "Poison Resistance",
            "dtRadiationExposure": "Radiation Resistance", "dtEnergy": "Energy Resistance", "dtPhysical": "Damage Resistance"}
PROP_WORDS = {"DamageBonusMult": ("Damage bonus", True), "AttackActionPointCost": ("V.A.T.S. Action Point cost", True),
              "AimModelMinConeDegrees": ("Spread (min)", False), "AimModelMaxConeDegrees": ("Spread (max)", False),
              "AimModelRecoilMinDegPerShot": ("Recoil (min)", False), "AimModelRecoilMaxDegPerShot": ("Recoil (max)", False)}


def log(*a):
    print(TAG, *a, flush=True)


def jload(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def newest(folder, pattern, fallback=None):
    c = [p for p in glob.glob(os.path.join(folder, pattern)) if os.path.isfile(p)]
    if not c and fallback:
        c = [p for p in glob.glob(os.path.join(fallback, pattern)) if os.path.isfile(p)]
    return max(c, key=tsv_source.export_key) if c else None


def month_label(d: datetime.date) -> str:
    return f"{MON[d.month - 1]} {d.year}"


def clean_name(n):
    n = re.sub(r"\s+Legendary Mod$", "", n or "").strip()
    return "" if (not n or "¬" in n or "�" in n or n == "?") else n


def numfmt(v):
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    if isinstance(v, float):
        v = round(v, 4)
    return str(v)


# ---------------------------------------------------------------------------
# Number check for the hand-written "What it does" wording
# ---------------------------------------------------------------------------
NUM_RE = re.compile(r"(?<![A-Za-z\d])\d+(?:,\d{3})*(?:\.\d+)?")


def number_pool(item, percents=False):
    """Every number a description may use: numbers in the game's own text, effect
    magnitudes / durations, curve inputs (x, and x as a percent when it is a fraction)
    and curve outputs (y; a multiplier curve between 0 and 1 also gives y as a percent
    and the 'less damage' percent, 1 - y)."""
    pool = set()

    def put(*vals):
        for x in vals:
            for nd in (0, 1, 2, 3):
                pool.add(round(abs(x), nd))

    def f(v):
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    def text(t):
        for m in NUM_RE.findall(str(t or "")):
            v = float(m.replace(",", ""))
            put(v, *([v * 100] if 0 < v < 1 else []))     # "-0.5 Fall Damage" = 50%

    text(item.get("headline"))
    for g in item.get("outputs", []):
        text(g.get("headline"))
        for o in g.get("outputs", []):
            text(o.get("text"))
            text(o.get("gameText"))
            for w in o.get("when") or []:
                text(w)
            r = o.get("records") or {}
            for k in ("magnitude", "duration"):
                v = f(r.get(k))
                if v is not None:
                    put(v, *( [v * 100] if 0 < abs(v) < 1 else []))
            c = o.get("curve") or {}
            for p in c.get("points") or []:
                x, y = f(p.get("x")), f(p.get("y"))
                if x is not None and not (percents and not c.get("inputIsPercent")):
                    put(x, *([x * 100] if 0 < abs(x) <= 2 else []))
                if y is not None:
                    put(y, *([y * 100, (1 - y) * 100] if 0 < y <= 1 else []))
    return pool


def check_numbers(text, pool, pct_pool=None):
    bad = []
    for hit in NUM_RE.finditer(text):
        m = hit.group(0)
        v = float(m.replace(",", ""))
        # 0-10 as a plain count (pieces, tiers, kills) is always fine; "5%" must be in the
        # files (22 Dec 2026: "at 5% Health" on Bloodied slipped through after it became 20%)
        if v <= 10 and v.is_integer() and text[hit.end():hit.end() + 1] != "%":
            continue
        use = pct_pool if pct_pool is not None and text[hit.end():hit.end() + 1] == "%" else pool
        if not any(abs(v - p) < 1e-6 for p in use):
            bad.append(m)
    return bad


# ---------------------------------------------------------------------------
# Creatures for the slayer mods
# ---------------------------------------------------------------------------
def load_creatures(tsv_dir, live_dir):
    p = newest(tsv_dir, "KYWD_Export_*_Refs.tsv", live_dir)
    if not p:
        log("WARN no KYWD_Export_*_Refs.tsv - no Works against rows")
        return {}, None
    race = collections.defaultdict(set)
    rname = {}
    npc = collections.defaultdict(set)
    with open(p, encoding="utf-8-sig", errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        head = next(rd)
        ix = {h: i for i, h in enumerate(head)}
        for r in rd:
            def g(h):
                i = ix.get(h)
                return r[i] if i is not None and i < len(r) else ""
            k = g("KeywordEDID")
            if not k.startswith("ActorType"):
                continue
            sig = g("RefSignature")
            if sig == "RACE":
                race[k].add(g("RefEDID"))
                rname[g("RefEDID")] = g("RefName")
            elif sig == "NPC_" and g("RefName"):
                npc[k].add(g("RefName"))

    def races(kws):
        s = set()
        for k in kws:
            for e in race[k]:
                if BAD_RACE.search(e) or not rname.get(e):
                    continue
                s.add(rname[e])
        return s

    def npcs(kws, base):
        s = set()
        for k in kws:
            for n in npc[k]:
                if n and n not in base and not re.search(r"(?i)template|corpse|^audio", n):
                    s.add(n)
        return s

    out = {}
    for mod, sides in SLAYER.items():
        o = {}
        for side in ("W", "A"):
            kws = sides.get(side)
            if kws is None:
                o[side] = {"races": ["Human"], "npcs": []}
                continue
            b = races(kws)
            o[side] = {"races": sorted(b), "npcs": sorted(npcs(kws, b))}
        out[mod] = o
    return out, os.path.basename(p)


# ---------------------------------------------------------------------------
# History
# ---------------------------------------------------------------------------
def load_history_cache():
    files = sorted(glob.glob(os.path.join(HIST_DIR, "*.json")))
    builds = [jload(p) for p in files]
    builds.sort(key=lambda b: b["build"])
    return builds


def curve_users(star_items, curv_tsv):
    """curve json path (lower case) -> {"name|star"} for every curve a current mod uses."""
    path = {}
    if curv_tsv:
        with open(curv_tsv, encoding="utf-8-sig", errors="replace", newline="") as f:
            rd = csv.reader(f, delimiter="\t")
            next(rd, None)
            for r in rd:
                if len(r) > 2 and r[2].lower().endswith(".json"):
                    path[r[1]] = r[2].replace("\\", "/").lower()
    use = collections.defaultdict(set)
    for it in star_items:
        key = f"{it['name']}|{it['star']}"
        t = json.dumps(it["outputs"])
        for c in set(re.findall(r'"curve": "([^"]+)"', t)):
            c = re.sub(r"\s*\[.*$", "", c)
            if c in path:
                use[path[c]].add(key)
    for p, k in RETIRED_CURVES.items():
        use[p].add(k)
    return use


def live_props(tsv_dir, live_dir, fids):
    """OMOD properties from the current Properties export, in the cache's shape
    (no ENCH magnitudes - those are only compared between cached builds)."""
    p = newest(tsv_dir, "OMOD_Export_*_Properties.tsv", live_dir)
    if not p:
        return {}, None
    out = collections.defaultdict(list)
    with open(p, encoding="utf-8-sig", errors="replace", newline="") as f:
        rd = csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)
        for r in rd:
            fid = (r.get("OMOD_FormID") or "").upper()
            if fid not in fids:
                continue
            pn = r.get("PropertyName") or ""
            if pn == "Keywords":
                continue
            v1, v2 = r.get("Value1") or "", r.get("Value2") or ""
            if "[" in v1:
                tgt = v1.split(" ")[0]
                try:
                    num = float(v2)
                except ValueError:
                    num = v2
            else:
                tgt = ""
                try:
                    num = float(v1)
                except ValueError:
                    num = v1
            out[fid].append([pn, tgt, num, []])
    return out, p


def live_curves():
    res = {}
    if not os.path.isdir(CURVE_ROOT):
        return res
    for dp, _dn, fn in os.walk(CURVE_ROOT):
        for f in fn:
            if not f.lower().endswith(".json"):
                continue
            full = os.path.join(dp, f)
            rel = os.path.relpath(full, CURVE_ROOT).replace("\\", "/").lower()
            if not (rel.startswith(("legendarymods/", "cobj/legendary/", "legendary/", "legendaryperk")) or "legendary" in rel):
                continue
            try:
                d = jload(full)
                res[rel] = [[p["x"], p["y"]] for p in d.get("curve", [])]
            except Exception:
                pass
    return res


def prop_events(a_props, b_props, with_mags=True):
    """numeric changes between two normalized property lists -> [(kind, prop, tgt, old, new)]"""
    def keyed(props):
        d = {}
        for pn, tgt, num, mags in props:
            d.setdefault((pn, tgt), (num, mags))
        return d
    A, B = keyed(a_props), keyed(b_props)
    ev = []
    for k in A.keys() & B.keys():
        (n1, m1), (n2, m2) = A[k], B[k]
        if isinstance(n1, (int, float)) and isinstance(n2, (int, float)) and n1 != n2 and n1 != 0 and n2 != 0:
            ev.append(("prop", k[0], k[1], n1, n2))
        if with_mags and m1 and m2 and len(m1) == len(m2) and m1 != m2:
            ev.append(("ench", k[0], k[1], m1, m2))
    return ev


def curve_changed(a, b):
    if a == b:
        return False
    # a pure sign flip (15 -> -15) only moved the sign into the perk; not a player-facing change
    if len(a) == len(b) and all(x1 == x2 and abs(y1) == abs(y2) for (x1, y1), (x2, y2) in zip(a, b)):
        return False
    return True


def ev_text(ev):
    kind = ev[0]
    if kind == "fx":
        return ev[1]
    if kind == "prop":
        _, pn, tgt, a, b = ev
        if pn in PROP_WORDS:
            w, pct = PROP_WORDS[pn]
            f = (lambda v: f"{numfmt(round(v * 100, 2))}%") if pct else (lambda v: f"{numfmt(v)}°")
            return f"{w} changed from {f(a)} to {f(b)}"
        what = AV_WORDS.get(tgt, tgt or pn)
        sgn = lambda v: ("+" if v > 0 else "") + numfmt(v)
        verb = "raised" if abs(b) > abs(a) else "lowered"
        return f"{what} {verb} from {sgn(a)} to {sgn(b)}"
    if kind == "ench":
        _, pn, tgt, a, b = ev
        return f"Effect values changed from {' / '.join(numfmt(x) for x in a)} to {' / '.join(numfmt(x) for x in b)}"
    if kind == "curve":
        _, path, a, b = ev
        ma, mb = max((abs(y) for _x, y in a), default=0), max((abs(y) for _x, y in b), default=0)
        if ma != mb:
            return f"Top value changed from {numfmt(ma)} to {numfmt(mb)}"
        # same top value, reached at a different point (health %, etc.)
        ea, eb = ([x for x, y in c if abs(y) == ma] for c in (a, b))
        if ea and eb and max(ea) != max(eb) and 0 < max(ea) < 1 and 0 < max(eb) < 1:
            return f"Now at its best at {numfmt(round(max(eb) * 100, 1))}%, instead of {numfmt(round(max(ea) * 100, 1))}%"
        return "Values changed"
    return ""


def build_history(mods, cache, users, live, wording, first_seen, channel, live_label):
    """Adds m['history'], m['first'], m['oldNames'].  Returns the list of unmatched overrides."""
    order = [b["build"] for b in cache]
    label = {b["build"]: b["label"] for b in cache}
    over = wording.get("history", {})
    used_over = set()
    curve_ev = collections.defaultdict(list)          # (key, build) -> events
    # monthly-export snapshots carry names (+ sometimes properties) but no curves:
    # compare each snapshot with the last one that has the same kind of data
    with_curves = [b for b in cache if b.get("hasCurves", True)]
    for i in range(1, len(with_curves)):
        a, b = with_curves[i - 1]["curves"], with_curves[i]["curves"]
        for path in set(a) & set(b):
            if curve_changed(a[path], b[path]):
                for k in users.get(path, ()):
                    curve_ev[(k, with_curves[i]["build"])].append(("curve", path, a[path], b[path]))
    newest = cache[-1]
    lcur = live["curves"]
    for path in set(newest["curves"]) & set(lcur):
        if curve_changed(newest["curves"][path], lcur[path]):
            for k in users.get(path, ()):
                curve_ev[(k, "live")].append(("curve", path, newest["curves"][path], lcur[path]))

    with_fx = [b for b in cache if b.get("fx")]
    for m in mods:
        key = f"{m['name']}|{m['star']}"
        fids = m["_fids"]
        names, first = [], None
        events = collections.defaultdict(list)
        prev = {}
        for b in cache:
            here = {f: b["omods"][f] for f in fids if f in b["omods"]}
            if here and first is None:
                first = b["build"]
            nm = next((clean_name(v["name"]) for v in here.values() if clean_name(v["name"])), "")
            if nm:
                names.append((b["build"], nm))
            if not b.get("hasProps", True):
                continue
            # the Dec 2025 - Mar 2026 xEdit exports dropped Float values (V2 empty): an unknown
            # number keeps the last known one instead of hiding the next real change
            for f, v in list(here.items()):
                if f in prev:
                    known = {(p[0], p[1]): p[2] for p in prev[f]["props"] if isinstance(p[2], (int, float))}
                    here[f] = dict(v, props=[[p[0], p[1], p[2] if isinstance(p[2], (int, float)) else known.get((p[0], p[1]), p[2]), p[3]]
                                             for p in v["props"]])
            for f, v in here.items():
                if f in prev:
                    # ENCH magnitudes only exist in the archive builds
                    mags = bool(b.get("hasCurves", True)) and bool(prev[f].get("_full", True))
                    for ev in prop_events(prev[f]["props"], v["props"], with_mags=mags):
                        events[b["build"]].append(ev)
            prev.update({f: dict(v, _full=b.get("hasCurves", True)) for f, v in here.items()})
        for ev_key, evs in curve_ev.items():
            if ev_key[0] == key:
                events[ev_key[1]].extend(evs)
        # current files vs the newest cached build
        live_evs = []
        lp = live["props"]
        for f in fids:
            if f in newest["omods"] and f in lp:
                live_evs += prop_events(newest["omods"][f]["props"], lp[f], with_mags=False)
        live_evs += events.pop("live", [])
        # whole effects (perk chances, new weapon / armour versions, swapped effects): when
        # they show the change, they replace the bare property and top value lines
        fx_ev = [(with_fx[i]["build"], mod_effects.changes(with_fx[i - 1]["fx"], with_fx[i]["fx"], fids))
                 for i in range(1, len(with_fx))]
        if with_fx and with_fx[-1] is newest:
            fx_ev.append(("live", mod_effects.changes(newest["fx"], live.get("fx") or {}, fids)))
        for b, texts in fx_ev:
            if not texts:
                continue
            evs = [("fx", t) for t in texts]
            keep = [e for e in (live_evs if b == "live" else events.get(b, []))
                    if e[0] == "curve" and not ev_text(e).startswith("Top value")]
            if b == "live":
                live_evs = evs + keep
            else:
                events[b] = evs + keep
        # a "change" in the build the mod first appears in (or earlier, on a shared curve) is not history
        if first:
            for b in list(events):
                if b != "live" and b <= first:
                    events.pop(b)
        cur_name = m["name"]
        # the star pages add a label to tell two same-named mods apart: "Satiated (Infestations)"
        base_name = re.sub(r"\s*\([^)]*\)$", "", cur_name)
        last_name = names[-1][1] if names else ""
        renamed_live = bool(last_name) and last_name.lower() not in (cur_name.lower(), base_name.lower())

        hist = []
        # Added / renames
        seq = []
        for b, nm in names:
            if not seq or seq[-1][1].lower() != nm.lower():
                seq.append((b, nm))
        if first is None:
            when = first_seen_label(first_seen, f"added|{key}", live_label, channel)
            hist.append({"b": "live", "when": when, "what": "Added"})
        else:
            hist.append({"b": first, "when": label[first],
                         "what": "Added" if (len(seq) <= 1 and not renamed_live) or not seq else f"Added as {seq[0][1]}"})
            for b, nm in seq[1:]:
                hist.append({"b": b, "when": label[b], "what": f"Renamed {nm}"})
            if renamed_live:
                when = first_seen_label(first_seen, f"rename|{key}|{cur_name}", live_label, channel)
                hist.append({"b": "live", "when": when, "what": f"Renamed {cur_name}"})
        old_names = sorted({nm for _b, nm in seq if nm.lower() not in (cur_name.lower(), base_name.lower())})

        # stat changes, cached builds
        for b in order:
            ok = f"{key}|{b}"
            if ok in over:
                used_over.add(ok)
                for t in as_list(over[ok]):
                    hist.append({"b": b, "when": label[b], "what": t})
            else:
                seen = set()
                for ev in events.get(b, []):
                    t = ev_text(ev)
                    if t and t not in seen:
                        seen.add(t)
                        hist.append({"b": b, "when": label[b], "what": t})
        # stat changes, current files
        ok = f"{key}|live"
        if ok in over:
            used_over.add(ok)
            for t in as_list(over[ok]):
                hist.append({"b": "live", "when": live_label if channel == "pts" else live_label_for(first_seen, ok, live_label), "what": t})
        elif live_evs:
            seen = set()
            for ev in live_evs:
                t = ev_text(ev)
                if t and t not in seen:
                    seen.add(t)
                    sig = f"ev|{key}|{t}"
                    hist.append({"b": "live", "when": first_seen_label(first_seen, sig, live_label, channel), "what": t})
        rank = {b: i for i, b in enumerate(order + ["live"])}
        hist.sort(key=lambda e: rank.get(e["b"], 999))
        m["history"] = hist
        m["first"] = first or "live"
        m["oldNames"] = old_names
    return sorted(set(over) - used_over)


def as_list(v):
    return v if isinstance(v, list) else [v]


def first_seen_label(fs, sig, live_label, channel):
    if channel == "pts":
        return live_label
    if sig not in fs:
        fs[sig] = live_label
    return fs[sig]


def live_label_for(fs, sig, live_label):
    return first_seen_label(fs, "over|" + sig, live_label, "live")


# ---------------------------------------------------------------------------
# Main build
# ---------------------------------------------------------------------------
def committed_json(rel):
    """A dist file as it is on disk, or as last committed when this run cleared dist/
    (the PTS workflow starts from an empty dist/)."""
    d = jload(os.path.join(REPO, rel))
    if d:
        return d
    try:
        r = subprocess.run(["git", "-C", REPO, "show", "HEAD:" + rel.replace(os.sep, "/")],
                           capture_output=True, text=True, encoding="utf-8", timeout=120)
        if r.returncode == 0 and r.stdout.strip():
            return json.loads(r.stdout)
    except Exception:
        pass
    return None


def omod_text(tsv_dir, live_dir, fids):
    """FULL / DESC for a few OMODs from the newest OMOD export (cut mods have no star-page entry)."""
    c = [x for x in glob.glob(os.path.join(tsv_dir, "OMOD_Export_*.tsv")) if "Properties" not in x]
    if not c:
        c = [x for x in glob.glob(os.path.join(live_dir, "OMOD_Export_*.tsv")) if "Properties" not in x]
    if not c:
        return {}
    p = max(c, key=tsv_source.export_key)
    want, out = {f.upper() for f in fids if f}, {}
    with open(p, encoding="utf-8-sig", errors="replace", newline="") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            fid = (r.get("OMOD_FormID") or "").upper()
            if fid in want:
                out[fid] = {"full": (r.get("FULL") or "").strip(), "desc": (r.get("DESC") or "").strip()}
    return out


CUT_TYPES = {"Weapon": "Weapons", "Armor": "Armour", "PowerArmor": "Power Armour",
             "Ranged": "Ranged weapons", "Melee": "Melee weapons"}


def removed_and_cut(mods, channel, dist, tsv_dir, live_tsv, live_label):
    """Mods that have left the game, for the 'Removed and cut content' section at the
    bottom of the page (Duchess, 22 Dec 2026).
      removed - was in the previous live build (or, on the PTS, is on live) and is gone now
      cut     - the site-wide cut test marks its records cut (dist/cut_legendary_mods.json,
                written by build_legendary_mods_json.py earlier in the same run)
    The list carries forward build to build, so a mod stays here after it disappears
    from the files. A mod that comes back drops off by itself."""
    ref = committed_json(os.path.join("dist", "legendary_mod_index.json")) or {}   # live: the previous build; PTS: live now
    ref_mods = ref.get("mods") or []
    carried = [dict(r) for r in (ref.get("removed") or [])]
    if channel == "live" and ref.get("channel") == "pts":
        ref_mods, carried = [], []             # never compare live with a PTS file

    def key(m):
        return (m["star"], m["name"].lower())

    now = {key(m) for m in mods}
    cutd = jload(os.path.join(dist, "cut_legendary_mods.json"), {}) or {}
    cut_keys = {key(c): c for c in cutd.get("items", [])}
    out = {key(r): r for r in carried if key(r) not in now}
    gone_in = "PTS" if channel == "pts" else live_label
    for m in ref_mods:
        k = key(m)
        if k in now or k in out:
            continue
        r = dict(m)
        r["status"] = "cut" if k in cut_keys else "removed"
        r["removedIn"] = gone_in
        r["history"] = list(m.get("history") or []) + [{
            "b": "live", "when": gone_in,
            "what": ("Marked as cut content in the game files" if r["status"] == "cut"
                     else "Removed from the game")}]
        out[k] = r
    # cut in the files but never on this page (no mod box anyone could get)
    missing = [c for k, c in cut_keys.items() if k not in now and k not in out]
    text = omod_text(tsv_dir, live_tsv, [c.get("formid") for c in missing])
    for c in missing:
        t = text.get((c.get("formid") or "").upper(), {})
        slug = re.sub(r"[^a-z0-9]+", "-", c["name"].lower()).strip("-")
        out[key(c)] = {"id": f"{c['star']}-{slug}", "name": c["name"], "star": c["star"],
                       "applies": [CUT_TYPES.get(x, x) for x in (c.get("types") or [])],
                       "desc": [{"to": [], "text": t.get("desc") or "No description in the game files"}],
                       "status": "cut", "removedIn": None, "neverReleased": True,
                       "history": [{"b": "live", "when": "Game files",
                                    "what": "Found in the game files as cut content - never released"}]}
    for k, r in out.items():
        if k in cut_keys:
            r["status"] = "cut"
    return sorted(out.values(), key=lambda m: (m["star"], re.sub(r"[^a-z0-9]", "", m["name"].lower())))


def fill_murmrgh(dist, mods):
    """Effect text on Murmrgh's list (dist/murmrgh_legendary_mods.json, built just before
    this): every mod gets this page's wording, which is checked against the game files.
    The old curated text went stale (Duchess, 26 Dec 2026); it only stays for a mod this
    page doesn't have."""
    path = os.path.join(dist, "murmrgh_legendary_mods.json")
    data = jload(path, None)
    if not data:
        return [], []
    by_key = {(m["star"], m["name"].lower()): m for m in mods}
    changed, missing = [], []
    for g in data["groups"]:
        for x in g["mods"]:
            m = by_key.get((x["star"], x["name"].lower()))
            desc = [d for d in (m or {}).get("desc", []) if d["text"]]
            if not desc:
                missing.append(x["name"])
                continue
            text = "\n".join((" and ".join(d["to"]) + ": " if len(desc) > 1 and d["to"] else "") + d["text"] for d in desc)
            text = text.replace(" (see Values)", "")      # that table is only on the Mod Index
            if x.get("effect") != text:
                x["effect"] = text
                changed.append(x["name"])
    if changed:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    return changed, missing


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--pts", action="store_true", help="read tsv/pts + dist/pts, write dist/pts")
    ap.add_argument("--pts-in-place", action="store_true",
                    help="PTS workflow: the PTS exports are already normalised into tsv/ and the build "
                         "writes dist/ (moved to dist/pts/ later) - label dates 'PTS', no first-seen writes")
    a = ap.parse_args()
    pts = a.pts or os.environ.get("DFBNB_CHANNEL", "").lower() == "pts"
    channel = "pts" if (pts or a.pts_in_place) else "live"
    dist = os.path.join(REPO, "dist", "pts" if pts else "")
    live_tsv = os.path.join(REPO, "tsv")
    tsv_dir = os.path.join(live_tsv, "pts") if pts else live_tsv

    star_items, shared = [], {}
    for s in (1, 2, 3, 4):
        d = jload(os.path.join(dist, "legendary_star_pages", f"{s}-star.json"))
        if not d:
            sys.exit(f"{TAG} FATAL: no {s}-star.json in {dist} - run build_legendary_star_pages_json.py first")
        shared = d.get("shared") or shared
        star_items += d["items"]
    scrip = [(p["x"], p["y"]) for p in (shared.get("scripCurve") or [])]

    def scrip_at(star):
        for x, y in scrip:
            if x == star:
                return y
        return None

    uwa = jload(os.path.join(dist, "unique_weapons_armour", "unique_weapons_armour.json")) or \
        jload(os.path.join(REPO, "dist", "unique_weapons_armour", "unique_weapons_armour.json")) or {"items": []}
    on_unique = collections.defaultdict(set)
    for u in uwa.get("items", []):
        if u.get("isCut"):
            continue
        for se in u.get("starEffects") or []:
            on_unique[str(se.get("formId", "")).upper()].add(u["name"])

    wording = jload(WORDING, {}) or {}
    avlim = newest(tsv_dir, "AVLIM_Export_*.tsv", live_tsv)
    if not avlim:
        log("WARN no AVLIM_Export (stat limits): the per-piece Values tables are missing")
    curve_file = {}
    cf = newest(tsv_dir, "CURV_Export_*_CURV.tsv", live_tsv)
    if cf:
        with open(cf, encoding="utf-8-sig", errors="replace", newline="") as f:
            for r in csv.reader(f, delimiter="\t"):
                if len(r) > 2 and r[2].lower().endswith(".json"):
                    curve_file[r[1]] = r[2].replace("\\", "/").lower()

    def curve_points(edid):
        d = jload(os.path.join(CURVE_ROOT, curve_file.get(edid, "-")))
        return [(p["x"], p["y"]) for p in d["curve"]] if d else None

    gamedata = legendary_mod_values.game(avlim, newest(tsv_dir, "SPEL_Export_*_EFFECTS.tsv", live_tsv), curve_points,
                                        newest(tsv_dir, "GLOB_Export_*.tsv", live_tsv))
    codes = wording.get("codes", {})
    descs = wording.get("desc", {})
    notes = wording.get("creatureNotes", {})
    hide_npcs = set(wording.get("hideNpcs", []))
    creatures, kywd_file = load_creatures(tsv_dir, live_tsv)

    mods, warnings = [], []
    all_fids = set()
    for it in star_items:
        t = json.dumps(it["outputs"]) + json.dumps(it.get("technical", {}))
        fids = sorted(set(re.findall(r"\[OMOD:([0-9A-F]{8})\]", t)))
        all_fids |= set(fids)
        key = f"{it['star']}|{it['name']}"
        # What it does
        pool = number_pool(it)
        pct_pool = number_pool(it, percents=True)
        desc = []
        src = "game"
        if key in descs:
            # one wording, or several (a list of lists) when PTS / a patch changes the mod:
            # the first one whose numbers all match the current files is used
            entries = descs[key]
            variants = entries if entries and isinstance(entries[0], list) else [entries]
            bad = []
            for v in variants:
                # numbers read straight from the ESM (records the exports don't carry, e.g. an
                # actor value's default) are listed with their source in "evidence"
                vpool, vpct = set(pool), set(pct_pool)
                # totals worked out from the files (pieces added up, stat limits)
                for t in legendary_mod_values.tables(it, None, {}, gamedata):
                    for x in NUM_RE.findall(" ".join([t["cap"]] + [c for row in t["rows"] for c in row[1:]])):
                        vpool.add(round(abs(float(x.replace(",", ""))), 3))
                        vpct.add(round(abs(float(x.replace(",", ""))), 3))
                for e in v:
                    for n in (e.get("evidence") or {}).get("numbers", []):
                        vpool.add(round(float(n), 3))
                        vpct.add(round(float(n), 3))
                b = [n for e in v for n in check_numbers(e["text"], vpool, vpct)]
                if not b:
                    desc = [{"to": e.get("to", []), "text": e["text"]} for e in v]
                    src = "written"
                    break
                bad += b
            if not desc:
                warnings.append(f"{key}: wording numbers not in the current files: {', '.join(sorted(set(bad)))} - showing the game text")
        if not desc:
            desc = [{"to": g["appliesTo"], "text": g.get("headline") or it.get("headline", "")} for g in it["outputs"]]
            if key not in descs:
                warnings.append(f"{key}: no written wording yet - showing the game text")
        if src == "written":
            said = {t for d in desc for t in d["to"]}
            miss = [t for g in it["outputs"] for t in g["appliesTo"] if said and t not in said]
            if len(it["outputs"]) > 1 and not said and len({g.get("headline") for g in it["outputs"]}) > 1 \
                    and any("eapon" in t for t in it["appliesTo"]) and any("rmour" in t for t in it["appliesTo"]):
                miss = it["appliesTo"]
            if miss:
                warnings.append(f"{key}: the wording doesn't say what it does on {', '.join(dict.fromkeys(miss))}")
        # crafting / attach
        cr = it.get("crafting") or {}
        box = cr.get("box") or {}
        comps = [{"name": c["name"], "qty": int(round(c["qty"]))} for c in box.get("components", [])]
        att = collections.OrderedDict()
        for x in cr.get("attach", []):
            bench = x["workbench"]
            if bench in att:
                continue
            cost = []
            for c in x["cost"]:
                q = c["qty"]
                if c.get("curve") == "COBJ_Legendary_Attach_Scrip":
                    y = scrip_at(it["star"])
                    if y is not None:
                        q = y
                cost.append({"name": c["name"], "qty": int(round(q))})
            att[bench] = {"bench": bench, "to": x.get("appliesTo", []), "cost": cost}
        # creatures
        # the same curve holds the unique-item price at x = star x 10 (500 / 1,000)
        uniq_scrip = scrip_at(it["star"] * 10)
        cre, cnotes = None, []
        if it["star"] == 1 and it["name"] in creatures:
            cre = {}
            for side, v in creatures[it["name"]].items():
                races_l = [r.lower() for r in v["races"]]
                extra = []
                if it["name"] not in hide_npcs:
                    for n in v["npcs"]:
                        if DROP_NPC.search(n) or any(r in n.lower() for r in races_l if len(r) > 3):
                            continue
                        extra.append(n)
                cre[side] = {"races": v["races"], "extra": sorted(set(extra))}
            cnotes = notes.get(it["name"], [])
        ab = codes.get(key) or {}
        mods.append({
            "id": it["id"], "name": it["name"], "star": it["star"], "applies": it["appliesTo"],
            "desc": desc, "descSource": src,
            "values": legendary_mod_values.tables(it, desc if src == "written" else None, wording.get("valueLabels", {}), gamedata),
            "abbr": {"codes": ab.get("codes", []), "note": ab.get("note", "")},
            "guide": (wording.get("guides") or {}).get(f"{it['star']}|{it['name']}"),   # its own page, if it has one
            "creatures": cre, "creatureNotes": cnotes,
            "craft": {"bench": box.get("workbench", ""), "comps": comps},
            "attach": list(att.values()),
            "attachUnique": int(round(uniq_scrip)) if uniq_scrip and uniq_scrip < 99999 else None,
            "uniques": sorted(set().union(*[on_unique.get(f, set()) for f in fids])) if fids else [],
            "_fids": fids,
        })

    # history
    cache = load_history_cache()
    if not cache:
        sys.exit(f"{TAG} FATAL: no data/legendary_mod_history/*.json")
    curv = newest(tsv_dir, "CURV_Export_*_CURV.tsv", live_tsv)
    users = curve_users(star_items, curv)
    lp, lp_file = live_props(tsv_dir, live_tsv, all_fids)
    live_date = tsv_source.export_date(lp_file) if lp_file else datetime.date.today()
    live_label = "PTS" if channel == "pts" else month_label(live_date)
    # Every new patch month (live only) the current files are saved as one more History
    # snapshot (data/legendary_mod_history/<YYYY-MM>.json, committed by the patch workflow),
    # so a later patch is compared with this one and each change keeps its own month.
    # The curves come from data/curvetables/json, which the patch exports refresh from
    # the game's Startup.ba2 every live patch (extract_curvetables.py).
    lcurves = live_curves()
    live_key = live_date.strftime("%Y-%m")
    fx = mod_effects.facts(star_items)
    if channel == "live" and lp and live_key > cache[-1]["build"]:
        names = {}
        for it in star_items:
            for f in re.findall(r"\[OMOD:([0-9A-F]{8})\]", json.dumps(it["outputs"]) + json.dumps(it.get("technical", {}))):
                names.setdefault(f, re.sub(r"\s*\([^)]*\)$", "", it["name"]))
        snap = {"build": live_key, "buildDate": live_date.isoformat(), "label": live_label,
                "note": f"saved automatically from the {live_label} exports + data/curvetables/json",
                "hasProps": True, "hasCurves": bool(lcurves),
                "omods": {f: {"edid": "", "name": names.get(f, ""), "desc": "",
                              "props": sorted(lp.get(f, []), key=lambda x: json.dumps(x))} for f in sorted(all_fids)},
                "curves": dict(sorted(lcurves.items())), "fx": fx}
        with open(os.path.join(HIST_DIR, f"{live_key}.json"), "w", encoding="utf-8", newline="\n") as f:
            json.dump(snap, f, ensure_ascii=False, indent=0)
        log(f"saved History snapshot data/legendary_mod_history/{live_key}.json")
        cache.append(snap)
    first_seen = jload(FIRST_SEEN, {}) or {}
    unmatched = build_history(mods, cache, users, {"props": lp, "curves": lcurves, "fx": fx}, wording,
                              first_seen, channel, live_label)
    for u in unmatched:
        warnings.append(f"history wording '{u}' matched no mod/build")

    for m in mods:
        m.pop("_fids", None)
    mods.sort(key=lambda m: (re.sub(r"[^a-z0-9]", "", m["name"].lower()), m["star"]))
    removed = removed_and_cut(mods, channel, dist, tsv_dir, live_tsv, live_label)
    out = {
        "version": 1,
        "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "channel": channel,
        "count": len(mods),
        "builds": [{"key": b["build"], "label": b["label"]} for b in cache] + [{"key": "live", "label": live_label}],
        "sources": {"kywd": kywd_file, "omodProps": os.path.basename(lp_file) if lp_file else None,
                    "curv": os.path.basename(curv) if curv else None},
        "mods": mods,
        "removed": removed,
    }
    os.makedirs(dist, exist_ok=True)
    op = os.path.join(dist, "legendary_mod_index.json")
    with open(op, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
        f.write("\n")
    changed, missing = fill_murmrgh(dist, mods)
    log(f"Murmrgh's list: {len(changed)} effects set from this page's wording")
    if missing:
        warnings.append("Murmrgh's list: no wording here for " + ", ".join(missing))
    if channel == "live":
        with open(FIRST_SEEN, "w", encoding="utf-8", newline="\n") as f:
            json.dump(dict(sorted(first_seen.items())), f, ensure_ascii=False, indent=1)
            f.write("\n")
    written = sum(1 for m in mods if m["descSource"] == "written")
    log(f"{channel}: {len(mods)} mods ({written} with written wording) -> {os.path.relpath(op, REPO)}")
    log("removed / cut section: " + (", ".join(f"{r['name']} {r['star']} star ({r['status']})" for r in removed) or "none"))
    for w in warnings:
        log("WARN", w)


if __name__ == "__main__":
    main()
