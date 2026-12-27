#!/usr/bin/env python3
"""
build_boss_stats_json.py — Boss Stats pages (Infestations / Daily Ops / Head Hunts)

Builds the data behind three flat written-guide pages on buffsnbrew.com:

  /df/infestations/infestation-boss-stats/          -> dist/boss_stats/infestations.json
  /df/daily-ops/daily-ops-boss-stats/                -> dist/boss_stats/daily_ops.json
  /df/bounty-hunting/head-hunts/head-hunt-groups/    -> dist/boss_stats/head_hunts.json
  /df/bounty-hunting/head-hunts/skyline-valley-head-hunt-boss-stats/
                                                      -> dist/boss_stats/head_hunts_skyline.json
  /df/hideouts/<hideout>/boss-stats/                -> dist/boss_stats/hideouts.json (PTS only for now)
                                                        (page title: Head Hunt Boss Stats)

Every page has the same layout, rendered by df-bnb-boss-stats.js:
  Boss Profiles · Boss Mutations · Boss Mechanics · Health Comparison ·
  Damage Comparison · Support Creatures · NPCs

EVERYTHING NUMERIC IS READ FROM THE TSV EXPORTS so the pages follow each patch
and PTS build without a code change:

  NPC_Export_*.tsv          name, race, level-range globals (AJNG / AJXG), template
  NPC_Export_*_PRPS.tsv     Health / resistance / speed properties and their curves
  NPC_Export_*_Refs.tsv     template usage, LVLN role lists (Boss / Helper / mob),
                            WAVE membership (Head Hunt gang members)
  GLOB_Export_*.tsv         Renorm_MinLVL_* / Renorm_MaxLVL_* level-range values
  CURV_Export_*_POINTS.tsv  health / armour / damage curve tables (value at a level)
  WEAP_Export_*_DNAM.tsv    boss weapon name, ammo, range, damage curve
  LVLI_Export_*_Entries.tsv boss grenade lists
  FLST_Export_*_Entries.tsv mutation pools, faction lists, Daily Ops enemy families
  SPEL_Export_*_HEADER.tsv  mutation names + one-line descriptions
  KYWD_Export_*.tsv         Daily Ops enemy-family names
  BPTD_Export_*.tsv         body part data per race: limb health %, damage
                            multiplier (weak spot), cripple actor value
  dist/bounty-hunting/head_hunt_bosses.json   Head Hunt groups, weapons, abilities
                                              (built by build_head_hunt_bosses_json.py)

What is NOT in any export is kept small and explicit below (MUTATION_DETAIL,
MECHANICS_NOTES, page intros). Those are words, never numbers.

Usage:
  python src/build_boss_stats_json.py          # live  -> dist/boss_stats/
  python src/build_boss_stats_json.py --pts    # PTS twin: tsv/pts/ (falls back to
                                               # live per record type) -> dist/pts/boss_stats/

In dfbnb-pts-build.yml the tsv/pts exports are normalised into tsv/ and the
whole dist/ tree is relocated to dist/pts/ afterwards, so that workflow runs the
plain (non --pts) form with DFBNB_PTS_LABEL=1 (labels the output as PTS without
changing where it is written).
"""

from __future__ import annotations

import csv
import json
import os
import re
import sys
from bisect import bisect_left
from datetime import datetime, timezone
from pathlib import Path

import tsv_source
import boss_mechanics
import drifter_fight

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
CHANNEL = tsv_source.channel_of()
PTS = CHANNEL == "pts"
OUT_DIR = ROOT / "dist" / ("pts/boss_stats" if PTS else "boss_stats")
# dfbnb-pts-build.yml normalises tsv/pts into tsv/ and relocates dist/ -> dist/pts/
# afterwards, so it runs the plain form; DFBNB_PTS_LABEL=1 still stamps the
# output as PTS so the page shows its PTS banner.
PTS_LABEL = PTS or os.environ.get("DFBNB_PTS_LABEL", "").strip() == "1"

USED: dict[str, str] = {}          # record type -> file actually read (stamped into output)


# ─────────────────────────────────────────────────────────────────────────────
# TSV access
# ─────────────────────────────────────────────────────────────────────────────

def pick(label: str, pattern: str, exclude=None, required=True):
    """Newest export on this channel; PTS falls back to the live export per type
    (a PTS page showing live data is merely behind — never the other way round)."""
    hit = None
    if PTS:
        hit = tsv_source.newest(pattern, channel="pts", exclude=exclude, required=False)
    if not hit:
        hit = tsv_source.newest(pattern, channel="live", exclude=exclude, required=required)
    if hit:
        USED[label] = os.path.relpath(hit, ROOT).replace("\\", "/")
    return hit


def read_rows(path, keep=None):
    """List of dicts. `keep` limits the columns held in memory (GLOB is ~35MB)."""
    if not path:
        return []
    for enc in ("utf-8-sig", "cp1252"):
        try:
            with open(path, newline="", encoding=enc) as fh:
                rd = csv.reader(fh, delimiter="\t")
                head = next(rd)
                idx = [(i, h) for i, h in enumerate(head) if keep is None or h in keep]
                out = []
                for row in rd:
                    out.append({h: (row[i] if i < len(row) else "") for i, h in idx})
                return out
        except UnicodeDecodeError:
            continue
    raise RuntimeError(f"Could not decode {path}")


def fnum(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def clean_edid(ref: str) -> str:
    """'CT_Foo [CURV:0076E9BB]' / 'Foo "Bar" [AMMO:..]' -> 'CT_Foo'."""
    return (ref or "").split(" ", 1)[0].strip()


def quoted_name(ref: str) -> str:
    m = re.search(r'"([^"]+)"', ref or "")
    return m.group(1) if m else ""


# ─────────────────────────────────────────────────────────────────────────────
# Game data model
# ─────────────────────────────────────────────────────────────────────────────


def condense_names(names: list[str]) -> str:
    """Name for an actor that borrows from a leveled list of named Enc records.

    Two or three read fine slash-joined ("Fanatic Crusher / Fanatic Pistoleer /
    ..."), but the Slasher mobs draw from nine. When every name opens with the
    same two-or-more-word phrase, that phrase IS the creature and the rest is the
    variant, so use it ("Pint-Sized Phantom Sadist", "... Freak" -> "Pint-Sized
    Phantom"). The two-word floor leaves the existing joins alone: the Fanatics
    share only "Fanatic".
    """
    if len(names) < 2:
        return " / ".join(names)
    words = [n.split() for n in names]
    common = []
    for parts in zip(*words):
        if len(set(parts)) != 1:
            break
        common.append(parts[0])
    if 2 <= len(common) < min(len(w) for w in words):
        return " ".join(common)
    return " / ".join(names)


class Game:
    def __init__(self):
        print(f"[Boss Stats] channel={CHANNEL}")
        self.npc = {r["EDID"]: r for r in read_rows(
            pick("NPC", "NPC_Export_*.tsv", exclude=("PRPS", "Refs")))}
        self.prps: dict[str, dict[str, dict]] = {}
        for r in read_rows(pick("NPC_PRPS", "NPC_Export_*_PRPS.tsv")):
            self.prps.setdefault(r["NPC_EDID"], {})[r["ActorValue_EDID"]] = r
        # refs_to[X] = [(RefBy_EDID, sig)] ; refs_by[Y] = [(X, sig)] i.e. what Y references
        self.refs_to: dict[str, list] = {}
        self.refs_by: dict[str, list] = {}
        for r in read_rows(pick("NPC_Refs", "NPC_Export_*_Refs.tsv")):
            self.refs_to.setdefault(r["NPC_EDID"], []).append((r["RefBy_EDID"], r["RefBy_Signature"]))
            self.refs_by.setdefault(r["RefBy_EDID"], []).append((r["NPC_EDID"], r["RefBy_Signature"]))
        self.glob = {r["EDID"]: fnum(r["FLTV"]) for r in read_rows(
            pick("GLOB", "GLOB_Export_*.tsv"), keep={"EDID", "FLTV"})}
        self.curves: dict[str, list] = {}
        for r in read_rows(pick("CURV_POINTS", "CURV_Export_*_POINTS.tsv"),
                           keep={"EDID", "X", "Y"}):
            self.curves.setdefault(r["EDID"], []).append((fnum(r["X"]), fnum(r["Y"])))
        for k in self.curves:
            self.curves[k].sort()
        self.weap = {r["WEAP_EDID"]: r for r in read_rows(pick("WEAP_DNAM", "WEAP_Export_*_DNAM.tsv"))}
        self.lvli: dict[str, list] = {}
        for r in read_rows(pick("LVLI_Entries", "LVLI_Export_*_LVLI_Entries.tsv"),
                           keep={"LVLI_EDID", "LVLO_Reference"}):
            self.lvli.setdefault(r["LVLI_EDID"], []).append(r["LVLO_Reference"])
        self.flst: dict[str, list] = {}
        for r in read_rows(pick("FLST_Entries", "FLST_Export_*_Entries.tsv")):
            self.flst.setdefault(r["FLST_EDID"], []).append(r)
        for k in self.flst:
            self.flst[k].sort(key=lambda e: int(fnum(e.get("EntryIndex"), 0)))
        self.spel = {r["SPEL_EDID"]: r for r in read_rows(pick("SPEL_HEADER", "SPEL_Export_*_HEADER.tsv"))}
        self.kywd = {r.get("EDID", ""): r for r in read_rows(
            pick("KYWD", "KYWD_Export_*.tsv", exclude="Refs", required=False))}
        # Body part data, keyed by every race that uses it (RefBy_RACE_EDIDs is
        # " | "-joined: HumanBodyPartData serves HumanRace, GhoulRace, ...).
        self.bptd: dict[str, list] = {}
        for r in read_rows(pick("BPTD", "BPTD_Export_*.tsv", required=False)):
            for race in (r.get("RefBy_RACE_EDIDs") or "").split("|"):
                race = race.strip()
                if race:
                    self.bptd.setdefault(race, []).append(r)
        for k in self.bptd:
            self.bptd[k].sort(key=lambda e: int(fnum(e.get("PartIndex"), 0)))
        print(f"  NPC {len(self.npc)} · PRPS {len(self.prps)} · curves {len(self.curves)} · "
              f"WEAP {len(self.weap)} · FLST {len(self.flst)} · SPEL {len(self.spel)}")

    # ── curves ────────────────────────────────────────────────────────────
    def curve_at(self, name: str, x: float):
        pts = self.curves.get(name)
        if not pts:
            return None
        xs = [p[0] for p in pts]
        if x <= xs[0]:
            return pts[0][1]
        if x >= xs[-1]:
            return pts[-1][1]
        i = bisect_left(xs, x)
        (x0, y0), (x1, y1) = pts[i - 1], pts[i]
        if x1 == x0:
            return y1
        return y0 + (y1 - y0) * (x - x0) / (x1 - x0)

    # ── NPC helpers ───────────────────────────────────────────────────────
    def templates_of(self, edid: str) -> list[str]:
        """NPC templates this actor pulls from (Stats / Faction / SpellList ...)."""
        return [x for x, sig in self.refs_by.get(edid, []) if sig == "NPC_" and x in self.npc]

    def lists_containing(self, edid: str, sig: str) -> list[str]:
        return [x for x, s in self.refs_to.get(edid, []) if s == sig]

    def members_of(self, list_edid: str, sig: str) -> list[str]:
        return [x for x, s in self.refs_by.get(list_edid, []) if s == sig]

    def stats_source(self, edid: str) -> str:
        """The record whose PRPS actually drives the actor's stats: an attached
        '*Template_Stats*' template when there is one, else the actor itself,
        else the first NPC in its TPLT chain that carries PRPS."""
        for t in self.templates_of(edid):
            if "Template_Stats" in t:
                return t
        seen, cur = set(), edid
        while cur and cur not in seen:
            seen.add(cur)
            if cur in self.prps and "Health" in self.prps[cur]:
                return cur
            cur = (self.npc.get(cur) or {}).get("TPLT_EDID", "")
        return edid

    def level_range(self, edid: str):
        r = self.npc.get(edid) or {}
        lo = self.glob.get(r.get("AJNG_EDID", ""))
        hi = self.glob.get(r.get("AJXG_EDID", ""))
        if lo is None or hi is None:
            base = fnum(r.get("ACBS_Level"), 0)
            if base >= 1:
                lo = lo if lo is not None else base
                hi = hi if hi is not None else base
        if lo is None or hi is None:
            return None, None
        lo, hi = int(round(lo)), int(round(hi))
        return (min(lo, hi), max(lo, hi))

    def av(self, src: str, av: str, level):
        p = (self.prps.get(src) or {}).get(av)
        if not p:
            return None, ""
        curve = p.get("CurveTable_EDID", "")
        if curve:
            v = self.curve_at(curve, level) if level is not None else None
            return (round(v) if v is not None else None), curve
        return fnum(p.get("Value")), ""

    def display_name(self, edid: str, depth: int = 0) -> str:
        r = self.npc.get(edid) or {}
        if r.get("FULL"):
            return r["FULL"]
        # Unnamed leveled actor: borrow the name of the named Enc record(s) its
        # TPLT leveled list holds, else walk TPLT, else humanise the EDID.
        # The leveled list can sit more than one TPLT hop away -- the Slasher mobs
        # go actor -> SDOW_LvlSlasherFan -> SDOW_LCharSlasherFan -- so check at
        # every hop where the chain leaves the NPC table, not only the first. Left
        # unchecked these fell through to humanise(edid) and shipped as
        # "HTO Lvl Slasher Shadow Flamer".
        seen, cur = set(), r.get("TPLT_EDID", "")
        while cur and cur not in seen:
            seen.add(cur)
            if cur not in self.npc:
                names = sorted({(self.npc.get(m) or {}).get("FULL", "")
                                for m in self.members_of(cur, "LVLN")} - {""})
                if names:
                    return condense_names(names)
                break
            if self.npc[cur].get("FULL") and "Template" not in self.npc[cur]["FULL"]:
                return self.npc[cur]["FULL"]
            cur = self.npc[cur].get("TPLT_EDID", "")
        # Last resort before giving up and humanising the EDID: the named record
        # can be a plain NPC_ reference rather than anything in the TPLT chain.
        # SDOW_HTO_LvlSlasherShadow_Melee carries no FULL and its TPLT chain ends
        # at a leveled list, but it references SDOW_EncSlasherFan06 ("Pint-Sized
        # Phantom Vandal") directly. Only reached where the name would otherwise
        # have shipped as "HTO Lvl Slasher Shadow Melee".
        # Keep unnamed references in: they are the hop the recursion below needs.
        # Only records whose FULL says "Template" are the infestation role
        # templates, and those never name anything.
        refs = [t for t in self.templates_of(edid)
                if "Template" not in ((self.npc.get(t) or {}).get("FULL", ""))]
        direct = sorted({(self.npc.get(t) or {}).get("FULL", "") for t in refs} - {""})
        if direct:
            return condense_names(direct)
        # Nothing named at this hop. An unnamed intermediate can still lead to the
        # named records through ITS leveled list -- the Rifle mob is the one
        # Slasher variant with no Enc record of its own, and only reaches the
        # family name via SDOW_LvlSlasherFan -> SDOW_LCharSlasherFan. Direct names
        # are preferred above so a mob that has its own never gets averaged into
        # the family name.
        if depth < 3:
            via = sorted({nm for t in refs
                          for nm in [self.display_name(t, depth + 1)]
                          if nm and nm != humanise(t)})
            if via:
                return condense_names(via)
        # Genuinely unnamed in the game files -- SDOW_HTO_LvlSlasherShadow_Rifle
        # is the one Slasher variant with no Enc record of its own, and its chain
        # crosses an LVLN-to-LVLN hop the NPC reference export does not record. At
        # least drop the plumbing so the row reads "Slasher Shadow Rifle" rather
        # than "HTO Lvl Slasher Shadow Rifle"; the row already carries the faction
        # and the loadout beside it.
        return humanise(re.sub(rf"^{_HTO}Lvl", "", edid))

    def npc_stats(self, edid: str, extra_levels=()):
        """Profile block for one actor — every number from PRPS + CURV + GLOB."""
        r = self.npc.get(edid) or {}
        lo, hi = self.level_range(edid)
        src = self.stats_source(edid)
        hp_lo, curve = self.av(src, "Health", lo)
        hp_hi, _ = self.av(src, "Health", hi)
        out = {
            "edid": edid,
            "formId": r.get("FormID", ""),
            "name": self.display_name(edid),
            "race": (r.get("RNAM_EDID", "") or "").replace("Race", "").strip(),
            "levelMin": lo, "levelMax": hi,
            "hpMin": hp_lo, "hpMax": hp_hi,
            "healthCurve": curve,
            "statsFrom": src if src != edid else "",
        }
        res = {}
        for key, label in (("DamageResist", "DR"), ("EnergyResist", "ER"), ("FireResist", "Fire"),
                           ("FrostResist", "Cryo"), ("PoisonResist", "Poison"),
                           ("RadResistExposure", "Rad")):
            v, _c = self.av(src, key, hi)
            if v is not None:
                res[label] = v
        if res:
            out["resist"] = res
        spd, _ = self.av(src, "SpeedMult", hi)
        if spd:
            out["speedMult"] = spd
        er, _ = self.av(src, "EpicRankAV", hi)
        if er:
            out["epicRank"] = er
        return out

    # ── weapons ───────────────────────────────────────────────────────────
    def weapon(self, wedid: str, lo, hi):
        w = self.weap.get(wedid)
        if not w:
            return None
        curve = clean_edid(w.get("CVT0_DamageCurve", ""))
        base = fnum(w.get("DNAM_BaseDamage"))
        # Typed damage (DAMA) with a level curve: Tesla rifles (energy), flamers
        # (fire) have no base damage or main curve, only these.
        dama = [c for _t, c in re.findall(r"(\w+):\d+:(\w+)", w.get("DAMA_DamageTypes", "") or "") if c in self.curves]
        if curve and curve in self.curves:
            dmin = self.curve_at(curve, lo) if lo is not None else None
            dmax = self.curve_at(curve, hi) if hi is not None else None
        elif not base and dama and lo is not None and hi is not None:
            dmin = sum(self.curve_at(c, lo) for c in dama)
            dmax = sum(self.curve_at(c, hi) for c in dama)
        else:
            dmin = dmax = base or None
        ammo = quoted_name(w.get("DNAM_Ammo", "")) or ""
        name = (w.get("WEAP_FULL") or "").strip() or humanise(wedid)
        return {
            "edid": wedid,
            "name": name,
            "ammo": ammo,
            "range": round(fnum(w.get("DNAM_MaxRange"))),
            "type": w.get("DNAM_WeaponType", ""),
            "damageMin": round(dmin) if dmin else None,
            "damageMax": round(dmax) if dmax else None,
            "damageCurve": curve,
        }

    # ── body parts (weak spot + limb health) ──────────────────────────────
    def race_of(self, edid: str) -> str:
        """RNAM of the actor, else the first record up its TPLT chain that has one."""
        seen, cur = set(), edid
        while cur and cur not in seen and cur in self.npc:
            seen.add(cur)
            race = (self.npc[cur].get("RNAM_EDID") or "").strip()
            if race:
                return clean_edid(race)
            cur = self.npc[cur].get("TPLT_EDID", "")
        return ""

    def body_parts(self, edid: str, hp_lo, hp_hi):
        """Limb table + weak spot from the race's BPTD.

        Limb health = BPND Health Percent x the actor's max health. Parts are
        grouped by the condition actor value they damage (a foot hit counts
        toward that leg), and the limb's share is the largest part in the group.
        The weak spot is whichever limb takes the highest damage multiplier above
        x1 -- if none does, the boss has no weak spot."""
        race = self.race_of(edid)
        rows = self.bptd.get(race) or []
        if not rows:
            return None
        groups: dict[str, dict] = {}
        for r in rows:
            pct = fnum(r.get("HealthPercent"))
            av = (r.get("ActorValue_EDID") or "").strip()
            # A hard-coded actor value has no record, so no EDID. Only matters for a part
            # that does something when it breaks (The Drifter's NOMAD System).
            if not av and "On Cripple" in (r.get("Flags") or ""):
                av = (r.get("BPTN_PartName") or "").strip()
            if not av or pct <= 0:
                continue
            av_full = (r.get("ActorValue_FULL") or "").strip()
            part = part_name(r.get("BPTN_PartName") or "")
            label = av_full if av_full in LIMB_ORDER else part
            g = groups.setdefault(av, {"label": label, "parts": []})
            g["parts"].append({"part": part, "pct": pct, "mult": fnum(r.get("DamageMult"), 1.0),
                               "severable": "Severable" in (r.get("Flags") or "")})
        limbs = []
        for av, g in groups.items():
            main = max(g["parts"], key=lambda x: (x["pct"], x["part"] == g["label"]))
            pct = main["pct"]
            limbs.append({
                "name": g["label"],
                "pct": round(pct, 2),
                "mult": round(main["mult"], 3),
                "hpMin": round(hp_lo * pct / 100) if hp_lo else None,
                "hpMax": round(hp_hi * pct / 100) if hp_hi else None,
                "severable": any(x["severable"] for x in g["parts"]),
                "alsoHitVia": sorted({x["part"] for x in g["parts"]} - {main["part"], g["label"]}),
            })
        limbs.sort(key=lambda l: (LIMB_ORDER.index(l["name"]) if l["name"] in LIMB_ORDER else 99, l["name"]))
        limbs = merge_limb_pairs(limbs)
        best = max((l["mult"] for l in limbs), default=1.0)
        if best > 1:
            weak = [l for l in limbs if l["mult"] == best]
            weak_text = " / ".join(l["name"].replace(" (each)", "") for l in weak) + f" — takes {best:g}× damage"
        else:
            weak_text = "None — no body part takes bonus damage"
        for l in limbs:
            l["weakSpot"] = best > 1 and l["mult"] == best
        return {"race": race, "bodyPartData": rows[0].get("BPTD_EDID", ""),
                "weakSpot": weak_text, "limbs": limbs}


def part_name(raw: str) -> str:
    """'RaiderLeftFoot' / 'LeftFoot' -> 'Left Foot'."""
    s = re.sub(r"^Raider", "", raw.strip())
    s = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s)
    return re.sub(r"\s+", " ", s).strip()


LIMB_ORDER = ["Head", "Torso", "Left Arm", "Right Arm", "Left Leg", "Right Leg"]


def merge_limb_pairs(limbs: list[dict]) -> list[dict]:
    """'Left Leg' + 'Right Leg' with identical numbers -> one 'Legs (each)' row."""
    by = {l["name"]: l for l in limbs}
    out, used = [], set()
    for l in limbs:
        if l["name"] in used:
            continue
        side = l["name"].split(" ", 1)
        if len(side) == 2 and side[0] in ("Left", "Right"):
            other = by.get(("Right " if side[0] == "Left" else "Left ") + side[1])
            if other and all(other[k] == l[k] for k in ("pct", "mult", "hpMin", "hpMax")):
                used.update({l["name"], other["name"]})
                via = sorted(set(l["alsoHitVia"]) | set(other["alsoHitVia"]))
                if via == ["Left Foot", "Right Foot"]:
                    via = ["Feet"]
                out.append(dict(l, name=f"{side[1]}s (each)", alsoHitVia=via))
                continue
        used.add(l["name"])
        out.append(l)
    return out


def add_body_parts(game: Game, bosses: list[dict]):
    """Weak spot + limb health on every boss card, all three pages."""
    for b in bosses:
        bp = game.body_parts(b.get("edid", ""), b.get("hpMin"), b.get("hpMax"))
        if not bp:
            continue
        b["weakSpot"] = bp["weakSpot"]
        b["limbs"] = bp["limbs"]
        b["bodyPartData"] = bp["bodyPartData"]


def humanise(edid: str) -> str:
    s = re.sub(r"^(HTO_|POST_|SDOW_|Burn_|DailyOps_)", "", edid)
    s = re.sub(r"_(DailyOps|XPD)(?=_|$)", "", s)
    s = re.sub(r"^(Lvl|Enc|cr)", "", s, flags=re.I)
    s = s.replace("_", " ")
    s = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s)
    s = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", " ", s)
    s = re.sub(r"\bSupermutant\b", "Super Mutant", s)
    s = re.sub(r"\bMolerat\b", "Mole Rat", s)
    return re.sub(r"\s+", " ", s).strip()


def merge_lr(weapons: list[dict]) -> list[dict]:
    """'Laser Gun [Left]' + 'Laser Gun [Right]' -> one 'Laser Gun (L/R)' row."""
    out, seen = [], {}
    for w in weapons:
        nm = re.sub(r"\bBoss\b\s*", "", w["name"]).strip()
        if not re.search(r"\[(Left|Right)\]|\b(Left|Right)\b", nm):
            out.append(dict(w, name=nm))
            continue
        base = re.sub(r"\s*\[(Left|Right)\]|\b(Left|Right)\b", "", nm)
        base = re.sub(r"\s+", " ", base).strip()
        if base in seen:
            continue
        w = dict(w, name=f"{base} (L/R)")
        seen[base] = w
        out.append(w)
    return out


def strongest(weapons):
    best = None
    for w in weapons or []:
        if w.get("type", "").lower().startswith("grenade"):
            continue
        if w.get("damageMax") and (best is None or w["damageMax"] > best["damageMax"]):
            best = w
    return best


def health_table(bosses, levels):
    """Rows grouped by health curve — bosses sharing a curve share a row."""
    groups: dict[str, dict] = {}
    for b in bosses:
        key = b.get("healthCurve") or f"flat:{b.get('hpMax')}"
        g = groups.setdefault(key, {"curve": b.get("healthCurve", ""), "bosses": [], "src": b})
        g["bosses"].append(b["name"])
    return list(groups.values())


def fmt_level_steps(lo, hi, step):
    if lo is None or hi is None:
        return []
    vals = list(range(int(lo), int(hi) + 1, step))
    if vals[-1] != hi:
        vals.append(int(hi))
    return vals


def build_health_section(game: Game, bosses, step, intro):
    # Columns follow the level range most bosses share; a boss outside it shows
    # "—" for the levels it never spawns at.
    ranges = [(b["levelMin"], b["levelMax"]) for b in bosses if b.get("levelMin") is not None]
    lo = hi = None
    if ranges:
        lo, hi = max(set(ranges), key=ranges.count)
    levels = fmt_level_steps(lo, hi, step)
    rows = []
    for g in health_table(bosses, levels):
        src = g["src"]
        vals = []
        for L in levels:
            if src.get("healthCurve"):
                v = game.curve_at(src["healthCurve"], L)
                in_range = src["levelMin"] is not None and src["levelMin"] <= L <= src["levelMax"]
                vals.append(round(v) if (v is not None and in_range) else None)
            else:
                vals.append(src.get("hpMax"))
        label = (f"All {len(g['bosses'])} bosses" if len(g["bosses"]) == len(bosses) and len(bosses) > 3
                 else ", ".join(g["bosses"]))
        rows.append({"label": label, "bosses": g["bosses"], "curve": g["curve"], "values": vals})
    return {"intro": intro, "levels": levels, "rows": rows}


def build_damage_section(bosses, intro):
    rows = []
    for b in bosses:
        w = strongest(b.get("weapons"))
        rows.append({
            "boss": b["name"],
            "weapon": w["name"] if w else "—",
            "levelMin": b.get("levelMin"), "levelMax": b.get("levelMax"),
            "damageMin": w.get("damageMin") if w else None,
            "damageMax": w.get("damageMax") if w else None,
        })
    rows.sort(key=lambda r: -(r["damageMax"] or 0))
    return {"intro": intro, "rows": rows}


def mutation_list(game: Game, flst_edid: str):
    out = []
    for e in game.flst.get(flst_edid, []):
        sp = e.get("Entry_EDID", "")
        s = game.spel.get(sp) or {}
        name = (s.get("SPEL_FULL") or e.get("Entry_FULL") or humanise(sp)).replace(" (Double)", "")
        out.append({
            "edid": sp,
            "name": name,
            "summary": (s.get("SPEL_DESC") or "").strip(),
            "detail": MUTATION_DETAIL.get(sp, ""),
        })
    return out


# ─────────────────────────────────────────────────────────────────────────────
# Words the exports do not carry (kept deliberately small — no numbers here
# except where the number is itself the mechanic's description)
# ─────────────────────────────────────────────────────────────────────────────

MUTATION_DETAIL = {
    "DailyOps_Mutation_ActiveCamouflage": "Invisible by default; becomes visible while firing or attacking.",
    "DailyOps_Mutation_DangerCloud": "Periodically releases a poison cloud that damages health and drains Action Points of players caught inside it.",
    "DailyOps_Mutation_FreezingTouch": "Melee hits trigger a cryo burst — Chilled, then Frozen on repeated hits, slowing you until you are immobilised.",
    "DailyOps_Mutation_ReflectiveSkin": "Reflects part of the damage it takes back to the attacker on a timed cycle. It glows briefly before the reflect window opens.",
    "DailyOps_Mutation_Resilient": "Cannot be killed by ranged damage — the final blow has to be a melee hit.",
    "DailyOps_Mutation_SavageStrike": "Bonus damage, ignores part of your damage resistance and has much tighter accuracy.",
    "DailyOps_Mutation_SwiftFooted": "Moves faster and reloads much quicker.",
    "DailyOps_Mutation_Volatile": "Explodes when killed — back off before the last hit lands.",
    "DailyOps_Mutation_ToxicBlood": "Leaves a poison hazard on the ground when killed.",
    "DailyOps_Mutation_GroupRegeneration": "Heals while grouped up with allies in close range — pull enemies apart.",
    "Burn_Bounty_Mutation_Chameleon": "Turns invisible while it stands still.",
    "Burn_Bounty_Mutation_UnstableIsotope": "Forced Unstable Isotope — can release a radiation burst when struck.",
    "Burn_Bounty_Mutation_PlagueWalker": "Emits a poison aura while it is sick.",
    "Burn_Bounty_Mutation_HerdMentality": "Weaker alone, stronger while grouped with its gang.",
    "Burn_Bounty_Mutation_FreezingTouch": "Melee hits slow the target down.",
    "Burn_Bounty_Mutation_ElectricallyCharged": "Can shock melee attackers.",
}

# Carried over from the hand-researched Infestations guide (Sept 2026). Words
# only — every stat on the card still comes from the exports.
HTO_BOSS_NOTES = {
    "Robot": {"specials": [("Arm-mounted weapons", "Uses hard-wired creature weapons rather than a leveled weapon list, and fires the left and right arm weapons at the same time."),
                           ("Head Laser", "Constant-effect enchantment on the head laser."),
                           ("Lightning Strike", "Camera shake and stagger enchantments on hit.")]},
    "BloodEagle": {},
    "PRCGhoul": {"specials": [("Communist T-60 Power Armor", "The only Infestation boss that wears Power Armor — a full five-piece Communist T-60 set.")]},
    "Cultist": {"specials": [("Tesla Cannon", "Carries the BigStagger keyword and has a reload delay.")]},
    "MoleMiner": {},
    "Scorched": {"specials": [("V63 Laser Carbine (Meltdown)", "Unique weapon — non-tradable, non-droppable."),
                              ("Holiday outfits", "Festive (Santa hat and beard) and Spooky (pumpkin head) variants, picked from a leveled outfit list.")]},
    "SuperMutant": {"specials": [("Cremator", "Unique fire weapon with a fire hit-effect enchantment and a faster reload."),
                                 ("Broadsider", "Single-shot cannonball launcher.")]},
}

HTO_MECHANICS = [
    ["Radiation immunity", "Immune to radiation damage"],
    ["Poison immunity", "Immune to poison damage"],
    ["Fall damage immunity", "Cannot take fall damage"],
    ["Stagger immunity", "Cannot be staggered"],
    ["Weapon selection", "Each boss equips one weapon from its faction pool per spawn (listed under Boss Profiles)"],
    ["Grenades", "Grenade use is enabled for every boss"],
]

INTRO = {
    "infestations": {
        "title": "Infestations - Infestation Boss Stats",
        "blurb": ("Every Infestation is led by one faction boss, backed by waves of mobs and support "
                  "creatures. This page lists each boss's weapons, health, damage and resistances, the "
                  "mutation pool they draw from, and the enemies that fight alongside them. All numbers "
                  "update with every patch."),
        "profiles": "Each Infestation spawns one of the faction bosses below. The weapon rolled for a spawn comes from that boss's pool.",
        "mutations": "Each Infestation boss spawns with one randomly selected mutation from this pool.",
        "mechanics": "All Infestation bosses share the following traits.",
        "health": "Health is read from the curve table assigned to each boss, at the levels bosses spawn between. Bosses on the same curve share a row.",
        "damage": "Damage per hit from each boss's hardest-hitting weapon, at the bottom and top of its spawn level range.",
        "support": "Each faction also spawns support-tier creatures alongside its mobs — smaller enemies that complement the main force.",
        "npcs": "Each Infestation spawns waves of regular enemies (mobs) alongside the boss. The mob mix depends on which faction controls the Infestation.",
    },
    "daily_ops": {
        "title": "Daily Ops - Daily Ops Boss Stats",
        "blurb": ("Each Daily Op pits you against one rotating enemy family, and every family ends in a boss "
                  "fight. This page lists each family's boss and variant bosses, their weapons, health and "
                  "damage, the Daily Ops mutation pool, and the enemies that support them. All numbers "
                  "update with every patch."),
        "profiles": "One enemy family is active per Op. Its boss and any variant bosses are listed below.",
        "mutations": "Every Daily Op applies one mutation to its enemies, drawn from the pool below. On Double Mutated days a combined mutation from the second list is used instead.",
        "mechanics": "Boss stats that apply across the Daily Ops enemy families.",
        "health": "Health is read from the curve table assigned to each boss across the Daily Ops boss level range.",
        "damage": "Damage per hit from each boss's hardest-hitting weapon, at the bottom and top of its level range.",
        "support": "Support creatures spawn alongside each family's humanoid enemies.",
        "npcs": "Regular enemies for each family.",
    },
    "hideouts": {
        "title": "Hideouts - Hideout Boss Stats",
        "blurb": ("Every Hideout is held by one gang, led by a gang leader and a lieutenant and backed by "
                  "role-based fighters, with wildlife minibosses that belong to the Hideout itself. This page "
                  "lists each gang leader, lieutenant and miniboss with their health and resistances, the "
                  "mutations lieutenants carry, and every enemy you can meet inside. All numbers "
                  "update with every patch."),
        "profiles": "Gang leaders first, then each Hideout's wildlife minibosses. Defeat the gang leader within the time limit for a bonus objective.",
        "mutations": "Each Hideout Lieutenant carries one mutation from this pool.",
        "double": "Hideout runs also roll a pair of mutations for the run, from the combinations below.",
        "mechanics": "Hideout enemies share the following traits.",
        "health": "The lead's difficulty sets every enemy's level range, so health is shown for each difficulty, read from each boss's health curve across that range. Bosses on the same curve and scaling share a row.",
        "damage": "Boss weapon damage isn't listed yet.",
        "support": "Every gang brings a Lieutenant alongside its leader.",
        "scaling": "The Hideout Lead's difficulty sets the level range every enemy spawns in. Each enemy type has its own range, and some also get a level multiplier on top.",
        "npcs": "Each gang fills its Hideout with fighters in set roles (close, medium and long range, support, interference and fodder), plus rare wildcard spawns and the Hideout's own wildlife.",
    },
    "drifter": {
        "title": "Hideouts - Drifter Boss Stats",
        "blurb": ("The Drifter is the roaming boss of Hideouts: he can turn up on Lethal runs and always "
                  "appears on Marked runs. He is not the same fight on both. This page lists the health, "
                  "resistances, weapons and abilities of each version. All numbers update with every patch."),
        "profiles": "He has two versions. The lead you use decides which one you get.",
        "mutations": "The Drifter carries his own abilities instead of a mutation. The numbers come from the game files; the wording is ours.",
        "mechanics": "When he appears, how long you get, and what does not work on him.",
        "health": "The full health of each version, and how much of it the NOMAD System can take before it breaks.",
        "damage": ("Damage per hit before your armour. Cauldron and Crackler Grenade numbers are the explosion. "
                   "Marked damage goes up from here with the second phase and his kill streak."),
        "support": "The Drifter fights alone — no support creatures are attached to him.",
        "npcs": ("The game files also hold a random encounter version. He stands and watches you, then vanishes when a player gets "
                 "too close. He is not a boss fight and does not use the Hideout versions' health."),
    },
    "head_hunts": {
        "title": "Bounty Hunting - Burning Springs Head Hunt Boss Stats",
        "blurb": ("Each Burning Springs Head Hunt boss comes with a distinct weapon setup and a signature "
                  "mechanic, and the gang they bring follows the same theme. This page lists every boss by "
                  "group with their weapons, health, damage and resistances, plus the gang members and "
                  "support wave that fight alongside them. All numbers "
                  "update with every patch."),
        "profiles": "Bosses are grouped the same way as the Head Hunt Groups lifetime challenges. Track your kills on the Grunt Hunt and Head Hunt Challenges page.",
        "mutations": "Mutation effects used by bounty targets. One-star outlaws are named after theirs, and some Head Hunt bosses carry a forced mutation as part of their signature attack.",
        "mechanics": "Burning Springs Head Hunt bosses share the following stats.",
        "health": "Health is read from the curve table assigned to each boss across the bounty level range. Bosses on the same curve share a row.",
        "damage": "Damage per hit from each boss's main weapon at the bottom and top of the bounty level range.",
        "support": "Every Burning Springs Head Hunt also sends a support wave that fights alongside the boss and its gang.",
        "npcs": "Each boss brings its own gang members, listed with the boss they belong to.",
    },
    "head_hunts_skyline": {
        "title": "Bounty Hunting - Skyline Valley Head Hunt Boss Stats",
        "blurb": ("Each Skyline Valley Head Hunt boss comes with a distinct weapon setup and a signature "
                  "mechanic, and the gang they bring follows the same theme. This page lists every boss by "
                  "group with their weapons, health, damage and resistances, plus the gang members and "
                  "support waves that fight alongside them. All numbers "
                  "update with every patch."),
        "profiles": "Bosses are grouped the same way as the Skyline Valley Head Hunt Groups lifetime challenges. Track your kills on the Grunt Hunt and Head Hunt Challenges page.",
        "mutations": "Mutation effects used by bounty targets. One-star outlaws are named after theirs, and some Head Hunt bosses carry a forced mutation as part of their signature attack.",
        "mechanics": "Skyline Valley Head Hunt bosses share the following stats.",
        "health": "Health is read from the curve table assigned to each boss across the bounty level range. Bosses on the same curve share a row.",
        "damage": "Damage per hit from each boss's main weapon at the bottom and top of the bounty level range.",
        "support": "Every Skyline Valley Head Hunt sends one of these support waves alongside the boss and its gang. Blood Eagles are the usual wave; a few bosses bring a different one that suits their theme.",
        "npcs": "Each boss brings its own gang members, listed with the boss they belong to.",
    },
}


# ─────────────────────────────────────────────────────────────────────────────
# Infestations (HTO)
# ─────────────────────────────────────────────────────────────────────────────

# The PRC faction template is titled "(PRC)"; the site calls that faction
# Communists everywhere else (and the Daily Ops wave keyword agrees).
FACTION_DISPLAY = {"PRC": "Communists", "Slasher": "Pint-Sized Phantoms"}

# ── Content-prefix tolerance ─────────────────────────────────────────────────
# Seasonal content ships under its own prefix, and Bethesda is not consistent
# about where that prefix sits: Shadows of the Dead of Winter puts the actors at
# SDOW_HTO_Lvl..., the stats template at SDOW_HTO_Template_Stats_..., but the
# keyword template at HTO_SDOW_Template_.... Anchoring any of these patterns on a
# literal leading "HTO_" silently drops the whole faction from the page, so every
# HTO_ pattern below tolerates one prefix on either side of HTO_.
#
# The prefix is CAPTURED rather than discarded, because the rest of a faction's
# records (tiers, variants, mobs) have to be looked up with the same spelling the
# boss used. ZZZ_/CUT_ are Bethesda's own cut markers -- live already carries
# ZZZ_HTO_Template_Faction_BloodEagle_Boss next to the real one -- so they are
# excluded rather than treated as content prefixes.
_PFX = r"(?:(?!(?i:zzz_|cut_))[A-Za-z][A-Za-z0-9]*_)?"
_HTO = _PFX + r"HTO_" + _PFX

HTO_BOSS_RE = re.compile(rf"^({_HTO})Lvl(\w+?)_Boss_T\d+$")
HTO_FACTION_TPL_RE = re.compile(rf"^{_HTO}Template_Faction_")
HTO_LCHAR_RE = re.compile(rf"^{_HTO}LChar_Faction_")
# The role templates carry an optional faction token of their own:
# HTO_Template_Keywords_Boss (live) vs HTO_SDOW_Template_Keywords_Slasher_Mob.
HTO_ROLE_TPL_RES = (
    re.compile(rf"^{_HTO}Template_Stats_\w+?_(Boss|Mob|Support)$"),
    re.compile(rf"^{_HTO}Template_Keywords_(?:\w+?_)?(Boss|Mob|Support)$"),
)


def hto_prefix_token(edid: str):
    """('SDOW_HTO_', 'SlasherShadow') for a boss actor EDID, or None."""
    m = HTO_BOSS_RE.match(edid)
    return (m.group(1), m.group(2)) if m else None


def hto_template_token(template: str) -> str:
    """'SDOW_HTO_Template_Faction_Slasher' -> 'Slasher'.

    Weapons and leveled lists are not always named after the ACTOR token: the
    Slasher bosses are HTO_LvlSlasherShadow_* but their guns are HTO_crSlasher_*.
    The faction template is the tie-breaker, and on live it is either identical to
    the actor token or unused (PRCGhoul actors, PRC template, PRCGhoul guns)."""
    m = re.search(r"Template_Faction_(\w+?)(?:_Boss|_Mob)?$", template or "")
    return m.group(1) if m else ""


def hto_faction_template(game: Game, boss_edid: str) -> str:
    for t in game.templates_of(boss_edid):
        if HTO_FACTION_TPL_RE.match(t):
            return t
    return ""


def hto_faction_name(game: Game, template: str, token: str) -> str:
    """'HTO_Template_Faction_BloodEagle' FULL '(Blood Eagles]' -> 'Blood Eagles'."""
    r = game.npc.get(template) or {}
    m = re.search(r"[\(\[]([^\)\]]+)[\)\]]", r.get("FULL", ""))
    name = m.group(1).strip() if m else humanise(token)
    # Some templates put the role in the display name too -- the Slasher faction
    # template reads "(Slasher Boss)" -- and the faction is not called "Slasher
    # Boss". Live's real (non-ZZZ_) templates never end in a role word, so this
    # only ever trims the newer spelling.
    name = re.sub(r"\s+(Boss|Mob|Support)$", "", name)
    return FACTION_DISPLAY.get(name, name)


def hto_role(game: Game, edid: str) -> str:
    for lst in game.lists_containing(edid, "LVLN"):
        if HTO_LCHAR_RE.match(lst):
            if lst.endswith("_Boss"):
                return "boss"
            if lst.endswith("_Helper"):
                return "support"
            return "mob"
    tpls = game.templates_of(edid)
    for rx in HTO_ROLE_TPL_RES:
        for t in tpls:
            m = rx.match(t)
            if m:
                return m.group(1).lower()
    return ""


def build_infestations(game: Game):
    # Faction tokens as the boss NPCs spell them: <prefix>Lvl<Token>_Boss_T1.
    # The prefix travels with the token because seasonal factions carry their own
    # (SDOW_HTO_LvlSlasherShadow_Boss_T1) and every other record for that faction
    # is spelled the same way.
    factions = sorted({pt for e in game.npc for pt in [hto_prefix_token(e)] if pt},
                      key=lambda pt: pt[1])
    bosses, support, npcs = [], [], []
    for pfx, tok in factions:
        tier_edids = sorted(e for e in game.npc
                            if re.match(rf"^{re.escape(pfx)}Lvl{re.escape(tok)}_Boss_T\d+$", e))
        rep = tier_edids[0]
        ftpl = hto_faction_template(game, rep)
        faction = hto_faction_name(game, ftpl, tok)
        b = game.npc_stats(rep)
        b["faction"] = faction
        b["factionKey"] = tok
        b["tierRecords"] = len(tier_edids)
        notes = HTO_BOSS_NOTES.get(tok) or {}
        if notes.get("specials"):
            b["specials"] = [{"name": n, "text": t} for n, t in notes["specials"]]
        variants = sorted({game.npc[e]["FULL"] for e in game.npc
                           if re.match(rf"^{re.escape(pfx)}Lvl{re.escape(tok)}_Boss_T\d+_(?!Fallback)\w+$", e)
                           and game.npc[e].get("FULL")})
        if variants:
            b["variants"] = variants
        # Guns are not always named after the ACTOR token: HTO_LvlSlasherShadow_*
        # bosses carry SDOW_HTO_crSlasher_Boss_* weapons. Try the actor token, then
        # the faction template's. On live the first one always wins.
        gun_tok = next((t for t in (tok, hto_template_token(ftpl)) if t and
                        any(w.startswith(f"{pfx}cr{t}_Boss_") for w in game.weap)), tok)
        weps = [game.weapon(w, b["levelMin"], b["levelMax"])
                for w in sorted(game.weap) if w.startswith(f"{pfx}cr{gun_tok}_Boss_")]
        b["weapons"] = merge_lr([w for w in weps if w])
        gren = []
        for ref in game.lvli.get(f"{pfx}crLLI_{gun_tok}_Boss_Grenade", []):
            wid = ref.split(":")[1] if ":" in ref else ""
            w = game.weap.get(wid)
            gren.append((w or {}).get("WEAP_FULL") or humanise(wid))
        if gren:
            b["grenades"] = gren
        bosses.append(b)

        # Mobs and support creatures: every leveled actor that uses this boss's
        # faction template (catches e.g. HTO_LvlPRC_Liberator beside HTO_LvlPRCGhoul_*).
        members = sorted({x for x, sig in game.refs_to.get(ftpl, []) if sig == "NPC_"} |
                         {e for e in game.npc if e.startswith(f"{pfx}Lvl{tok}_")})
        seen_names = set()
        for e in members:
            if not re.match(rf"^{_HTO}Lvl", e) or "_Boss" in e or e not in game.npc:
                continue
            if re.search(r"_(Festive|Spooky)$", e):
                continue
            role = hto_role(game, e)
            if role not in ("mob", "support"):
                continue
            n = game.npc_stats(e)
            n["faction"] = faction
            n["role"] = role
            n["loadout"] = humanise(re.sub(rf"^{_HTO}Lvl[A-Za-z]+?_", "", e))
            key = (n["name"], role)
            if key in seen_names:
                continue
            seen_names.add(key)
            (support if role == "support" else npcs).append(n)

    lvl_tiers = {}
    for group in (npcs, support):
        for n in group:
            lvl_tiers.setdefault(n["role"], set()).add((n["levelMin"], n["levelMax"]))

    mutations = mutation_list(game, "HTO_BossMutation_Valid_FormList")

    b0 = bosses[0] if bosses else {}
    mech_rows = [
        ["Spawn level range", f"{b0.get('levelMin')} – {b0.get('levelMax')}"],
    ] + [list(r) for r in HTO_MECHANICS]
    for role, label in (("mob", "Mob level range"), ("support", "Support level range")):
        rng = sorted(lvl_tiers.get(role, []), key=lambda t: (t[0] or 0))
        if rng:
            mech_rows.append([label, " / ".join(f"{a} – {c}" for a, c in rng)])
    spell = game.spel.get("HTO_crFortifyHealthBossSpell")
    if spell:
        mech_rows.append(["Scripted health", "Infestation actors also carry a scripted Fortify Health effect, so in-game health can differ from the curve value shown here"])

    return {
        "page": "infestations",
        "intro": INTRO["infestations"],
        "bosses": bosses,
        "mutations": {"intro": INTRO["infestations"]["mutations"], "list": mutations},
        "mechanics": {"intro": INTRO["infestations"]["mechanics"], "rows": mech_rows,
                      "resist": [{"name": b["name"], **(b.get("resist") or {})} for b in bosses]},
        "health": build_health_section(game, bosses, 25, INTRO["infestations"]["health"]),
        "damage": build_damage_section(bosses, INTRO["infestations"]["damage"]),
        "support": {"intro": INTRO["infestations"]["support"], "rows": support},
        "npcs": {"intro": INTRO["infestations"]["npcs"], "rows": npcs},
    }


# ─────────────────────────────────────────────────────────────────────────────
# Hideouts (HIDE_) — added Oct 2026 from the World Pets / Hideouts PTS
# ─────────────────────────────────────────────────────────────────────────────
# Gangs come from the game's own HIDEGangKeywordFormList (keyword FULL = display
# name, keyword EDID HIDEGang<Token>Keyword = the NPC token, singular). Minibosses
# come from each Hideout's HIDE##<Location>MinibossActorFormList, and the Hideout
# name from HIDELocationFormlist (LCTN FULL). Nothing is typed per gang.

HIDE_ROLE_ORDER = ["Boss", "Lieutenant", "CloseRange", "MediumRange", "LongRange",
                   "Support", "Interference", "Popcorn", "Wildcard"]
HIDE_ROLE_LABEL = {"CloseRange": "Close range", "MediumRange": "Medium range", "LongRange": "Long range",
                   "Support": "Support", "Interference": "Interference", "Popcorn": "Fodder",
                   "Wildcard": "Wildcard"}


def _hide_locations(game: Game):
    """token (e.g. 'SkylineCaverns') -> Hideout display name, from HIDELocationFormlist.
    A FULL that is all capitals ('TUNNEL') is a dev placeholder and is skipped."""
    out = {}
    for e in game.flst.get("HIDELocationFormlist", []):
        full = (e.get("Entry_FULL") or "").strip()
        m = re.match(r"^Loc[A-Z][A-Za-z]*?([A-Z][A-Za-z]+)Location$", e.get("Entry_EDID", ""))
        if not full or full.isupper() or not m:
            continue
        out[m.group(1)] = full
    return out


def _hide_hideouts(game: Game):
    """token -> {"name", "inRotation"} for every Hideout in HIDEHideoutDataFormList.
    Each HIDE##<Token>HideoutDataFormList holds the Hideout's LCTN (FULL = in-game
    name). inRotation = that LCTN is in HIDELocationFormlist, the list a run picks
    its Hideout from. Test cells (HIDE02Tunnel) are not in the data list."""
    rot = {e.get("Entry_EDID", "") for e in game.flst.get("HIDELocationFormlist", [])}
    out = {}
    for e in game.flst.get("HIDEHideoutDataFormList", []):
        m = re.match(r"^HIDE\d+([A-Za-z]+?)HideoutDataFormList$", e.get("Entry_EDID", ""))
        if not m:
            continue
        loc = next((x for x in game.flst.get(e["Entry_EDID"], []) if x.get("Entry_Sig") == "LCTN"), None)
        full = ((loc or {}).get("Entry_FULL") or "").strip()
        if not loc or not full or full.isupper():
            continue
        out[m.group(1)] = {"name": full, "inRotation": loc.get("Entry_EDID", "") in rot}
    return out


# Display label + page order for each HIDE_crNormalizePerk_<Suffix> scaling group.
HIDE_SCALING_LABEL = {"Boss": "Gang leaders", "Lieutenant": "Lieutenants", "Wildcard": "Wildcards",
                      "Miniboss": "Minibosses", "General": "Gang fighters", "Popcorn": "Fodder",
                      "Wildlife": "Wildlife"}


def _hide_scaling(game: Game):
    """Per-difficulty level scaling for Hideout actors, all from the game files:
      * data/hideouts/normalize_perks_<channel>.tsv - which HIDE_crNormalizePerk_*
        each actor carries (tools/esm_hide_normalize_perks.py, read from the ESM)
      * PERKEP export - each perk's Min / Max level curve (HIDE_Renorm*, read at
        HIDE_SelectedDifficulty) and its level multiplier
      * HIDEDifficultyKeywordFormlist - difficulty order (list index = the
        HIDE_SelectedDifficulty value 0-3); names from each lead (BOOK
        HIDELead<Token> FULL "Hideout Lead: <Name>")
    None when any part is missing (live today)."""
    path = os.path.join(ROOT, "data", "hideouts", f"normalize_perks_{'pts' if (PTS or PTS_LABEL) else 'live'}.tsv")
    if not os.path.isfile(path):
        return None
    perk_of = {r["NPC_EDID"]: r["PERK_EDID"] for r in read_rows(path)}
    perks = {}
    for r in read_rows(pick("PERKEP", "PERKEP_Export_*.tsv", required=False)):
        pe = r.get("PERK_EDID", "")
        if not pe.startswith("HIDE_crNormalizePerk_"):
            continue
        d = perks.setdefault(pe, {"min": "", "max": "", "mult": None})
        ep = (r.get("EntryPoint") or "").lower()
        cm = re.search(r"Curve Table=(\w+) \[CURV", r.get("Raw") or "")
        if ep == "mod npc normalized min level" and cm:
            d["min"] = cm.group(1)
        elif ep == "mod npc normalized max level" and cm:
            d["max"] = cm.group(1)
        elif ep == "mod npc normalized level" and r.get("Function") == "Multiply Value":
            d["mult"] = fnum(r.get("Value"), None)
    books = {r.get("EDID", ""): r.get("FULL", "") for r in
             read_rows(pick("BOOK", "BOOK_Export_*.tsv", required=False), keep={"EDID", "FULL"})}
    diffs = []
    for e in game.flst.get("HIDEDifficultyKeywordFormlist", []):
        m = re.match(r"^HIDEDifficulty(\w+?)Keyword$", e.get("Entry_EDID", ""))
        if not m:
            continue
        tok = m.group(1)
        full = books.get(f"HIDELead{tok}", "")
        name = full.split(":", 1)[1].strip() if ":" in full else (e.get("Entry_FULL") or tok).strip()
        diffs.append({"key": tok, "name": name, "x": int(fnum(e.get("EntryIndex"), 0))})
    if not perks or not diffs or not perk_of:
        return None
    return {"perkOf": perk_of, "perks": perks, "diffs": diffs}


def _hide_apply_scaling(game: Game, n: dict, sc):
    """Swap the record's own level range for the per-difficulty ranges its
    scaling perk sets. levelMin/Max + hpMin/Max become the full span (lowest
    Basic to highest Marked) so limb health and resistances follow it."""
    if not sc:
        return
    pe = sc["perkOf"].get(n["edid"], "")
    p = sc["perks"].get(pe)
    if not p or not p["min"] or not p["max"]:
        return
    src = n.get("statsFrom") or n["edid"]
    rows = []
    for d in sc["diffs"]:
        lo, hi = game.curve_at(p["min"], d["x"]), game.curve_at(p["max"], d["x"])
        if lo is None or hi is None:
            return
        lo, hi = int(round(lo)), int(round(hi))
        rows.append({"key": d["key"], "name": d["name"], "levelMin": lo, "levelMax": hi,
                     "hpMin": game.av(src, "Health", lo)[0], "hpMax": game.av(src, "Health", hi)[0]})
    n["recordLevelMin"], n["recordLevelMax"] = n.get("levelMin"), n.get("levelMax")
    n["byDifficulty"] = rows
    n["scaling"] = pe.replace("HIDE_crNormalizePerk_", "")
    n["scalingLabel"] = HIDE_SCALING_LABEL.get(n["scaling"], humanise(n["scaling"]))
    if p["mult"] and abs(p["mult"] - 1) > 1e-6:
        n["levelMult"] = round(p["mult"], 3)
    n["levelMin"], n["levelMax"] = rows[0]["levelMin"], rows[-1]["levelMax"]
    n["hpMin"], n["hpMax"] = rows[0]["hpMin"], rows[-1]["hpMax"]
    res = {}
    for key, label in (("DamageResist", "DR"), ("EnergyResist", "ER"), ("FireResist", "Fire"),
                       ("FrostResist", "Cryo"), ("PoisonResist", "Poison"), ("RadResistExposure", "Rad")):
        v, _c = game.av(src, key, n["levelMax"])
        if v is not None:
            res[label] = v
    if res:
        n["resist"] = res


def _hide_scaling_section(game: Game, sc, actors):
    """One row per scaling group in use: its level range at each difficulty."""
    if not sc:
        return None
    used = {}
    for n in actors:
        if n.get("scaling"):
            used.setdefault(n["scaling"], 0)
            used[n["scaling"]] += 1
    rows = []
    for suf in sorted(used, key=lambda k: list(HIDE_SCALING_LABEL).index(k) if k in HIDE_SCALING_LABEL else 99):
        p = sc["perks"][f"HIDE_crNormalizePerk_{suf}"]
        lv = [[int(round(game.curve_at(p["min"], d["x"]))), int(round(game.curve_at(p["max"], d["x"])))]
              for d in sc["diffs"]]
        rows.append({"group": HIDE_SCALING_LABEL.get(suf, humanise(suf)), "perk": f"HIDE_crNormalizePerk_{suf}",
                     "levels": lv, "mult": round(p["mult"], 3) if p["mult"] and abs(p["mult"] - 1) > 1e-6 else None})
    return {"intro": INTRO["hideouts"]["scaling"], "difficulties": [d["name"] for d in sc["diffs"]], "rows": rows}


def _hide_enemy_types(game: Game, actors):
    """What each enemy is and which legendary effects work on it, from
    data/hideouts/enemy_types_<channel>.tsv (src/read_hideout_enemies_lore.py)."""
    path = os.path.join(ROOT, "data", "hideouts", f"enemy_types_{'pts' if (PTS or PTS_LABEL) else 'live'}.tsv")
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as fh:
        by = {r["NPC_EDID"]: r for r in csv.DictReader(fh, delimiter="\t")}
    sp = lambda v: [x for x in (v or "").split("|") if x]
    for a in actors:
        r = by.get(a.get("edid", ""))
        if r:
            a["enemyType"] = r["type"] + (f" ({r['kind']})" if r["kind"] else "")
            a["effectsWeapon"], a["effectsArmour"] = sp(r["weapon_effects"]), sp(r["armour_effects"])


def _hide_places():
    """(EDID -> Hideout names) for the wildlife and placed minibosses of each Hideout."""
    path = os.path.join(ROOT, "data", "hideouts", f"wildlife_{'pts' if (PTS or PTS_LABEL) else 'live'}.tsv")
    out = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            for r in csv.DictReader(fh, delimiter="\t"):
                if r["hideout"] not in out.setdefault(r["NPC_EDID"], []):
                    out[r["NPC_EDID"]].append(r["hideout"])
    return out


def _hide_health_section(bosses, sc, intro):
    """Health per difficulty; bosses on the same health curve + scaling share a row."""
    groups = {}
    for b in bosses:
        if not b.get("byDifficulty"):
            continue
        key = (b.get("healthCurve") or f"flat:{b.get('hpMax')}", b.get("scaling"))
        g = groups.setdefault(key, {"bosses": [], "src": b})
        g["bosses"].append(b["name"])
    rows = [{"label": ", ".join(g["bosses"]), "bosses": g["bosses"], "curve": g["src"].get("healthCurve", ""),
             "values": [[d["hpMin"], d["hpMax"]] for d in g["src"]["byDifficulty"]]} for g in groups.values()]
    return {"intro": intro, "levels": [d["name"] for d in sc["diffs"]], "ranges": True, "rows": rows}


def build_hideouts(game: Game):
    hideouts = _hide_hideouts(game)
    locs = {k: v["name"] for k, v in hideouts.items()} or _hide_locations(game)
    sc = _hide_scaling(game)
    gangs = []
    for e in game.flst.get("HIDEGangKeywordFormList", []):
        m = re.match(r"^HIDEGang(\w+?)Keyword$", e.get("Entry_EDID", ""))
        if not m:
            continue
        tok = m.group(1)
        for cand in (tok, tok[:-1] if tok.endswith("s") else tok):
            if f"HIDE_{cand}Boss" in game.npc:
                gangs.append((cand, (e.get("Entry_FULL") or humanise(tok)).strip()))
                break
    bosses, support, npcs = [], [], []
    for tok, gname in gangs:
        b = game.npc_stats(f"HIDE_{tok}Boss")
        b["faction"] = gname
        b["role"] = "Gang leader"
        b["weapons"] = []
        bosses.append(b)
        lt = f"HIDE_{tok}Lieutenant"
        if lt in game.npc:
            n = game.npc_stats(lt); n["faction"] = gname; n["role"] = "support"
            n["loadout"] = "Lieutenant"
            support.append(n)
        seen = set()
        for edid in sorted(game.npc):
            mm = re.match(rf"^HIDE_(?:Lvl)?{re.escape(tok)}(CloseRange|MediumRange|LongRange|Support|Interference|Popcorn|Wildcard)(?:_(\w+))?$", edid)
            if not mm:
                continue
            n = game.npc_stats(edid)
            if n["name"] in ("", "Default", "enc01") or n["name"].startswith("Material Swap"):
                n["name"] = humanise(re.sub(r"^HIDE_(?:Lvl)?", "", edid))
            n["faction"] = gname
            n["role"] = "mob"
            extra = (mm.group(2) or "").replace("_", " ").strip()
            n["loadout"] = HIDE_ROLE_LABEL[mm.group(1)] + (f" ({extra.lower()})" if extra else "")
            key = (n["name"], n["loadout"])
            if key in seen:
                continue
            seen.add(key)
            npcs.append(n)
    # Wildlife minibosses, per Hideout.
    mini_seen = set()
    for fl, entries in sorted(game.flst.items()):
        m = re.match(r"^HIDE\d+([A-Za-z]+?)MinibossActorFormList$", fl)
        if not m or m.group(1) not in locs:
            continue
        for e in entries:
            edid = e.get("Entry_EDID", "")
            if edid not in game.npc:
                continue
            b = game.npc_stats(edid)
            b["faction"] = f"{locs[m.group(1)]} miniboss"
            b["role"] = "Miniboss"
            b["weapons"] = []
            if m.group(1) in hideouts and not hideouts[m.group(1)]["inRotation"]:
                b["note"] = (f"{locs[m.group(1)]} is not yet in the list of Hideouts "
                             "a run can pick, so this miniboss can't come up yet.")
            if (edid, b["faction"]) in mini_seen:
                continue
            mini_seen.add((edid, b["faction"]))
            bosses.append(b)
    # Minibosses placed in a Hideout but only woken by a button or the bell.
    where = _hide_places()
    for edid, names_ in sorted(where.items()):
        if "_Miniboss_" in edid and edid in game.npc and not any(b["edid"] == edid for b in bosses):
            for nm in names_:
                b = game.npc_stats(edid)
                b.update(faction=f"{nm} miniboss", role="Hidden miniboss", weapons=[])
                bosses.append(b)
    # Remaining Hideout wildlife (HIDE_WL_*, not a miniboss).
    for edid in sorted(game.npc):
        if edid.startswith("HIDE_WL_") and "_Miniboss_" not in edid:
            n = game.npc_stats(edid)
            if n["name"] in ("", "Default", "enc01"):
                n["name"] = humanise(edid.replace("HIDE_WL_", ""))
            n["faction"] = "Hideout wildlife"
            n["role"] = "mob"
            n["loadout"] = "Wildlife"
            n["hideouts"] = where.get(edid, [])
            npcs.append(n)

    mutations = mutation_list(game, "HIDELieutenantSpellFormList")
    double = []
    for e in game.flst.get("HIDEMutationConfigList", []):
        parts = mutation_list(game, e.get("Entry_EDID", ""))
        double.append({"edid": e.get("Entry_EDID", ""), "name": (e.get("Entry_FULL") or "").strip()
                       or " + ".join(x["name"] for x in parts),
                       "summary": " ".join(x["detail"] or x["summary"] for x in parts).strip()})
    for n in bosses + support + npcs:
        _hide_apply_scaling(game, n, sc)
    _hide_enemy_types(game, bosses + support + npcs)
    scaling = _hide_scaling_section(game, sc, bosses + support + npcs)
    mech_rows = []
    if scaling:
        mech_rows.append(["Level scaling", "Set by the lead's difficulty: " + ", ".join(scaling["difficulties"])
                          + ". See Levels by Difficulty below"])
    else:
        lv = sorted({(b["levelMin"], b["levelMax"]) for b in bosses if b.get("levelMin") is not None})
        if lv:
            mech_rows.append(["Boss level range", " / ".join(f"{a} – {c}" for a, c in lv)])
    rot = [v["name"] for v in hideouts.values() if v["inRotation"]] or sorted(locs.values())
    off = [v["name"] for v in hideouts.values() if not v["inRotation"]]
    mech_rows += [["Gangs", ", ".join(g for _, g in gangs)],
                  ["Hideouts", ", ".join(sorted(rot)) + (f" ({', '.join(sorted(off))} is not in the rotation yet)" if off else "")],
                  ["Lieutenant mutation", "Each Lieutenant spawns with one mutation from the pool below"]]
    out = {
        "page": "hideouts",
        "intro": INTRO["hideouts"],
        "bosses": bosses,
        "mutations": {"intro": INTRO["hideouts"]["mutations"], "list": mutations},
        "mechanics": {"intro": INTRO["hideouts"]["mechanics"], "rows": mech_rows,
                      "resist": [{"name": b["name"], **(b.get("resist") or {})} for b in bosses]},
        "health": (_hide_health_section(bosses, sc, INTRO["hideouts"]["health"]) if scaling
                   else build_health_section(game, bosses, 25, INTRO["hideouts"]["health"])),
        "damage": {"intro": INTRO["hideouts"]["damage"], "rows": []},
        "support": {"intro": INTRO["hideouts"]["support"], "rows": support},
        "npcs": {"intro": INTRO["hideouts"]["npcs"], "rows": npcs},
    }
    if scaling:
        out["scaling"] = scaling
    if double:
        out["mutations"]["double"] = double
        out["mutations"]["doubleIntro"] = INTRO["hideouts"]["double"]
    return out


# ─────────────────────────────────────────────────────────────────────────────
# The Drifter (Hideouts roaming boss) — own page, Oct 2026
# ─────────────────────────────────────────────────────────────────────────────

def build_drifter(game: Game):
    F = drifter_fight
    if F.VARIANTS["Marked"] not in game.npc:
        return {"bosses": []}
    fx = F.facts(lambda pat: read_rows(pick("Drifter " + pat.split("_Export")[0] + pat.rsplit("*", 1)[-1], pat, required=False)), game.glob)
    label = {"Hard": "Lethal", "Marked": "Marked"}
    bosses = []
    for key, edid in F.VARIANTS.items():
        if edid not in game.npc:
            continue
        b = game.npc_stats(edid)
        b.update({"name": f"The Drifter ({label[key]})", "faction": "Drifter", "role": "Roaming boss", "imageSlug": "the-drifter",
                  "loadout": label[key], "difficulty": label[key]})
        weps = [game.weapon(w, b["levelMin"], b["levelMax"]) for w in sorted(game.weap) if w.startswith("HIDE_crDrifter")]
        for w in [w for w in weps if w]:
            if w["edid"] in fx["blastWeapons"] and b.get("levelMin") is not None:
                w["directHit"] = w["damageMax"]
                w["damageMin"] = round(game.curve_at(fx["blastCurve"], b["levelMin"]))
                w["damageMax"] = round(game.curve_at(fx["blastCurve"], b["levelMax"]))
                w["damageCurve"] = fx["blastCurve"]
        b["weapons"] = sorted([w for w in weps if w], key=lambda w: -(w["damageMax"] or 0))
        b["note"] = ("Two phases and the kill streak are both on for this version." if fx["phase2"][key]
                     else "One phase only: the second phase and the kill streak are both off for this version.")
        bosses.append(b)
    npcs = []
    if F.WATCHER in game.npc:
        n = game.npc_stats(F.WATCHER)
        n.update({"name": "The Drifter", "faction": "Drifter", "role": "mob", "loadout": "Watching you (random encounter)"})
        npcs.append(n)
    on = lambda d: " and ".join(label[k] for k in d if d[k]) or "neither version"
    en, kb, nomad = fx["enrage"], fx.get("killBonus"), fx.get("nomad")
    burn = [round(game.curve_at(fx["burnCurve"], b["levelMax"])) for b in bosses]
    each = lambda vals: " / ".join(f"{v:,}" for v in vals)
    abilities = []
    add = lambda name, text: abilities.append({"edid": "", "name": name, "summary": text, "detail": ""})
    if nomad:
        add("NOMAD System", f"The tank on his back, and the name you see when you aim at it. It breaks after damage worth {nomad['pct']:g}% of his "
            "health. Breaking it sets off a blast that is set to stagger him.")
    add("Teleport", "Vanishes in a flash and comes back somewhere else during the fight.")
    if any(fx["phase2"].values()):
        add(f"Second phase: Omega Protocol ({on(fx['phase2'])} only)",
            f"When you put him down the first time he gets back up, sets off a {fx['enrageBlast']:,}-damage energy blast and gains "
            f"+{en.get('damage', 0)}% damage, +{en.get('move', 0)}% move speed, +{en.get('melee', 0)}% melee speed and +{en.get('reload', 0)}% reload speed.")
    if any(fx["killStreak"].values()) and kb:
        add(f"Kill streak ({on(fx['killStreak'])} only)",
            f"+{kb}% weapon damage for every kill he gets, up to {fx['killMax']} kills (+{kb * fx['killMax']}%). He loses one kill every {fx['killDecay']:g} seconds.")
    if any(fx["lastLaugh"].values()):
        add(f"Last Laugh ({on(fx['lastLaugh'])} only)", "Drops a grenade when he goes down, the same as the player perk card.")
    add("Crackler blasts", f"His Crackler Grenade and the Cauldron's shells both leave you with -{fx['accuracyLoss']}% accuracy and "
        f"-{fx['drLoss']} Damage Resistance for {fx['debuffSeconds']} seconds, plus {each(burn)} fire damage (Lethal / Marked) for "
        f"{fx['burnSeconds']} seconds. A gas mask, or anything else that stops airborne disease, blocks the burn.")
    add("Weapon swaps", f"Changes between the Foxfire and the Cauldron every {fx['weaponSwap'][0]} to {fx['weaponSwap'][1]} seconds.")
    g = game.glob.get
    chance = lambda k, d: f"{g(k):g}% chance to appear" if g(k) is not None else d
    rows = [["Lethal runs", chance("HIDEDrifterChanceHardGlobal", "Can appear")],
            ["Marked runs", chance("HIDEDrifterChanceMarkedGlobal", "Always appears")],
            ["Basic and Challenging runs", "Never appears"],
            ["Warning before he arrives", f"{fx['introSeconds']} seconds"]]
    if fx.get("fightSeconds"):
        rows.append(["Time to beat him", f"{fx['fightSeconds'] // 60} minutes, then he leaves"])
    if fx["immune"]:
        rows.append(["Immune to", " and ".join(fx["immune"]).capitalize() + " damage, whatever the resistance table says"])
    if fx["noStagger"]:
        rows.append(["Stagger", "Normal hits can't stagger him"])
    rows.append(["Crippling limbs", "The files hold a perk that stops it, but it is switched off, so his arms and legs should cripple like anyone else's"])
    if nomad:
        rows.append(["Hitting the NOMAD System in V.A.T.S.", f"Hard: its hit value is {nomad['vats']:g}, against {nomad['torsoVats']:g} for his torso"])
    _hide_enemy_types(game, bosses + npcs)
    health = {"intro": INTRO["drifter"]["health"], "ranges": True, "levels": [f"{b['difficulty']} (Lv {b['levelMax']})" for b in bosses],
              "rows": [{"label": "The Drifter", "values": [[b["hpMin"], b["hpMax"]] for b in bosses]}]}
    if nomad:
        health["rows"].append({"label": "NOMAD System (breaks at)",
                               "values": [[round(b["hpMin"] * nomad["pct"] / 100), round(b["hpMax"] * nomad["pct"] / 100)] for b in bosses]})
    dmg = [{"boss": b["name"], "weapon": w["name"], "levelMin": b["levelMin"], "levelMax": b["levelMax"],
            "damageMin": w["damageMin"], "damageMax": w["damageMax"]} for b in bosses for w in b["weapons"]]
    return {
        "page": "drifter",
        "labels": {"mutations": "Boss Abilities", "mutationCol": "Ability", "weaponCol": "Weapon", "npcs": "Outside Hideouts"},
        "intro": INTRO["drifter"],
        "bosses": bosses,
        "mutations": {"intro": INTRO["drifter"]["mutations"], "list": abilities},
        "mechanics": {"intro": INTRO["drifter"]["mechanics"], "rows": rows,
                      "resist": [{"name": b["name"], **(b.get("resist") or {})} for b in bosses]},
        "health": health,
        "damage": {"intro": INTRO["drifter"]["damage"], "rows": dmg},
        "support": {"intro": INTRO["drifter"]["support"], "rows": []},
        "npcs": {"intro": INTRO["drifter"]["npcs"], "rows": npcs},
        "fight": fx,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Daily Ops
# ─────────────────────────────────────────────────────────────────────────────

# Wave-keyword token -> tokens the NPC / WEAP EDIDs use for that family.
DO_TOKEN_ALIASES = {
    "SuperMutant": ["SuperMutant", "Supermutant"],
    "Robot": ["Robot", "Assaultron", "BotWeap"],
    "Fanatics": ["Fanatic"],
    "Zetan": ["Zetan", "Alien"],
}
DO_SKIP = re.compile(r"^(DEL_|DELETED_|zzz|ZZZ|DO_NOT)|Template|_Atlas$", re.I)
# Races that make an actor a support creature rather than a regular enemy.
CREATURE_RACES = re.compile(r"Dog|Hound|Molerat|Mothman|Floater|EyeBot|Wolf|Bloodbug|Cricket|"
                            r"Liberator|Bloatfly|RadAnt|Pollinator|Thorn|Drone", re.I)


def build_daily_ops(game: Game):
    # Enemy families = the wave keywords in any per-location encounter list.
    fam_keys: list[tuple[str, str]] = []
    for lst, entries in game.flst.items():
        if not lst.startswith("DailyOps_Encounter_FormList_"):
            continue
        for e in entries:
            k = e.get("Entry_EDID", "")
            if k.startswith("DailyOpsWaveKeyword_") and k not in [f[0] for f in fam_keys]:
                fam_keys.append((k, e.get("Entry_FULL") or (game.kywd.get(k) or {}).get("FULL", "")))

    do_npcs = [e for e in game.npc if "DailyOps" in e and not DO_SKIP.search(e)]
    bosses, support, npcs = [], [], []
    # Each actor belongs to the family whose token appears EARLIEST in its EDID
    # (POST_EncBloodEagleCultistBladeBoss is a Blood Eagle carrying a Cultist Blade).
    fam_alias = {kw: [a.lower() for a in DO_TOKEN_ALIASES.get(kw[len("DailyOpsWaveKeyword_"):],
                                                             [kw[len("DailyOpsWaveKeyword_"):]])]
                 for kw, _ in fam_keys}

    def owner(edid):
        low, best = edid.lower(), None
        for kw, al in fam_alias.items():
            pos = min((low.find(a) for a in al if a in low), default=-1)
            if pos >= 0 and (best is None or pos < best[0]):
                best = (pos, kw)
        return best[1] if best else None

    for kw, fam_name in fam_keys:
        tok = kw[len("DailyOpsWaveKeyword_"):]
        aliases = fam_alias[kw]
        members = [e for e in do_npcs if owner(e) == kw]
        boss_edids = sorted(e for e in members if "boss" in e.lower())
        other = [e for e in members if e not in boss_edids]
        fam_weps = sorted(w for w in game.weap
                          if "dailyops" in w.lower() and "boss" in w.lower() and not DO_SKIP.search(w)
                          and any(a in w.lower() for a in aliases))
        extra_weps = sorted(w for w in game.weap if "dailyops" in w.lower() and not DO_SKIP.search(w)
                            and "boss" not in w.lower() and any(a in w.lower() for a in aliases)
                            and tok in ("Robot",) and "Assaultron" in w)

        # One profile per distinct boss name. Prefer the Lvl… record (the one
        # the wave spawns); the Enc Tier01–03 records are its difficulty rungs.
        by_name: dict[str, list[str]] = {}
        for e in boss_edids:
            nm = game.npc[e].get("FULL") or ""
            if not nm:
                continue
            by_name.setdefault(nm, []).append(e)
        profiles = []
        for nm, eds in by_name.items():
            eds.sort(key=lambda x: (not x.startswith("Lvl"), x.startswith("POST_"), x))
            rep = eds[0]
            b = game.npc_stats(rep)
            b["faction"] = fam_name
            b["factionKey"] = tok
            b["variant"] = rep.startswith("POST_")
            b["records"] = len(eds)
            profiles.append(b)
        # Main boss first, variants after.
        profiles.sort(key=lambda b: (b["variant"], b["name"]))
        mains = [p for p in profiles if not p["variant"]] or profiles[:1]
        for w in fam_weps + extra_weps:
            wn = w.lower()
            target = None
            if w.startswith("POST_"):
                word = re.sub(r"^post_cr", "", wn)
                for a in aliases:
                    word = word.replace(a, "")
                word = word.replace("boss", "").replace("_dailyops", "")
                for p in profiles:
                    if not p["variant"]:
                        continue
                    m = re.match(r"post_enc(.+?)boss_dailyops", p["edid"].lower())
                    pw = m.group(1) if m else ""
                    for a in aliases:
                        pw = pw.replace(a, "")
                    if pw and (pw in word or pw.replace("nn", "n") in word):
                        target = p
                        break
            if target is None and not w.startswith("POST_"):
                target = mains[0] if mains else None
            if target is None:
                continue
            wo = game.weapon(w, target.get("levelMin"), target.get("levelMax"))
            if wo:
                target.setdefault("weapons", []).append(wo)
        for p in profiles:
            p["weapons"] = merge_lr(p.get("weapons", []))
        bosses.extend(profiles)

        seen = set()
        for e in sorted(other):
            n = game.npc_stats(e)
            if not n.get("hpMax") and not n.get("levelMax"):
                continue
            creature = bool(CREATURE_RACES.search(game.npc[e].get("RNAM_EDID", ""))) or "Creature" in e
            n["faction"] = fam_name
            n["role"] = "support" if creature else "mob"
            lo = humanise(e)
            words = [humanise(a) for a in DO_TOKEN_ALIASES.get(tok, [tok])] + [fam_name, "Creature", "PRC Ghoul", "PRC"]
            for a in words:
                lo = re.sub(r"\b" + re.escape(a) + r"\b", "", lo, flags=re.I)
            n["loadout"] = re.sub(r"\s+", " ", lo).strip() or "—"
            if not game.npc[e].get("FULL"):
                n["name"] = re.sub(r"^(Robot|PRC Creature|Mole Miner Creature|Scorched Creature)\s+", "", n["name"])
            key = (n["name"], n["role"], n["loadout"])
            if key in seen:
                continue
            seen.add(key)
            (support if creature else npcs).append(n)

    mut = mutation_list(game, "DailyOps_Mutation_Valid_FormList")
    dbl = mutation_list(game, "DailyOps_DoubleMutation_Mutation_Valid_FormList")

    main_bosses = [b for b in bosses if not b.get("variant")]
    rng = sorted({(b["levelMin"], b["levelMax"]) for b in main_bosses if b.get("levelMin") is not None})
    mech_rows = []
    if rng:
        mech_rows.append(["Boss level range", " / ".join(f"{a} – {c}" for a, c in rng)])
    mech_rows.append(["Enemy families", str(len(fam_keys))])
    mech_rows.append(["Mutation pool", f"{len(mut)} single mutations · {len(dbl)} double mutations"])

    return {
        "page": "daily_ops",
        "intro": INTRO["daily_ops"],
        "families": [{"key": k[len("DailyOpsWaveKeyword_"):], "name": n} for k, n in fam_keys],
        "bosses": bosses,
        "mutations": {"intro": INTRO["daily_ops"]["mutations"], "list": mut,
                      "doubleIntro": "Double Mutated days combine two effects into one of these.",
                      "double": dbl},
        "mechanics": {"intro": INTRO["daily_ops"]["mechanics"], "rows": mech_rows,
                      "resist": [{"name": b["name"], **(b.get("resist") or {})} for b in bosses]},
        "health": build_health_section(game, main_bosses or bosses, 20, INTRO["daily_ops"]["health"]),
        "damage": build_damage_section(bosses, INTRO["daily_ops"]["damage"]),
        "support": {"intro": INTRO["daily_ops"]["support"], "rows": support},
        "npcs": {"intro": INTRO["daily_ops"]["npcs"], "rows": npcs},
    }


# ─────────────────────────────────────────────────────────────────────────────
# Head Hunts
# ─────────────────────────────────────────────────────────────────────────────

def load_head_hunt_json():
    cands = []
    if PTS:
        cands.append(ROOT / "dist" / "pts" / "bounty-hunting" / "head_hunt_bosses.json")
    cands.append(ROOT / "dist" / "bounty-hunting" / "head_hunt_bosses.json")
    for p in cands:
        if p.exists():
            USED["head_hunt_bosses"] = os.path.relpath(p, ROOT).replace("\\", "/")
            return json.loads(p.read_text(encoding="utf-8"))
    return None


# Boss actors: live keeps the original Burn_BountyTarget_BIG_* records; the
# Skyline Valley update renamed them to BountyHunt_HeadHunt_{Burn|Skyline}_Boss_*.
# The region token in the EDID decides which page a boss belongs on.
HH_BOSS_RE = re.compile(r"^(?:Burn_BountyTarget_BIG_|BountyHunt_HeadHunt_(Burn|Skyline)_Boss_)")
HH_SUPPORT_RE = re.compile(r"^BountyHunt_(Burn|Skyline)_HeadHuntSupport_(\w+?)_WaveEnc$")
HH_REGIONS = {
    "burn": {"page": "head_hunts", "token": "Burn", "label": "Burning Springs"},
    "skyline": {"page": "head_hunts_skyline", "token": "Skyline", "label": "Skyline Valley"},
}


def hh_region_of(edid: str) -> str:
    """'skyline' or 'burn' for a boss actor / challenge EDID."""
    return "skyline" if re.search(r"Skyline|RTSV", edid or "") else "burn"


def hh_wave_label(token: str) -> str:
    """'BloodEagles' -> 'Blood Eagles', 'RobcoBots' -> 'RobCo Bots', 'Commies' -> 'Communists'."""
    t = humanise(token)
    t = re.sub(r"\bRobco\b", "RobCo", t)
    return {"Commies": "Communists", "Honey Beast": "Honey Beasts"}.get(t, t)


def build_head_hunts(game: Game, region: str = "burn"):
    cfg = HH_REGIONS[region]
    hh = load_head_hunt_json() or {"groups": []}
    targets = {}
    for e, r in game.npc.items():
        if HH_BOSS_RE.match(e) and r.get("FULL") and not DO_SKIP.search(e):
            targets.setdefault(r["FULL"].strip().lower(), e)

    # Regroup every boss by the region and group number of its own
    # "Kill the Target" challenge (Challenge_Lifetime_{BurnBounty|SkylineBounty}
    # _CompleteHeadGroups_GroupNN_*). Bosses without one (seasonal) keep the
    # group they were listed in and fall back to their actor's region.
    buckets: dict = {}
    for g in hh.get("groups", []):
        for hb in g.get("bosses", []):
            e = targets.get(hb["name"].strip().lower())
            chal = (hb.get("challenge") or {}).get("edid", "")
            reg = hh_region_of(chal) if chal else hh_region_of(e or "")
            if reg != region:
                continue
            m = re.search(r"_Group0*(\d+)_", chal)
            num = int(m.group(1)) if m and not g.get("seasonal") else g.get("groupNumber")
            key = (bool(g.get("seasonal")), num)
            bk = buckets.setdefault(key, {"groupNumber": num, "seasonal": bool(g.get("seasonal")),
                                          "label": (g.get("label") if g.get("seasonal") else None)
                                          or f"Head Hunter Group {num}",
                                          "blurb": g.get("blurb"), "items": []})
            bk["items"].append((hb, e))

    groups, all_bosses, gang_rows, review = [], [], [], []
    for key in sorted(buckets, key=lambda k: (k[0], k[1] or 0)):
        g = buckets[key]
        gb = []
        for hb, e in sorted(g["items"], key=lambda x: x[0]["name"].lower()):
            b = game.npc_stats(e) if e else {"name": hb["name"], "levelMin": None, "levelMax": None}
            b["name"] = hb["name"]
            b["gang"] = hb.get("gangName", "")
            b["imageSlug"] = hb.get("imageSlug", "")
            if HH_PHOTOS.get(b["imageSlug"]):
                b["imageUrl"] = HH_PHOTOS[b["imageSlug"]]
            weps = []
            for wkey, label in (("weapon", "Main"), ("meleeWeapon", "Secondary"), ("grenade", "Thrown")):
                w = hb.get(wkey)
                if not w:
                    continue
                wo = game.weapon(w.get("baseEdid", ""), b.get("levelMin"), b.get("levelMax")) or {}
                wo.update({"name": w.get("name"), "slot": label,
                           "type": "Grenade" if wkey == "grenade" else (wo.get("type") or w.get("weaponType", "")),
                           "ammo": wo.get("ammo") or quoted_name(w.get("ammo", "")),
                           "range": wo.get("range") or round(fnum(w.get("maxRange")))})
                if w.get("legendaryMods"):
                    wo["legendary"] = [f"{m.get('star')}★ {m.get('name')}" for m in w["legendaryMods"]]
                if w.get("customMods"):
                    wo["custom"] = [{"name": m.get("name"),
                                     "effect": weapon_effect_text(game, m, b.get("levelMin"), b.get("levelMax")) or m.get("effect", "")}
                                    for m in w["customMods"]]
                # Grenades / launchers: the damage lives on the explosion (NPCSP
                # _Weapons). Used when it's bigger than the weapon's own hit
                # (an M79's shell does 3, its explosion far more).
                dmin, dmax = explosion_damage(game, w.get("edids") or [w.get("baseEdid", "")],
                                              b.get("levelMin"), b.get("levelMax"))
                if dmax and dmax > (wo.get("damageMax") or 0):
                    wo["damageMin"], wo["damageMax"] = dmin, dmax
                weps.append(wo)
            b["weapons"] = weps
            specials = []
            if hb.get("enchantment"):
                en = hb["enchantment"]
                specials.append({"name": en.get("name"), "text": " · ".join(
                    x.get("text") or x.get("effect", "") for x in en.get("effects", []))})
            if hb.get("weaponMod"):
                wm = hb["weaponMod"]
                specials.append({"name": wm.get("name"), "text": wm.get("desc", "")})
            if hb.get("specialAbility"):
                sa = hb["specialAbility"]
                txt = sa.get("description") or " · ".join(
                    (x.get("name", "") + (f" — {x['description']}" if x.get("description") else ""))
                    for x in sa.get("effects", []))
                specials.append({"name": sa.get("name"), "text": txt})
            if hb.get("note"):
                b["note"] = hb["note"]
            # Weapon effects (bleed, poison, +damage...) now sit under each weapon
            # (its custom mods, from the boss's own inventory); specials only
            # carry the old gang-map fields when that fallback was used.
            b["specials"] = specials

            # Gang members: every non-boss NPC on the boss's own WAVE record(s).
            gang = []
            if e:
                for wave in game.lists_containing(e, "WAVE"):
                    for m in game.members_of(wave, "WAVE"):
                        if m == e or m in [x["edid"] for x in gang] or HH_BOSS_RE.match(m) or "BIG_" in m:
                            continue
                        n = game.npc_stats(m)
                        n["boss"] = hb["name"]
                        n["gang"] = b["gang"]
                        gang.append(n)
            b["gangMembers"] = [x["name"] for x in gang]
            # Special mechanics (scripts, abilities / auras, perks) + side-kick lines
            mech, flg = boss_mechanics.mechanics_for(MECH, e)
            b["mechanics"] = mech
            sk, seen = [], set()
            for n in gang:
                if n["name"] in seen:
                    continue
                seen.add(n["name"])
                mine, f2 = boss_mechanics.mechanics_for(MECH, n.get("edid"))
                flg += f2
                if mine:
                    sk.append(boss_mechanics.side_kick_entry(n["name"], mine, mech))
            if sk:
                b["sideKickMechanics"] = sk
            for f in dict.fromkeys(flg):
                review.append({"boss": hb["name"], "flag": f})
            gang_rows.extend(gang)
            gb.append(b)
            all_bosses.append(b)
        grp = {"groupNumber": g["groupNumber"], "label": g["label"], "seasonal": g["seasonal"], "bosses": gb}
        if g.get("blurb"):
            grp["blurb"] = g["blurb"]
        groups.append(grp)

    # Support waves: BountyHunt_{Region}_HeadHuntSupport_<Faction>_WaveEnc (PTS
    # onwards). Live has no such WAVE yet, so Burning Springs falls back to the
    # Rust Raider actors the support keyword spawns.
    support, waves = [], []
    for w in sorted(game.refs_by):
        m = HH_SUPPORT_RE.match(w)
        if m and m.group(1) == cfg["token"]:
            waves.append((hh_wave_label(m.group(2)), game.members_of(w, "WAVE")))
    if not waves and region == "burn":
        waves = [("Rust Raiders", [e for e in sorted(game.npc) if re.match(r"(?i)^Burn_LvlRustRaider", e)])]
    for label, members in waves:
        for e in members:
            if e not in game.npc or DO_SKIP.search(e):
                continue
            n = game.npc_stats(e)
            if not game.npc[e].get("FULL") and re.match(r"(?i)^Burn_LvlRustRaider", e):
                parts = e.split("_")
                cls = re.sub(r"\bRaider\b", "", humanise(parts[2] if len(parts) > 2 else "")).strip()
                n["name"] = f"Rust Raider ({cls})" if cls else "Rust Raider"
            n["faction"] = label
            support.append(n)

    # Mutations: forced NPC mutation spells + outlaw mutation effects (shared by both regions).
    muts = []
    for sp in sorted(game.spel):
        if re.match(r"^Burn_Bounty_Mutation_", sp):
            s = game.spel[sp]
            muts.append({"edid": sp, "name": re.sub(r"^(NPC|Forced|Bounty)\s+", "", s.get("SPEL_FULL", "")) or humanise(sp),
                         "summary": (s.get("SPEL_DESC") or "").strip(), "detail": MUTATION_DETAIL.get(sp, "")})
    outlaws = sorted({(game.npc[e].get("FULL") or "").strip() for e in game.npc
                      if re.match(r"^(?:Burn_BountyTarget_SML_|BountyHunt_GruntHunt_)", e)
                      and (game.npc[e].get("FULL") or "").strip().endswith("Outlaw")} - {""})

    real = [b for b in all_bosses if b.get("levelMin") is not None]
    mech_rows = []
    if real:
        lo = min(b["levelMin"] for b in real)
        hi = max(b["levelMax"] for b in real)
        mech_rows.append(["Bounty level range", f"{lo} – {hi}"])
        odd = [b for b in real if (b["levelMin"], b["levelMax"]) != (lo, hi)]
        if odd and len(odd) < len(real):
            mech_rows.append(["Different level range", ", ".join(f"{b['name']} ({range_txt(b)})" for b in odd)])
        sp = [b.get("speedMult") for b in real if b.get("speedMult")]
        if sp and len(set(sp)) == 1:
            mech_rows.append(["Move speed", f"{int(sp[0])}% of normal"])
    core = [g for g in groups if not g["seasonal"]]
    mech_rows.append(["Bosses", f"{sum(len(g['bosses']) for g in core)} across {len(core)} groups"])
    if waves:
        mech_rows.append(["Support wave" + ("s" if len(waves) > 1 else ""), ", ".join(w[0] for w in waves)])

    intro = INTRO[cfg["page"]]
    return {
        "page": cfg["page"],
        "region": cfg["label"],
        "intro": intro,
        "groups": groups,
        "bosses": all_bosses,
        "mutations": {"intro": intro["mutations"], "list": muts, "outlaws": outlaws},
        "reviewFlags": review,
        "specialMechanicsNote": SPECIAL_MECH_NOTE.get(cfg["page"], ""),
        "mechanics": {"intro": intro["mechanics"], "rows": mech_rows,
                      "resist": [{"name": b["name"], **(b.get("resist") or {})} for b in real]},
        "health": build_health_section(game, real, 25, intro["health"]),
        "damage": build_damage_section(real, intro["damage"]),
        "support": {"intro": intro["support"], "rows": support},
        "npcs": {"intro": intro["npcs"], "rows": gang_rows},
    }


# Words only. Shown once above the boss cards on each Head Hunt page.
SPECIAL_MECH_NOTE = {
    "head_hunts": ("Each boss card lists the boss's special mechanics, plus any its side-kicks have. "
                   "Ones marked Event switch only work while the Head Hunt effects switch is on, which it currently is."),
    "head_hunts_skyline": "Each boss card lists the boss's special mechanics, plus any its side-kicks have.",
}

MECH = None   # boss_mechanics.Mech, loaded in main()


def _rng(game, curve, flat, lo, hi):
    """(value at lo, value at hi) from a level curve, else the flat number."""
    if curve and curve in game.curves and lo is not None and hi is not None:
        return game.curve_at(curve, lo), game.curve_at(curve, hi)
    return (flat, flat) if flat else (None, None)


def explosion_damage(game, edids, lo, hi):
    """Damage of a grenade / launcher's explosion at the boss's lowest and highest
    level. Damage-type curve (DAMA) first, then the explosion's own damage curve,
    then a spawned child explosion (MIRV), then the flat damage. With several
    possible weapons (Pulse or Plasma Grenade) the range covers all of them."""
    los, his = [], []
    for ed in edids:
        r = (MECH.wexpl if MECH else {}).get(ed)
        if not r:
            continue
        curve = ""
        for t in (r.get("DamageTypes") or "").split(" | "):
            parts = t.split(":")
            if len(parts) == 3 and parts[2]:
                curve = parts[2]
                break
        curve = curve or r.get("DamageCurve", "") or r.get("ChildDamageCurve", "")
        a, b2 = _rng(game, curve, fnum(r.get("Damage")) or fnum(r.get("ChildDamage")), lo, hi)
        if b2:
            los.append(a)
            his.append(b2)
    if not his:
        return None, None
    return round(min(los)), round(max(his))


def weapon_effect_text(game, mod, lo, hi):
    """Plain words for a weapon effect, with level-scaled numbers when the effect
    has a level curve. Hunger: how much of your hunger bar each hit drains."""
    out = []
    for e in mod.get("effectData") or []:
        a, b2 = _rng(game, e.get("curve", ""), e.get("magnitude") or 0, lo, hi)
        if not b2:
            continue
        dur = e.get("duration") or 0
        if e.get("actorValue") == "SURV_Hunger" and MECH:
            mx = MECH.glob.get(boss_mechanics.HUNGER_MAX_GLOB)
            if mx:
                pa, pb = a / mx * 100, b2 / mx * 100
                span = f"about {pa:.0f}%" if round(pa) == round(pb) else f"about {pa:.0f}% to {pb:.0f}%"
                out.append(f"each hit drains {span} of your hunger bar" + (" (more at higher levels)" if round(pa) != round(pb) else ""))
                continue
        nums = boss_mechanics.fmt(round(a)) if round(a) == round(b2) else f"{boss_mechanics.fmt(round(a))}–{boss_mechanics.fmt(round(b2))}"
        if dur:
            out.append(f"{nums} damage per second for {dur} second{'' if dur == 1 else 's'}")
        elif re.search(r"Radiation", e.get("effect", ""), re.I):
            out.append(f"{nums} radiation per hit")
        else:
            return None          # no plain wording for it: keep the builder's text
    return " · ".join(dict.fromkeys(out)) if out else None


def _hh_server_photos():
    """slug -> uploads path of the Head Hunt boss photo already on the server
    (data/server_listing.tsv, guide-images/bounty-hunting/head-hunt-bosses/
    head-hunt-group-N-<slug>.avif). A boss with no photo gets none."""
    out = {}
    p = ROOT / "data" / "server_listing.tsv"
    if not p.exists():
        return out
    for line in p.read_text(encoding="utf-8").splitlines():
        path = line.split("\t", 1)[0]
        m = re.match(r"guide-images/bounty-hunting/head-hunt-bosses/head-hunt-group-\d+-(.+)\.(avif|webp|jpe?g|png)$", path, re.I)
        if m:
            out.setdefault(m.group(1).lower(), "/wp-content/uploads/" + path)
    return out


HH_PHOTOS = _hh_server_photos()


def range_txt(b) -> str:
    lo, hi = b.get("levelMin"), b.get("levelMax")
    return f"Lv {lo}" if lo == hi else f"Lv {lo}–{hi}"


# ─────────────────────────────────────────────────────────────────────────────

def write(name: str, data: dict):
    data = {
        "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "channel": "pts" if PTS_LABEL else CHANNEL,
        "isPts": PTS_LABEL,
        "sources": dict(sorted(USED.items())),
        **data,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / f"{name}.json"
    out.write_text(json.dumps(data, indent=1, ensure_ascii=False), encoding="utf-8")
    print(f"  -> {out.relative_to(ROOT)}  ({out.stat().st_size:,} bytes)  "
          f"bosses={len(data.get('bosses', []))} support={len(data['support']['rows'])} "
          f"npcs={len(data['npcs']['rows'])} mutations={len(data['mutations']['list'])}")


def main():
    global MECH
    game = Game()
    MECH = boss_mechanics.Mech(pick)
    MECH.glob = game.glob
    hto = build_infestations(game)
    do = build_daily_ops(game)
    hh = build_head_hunts(game, "burn")
    sv = build_head_hunts(game, "skyline")
    for w in dict.fromkeys(MECH.warnings):
        print(f"[Boss Stats] WARNING special mechanics: {w}")
    # Guard: never overwrite a good page with an empty one.
    for name, d in (("infestations", hto), ("daily_ops", do), ("head_hunts", hh)):
        if not d["bosses"]:
            print(f"[Boss Stats] FATAL: {name} resolved 0 bosses — refusing to write.")
            sys.exit(1)
    for d in (hto, do, hh):
        add_body_parts(game, d["bosses"])
    write("infestations", hto)
    write("daily_ops", do)
    write("head_hunts", hh)
    # Skyline Valley Head Hunts are PTS-only until the update ships: no Skyline
    # boss actors on live, so skip quietly there like Hideouts.
    if sv["bosses"]:
        add_body_parts(game, sv["bosses"])
        write("head_hunts_skyline", sv)
    else:
        print("[Boss Stats] head_hunts_skyline: no Skyline Valley Head Hunt bosses on this channel — not written.")
    # Hideouts are PTS-only until the update ships: no HIDE_ actors on live, so
    # skip quietly there instead of failing the guard above.
    hide = build_hideouts(game)
    if hide["bosses"]:
        add_body_parts(game, hide["bosses"])
        write("hideouts", hide)
    else:
        print("[Boss Stats] hideouts: no HIDE_ gang leaders on this channel — not written.")
    dr = build_drifter(game)
    if dr["bosses"]:
        add_body_parts(game, dr["bosses"])
        write("drifter", dr)
    else:
        print("[Boss Stats] drifter: no Drifter record on this channel — not written.")


if __name__ == "__main__":
    main()
