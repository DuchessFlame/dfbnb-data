#!/usr/bin/env python3
"""Plain stat lines for a weapon or a weapon mod, from the game files.

Added 24 Dec 2026 (Duchess) to replace the Hog Splitter / Tenderizer lines that were
typed into build_seasonal_events_json.py. Those had level 1 numbers (Hog Splitter
"25 base damage", bleed 7); everything here is read at level 50, like the rest of
the site.

  weapon   WEAP _DNAM (speed, weight, stagger, crit, damage curve, on-hit) and any
           ENCH that sits on the weapon (built-in bleed)
  mod      OMOD _Properties, its own rows plus the _PARENT_ mods it includes, and
           the ENCH it adds
  curves   CURV _POINTS

lines(edid) takes a recipe's EditorID (what the plan makes: COBJ) or a weapon's own.
"""
from __future__ import annotations

import csv
import os
import re

import tsv_source

csv.field_size_limit(10 ** 9)
LEVEL = 50
MINUS = "\u2212"
_DMG = {"dtfire": "fire", "dtenergy": "energy", "dtpoison": "poison", "dtcryo": "cryo",
        "dtradiationexposure": "radiation", "dtphysical": "physical"}
# Mod properties with nothing to say to a player.
_QUIET = {"Keywords", "Value", "Rank", "Enchantments", "MaterialSwaps", "SoundLevel", "116"}


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _num(v):
    return f"{v:g}"


def _pct(v):
    v = round(v * 100, 1)
    return f"{'+' if v > 0 else MINUS}{abs(v):g}%"


def _signed(v):
    return f"{'+' if v > 0 else MINUS}{abs(v):g}"


class StatLines:
    def __init__(self, tsv_dir):
        self.tsv = str(tsv_dir)
        self.makes = {}
        for r in self._rows("COBJ_Export_*.tsv"):
            if r.get("GNAM_EDID") and r.get("CNAM_FormID"):
                self.makes.setdefault(r["GNAM_EDID"].lower(), []).append(r["CNAM_FormID"])
        self.omod = {r.get("OMOD_FormID"): r for r in self._rows("OMOD_Export_*.tsv")}
        self.props = {}
        for r in self._rows("OMOD_Export_*_Properties.tsv"):
            self.props.setdefault(r.get("OMOD_FormID"), []).append(r)
        self.dnam = {r.get("WEAP_FormID"): r for r in self._rows("WEAP_Export_*_DNAM.tsv")}
        self.base = {r.get("WEAP_FormID"): r for r in self._rows("WEAP_Export_*_Base.tsv")}
        self.weap_id = {(r.get("WEAP_EDID") or "").lower(): f for f, r in self.base.items()}
        self.mgef = {r.get("MGEF_FormID"): r for r in self._rows("MGEF_Export_*.tsv")}
        self.ench, self.on_weapon = {}, {}
        for r in self._rows("ENCH_Export_*.tsv"):
            fid = r.get("ENCH_FormID")
            self.ench[fid] = r
            for k, v in r.items():
                if isinstance(v, str) and v.endswith(":WEAP"):
                    self.on_weapon.setdefault(v.split(":", 1)[0], []).append(fid)
        self._curves = None
        self.unread = set()          # properties with no wording yet (printed by the caller)

    def _rows(self, pat):
        p = tsv_source.newest(os.path.join(self.tsv, pat), required=False)
        if not p:
            return []
        with open(p, encoding="utf-8-sig", errors="replace", newline="") as fh:
            return list(csv.DictReader(fh, delimiter="\t"))

    def _curve(self, ref, x=LEVEL):
        edid = (ref or "").split(" ")[0]
        if not edid or edid == "NULL":
            return None
        if self._curves is None:
            self._curves = {}
            for r in self._rows("CURV_Export_*_POINTS.tsv"):
                self._curves.setdefault(r.get("EDID"), []).append((_f(r.get("X")), _f(r.get("Y"))))
        pts = sorted(self._curves.get(edid) or [])
        if not pts:
            return None
        if x <= pts[0][0]:
            return pts[0][1]
        for (a, b), (c, d) in zip(pts, pts[1:]):
            if a <= x <= c:
                return b + (d - b) * (x - a) / (c - a) if c > a else d
        return pts[-1][1]

    # -- pieces -------------------------------------------------------------
    def _ench_lines(self, fid, lead):
        r, out, n = self.ench.get(fid) or {}, [], 1
        while r.get(f"Effect_{n}_MGEF_FID"):
            mg = self.mgef.get(r[f"Effect_{n}_MGEF_FID"], {})
            mag = _f(r.get(f"Effect_{n}_Magnitude"))
            dur = _f(r.get(f"Effect_{n}_Duration"))
            cv = r.get(f"Effect_{n}_CURV_EID")
            at50 = self._curve(cv)
            if mg.get("Archetype") == "Damage" and mag > 0:
                words = " ".join((r.get("ENCH_FULL") or "", mg.get("EDID") or "", mg.get("FULL") or ""))
                m = re.search(r"bleed|poison|fire|cryo|radiation|electric", words, re.I)
                kind = {"electric": "energy"}.get(m.group(0).lower(), m.group(0).lower()) + " " if m else ""
                val = _num(round(at50 if at50 is not None else mag))
                out.append(f"{lead}{val} {kind}damage" + (f" per second for {_num(dur)} s" if dur > 1 else "")
                           + (f" at level {LEVEL}" if at50 is not None else ""))
            n += 1
        return out

    def _all_props(self, fid, seen=None):
        """The mod's own properties and those of every mod it includes."""
        seen = seen if seen is not None else set()
        if fid in seen:
            return []
        seen.add(fid)
        out = list(self.props.get(fid, []))
        for inc in re.findall(r"\[OMOD:([0-9A-F]{8})\]", (self.omod.get(fid) or {}).get("Includes_Flat") or ""):
            out += self._all_props(inc, seen)
        return out

    def weapon(self, fid):
        d, b = self.dnam.get(fid), self.base.get(fid) or {}
        if not d:
            return []
        m = re.search(r'WeaponTypeMelee([12])H\b', b.get("Keywords") or "")
        dmg = self._curve(d.get("CVT0_DamageCurve"))
        head = [f"{m.group(1)}-handed melee"] if m else []
        head.append(f"{_num(round(dmg))} damage at level {LEVEL}" if dmg is not None
                    else f"{_num(_f(d.get('DNAM_BaseDamage')))} base damage")
        head += [f"Speed {_f(d.get('DNAM_Speed')):.1f}", f"Weight {_num(_f(d.get('DNAM_Weight')))}"]
        second = []
        if (d.get("DNAM_Stagger") or "None") not in ("None", ""):
            second.append(f"{d['DNAM_Stagger']} stagger")
        if _f(d.get("CRDT_CritDamageMult")):
            second.append(f"{_num(_f(d['CRDT_CritDamageMult']))}\u00d7 crit multiplier")
        out = [" \u00b7 ".join(head)] + ([" \u00b7 ".join(second)] if second else [])
        for e in self.on_weapon.get(fid, []):
            out += [x[:1].upper() + x[1:] for x in self._ench_lines(e, "Built-in: ")]
        if "dismember" in (d.get("DNAM_OnHit") or "").lower():
            out.append("Can dismember targets")
        return out

    def mod(self, fid):
        flat, trade, split, out, phys = [], [], [], [], None
        for r in self._all_props(fid):
            name, v = r.get("PropertyName") or "", _f(r.get("Value1"))
            curve = self._curve(r.get("CurveTable"))
            if name == "AttackDamage":
                phys = (phys or 0) + (curve if curve is not None else v)
            elif name == "DamageTypeValues":
                v2 = curve if curve is not None else _f(r.get("Value2"))
                dt = (r.get("Value1") or "").split(" ")[0].lower()
                if v2:
                    split.append(f"{_pct(v2)} {_DMG.get(dt, re.sub('^dt', '', dt))}")
            elif name == "DamageBonusMult" and v:
                flat.append(f"{_pct(v)} bonus damage")
            elif name == "ActorValues":
                m = re.search(r'"+([^"]+)"+', r.get("Value1") or "")
                lab = (m.group(1) if m else (r.get("Value1") or "").split(" ")[0]).lower().replace("armor", "armour")
                if _f(r.get("Value2")):
                    flat.append(f"{_signed(_f(r['Value2']))} {lab}")
            elif name in ("Durability", "Weight") and v:
                trade.append(f"{_pct(v)} {name.lower()}")
            elif name in ("Speed", "AttackActionPointCost") and v:
                trade.append(f"{_pct(v)} " + ("attack speed" if name == "Speed" else "AP cost"))
            elif name == "Enchantments":
                m = re.search(r"\[ENCH:([0-9A-F]{8})\]", r.get("Value1") or "")
                out += self._ench_lines(m.group(1), "Adds ") if m else []
            elif name not in _QUIET:
                self.unread.add(name)
        if phys and split:
            out.append(f"Splits base damage: {_pct(phys)} physical, " + ", ".join(split))
        elif phys:
            flat.insert(0, f"{_pct(phys)} physical damage")
        elif split:
            flat += [s + " damage" for s in split]
        if flat:
            out.append(" \u00b7 ".join(flat))
        trade.sort()
        if trade:
            out.append(" \u00b7 ".join(trade))
        return out

    # -- one pool of rewards ------------------------------------------------
    def target(self, edid):
        """('mod' | 'weapon', FormID) an item gives: a mod plan, a weapon plan, a weapon."""
        ids = self.makes.get(edid.lower(), [])
        for f in ids:
            o = self.omod.get(f)
            # upgrade mods only: a named-weapon or paint mod is not a stat upgrade
            if o and o.get("FormType") == "Weapon" and o.get("AttachPoint_EDID") not in (
                    "ap_customName", "ap_melee_Appearance", "ap_gun_Appearance"):
                return "mod", f
        for f in ids:
            if f in self.dnam:
                return "weapon", f
        f = self.weap_id.get(edid.lower())
        return ("weapon", f) if f in self.dnam else (None, None)

    def for_pool(self, edids):
        """{edid: [lines]} for a reward pool: every weapon mod plan in it, plus the
        weapons those mods fit (matched on the ma_* keyword the mod targets)."""
        got = {e: self.target(e) for e in set(edids) if e}
        want = set()
        for kind, f in got.values():
            if kind == "mod":
                want |= set(re.findall(r"\b(ma_\w+)", self.omod[f].get("MNAM_TargetKWDs") or ""))
        out = {}
        for e, (kind, f) in got.items():
            if kind == "mod":
                out[e] = self.mod(f)
            elif kind == "weapon" and want & set(re.findall(r"\b(ma_\w+)", self.base.get(f, {}).get("Keywords") or "")):
                out[e] = self.weapon(f)
        return {e: v for e, v in out.items() if v}
