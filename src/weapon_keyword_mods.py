"""weapon_keyword_mods.py - weapon mods that ADD a WeaponType* keyword to a weapon.

A Combat Rifle is not an Automatic weapon until an automatic receiver is on it,
and a Pipe gun is only a Rifle or a Pistol because of its stock or grip. Those
keywords live on the mod (OMOD), not on the weapon (WEAP), so a page that reads
only the WEAP export misses them. Shared by the Weapon Keyword Index and the
Challenge Keyword Finder so the two can never disagree (Duchess, 23 Dec 2026).

Everything is read from the game exports:
  - OMOD_Export_*_Properties.tsv   ADD Keywords WeaponTypeX  (what the mod adds)
  - OMOD_Export_*.tsv              Includes_Flat (a "Serrated Blade" gets Bleed from
                                   the shared parent mod it includes), and
                                   MNAM_TargetKWDs, the ma_* keyword(s) a weapon must
                                   carry for the mod to fit it
  - COBJ_Export_*.tsv              the recipe that crafts the mod
  - WEAP_Export_*_ObjectTemplate   mods the weapon can come with

A mod is only listed when a player can have it: it has an in-game name, is not cut,
and either a live recipe crafts it or a player weapon comes with it. Paints stay out.

Unique weapons (Red Terror, Slasher Axe) get theirs from a built-in effect instead of
a mod you fit. Those come back separately, named by dist/unique_weapons_armour/
unique_weapons_armour.json, matched on the effect's FormID.
"""
import json
import os
import re
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_spin_wheel_json as spin  # noqa: E402  (shared cut rule + TSV reader)
import tsv_source                     # noqa: E402

_KW = re.compile(r"(\w+)\s*(?:\"[^\[]*)?\[KYWD:")
_OMOD = re.compile(r"\[OMOD:([0-9A-Fa-f]{8})\]")
_NOT_A_MOD = re.compile(r"^(modcol|_PARENT|crmod|test_)|_PARENT_|TEMPLATE", re.I)
_NOT_A_NAME = re.compile(r"TEMPLATE|Custom (Name|Mod)", re.I)
_SKIP_SLOT = re.compile(r"customName|Appearance|Legendary", re.I)
ROOT = os.path.dirname(HERE)


def _path(pattern, pts):
    return tsv_source.newest(pattern, channel="pts" if pts else "live", required=False)


def _unique_names(pts):
    """{unique effect OMOD FormID: {unique weapon name}} from the Unique Weapons page data."""
    for sub in ((["pts"], []) if pts else ([],)):
        path = os.path.join(ROOT, "dist", *sub, "unique_weapons_armour", "unique_weapons_armour.json")
        try:
            items = json.load(open(path, encoding="utf-8")).get("items") or []
        except (OSError, ValueError):
            continue
        out = defaultdict(set)
        for it in items:
            if it.get("kind") != "Weapon" or it.get("isCut"):
                continue
            for m in it.get("uniqueMods") or []:
                if m.get("formId"):
                    out[m["formId"].upper()].add(it["name"])
        return out
    print("  [WARN] unique_weapons_armour.json missing -- unique weapons omitted", file=sys.stderr)
    return {}


def load(weapons, pts=False):
    """weapons: iterable of (WEAP FormID, display name, {keyword EDIDs}) - the page's own
    player-weapon list. Returns ({WeaponType keyword: {(mod name, weapon name)}},
    {WeaponType keyword: {unique weapon name}}, sources).
    Pairs where that weapon already carries the keyword are left out."""
    omod_props = _path("OMOD_Export_*_Properties.tsv", pts)
    omod_main = omod_props.replace("_Properties.tsv", ".tsv") if omod_props else None
    cobj_path = _path("COBJ_Export_*.tsv", pts)
    tmpl_path = _path("WEAP_Export_*_ObjectTemplate.tsv", pts)
    if not omod_props or not os.path.exists(omod_main) or not cobj_path:
        print("  [WARN] OMOD / COBJ export missing -- weapon mods omitted", file=sys.stderr)
        return {}, {}, {}

    adds = defaultdict(set)
    for r in spin.read_tsv(omod_props):
        if r.get("PropertyName") == "Keywords" and r.get("FunctionType") == "ADD":
            m = re.match(r"(WeaponType\w+)\b", r.get("Value1") or "")
            if m:
                adds[r["OMOD_FormID"].upper()].add(m.group(1))

    omods = {r["OMOD_FormID"].upper(): r for r in spin.read_tsv(omod_main)}

    crafted = {(r.get("CNAM_FormID") or "").upper() for r in spin.read_tsv(cobj_path)
               if not spin.is_cut(r.get("COBJ_EDID"))}

    weapons = list(weapons)
    by_fid = {fid.upper(): name for fid, name, _ in weapons}
    comes_with = set()
    for r in (spin.read_tsv(tmpl_path) if tmpl_path else []):
        if (r.get("WEAP_FormID") or "").upper() in by_fid:
            comes_with.update(f.upper() for f in _OMOD.findall(r.get("Include_Mod") or ""))

    # one display name can sit on several records: it "has" what any of them has
    name_kws = defaultdict(set)
    by_target = defaultdict(set)
    for fid, name, kws in weapons:
        name_kws[name] |= kws
        for k in kws:
            by_target[k].add(fid.upper())

    def expand(fid, seen):
        """Keywords a mod adds itself or through the parent mods it includes."""
        if fid in seen or fid not in omods:
            return set()
        seen = seen | {fid}
        out = set(adds.get(fid, ()))
        for inc in _OMOD.findall(omods[fid].get("Includes_Flat") or ""):
            out |= expand(inc.upper(), seen)
        return out

    uniques = defaultdict(set)
    unique_names = _unique_names(pts)
    out = defaultdict(set)
    for fid, o in omods.items():
        edid, name = (o.get("OMOD_EDID") or "").strip(), (o.get("FULL") or "").strip()
        if fid in unique_names and not spin.is_cut(edid):
            for kw in expand(fid, frozenset()):
                uniques[kw] |= unique_names[fid]
        if not name or spin.is_cut(edid) or _NOT_A_MOD.search(edid) or _NOT_A_NAME.search(name):
            continue
        if _SKIP_SLOT.search(o.get("AttachPoint_EDID") or ""):
            continue
        if fid not in crafted and fid not in comes_with:
            continue
        kws = expand(fid, frozenset())
        if not kws:
            continue
        targets = _KW.findall(o.get("MNAM_TargetKWDs") or "")
        if not targets:
            continue
        fits = set.intersection(*(by_target.get(t, set()) for t in targets))
        for wf in fits:
            wname = by_fid[wf]
            for kw in kws - name_kws[wname]:
                out[kw].add((name, wname))
    return dict(out), dict(uniques), {"modSource": os.path.basename(omod_props),
                                      "modRecipes": os.path.basename(cobj_path)}
