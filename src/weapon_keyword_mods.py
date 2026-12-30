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

Unique weapons come back separately, by name: every weapon in dist/unique_weapons_armour/
unique_weapons_armour.json, with its base weapon's keywords (Holy Fire is a Flamer) plus
what its built-in effect adds (Red Terror, Slasher Axe). See _unique_keywords().
"""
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


# keyword -> uniques whose BASE weapon carries it (Holy Fire is a Flamer), filled by load().
# The rest of a keyword's uniques only have it from a mod they come with (Perfect Storm).
UNIQUE_BUILT_IN = defaultdict(set)


def _path(pattern, pts):
    return tsv_source.newest(pattern, channel="pts" if pts else "live", required=False)


def _unique_keywords(weapons, expand, removes):
    """{keyword EDID: {unique weapon name}} for every unique on the Unique Weapons page.

    A unique is its base weapon plus the mods it comes with, so it carries the base weapon's
    keywords, plus what those mods add, minus what they remove. Read from the page's own data
    on every build, so a new unique lands in the lists by itself (Duchess, 28 Dec 2026).
    A unique the files give no base weapon for (not finished yet) only gets its mods' keywords."""
    path = spin.find_newest_tsv("WEAP_Export_*_Base.tsv")
    by_fid = {(r.get("WEAP_FormID") or "").strip().upper():
              {m for m in _KW.findall(r.get("Keywords") or "")} for r in spin.read_tsv(path)}
    by_name, listed = defaultdict(set), {}
    for _, name, kws in weapons:
        by_name[name] |= kws
        listed.setdefault(spin.name_key(name), name)      # "Love Tap" -> "Love-Tap", as listed
    out = defaultdict(set)
    for it in spin.unique_weapons():
        fid = (it.get("formId") or "").upper()
        kws = set(by_fid.get(fid) or by_name.get(it.get("base") or "") or ())
        built_in = set(kws)
        mods = [(m.get("formId") or "").upper() for m in it.get("uniqueMods") or []]
        for m in mods:
            kws -= removes.get(m, set())
        for m in mods:
            kws |= expand(m, frozenset())
        name = listed.get(spin.name_key(it["name"]), it["name"])
        for kw in kws:
            out[kw].add(name)
            if kw in built_in:
                UNIQUE_BUILT_IN[kw].add(name)
    return out


def load(weapons, pts=False):
    """weapons: iterable of (WEAP FormID, display name, {keyword EDIDs}) - the page's own
    player-weapon list. Returns ({WeaponType keyword: {(mod name, weapon name)}},
    {keyword: {unique weapon name}}, sources).
    Pairs where that weapon already carries the keyword are left out."""
    omod_props = _path("OMOD_Export_*_Properties.tsv", pts)
    omod_main = omod_props.replace("_Properties.tsv", ".tsv") if omod_props else None
    cobj_path = _path("COBJ_Export_*.tsv", pts)
    tmpl_path = _path("WEAP_Export_*_ObjectTemplate.tsv", pts)
    if not omod_props or not os.path.exists(omod_main) or not cobj_path:
        print("  [WARN] OMOD / COBJ export missing -- weapon mods omitted", file=sys.stderr)
        return {}, {}, {}

    adds, removes = defaultdict(set), defaultdict(set)
    for r in spin.read_tsv(omod_props):
        if r.get("PropertyName") == "Keywords" and r.get("FunctionType") == "ADD":
            m = re.match(r"(WeaponType\w+)\b", r.get("Value1") or "")
            if m:
                adds[r["OMOD_FormID"].upper()].add(m.group(1))
        elif r.get("PropertyName") == "Keywords" and r.get("FunctionType") == "REM":
            m = re.match(r"(\w+)", r.get("Value1") or "")
            if m:
                removes[r["OMOD_FormID"].upper()].add(m.group(1))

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

    uniques = _unique_keywords(weapons, expand, removes)
    out = defaultdict(set)
    for fid, o in omods.items():
        edid, name = (o.get("OMOD_EDID") or "").strip(), (o.get("FULL") or "").strip()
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


# ---------------------------------------------------------------------------
#  Damage each weapon / mod deals - for the finder's "Does not count" list
# ---------------------------------------------------------------------------
# damage word -> (DMGT EDID, the resistance its magic effects are checked against)
DAMAGE_TYPES = {
    "Fire": ("dtFire", {"FireResist"}),
    "Cryo": ("dtCryo", {"FrostResist"}),
    "Poison": ("dtPoison", {"PoisonResist"}),
    "Radiation": ("dtRadiationExposure", {"RadResistExposure"}),
    "Energy": ("dtEnergy", {"EnergyResist"}),
}
# Groups a challenge can be named after -> the keywords that put a weapon in it. A weapon in
# the group that misses the challenge's own check goes under "Does not count". The damage
# ones are the game's labels on grenades, whose damage sits on the explosion, not the weapon.
GROUP_KEYWORDS = {
    "Fire": {"WeaponTypeFireDamage"},
    "Cryo": {"WeaponTypeCryoDamage"},
    "Poison": {"WeaponTypePoisonDamage"},
    "Radiation": {"WeaponTypeRadiation"},
    "Explosive": {"WeaponTypeExplosive"},
}
_LEGENDARY_SLOT = re.compile(r"^ap_Legendary(\d)", re.I)


def _num(v):
    try:
        return float(v or 0)
    except ValueError:
        return 0.0


def load_damage(weapons, pts=False):
    """What deals each damage type, read from the game files (Duchess, 30 Dec 2026).

    Returns {damage word: {"weapons": {name}, "mods": {(mod, weapon)}, "legendary": {(mod, stars)}}}.
      - WEAP_Export_*_DNAM       the damage types a weapon is built with
      - OMOD_Export_*_Properties damage a mod ADDS (one that only scales the damage the
                                 weapon already has is not a source), and the enchantments
      - ENCH + MGEF exports      what those enchantments do (burning, freezing ...)
    The same "can a player have it" rules as load() apply."""
    dnam, props, ench, mgef = (_path(p, pts) for p in (
        "WEAP_Export_*_DNAM.tsv", "OMOD_Export_*_Properties.tsv", "ENCH_Export_*.tsv", "MGEF_Export_*[0-9].tsv"))
    cobj = _path("COBJ_Export_*.tsv", pts)
    tmpl = _path("WEAP_Export_*_ObjectTemplate.tsv", pts)
    if not (dnam and props and ench and mgef and cobj):
        print("  [WARN] damage exports missing -- 'Does not count' lists skipped", file=sys.stderr)
        return {}

    by_resist = {r: word for word, (_, rs) in DAMAGE_TYPES.items() for r in rs}
    by_dmgt = {d: word for word, (d, _) in DAMAGE_TYPES.items()}
    effect = {}
    for r in spin.read_tsv(mgef):
        m = re.match(r"(\w+)", r.get("ResistValue") or "")
        if m and m.group(1) in by_resist and (r.get("Archetype") or "") == "Damage":
            effect[(r.get("MGEF_FormID") or "").upper()] = by_resist[m.group(1)]
    enchants = defaultdict(set)
    for r in spin.read_tsv(ench):
        for i in range(1, 60):
            f = (r.get(f"Effect_{i}_MGEF_FID") or "").upper()
            if not f:
                break
            if f in effect and (_num(r.get(f"Effect_{i}_Magnitude")) > 0 or r.get(f"Effect_{i}_CURV_EID")):
                enchants[(r.get("ENCH_FormID") or "").upper()].add(effect[f])

    deals = defaultdict(set)
    for r in spin.read_tsv(props):
        fid, val = r["OMOD_FormID"].upper(), r.get("Value1") or ""
        if r.get("PropertyName") == "DamageTypeValues":
            m = re.match(r"(\w+)", val)
            curve = r.get("CurveTable") or ""
            curve = "" if curve.startswith("NULL") else curve
            adds = r.get("FunctionType") in ("ADD", "SET") and (curve or _num(r.get("Value2")) > 0)
            # "Split" mods hand part of the weapon's damage over to a second type. On a
            # weapon that already deals it, this only scales it (left out further down).
            split = (r.get("FunctionType") == "MUL+ADD" and "_Primary" not in curve
                     and (curve or _num(r.get("Value2")) > 0))
            if m and m.group(1) in by_dmgt and (adds or split):
                deals[fid].add(by_dmgt[m.group(1)])
        elif r.get("PropertyName") == "Enchantments" and r.get("FunctionType") != "REM":
            m = re.search(r"\[ENCH:([0-9A-Fa-f]{8})\]", val)
            if m:
                deals[fid] |= enchants.get(m.group(1).upper(), set())

    omods = {r["OMOD_FormID"].upper(): r for r in spin.read_tsv(props.replace("_Properties.tsv", ".tsv"))}

    def expand(fid, seen=frozenset()):
        if fid in seen or fid not in omods:
            return set()
        seen = seen | {fid}
        out = set(deals.get(fid, ()))
        for inc in _OMOD.findall(omods[fid].get("Includes_Flat") or ""):
            out |= expand(inc.upper(), seen)
        return out

    weapons = list(weapons)
    by_fid = {f.upper(): n for f, n, _ in weapons}
    by_target, listed = defaultdict(set), {}
    for f, n, kws in weapons:
        listed.setdefault(spin.name_key(n), n)
        for k in kws:
            by_target[k].add(f.upper())
    crafted = {(r.get("CNAM_FormID") or "").upper() for r in spin.read_tsv(cobj)
               if not spin.is_cut(r.get("COBJ_EDID"))}
    comes_with = set()
    for r in (spin.read_tsv(tmpl) if tmpl else []):
        if (r.get("WEAP_FormID") or "").upper() in by_fid:
            comes_with.update(f.upper() for f in _OMOD.findall(r.get("Include_Mod") or ""))

    out = {w: {"weapons": set(), "mods": set(), "legendary": set()}
           for w in list(DAMAGE_TYPES) + [g for g in GROUP_KEYWORDS if g not in DAMAGE_TYPES]}
    built = defaultdict(set)
    for r in spin.read_tsv(dnam):
        fid = (r.get("WEAP_FormID") or "").upper()
        for d in re.findall(r"(dt\w+):", r.get("DAMA_DamageTypes") or ""):
            if d in by_dmgt:
                built[fid].add(by_dmgt[d])
                if fid in by_fid:
                    out[by_dmgt[d]]["weapons"].add(by_fid[fid])
    for it in spin.unique_weapons():
        words = set(built.get((it.get("formId") or "").upper(), ()))
        for m in it.get("uniqueMods") or []:
            words |= expand((m.get("formId") or "").upper())
        for w in words:
            out[w]["weapons"].add(listed.get(spin.name_key(it["name"]), it["name"]))
    for fid, o in omods.items():
        edid, name = (o.get("OMOD_EDID") or "").strip(), (o.get("FULL") or "").strip()
        if not name or spin.is_cut(edid) or _NOT_A_MOD.search(edid) or _NOT_A_NAME.search(name):
            continue
        slot = o.get("AttachPoint_EDID") or ""
        words = expand(fid)
        star = _LEGENDARY_SLOT.match(slot)
        if star:
            if fid in crafted:
                for w in words:
                    out[w]["legendary"].add((name, star.group(1)))
            continue
        if not words or _SKIP_SLOT.search(slot) or (fid not in crafted and fid not in comes_with):
            continue
        targets = _KW.findall(o.get("MNAM_TargetKWDs") or "")
        if not targets:
            continue
        for wf in set.intersection(*(by_target.get(t, set()) for t in targets)):
            for w in words - built.get(wf, set()):
                out[w]["mods"].add((name, by_fid[wf]))
    return out
