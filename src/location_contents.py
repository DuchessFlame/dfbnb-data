#!/usr/bin/env python3
r"""
location_contents.py - "What's There" on the All Locations page.

What is physically placed at each location: pre-war food that is always there, other
guaranteed food / drink / chems, eggs, apparel, power armour pieces and frames, weapons, magazine and bobblehead spots, plans, plants,
ore, workbenches, stash and storage boxes, ammo and first aid boxes.
Called by build_locations_json.py. Nothing here is typed per location or per item.

WHERE EACH PIECE COMES FROM
===========================
Placements  LOCITEMS_Export_* (tools/esm_location_contents.py), read straight from the
            CELL / WRLD groups of SeventySix.esm. Things switched off when the world loads
            (quest / event only) are already left out.
Which place an outdoor cell belongs to
            the game's own Location (LCTN) cell list - the same list that decides which name
            pops up when you walk in. A cell no listed place owns goes to a map marker within
            one cell width; anything further out is wilderness and is left off.
Which place an interior belongs to
            its name, when a listed place has that name; else the interior's own Location; else the
            door you walk in through; else the listed place whose name its own name starts with.
            Instanced "Dungeon" copies are one place, counted once (spawns_engine.instances).
What a spot gives
            rng76 on the leveled list placed there. Chance shown whenever it is under 100%.
            Food, drink and chems: ONLY spots that always have it (Duchess, 30 Dec 2026).
Plants      sorted by what you pick, not by the plant's name (Duchess, 1 Jan 2027). A crop is anything
            a C.A.M.P. food recipe grows from itself + fertilizer, so Corn (farms and planters)
            and Wild Corn are both plantable, on their own lines. A Wild Tato Blossom gives a flower, so it is not Tato.
Eggs        raw eggs (the game's IngredientTypeEgg keyword, minus cooked and pre-war food), lying
            about, in a nest or as a clutch. These DO show under 100%, like plants.
Weapons     many spots are tiered by level: a pipe gun at level 1, the Minigun from 35. The page
            names the top one and the level it starts at. Trap guns are left out.
Magazines / bobbleheads
            the same world list and the same chance as their location guides.
"""
from __future__ import annotations

import csv
import json
import os
import re
from collections import OrderedDict, defaultdict

import plan_sources
import rate_format
import rng76
import tsv_source
from spawns_engine import instances

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
CELL = 4096.0
APPALACHIA = "0025DA15"
SURE = 0.99995

CROPS, PLANTS = "Plantable Crops", "Other Plants (Not Plantable)"
GROUPS = ["Pre-War Food", "Other Food, Drinks & Chems", "Apparel", "Magazines", "Bobbleheads",
          "Power Armour", "Power Armour Frames", "Weapons",
          "Plans & Recipes", CROPS, PLANTS, "Eggs", "Ore, Wood & Resources", "Workbenches",
          "Stash & Storage Boxes", "Ammo & First Aid Boxes"]
# test and holding rooms no player can reach
DEV_CELL = re.compile(r"^(z*cut|zzz|debug|warehouse|packin|test|qa|76qa|76holding|76ds|76test|76quest)|debug|testcell", re.I)
NUKED = re.compile(r"NukeRegion|NukeFlora|NukeMineral|StormNuke|Radstorm|NukaFlora", re.I)
MAX_NAMES = 6


def _rows(path):
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        yield from csv.DictReader(f, delimiter="\t")


def _norm(s):
    return re.sub(r"^the ", "", re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip())


class Records:
    """Names, keywords and leveled lists, all from the exports of one channel."""

    def __init__(self, channel):
        new = lambda pat: tsv_source.newest(pat, channel=channel, required=False) or \
            tsv_source.newest(pat, channel="live")
        self.name, self.edid, self.sig, self.kw = {}, {}, {}, defaultdict(set)

        def load(pat, sig, fid, edid, full, kwcol=None):
            for r in _rows(new(pat)):
                f = (r.get(fid) or "").strip().upper()
                if not f:
                    continue
                self.name[f], self.edid[f], self.sig[f] = (r.get(full) or "").strip(), r.get(edid) or "", sig
                for c, v in r.items():
                    if c and v and kwcol and re.fullmatch(kwcol, c):
                        self.kw[f] |= set(re.findall(r"[A-Za-z]\w+(?=\[|:KYWD)", v))
        load("ALCH_Export_*.tsv", "ALCH", "ALCH_FormID", "ALCH_EDID", "FULL", r"Keywords_Flat")
        load("BOOK_Export_*.tsv", "BOOK", "FormID", "EDID", "FULL")
        load("MISC_Export_*.tsv", "MISC", "FormID", "EDID", "FULL")
        load("CONT_Export_*.tsv", "CONT", "FormID", "EDID", "FULL", r"KW\d+")
        load("FURN_Export_*_FURN.tsv", "FURN", "FURN_FormID", "FURN_EDID", "FURN_FULL", r"KW_\d+")
        load("ARMO_Export_*_SLOTS.tsv", "ARMO", "ARMO_FormID", "ARMO_EDID", "ARMO_FULL")
        load("WEAP_Export_*_Base.tsv", "WEAP", "WEAP_FormID", "WEAP_EDID", "WEAP_FULL")
        weap_kw = {(r["WEAP_FormID"] or "").upper(): r.get("Keywords") or "" for r in _rows(new("WEAP_Export_*_Base.tsv"))}
        from add_weapon_groups import ALIASES
        # Weapons a player can use = the Weapon Keyword Index's list (no enemy or prop weapons,
        # no binoculars).
        p = os.path.join(REPO, "dist", *(["pts"] if channel == "pts" else []), "weapon_keywords.json")
        if not os.path.exists(p):
            p = os.path.join(REPO, "dist", "weapon_keywords.json")
        usable = {w for g in json.load(open(p, encoding="utf-8"))["groups"] for w in g["weapons"]}
        self.weapons = set()
        for f, kws in weap_kw.items():
            self.kw[f] = set(re.findall(r"WeaponType\w+", kws))
            # A gun's record name can be half a name ("10mm", "Pipe", "Laser"): the rest comes
            # from its parts in game. Use the site's full name when it only adds to it.
            raw, full = self.name[f], ALIASES.get(self.edid[f], "")
            if self.name[f] and full.startswith(self.name[f] + " "):
                self.name[f] = full
            if {raw, self.name[f]} & usable:
                self.weapons.add(f)
        load("FLOR_Export_*.tsv", "FLOR", "FLOR_FormID", "FLOR_EDID", "FLOR_FULL")
        self.produce = {(r["FLOR_FormID"] or "").upper(): (r.get("Produce") or "").split(":")[0].upper()
                        for r in _rows(new("FLOR_Export_*.tsv"))}
        self.body = {(r["ARMO_FormID"] or "").upper() for r in _rows(new("ARMO_Export_*_SLOTS.tsv"))
                     if re.search(r"BODY|Coverall|Torso", r.get("BOD2_FirstPersonFlagLabels") or "")}
        self.power, sets = set(), defaultdict(set)
        for r in _rows(new("ARMO_Export_*_SLOTS.tsv")):
            f = (r["ARMO_FormID"] or "").upper()
            if "ArmorTypePower" in (r.get("Keywords_EDID_Flat") or "") or "_PowerArmor_" in r["ARMO_EDID"]:
                self.power.add(f)
                m = re.match(r"Armor_PowerArmor_([A-Za-z0-9]+)_(Helmet|Torso|ArmLeft|ArmRight|LegLeft|LegRight)$", r["ARMO_EDID"])
                if m and r.get("ARMO_FULL"):
                    sets[m.group(1)].add(r["ARMO_FULL"])
        # "T45" -> "T-45", off the start all six pieces of the set share
        self.pa_set = {k: re.sub(r"\s*(Power|Armor)?\s*$", "", os.path.commonprefix(sorted(v)))
                       for k, v in sets.items() if len(v) > 1}
        self.prewar_kw = _prewar_keywords(new("CHAL_Export_*.tsv"))
        dist = os.path.join(REPO, "dist", "pts") if channel == "pts" else os.path.join(REPO, "dist")
        p = os.path.join(dist, "apparel_formids.json")
        if not os.path.exists(p):
            p = os.path.join(REPO, "dist", "apparel_formids.json")
        self.apparel = {f.upper() for f in json.load(open(p, encoding="utf-8"))["formids"]}

        self.globs = {(r.get("FormID") or "").upper(): r.get("FLTV") for r in _rows(new("GLOB_Export_*.tsv"))}
        self.entries, self.list_edid = defaultdict(list), {}
        for r in _rows(new("LVLI_Export_*_LVLI_Entries.tsv")):
            par = (r.get("LVLI_FormID") or "").upper()
            self.list_edid[par] = r.get("LVLI_EDID") or ""
            t = (r.get("LVLO_Reference") or "").split(":")
            if par and t[0]:
                self.entries[par].append((t[0].upper(), t[-1], [v for k, v in r.items()
                                          if k and re.fullmatch(r"Cond\d+", k) and v],
                                          self._level(r)))
        root = os.path.dirname(new("LVLI_Export_*_LVLI_Entries.tsv"))
        self.rng = rng76.Rng76Data.from_tsv_root(root).resolver
        blank = lambda v: not (v or "").strip() or re.fullmatch(r"0(\.0+)?", v.strip())
        self.no_cn = {(r.get("LVLI_FormID") or "").upper() for r in _rows(new("LVLI_Export_*_LVLI_List.tsv"))
                      if all(blank(r.get(c)) for c in ("LVCV_ChanceNoneValue", "LVLG_ChanceNoneGlobal",
                                                       "LVCT_ChanceNoneCurve"))}
        # an entry's own ChanceNone rules the shortcut in appearance() out too
        self.no_cn -= {(r.get("LVLI_FormID") or "").upper() for r in _rows(new("LVLI_Export_*_LVLI_Entries.tsv"))
                       if not all(blank(r.get(c)) for c in ("LVOV_ChanceNoneValue", "LVOG_ChanceNoneGlobal",
                                                            "LVOC_ChanceNoneCurve"))}
        # crops: workshop recipes made of fertilizer + one thing a plant gives
        by_edid = {self.edid[f]: f for f, s in self.sig.items() if s == "ALCH"}
        self.crops = set()
        for r in _rows(new("COBJ_Export_*.tsv")):
            need = [x.split(":")[0] for x in (r.get("FVPA") or "").split("|") if x]
            if "Workshop" in (r.get("BNAM_EDID") or "") and len(need) == 2 and "c_Fertilizer" in need \
                    and not plan_sources.is_cut_content(r.get("COBJ_EDID") or ""):
                self.crops |= {by_edid[x] for x in need if x in by_edid}
        cooked = {(r.get("CNAM_FormID") or "").upper() for r in _rows(new("COBJ_Export_*.tsv"))}
        self.eggs = {f for f, s in self.sig.items() if s == "ALCH" and "IngredientTypeEgg" in self.kw[f]
                     and f not in cooked and not self.kw[f] & self.prewar_kw}
        # activators whose script gives an egg, and nests / clusters whose loot list does
        self.egg_from = {}
        for r in _rows(new("ACTI_Export_*_ACTI.tsv")):
            got = set(re.findall(r"=([0-9A-F]{8}):\w+:ALCH", r.get("VMAD_Scripts") or "")) & self.eggs
            if got:
                self.egg_from[r["ACTI_FormID"].upper()] = [(e, 1.0, "") for e in sorted(got)]
        for r in _rows(new("LVLI_Export_*_LVLI_Refs.tsv")):
            lst = (next(iter(r.values())) or "").upper()
            for c in re.findall(r"([0-9A-F]{8}):\w*(?:nest|egg)\w*:CONT", "|".join(v for v in r.values() if isinstance(v, str)), re.I):
                got = self.leaves(lst) & self.eggs
                self.egg_from[c] = [(e, self.rng.appearance_prob(lst, {e}), self.name.get(c, "")) for e in sorted(got)]
        self.where_memo = {}
        self.loc_kw, self.loc_parent = {}, {}
        for r in _rows(new("LCTN_Export_*_LCTN.tsv")):
            f = (r.get("LCTN_FormID") or "").upper()
            self.loc_kw[f] = {m for k, v in r.items() if k and v and re.fullmatch(r"KW_\d+", k)
                              for m in re.findall(r"LocTheme\w+", v)}
            self.loc_parent[f] = (r.get("PNAM_ParentLocation") or "").split(":")[0].strip().upper()

    def _level(self, r):
        """The player level a list entry starts at: a MinLvl global, else its own number."""
        for c in ("LVLG_MinimumLevelGlobal", "LVOG_ChanceNoneGlobal"):
            if rng76.is_min_level_glob(r.get(c) or ""):
                return float(self.globs.get(r[c].split(":")[0].upper()) or 1)
        return float(r.get("LVLV_MinimumLevel") or 1)

    def top(self, fid, at):
        """(what a high enough level gets, that level). A list without "calculate from all
        levels" only ever uses its highest open tier. Level 0 = nothing changes with level."""
        n = self.live(fid, at)
        if not n:
            return set(), 0
        best = max(e[3] for e in n)
        if self.rng.lvli.flags_for(fid)["level_filter"] or min(e[3] for e in n) == best:
            return self.leaves(fid, at), 0
        got = set().union(*(self.leaves(e[0], at) if e[0] in self.entries else {e[0]} for e in n if e[3] == best))
        low = set().union(*(self.leaves(e[0], at) if e[0] in self.entries else {e[0]} for e in n if e[3] < best))
        names = lambda s: {self.name.get(x) for x in s}
        return got, (0 if names(low) <= names(got) else int(best))

    def where(self, lctn):
        """(a Location and all its parents, the nearest LocTheme* keywords among them)."""
        if lctn not in self.where_memo:
            chain, themes = [], set()
            while lctn and lctn not in chain:
                chain.append(lctn)
                themes = themes or self.loc_kw.get(lctn, set())
                lctn = self.loc_parent.get(lctn)
            self.where_memo[chain[0] if chain else ""] = (frozenset(chain), frozenset(themes))
            lctn = chain[0] if chain else ""
        return self.where_memo[lctn]

    def live(self, fid, at=None):
        """A list's entries that can roll at this place: the ones tied to another region or
        another kind of building are dropped (recipes by region, clothes by LocTheme)."""
        if at is None:
            return self.entries[fid]
        chain, themes = at
        out = []
        for e in self.entries[fid]:
            ok = True
            for c in e[2]:
                if not c.rstrip().endswith("10000000 1.000000"):        # only plain "== 1" tests
                    continue
                if "GetInCurrentLocation" in c:
                    ok &= bool(set(re.findall(r"LCTN:([0-9A-F]{8})", c)) & chain)
                elif "EditorLocationHasKeyword" in c:
                    ok &= bool(set(re.findall(r"LocTheme\w+", c)) & themes)
            if ok:
                out.append(e)
                if self.rng.lvli.flags_for(fid)["first_match"] and self.rng.extract_grp_chance(e[2]) is None:
                    break
        return out

    def leaves(self, fid, at=None):
        out, seen, stack = set(), set(), [fid]
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            if n in self.entries:
                stack += [e[0] for e in self.live(n, at)]
            else:
                out.add(n)
        return out

    def appearance(self, fid, at):
        """Chance that the spot has anything. rng76 does the maths; the two cases handled
        here are the ones it can't see from a list on its own: which region / building the
        spot is in, and a list whose ONE entry has a GetRandomPercent gate (when that fails
        nothing spawns, but a pick-one list is scored as if something always wins)."""
        n = self.live(fid, at)
        if fid in self.no_cn and len(n) == 1 and n[0][0] in self.entries:
            gate = self.rng.extract_grp_chance(n[0][2])
            return (1.0 if gate is None else gate) * self.appearance(n[0][0], at)
        return self.rng.appearance_prob(fid, self.leaves(fid))


def _prewar_keywords(chal_path):
    """Bethesda's own "Pre-war Food" keyword, off the Eat / Collect Pre-war Food challenges."""
    from build_pre_war_food_guide import FALLBACK_KEYWORD
    out = set()
    for r in _rows(chal_path):
        for k, v in r.items():
            if k and k.startswith("Cond") and v and "HasKeyword" in v:
                out |= set(re.findall(r'(\w+) "Pre-war Food" \[KYWD', v, re.I))
    return out or {FALLBACK_KEYWORD}


def _chance(p):
    return "" if p is None or p >= SURE else rate_format.fmt_rate(p)


def _join(names):
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " or " + names[-1]


class Classifier:
    """base record -> [(group, name, chance, one-of names)] for one placement."""

    def __init__(self, rec):
        from spawns_configs import bobbleheads, magazines
        self.r, self.memo = rec, {}
        self.spots = {magazines.WORLD_LIST_ID: ("Magazines", "Random magazine", magazines.world_spawn_rate()[0]),
                      bobbleheads.WORLD_LIST_ID: ("Bobbleheads", "Random bobblehead", bobbleheads.world_spawn_rate()[0])}
        self.magazine = magazines.PICKUP_EDID_RE

    def __call__(self, base, sig, lctn):
        at = self.r.where(lctn) if sig == "LVLI" else None
        key = (base, at)
        if key not in self.memo:
            self.memo[key] = self._list(base, at) if sig == "LVLI" else self._one(base, sig)
        return self.memo[key]

    def _one(self, f, sig, p=1.0):
        r, name, edid = self.r, self.r.name.get(f, ""), self.r.edid.get(f, "")
        if f in r.egg_from:
            for e, chance, box in r.egg_from[f]:
                nest = "" if not box else " (in a %s)" % box
                return ("Eggs", r.name[e] + nest, _chance(chance), [])
            return None
        if not name or plan_sources.is_cut_content(edid):
            return None
        if sig == "ALCH" and f in r.eggs:
            return ("Eggs", name, _chance(p), [])
        if sig == "ALCH":
            return (self._food([f]), name, _chance(p), []) if p >= SURE else None
        if sig == "ARMO":
            if f in r.power:
                return ("Power Armour", name, _chance(p), [])
            return ("Apparel", name, _chance(p), []) if f in r.apparel else None
        if sig == "WEAP":
            return ("Weapons", name, _chance(p), []) if f in r.weapons else None
        if sig == "BOOK":
            if self.magazine.match(edid):
                return ("Magazines", name, _chance(p), [])
            return ("Plans & Recipes", name, _chance(p), []) if self._plan(f) else None
        if sig == "FLOR":
            return self._plant(f, p)
        if sig == "FURN":
            kws = r.kw[f]
            if "FurnitureTypePowerArmor" in kws:
                return self._frames([f], p)
            if "Workbench_General" in kws and "BlockPlayerActivation" not in kws:
                return ("Workbenches", name, "", [])
        if sig == "CONT":
            if re.search(r"empty|nest|egg", edid, re.I):         # a nest with an egg in it is handled above
                return None
            if "Workbench_General" in r.kw[f]:
                return ("Workbenches", name, "", [])
            storage = any(k == "StashBoxKeyword" or k.startswith("LimitedTypeStorageKeyword") for k in r.kw[f])
            if storage or name in self._storage_names():
                return ("Stash & Storage Boxes", re.sub(r"^My ", "", name), "", [])
            return ("Ammo & First Aid Boxes", name, "", [])
        return None

    def _frames(self, fids, p):
        """Power armour frames: which set is on it, off the frame's own EditorID."""
        names = set()
        for f in fids:
            e = self.r.edid[f]
            if re.search(r"debug|qacell", e, re.I):
                return None
            tok = re.search(r"PowerArmorFurniture_?([A-Z][A-Za-z]*\d*)", e)
            made = self.r.pa_set.get(tok.group(1), "") if tok else ""
            names.add((made + (" (full set)" if "_Full" in e else "")) if made else "Bare frame")
        names = sorted(names)
        return ("Power Armour Frames", _join(names), _chance(p), [])

    def _weapon_kind(self, fids):
        kws = [self.r.kw[f] for f in fids]
        for kind, pat in (("grenade", r"Grenade|Thrown"), ("mine", r"Mine$"), ("melee weapon", r"Melee|Unarmed")):
            if all(any(re.search(pat, k) for k in ks) for ks in kws):
                return kind
        return "gun" if not any("Melee" in k or "Unarmed" in k for ks in kws for k in ks) else "weapon"

    def _storage_names(self):
        if not hasattr(self, "_sn"):
            # a name most of whose containers are storage ("My Stash Box", not "Meat Bag")
            yes, every = defaultdict(int), defaultdict(int)
            for f, s in self.r.sig.items():
                if s == "CONT" and self.r.name[f]:
                    every[self.r.name[f]] += 1
                    yes[self.r.name[f]] += any(k == "StashBoxKeyword" or k.startswith("LimitedTypeStorageKeyword")
                                               for k in self.r.kw.get(f, ()))
            self._sn = {n for n, c in yes.items() if c * 2 > every[n]}
        return self._sn

    def _plan(self, f):
        return bool(re.match(r"(Plan|Recipe):", self.r.name.get(f, "")))

    def _food(self, fids):
        return "Pre-War Food" if all(self.r.kw[f] & self.r.prewar_kw for f in fids) else "Other Food, Drinks & Chems"

    def _plant(self, f, p=1.0):
        """A harvestable: plants give an ingredient, ore / wood / deposits give scrap."""
        r = self.r
        got = r.leaves(r.produce.get(f, "")) if r.produce.get(f) else set()
        got = {g for g in got if g in r.sig}
        if not got:                                     # picked-clean model, scenery
            return None
        if got <= r.eggs:
            return ("Eggs", r.name[f], _chance(p), [])
        plant = re.search(r"flora|plant", r.edid[f], re.I) or all(r.sig[g] == "ALCH" for g in got)
        if got <= r.crops:
            wild = "Wild " if r.name[f].startswith("Wild ") else ""
            return (CROPS, wild + re.sub(r"^Wild ", "", r.name[min(got)]), _chance(p), [])
        name = re.sub(r"^Wild ", "", r.name[f]) if plant else r.name[f]
        if re.search(r"[a-z][A-Z]", name):              # "BloodLeaf" -> "Bloodleaf"
            name = name.capitalize()
        return (PLANTS if plant else "Ore, Wood & Resources", name, _chance(p), [])

    def _list(self, f, at):
        r = self.r
        if plan_sources.is_cut_content(r.list_edid.get(f, "")) or f not in r.entries:
            return None
        if f in self.spots:
            g, name, p = self.spots[f]
            return (g, name, _chance(p), [])
        leaves = r.leaves(f)
        sigs = {r.sig.get(x, "") for x in leaves}
        if sigs == {"FLOR"} or (sigs <= {"FLOR", ""} and "FLOR" in sigs):
            # The normal plant or vein. Its nuke-zone twin and its picked model are other
            # entries of the same list, chosen by condition.
            for child, csig, conds, _lvl in r.entries[f]:
                if csig != "FLOR" or any(NUKED.search(c) for c in conds):
                    continue
                got = self._plant(child, 1.0)
                if got:
                    gate = r.rng.extract_grp_chance(conds)
                    return self._plant(child, 1.0 if gate is None else gate)
            return None
        here = r.leaves(f, at) or leaves
        p = r.appearance(f, at)
        if sigs == {"ALCH"} and leaves <= r.eggs:
            return self._pool("Eggs", here, p, "egg")
        if sigs == {"ALCH"}:
            if p < SURE:
                return None
            return self._pool(self._food(leaves), here, p, "item")
        if sigs == {"FURN"} and all("FurnitureTypePowerArmor" in r.kw[x] for x in leaves):
            return self._frames(leaves, p)
        if sigs == {"WEAP"}:
            if r.list_edid[f].startswith("TrapGun"):
                return None
            got, level = r.top(f, at)
            got &= r.weapons
            row = self._pool("Weapons", got, p, self._weapon_kind(got))
            return row + (level,) if row and level else row
        if sigs == {"ARMO"} and leaves <= r.power:
            return self._pool("Power Armour", here, p, "power armour piece")
        if sigs == {"ARMO"} and leaves <= r.apparel:
            body = sum(x in r.body for x in leaves) * 2 > len(leaves)
            return self._pool("Apparel", here, p, "outfit" if body else "headwear")
        plans = [x for x in leaves if self._plan(x)]
        if plans and len(plans) * 2 > len(leaves):
            kind = "recipe" if all(r.name[x].startswith("Recipe:") for x in plans) else "plan"
            return self._pool("Plans & Recipes", here, p, kind)
        return None

    def _pool(self, group, leaves, p, kind):
        names = sorted({self.r.name.get(x, "") for x in leaves} - {""})
        if not names:
            return None
        if len(names) == 1:
            return (group, names[0], _chance(p), [])
        if len(names) <= 4 and group != "Plans & Recipes":
            return (group, _join(names), _chance(p), [])
        return (group, "Random " + kind, _chance(p), names if len(names) <= MAX_NAMES else [])


class Places:
    """Which listed location a cell belongs to."""

    def __init__(self, markers, rec, channel, aliases):
        get = lambda s: tsv_source.newest(f"LOCITEMS_Export_*_{s}.tsv", channel=channel, required=False)
        self.path = get("Placements")
        self.markers = markers
        self.owner = defaultdict(list)
        for i, m in enumerate(markers):
            for l in m["_all"]:
                self.owner[l].append(i)
        self.cell_loc = defaultdict(set)
        for r in _rows(get("Cells")):
            self.cell_loc[(r["World"], int(r["GridX"]), int(r["GridY"]))].add(r["LCTN_FormID"])
        # A place whose Location owns no cells (Charleston Herald sits inside Charleston's)
        # shares the cell its marker stands in; the nearest marker then decides.
        has = set().union(*self.cell_loc.values()) if self.cell_loc else set()
        self.guest = defaultdict(set)
        # A Location two markers claim (the two Whitespring entrances) is shared with every
        # marker standing inside it (The Whitespring Resort itself), nearest first.
        stands = defaultdict(set)
        for i, m in enumerate(markers):
            if m["x"] is not None and not m.get("cut"):
                stands[(APPALACHIA, int(m["x"] // CELL), int(m["y"] // CELL))].add(i)
        for l, own in list(self.owner.items()):
            if len(own) > 1:
                inside = {i for k, ls in self.cell_loc.items() if l in ls for i in stands.get(k, ())}
                self.owner[l] = sorted(set(own) | inside)
        for i, m in enumerate(markers):
            if m["x"] is not None and not m.get("cut") and not (set(m["_all"]) & has):
                self.guest[(APPALACHIA, int(m["x"] // CELL), int(m["y"] // CELL))].add(i)
        self.doors = defaultdict(list)
        for r in _rows(get("Doors")):
            self.doors[r["ToCell"]].append(r)
        names = defaultdict(list)
        for i, m in enumerate(markers):
            if not m.get("cut"):
                names[_norm(m["label"])].append(i)
        self.by_name = {k: v[0] for k, v in names.items() if len(v) == 1}
        self.alias = {_norm(k): _norm(v) for k, v in aliases.items()}
        self.xy = [(m["x"], m["y"], i) for i, m in enumerate(markers) if m["x"] is not None and not m.get("cut")]
        self.info, self.memo = {}, {}

    def near(self, x, y, among=None, reach=None):
        best = min((((a - x) ** 2 + (b - y) ** 2, i) for a, b, i in self.xy if among is None or i in among),
                   default=None)
        return best[1] if best and (reach is None or best[0] <= reach ** 2) else None

    def outdoor(self, world, gx, gy, x, y):
        own = {i for l in self.cell_loc.get((world, gx, gy), ()) for i in self.owner.get(l, ())}
        own |= self.guest.get((world, gx, gy), set())
        if len(own) == 1:
            return next(iter(own))
        if own:
            return self.near(x, y, own)
        return self.near(x, y, reach=CELL) if world == APPALACHIA else None

    def indoor(self, cell, seen=()):
        if cell in self.memo:
            return self.memo[cell]
        edid, name, loc = self.info.get(cell, ("", "", ""))
        got = None
        if not DEV_CELL.search(edid) and not plan_sources.is_cut_content(edid):
            own = self.owner.get(loc, [])
            key = _norm(name)
            if key:
                got = self.by_name.get(self.alias.get(key, key))
            if got is None and len(own) == 1:
                got = own[0]
            for d in self.doors.get(cell, []) if got is None else []:
                if d["FromWorld"]:
                    x, y = float(d["X"]), float(d["Y"])
                    got = self.outdoor(d["FromWorld"], int(x // CELL), int(y // CELL), x, y)
                elif d["FromCell"] not in seen:
                    got = self.indoor(d["FromCell"], seen + (cell,))
                if got is not None:
                    break
            if got is None and key:                      # "Vault 63 Engineering Sector" -> Vault 63
                pre = [k for k in self.by_name if key.startswith(k + " ")]
                got = self.by_name[max(pre, key=len)] if pre else None
        self.memo[cell] = got
        return got


def build(markers, channel, aliases):
    """{marker index: [{group, items: [{name, qty, chance?, one_of?}]}]}, plus a report line."""
    if not tsv_source.newest("LOCITEMS_Export_*_Placements.tsv", channel=channel, required=False):
        if channel == "live":
            return {}, "no LOCITEMS export"
        channel = "live"                       # PTS not exported yet: the live file, never blank
    rec = Records(channel)
    places = Places(markers, rec, channel, aliases)
    classify = Classifier(rec)
    rows = list(_rows(places.path))
    for r in rows:
        if r["CellFormID"]:
            places.info[r["CellFormID"]] = (r["CellEDID"], r["CellName"], r["CellLocation"])
    twins = instances.twin_map({int(c, 16): (e, n) for c, (e, n, _l) in places.info.items()})

    # Rooms that are the same room several times over (the seven Vault 76 start rooms): same
    # name, same place, and at least 90% the same contents. Counted once.
    inside = defaultdict(lambda: defaultdict(int))
    for r in rows:
        if r["CellFormID"] and r["CellName"]:
            inside[r["CellFormID"]][r["BaseFormID"]] += int(r["Count"])
    firsts = defaultdict(list)
    for c in sorted(inside, key=lambda c: (-sum(inside[c].values()), c)):
        i = places.indoor(c)
        if i is None or int(c, 16) in twins or sum(inside[c].values()) < 10:
            continue
        for d in firsts[(i, places.info[c][1])]:
            both = set(inside[c]) | set(inside[d])
            same = sum(min(inside[c][b], inside[d][b]) for b in both)
            if same >= 0.9 * sum(max(inside[c][b], inside[d][b]) for b in both):
                twins[int(c, 16)] = int(d, 16)
                break
        else:
            firsts[(i, places.info[c][1])].append(c)

    main = defaultdict(int)                    # (cell, base) -> count, for instanced copies
    for r in rows:
        if r["CellFormID"]:
            main[(int(r["CellFormID"], 16), r["BaseFormID"])] += int(r["Count"])
    out = defaultdict(lambda: defaultdict(int))
    stats = defaultdict(int)
    for r in rows:
        n = int(r["Count"])
        if r["CellFormID"]:
            c = int(r["CellFormID"], 16)
            if c in twins:
                n = max(0, n - main.get((twins[c], r["BaseFormID"]), 0))
                if not n:
                    continue
            home = "%08X" % twins[c] if c in twins else r["CellFormID"]      # a copy sits where its original does
            loc, i = r["CellLocation"], places.indoor(home)
        else:
            gx, gy = int(r["GridX"]), int(r["GridY"])
            i = places.outdoor(r["World"], gx, gy, float(r["X"]), float(r["Y"]))
            loc = next(iter(sorted(places.cell_loc.get((r["World"], gx, gy), ()))), "")
        got = classify(r["BaseFormID"], r["Sig"], loc) if i is not None else None
        if not got:
            if i is None:
                stats["away"] += n
            continue
        g, name, chance, one_of = got[:4]
        out[i][(g, name, chance, tuple(one_of), got[4] if len(got) > 4 else 0)] += n
        stats["listed"] += n
    res = {}
    for i, items in out.items():
        groups = OrderedDict((g, []) for g in GROUPS)
        for (g, name, chance, one_of, level), n in sorted(items.items(), key=lambda t: (bool(t[0][2]), t[0][1].lower(), t[0][2])):
            row = {"name": name, "qty": n}
            if chance:
                row["chance"] = chance
            if one_of:
                row["one_of"] = list(one_of)
            if level:
                row["level"] = level
            groups[g].append(row)
        res[i] = [{"group": g, "items": v} for g, v in groups.items() if v]
    return res, (f"{stats['listed']} things at {len(res)} places, from {os.path.basename(places.path)}; "
                 f"{stats['away']} not at a listed place")


def _trim(row):
    while not row[-1]:
        row.pop()
    return row


def write(path, contents, channel, report):
    """dist/locations/whats_there.json: one line per place, small enough for phones.
    places[id] = [[group, [[name, how many, chance or "", [one of these], from level], ...]], ...]
    Empty values at the end of a row are left off."""
    lines = []
    for lid, groups in sorted(contents.items()):
        val = [[g["group"], [_trim([x["name"], x["qty"], x.get("chance", ""), x.get("one_of", []), x.get("level", 0)])
                             for x in g["items"]]] for g in groups]
        lines.append(json.dumps(lid) + ":" + json.dumps(val, ensure_ascii=False, separators=(",", ":")))
    head = json.dumps({"version": 1, "channel": channel, "source": report}, ensure_ascii=False)[:-1]
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(head + ', "places": {\n' + ",\n".join(lines) + "\n}}\n")
