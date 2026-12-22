#!/usr/bin/env python3
"""
harvest_boosts.py - which perk cards, magazines, teas and grenades give you more
from each plant and each animal, read from the game files. One engine for:

  dist/harvest_boosts.json            /df/farming/plant-harvest-boosts/
                                      /df/farming/meat-harvest-boosts/
  build_build_menu_items_json.py      the Harvest Boosts block on every crop
                                      on /df/camp/food/

Nothing about a plant or animal is typed here. What each boost is tied to:

  Backwoodsman 4   the plant's own harvest list (LVLI): extra entries that need
                   Magazine_Backwoodsman04Effect. One is a roll against
                   Backwoodsman04_Chance_Global; crops have a second, with no
                   roll, that needs LocationHasPlayerOwnedWorkshop.
  Verdant Season   same list, entries on SQ_VerdantSeasonExtraHarvestChance.
  Green Thumb      PERKEP "Mod ingredients harvested" x2 on flora that carries
                   the keyword PerkGreenThumbValidFlora.
  Tune-Up (Sam)    same entry point, same keyword.
  Gamma Green Tea  adds the perk SSE_HarvestFlowers: +1 on SSE_PerkHarvestFlowers.
  Turbo-Fert       the form list W05_TurboFert_MagicEffect_AllowedForms, which
                   the grenade's magic effect points at. Planted crops only: the
                   wild (UseLPI_) versions are separate records and not on it.
  Butcher's Bounty / Backwoodsman 1
                   PERKEP "Mod Item Spawn Count" +1 on meat (Butcher's Bounty
                   also blood) from races with ActorTypeForButchersBountyPerk.

  python src/harvest_boosts.py          live exports (tsv/)     -> dist/
  python src/harvest_boosts.py --pts    PTS exports  (tsv/pts/) -> dist/pts/

Stops, writing nothing, when a boost can't be found or a known plant comes out
wrong (self_check) - a renamed record must not publish an empty column.
"""
import argparse
import collections
import csv
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

csv.field_size_limit(10 ** 9)
OUT_NAME = "harvest_boosts.json"

# Cut / test records. DEBUGFloraAnglerPlant01 stays: Lure Weed has one real
# spawn in the Tunnel of Love.
DEAD = re.compile(r"^(zzz|cut_|test|qa_|del_|donotuse|storm_|atx_comp)", re.I)
NUKED = re.compile(r"florarad", re.I)
FID = re.compile(r"\b([0-9A-Fa-f]{8})\b")

KW_GREEN = "PerkGreenThumbValidFlora"
KW_FLOWER = "SSE_PerkHarvestFlowers"
KW_BUTCHER = "ActorTypeForButchersBountyPerk"
FL_TURBO = "W05_TurboFert_MagicEffect_AllowedForms"
G_BWN4 = "Backwoodsman04_Chance_Global"
G_VERDANT = "SQ_VerdantSeasonExtraHarvestChance"
FX_BWN4 = "Magazine_Backwoodsman04Effect"


class BoostDataError(RuntimeError):
    pass


def fid(v):
    m = FID.search(v or "")
    return m.group(1).upper() if m else ""


def rows(path):
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        yield from csv.DictReader(f, delimiter="\t")


def cols(path, wanted):
    """Only `wanted` columns, by header index - the Ref_ columns make some
    exports thousands of columns wide, and a DictReader over them runs out of
    memory on the runner."""
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter="\t")
        head = next(rd)
        ix = [(w, head.index(w)) for w in wanted if w in head]
        missing = [w for w in wanted if w not in head]
        if missing:
            raise BoostDataError(f"{os.path.basename(path)} has no column {missing}")
        for r in rd:
            yield {w: (r[i] if i < len(r) else "") for w, i in ix}


class Boosts:
    def __init__(self, ch="live", animals=True):
        """animals=False skips the NPC export (the CAMP Food builder only needs plants)."""
        self.ch = ch

        def new(p, **k):
            return tsv_source.newest(p, channel=ch, **k)
        self.globs = {r["EDID"]: r["FLTV"] for r in cols(new("GLOB_Export_*.tsv"), ["EDID", "FLTV"])}
        # keyword -> {FormID}, race rows keep their name
        self.kw = collections.defaultdict(set)
        self.races = {}
        for r in rows(new("KYWD_Export_*_Refs.tsv")):
            if r["KeywordEDID"] in (KW_GREEN, KW_FLOWER, KW_BUTCHER):
                self.kw[r["KeywordEDID"]].add(fid(r["RefFormID"]))
                if r["RefSignature"] == "RACE" and not DEAD.search(r["RefEDID"]):
                    self.races[fid(r["RefFormID"])] = r["RefName"].strip()
        self.turbo = {fid(r["Entry_FormID"]) for r in rows(new("FLST_Export_*_Entries.tsv"))
                      if r["FLST_EDID"] == FL_TURBO}
        self.alch, self.misc, self.by_edid = {}, {}, {}      # by_edid: recipe parts -> in-game name
        for r in cols(new("ALCH_Export_*.tsv", exclude=["_Effects", "_EFFECTS"]),
                      ["ALCH_FormID", "ALCH_EDID", "FULL", "Keywords_Flat"]):
            self.alch[fid(r["ALCH_FormID"])] = (r["FULL"].strip(), r["Keywords_Flat"])
            self.by_edid[r["ALCH_EDID"]] = r["FULL"].strip()
        for r in cols(new("MISC_Export_*.tsv"), ["FormID", "EDID", "FULL"]):
            self.misc[fid(r["FormID"])] = self.by_edid[r["EDID"]] = r["FULL"].strip()
        self.lists = collections.defaultdict(list)
        self.list_edid = {}
        # Use All lists roll every entry, so their extras come on top of each other.
        self.use_all = {fid(r["LVLI_FormID"]) for r in cols(new("LVLI_Export_*_LVLI_List.tsv"),
                                                            ["LVLI_FormID", "LVLF_Flags"])
                        if r["LVLF_Flags"][2:3] == "1"}
        want = ["LVLI_FormID", "LVLI_EDID", "LVLO_Reference", "LVIV_Quantity"] + [f"Cond{i}" for i in range(1, 9)]
        for r in cols(new("LVLI_Export_*_LVLI_Entries.tsv"), want):
            if not animals and "Flora" not in r["LVLI_EDID"] and "SSE_Resources" not in r["LVLI_EDID"]:
                continue
            lid = fid(r["LVLI_FormID"])
            self.list_edid[lid] = r["LVLI_EDID"]
            conds = " | ".join(r.get(f"Cond{i}") or "" for i in range(1, 9))
            self.lists[lid].append((fid(r["LVLO_Reference"]),
                                    (r["LVLO_Reference"] or "").rsplit(":", 1)[-1],
                                    float(r.get("LVIV_Quantity") or 1) or 1.0, conds))
        self.flora = {}
        for r in rows(new("FLOR_Export_*.tsv")):
            self.flora[fid(r["FLOR_FormID"])] = {
                "edid": r["FLOR_EDID"], "name": r["FLOR_FULL"].strip(),
                "produce": fid(r["Produce"]), "sig": (r["Produce"] or "").rsplit(":", 1)[-1]}
        self._perks(new("PERKEP_Export_*.tsv"))
        self.npc = []
        if animals:
            self._npcs(new("NPC_Export_*.tsv", exclude=["_Refs", "_PRPS"]))

    # ---------------------------------------------------------------- boosts
    def _perks(self, path):
        """Amounts straight off the perk entry points."""
        want = {"GreenThumb01": "green_thumb", "ATX_COMP_Mechanic_Perk_Harvest": "tune_up",
                "SSE_HarvestFlowers": "gamma_tea", "ButchersBounty01": "bb1",
                "ButchersBounty02": "bb2", "ButchersBounty03": "bb3", "PlayerSearchPerk": "bwn1"}
        got = {}
        for r in rows(path):
            key = want.get(r["PERK_EDID"])
            if not key or r["EntryPoint"] not in ("Mod ingredients harvested", "Mod Item Spawn Count"):
                continue
            pc = re.search(r"GetRandomPercent\(\) \d+ ([\d.]+)", r["Conditions"])
            got[key] = {"op": "x" if r["Function"].startswith("Multiply") else "+",
                        "amount": float(r["Value"]), "chance": float(pc.group(1)) if pc else 100.0,
                        "cond": r["Conditions"]}
        missing = sorted(set(want.values()) - set(got))
        if missing:
            raise BoostDataError(f"perk entry point not found for: {missing}")
        for k in (G_BWN4, G_VERDANT):
            if k not in self.globs:
                raise BoostDataError(f"GLOB {k} not found")
        if not self.turbo:
            raise BoostDataError(f"form list {FL_TURBO} not found")
        self.perk = got
        self.bwn4_chance = float(self.globs[G_BWN4])
        self.verdant_chance = float(self.globs[G_VERDANT])
        self.minutes = round(float(self.globs.get("Magazine_BuffDurationGlobal") or 1800) / 60)

    def stacks(self, key):
        """Does it work at the same time as the other boosts? Perks: yes unless
        the entry point switches off for another perk. List extras: yes when
        every list that has one is a Use All list. Turbo-Fert only regrows the
        plant, so the next pick gets every other boost."""
        if key in self.perk:
            return "HasPerk(" not in self.perk[key]["cond"]
        need = {"backwoodsman_4": FX_BWN4, "verdant": G_VERDANT}.get(key)
        if not need:
            return True
        have = {lid for lid, es in self.lists.items() if any(need in e[3] for e in es)}
        return bool(have) and have <= self.use_all

    # ---------------------------------------------------------------- plants
    def item_name(self, f):
        return (self.alch.get(f) or ("",))[0] or self.misc.get(f, "")

    def harvest(self, lid):
        """What one harvest list hands out: the item, how many, and its boosts."""
        out = {"item": "", "qty": 1, "bwn4": False, "bwn4_owned": False,
               "verdant": False, "also": []}
        for ref, sig, qty, cond in self.lists.get(lid, []):
            if sig == "LVLI":
                out["also"].append(ref)
                continue
            if FX_BWN4 in cond:
                if "LocationHasPlayerOwnedWorkshop" in cond:
                    out["bwn4_owned"] = True
                elif G_BWN4 in cond:
                    out["bwn4"] = True
            elif G_VERDANT in cond:
                out["verdant"] = True
            elif not out["item"]:
                out["item"], out["qty"] = ref, int(qty)
        return out

    def flora_boosts(self, f):
        """One flora record -> the boosts that work on it (CAMP Food page)."""
        p = self.flora[f]
        h = self.harvest(p["produce"]) if p["sig"] == "LVLI" else {
            "item": p["produce"], "qty": 1, "bwn4": False, "bwn4_owned": False,
            "verdant": False, "also": []}
        return dict(h, item_name=self.item_name(h["item"]),
                    green_thumb=f in self.kw[KW_GREEN], gamma_tea=f in self.kw[KW_FLOWER],
                    turbo=f in self.turbo)

    def plants(self):
        """-> (normal rows, nuke-zone rows). One row per item you pick; a column
        is "yes", "no", or a short word when only some versions of the plant
        take the boost."""
        groups, nuked, nested = {}, {}, collections.defaultdict(set)
        for f, p in self.flora.items():
            if DEAD.search(p["edid"]) or not p["name"]:
                continue
            b = self.flora_boosts(f)
            if not b["item"] or not (b["green_thumb"] or b["bwn4"]):
                continue                       # ore, logs, eggs, picked-clean stumps
            if NUKED.search(p["edid"]):
                g = nuked.setdefault(p["name"], {"name": p["name"], "gives": set(), "forms": []})
                g["gives"].add(b["item_name"])
            else:
                name = b["item_name"] or p["name"]
                g = groups.setdefault(name, {"name": name, "found": set(), "forms": []})
                if not p["name"].lower().endswith("planter"):
                    g["found"].add(p["name"])
                for lid in b["also"]:
                    nested[lid].add(name)
            g["forms"].append(b)

        def col(forms, key, some):
            n = sum(1 for x in forms if x[key])
            return "no" if not n else "yes" if n == len(forms) else some

        out = []
        for g in groups.values():
            F = g["forms"]
            found = sorted(x for x in g["found"] if _norm(x) != _norm(g["name"]))
            # One plant whose item is called something else (Giant Pitcher Plant
            # gives Digested Goo): list the plant, say what you get.
            name, gives = re.sub(r"^Wild ", "", g["name"]), ""
            if len(g["found"]) == 1 and found:
                name, gives, found = found[0], g["name"], []
            out.append({"name": name, "gives": gives, "found_as": found, "qty": max(x["qty"] for x in F),
                        "backwoodsman_4": col(F, "bwn4", "Some"),
                        "backwoodsman_4_owned": col(F, "bwn4_owned", "Some"),
                        "gamma_tea": col(F, "gamma_tea", "Some"),
                        "turbo_fert": col(F, "turbo", "Planted only"),
                        "green_thumb": col(F, "green_thumb", "Some"),
                        "tune_up": col(F, "green_thumb", "Some"),
                        "verdant": col(F, "verdant", "Some")})
        # An item that only ever comes as an extra from another plant (Swamp Plant).
        have = {r["name"] for r in out}
        for lid, parents in nested.items():
            h = self.harvest(lid)
            name = self.item_name(h["item"])
            if not name or name in have:
                continue
            src = [r for r in out if r["name"] in parents]
            def same(k):
                v = {r[k] for r in src}
                return v.pop() if len(v) == 1 else "Some"
            out.append({"name": name, "gives": "", "found_as": [], "comes_with": sorted(parents), "qty": h["qty"],
                        "backwoodsman_4": "yes" if h["bwn4"] else "no",
                        "backwoodsman_4_owned": "yes" if h["bwn4_owned"] else "no",
                        "gamma_tea": same("gamma_tea"), "turbo_fert": same("turbo_fert"),
                        "green_thumb": same("green_thumb"), "tune_up": same("tune_up"),
                        "verdant": "yes" if h["verdant"] else "no"})
        links = self._links("plants.json", "plants")
        for r in out:
            r["url"] = _match(links, [re.sub(r"^Giant ", "", r["name"]), r["gives"]] + r["found_as"])
        out.sort(key=lambda r: r["name"].lower())
        nk = [{"name": g["name"], "gives": sorted(x for x in g["gives"] if x),
               "gamma_tea": col(g["forms"], "gamma_tea", "Some"),
               "turbo_fert": col(g["forms"], "turbo", "Some"),
               "backwoodsman_4": col(g["forms"], "bwn4", "Some"),
               "green_thumb": col(g["forms"], "green_thumb", "Some"),
               "tune_up": col(g["forms"], "green_thumb", "Some"),
               "verdant": col(g["forms"], "verdant", "Some")} for g in nuked.values()]
        nk.sort(key=lambda r: r["name"].lower())
        return out, nk

    # ---------------------------------------------------------------- meat
    def _npcs(self, path):
        for r in cols(path, ["FormID", "EDID", "FULL", "RNAM_FormID", "RNAM_EDID", "RNAM_Name",
                             "INAM_FormID"]):
            if r["INAM_FormID"] and r["FULL"] and not DEAD.search(r["EDID"]) \
                    and not re.search(r"audiotemplate|corpse", r["EDID"], re.I):
                self.npc.append(r)

    def closure(self, lid, seen):
        if lid in seen:
            return set()
        seen.add(lid)
        out = set()
        for ref, sig, _q, _c in self.lists.get(lid, []):
            out |= self.closure(ref, seen) if sig == "LVLI" else {ref}
        return out

    def meats(self):
        """-> one row per creature (race) whose body can hold raw meat or blood."""
        cache, by = {}, {}
        for r in self.npc:
            lid, race = fid(r["INAM_FormID"]), fid(r["RNAM_FormID"])
            name = r["RNAM_Name"].strip()
            # Dummy / robot stand-ins that borrow an animal's loot list, and the
            # Hideouts support list (robots and Lost carrying random meat).
            if not name or DEAD.search(r["RNAM_EDID"]) or re.search(r"Dummy|Robot|Dogmeat", r["RNAM_EDID"]) \
                    or (self.list_edid.get(lid) or "").startswith("HTO_"):
                continue
            # Two animals can share a race name (Brahmiluff is also "Brahmin"),
            # so one the perk misses goes under its own name.
            if race not in self.races:
                base = re.sub(r"^(Alpha|Glowing|Scorched|Toxic|Wise)\s+|\s+(Longhorn|Shorthorn)$", "", r["FULL"].strip())
                name = base or name
            if lid not in cache:
                meat, blood = set(), set()
                for i in self.closure(lid, set()):
                    full, kw = self.alch.get(i, ("", ""))
                    if not full:
                        continue
                    if "IngredientTypeMeat" in kw and "MealTypeRaw" in kw:
                        meat.add(full)
                    if "IngredientTypeBlood" in kw:
                        blood.add(full)
                cache[lid] = (meat, blood)
            meat, blood = cache[lid]
            if not meat and not blood:
                continue
            g = by.setdefault(name, {"name": name, "meat": set(), "blood": set(), "ok": set(),
                                      "npcs": set()})
            g["npcs"].add(r["FULL"].strip())
            g["meat"] |= meat
            g["blood"] |= blood
            g["ok"].add(race in self.races)
        links = self._links("meat.json", "meats") + self._links("insects.json", None)
        out = []
        for g in by.values():
            ok = "yes" if g["ok"] == {True} else "no" if g["ok"] == {False} else "Some"
            # Race names are not always the one over the creature's head (FEV
            # Hound is "Mutant Hound" in game): use the name the others are built on.
            name, npcs = g["name"], g["npcs"]
            if not any(name.lower() in x.lower() for x in npcs):
                words = [x.split() for x in npcs]
                tail = []
                while all(len(w) > len(tail) for w in words) and len({w[-1 - len(tail)] for w in words}) == 1:
                    tail.insert(0, words[0][-1 - len(tail)])
                name = " ".join(tail) or min(npcs, key=lambda n: (len(n), n))
            alt = [re.sub(r"^Raw | Meat$", "", m) for m in g["meat"]] if len(g["meat"]) == 1 else []
            out.append({"name": name, "meat": sorted(g["meat"]), "blood": sorted(g["blood"]),
                        "butchers_bounty": ok, "backwoodsman_1": ok if g["meat"] else "no",
                        "url": _match(links, [name] + alt)})
        out.sort(key=lambda r: r["name"].lower())
        return out

    def _links(self, name, key):
        try:
            d = json.load(open(os.path.join(REPO, "dist", name), encoding="utf-8"))
        except OSError:
            return []
        lst = d.get(key) if key else next((v for v in d.values() if isinstance(v, list)), [])
        return [(x["name"], x["url"]) for x in lst or [] if x.get("url")]


def _norm(s):
    """Match "Blackberries" / "Blackberry", "Snaptail Reed" / "Snaptail"."""
    s = re.sub(r"[^a-z ]", "", str(s).lower())
    s = re.sub(r"\b(raw|rad|wild|plant|plants|herb|flower|blossom|bloom|reed|root)\b", lambda m:
               "blossom" if m.group(1) in ("flower", "blossom", "bloom") else "", s)
    s = re.sub(r"\s+", "", s)
    return re.sub(r"(ies|y|s)$", "", s)


def _match(links, names):
    for n in names:
        for ln, url in links:
            if n and _norm(ln) == _norm(n):
                return url
    return ""


def catalogue(b):
    """What each boost does, with its numbers from the files."""
    p, n = b.perk, lambda v: int(v) if float(v).is_integer() else v
    out = {
        "plants": [
            {"key": "backwoodsman_4", "name": "Backwoodsman 4", "type": "Magazine",
             "effect": f"{n(b.bwn4_chance)}% chance to pick one extra",
             "note": "On most food crops you also get a guaranteed extra one in a location "
                     "with a player-owned workshop.", "minutes": b.minutes},
            {"key": "gamma_tea", "name": "Gamma Green Tea", "type": "Drink",
             "effect": f"+{n(p['gamma_tea']['amount'])} from flowers", "note": "", "minutes": 30},
            {"key": "turbo_fert", "name": "Turbo-Fert Fertilizer", "type": "Grenade",
             "effect": "Regrows picked crops straight away",
             "note": "Works on planted crops only. Wild plants are not on its list.", "minutes": None},
            {"key": "green_thumb", "name": "Green Thumb", "type": "Perk card",
             "effect": f"{n(p['green_thumb']['amount'])}x everything you pick", "note": "", "minutes": None},
            {"key": "tune_up", "name": "Sam's Tune-Up", "type": "C.A.M.P. ally",
             "effect": f"{n(p['tune_up']['amount'])}x everything you pick",
             "note": "From Sam Nguyen. He gives one of his Tune-Ups at random, so it won't always be this one.",
             "minutes": None},
            {"key": "verdant", "name": "Verdant Season", "type": "Region event",
             "effect": f"{n(b.verdant_chance)}% chance to pick one extra",
             "note": "Only in the region that has it.", "minutes": None},
        ],
        "meat": [
            {"key": "butchers_bounty", "name": "Butcher's Bounty", "type": "Perk card",
             "ranks": [n(p[k]["chance"]) for k in ("bb1", "bb2", "bb3")],
             "amount": n(p["bb3"]["amount"]), "minutes": None},
            {"key": "backwoodsman_1", "name": "Backwoodsman 1", "type": "Magazine",
             "chance": n(p["bwn1"]["chance"]), "amount": n(p["bwn1"]["amount"]), "minutes": b.minutes},
        ],
    }
    for c in out["plants"]:
        c["stacks"] = b.stacks(c["key"])
    return out


def self_check(plants, nuked, meat):
    """Plants and animals whose answers are known. Any miss stops the build."""
    P = {r["name"]: r for r in plants}
    M = {r["name"]: r for r in meat}
    bad = []

    def want(cond, msg):
        if not cond:
            bad.append(msg)
    for n in ("Corn", "Tato", "Mutfruit", "Razorgrain"):
        r = P.get(n) or {}
        want(r.get("backwoodsman_4") == "yes" and r.get("turbo_fert") in ("yes", "Planted only")
             and r.get("gamma_tea") == "no" and r.get("green_thumb") == "yes", f"{n}: {r}")
    for n in ("Aster", "Ash Rose"):
        r = P.get(n) or {}
        want(r.get("gamma_tea") == "yes" and r.get("turbo_fert") == "no", f"{n}: {r}")
    want((P.get("Pot o' Radlily") or {}).get("turbo_fert") == "yes", "Radlily pot is not on the fertiliser list")
    want(len(plants) >= 40, f"only {len(plants)} plants")
    want(len(nuked) >= 25, f"only {len(nuked)} nuke-zone plants")
    for n in ("Wolf", "Brahmin", "Deathclaw"):
        want((M.get(n) or {}).get("butchers_bounty") == "yes", f"{n}: {M.get(n)}")
    want(len(meat) >= 25, f"only {len(meat)} creatures")
    if bad:
        raise BoostDataError("self check failed, nothing written:\n  " + "\n  ".join(bad))


def build(ch):
    b = Boosts(ch)
    plants, nuked = b.plants()
    meat = b.meats()
    self_check(plants, nuked, meat)
    out = {"_meta": {"generated": datetime.datetime.now(datetime.timezone.utc).date().isoformat(),
                     "channel": ch, "source": "Game-file exports: FLOR, LVLI, KYWD, PERKEP, FLST, NPC, ALCH"},
           "boosts": catalogue(b), "plants": plants, "nuked": nuked, "creatures": meat}
    dist = os.path.join(REPO, "dist", "pts") if ch == "pts" else os.path.join(REPO, "dist")
    os.makedirs(dist, exist_ok=True)
    path = os.path.join(dist, OUT_NAME)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"[OK] {os.path.relpath(path, REPO)}: {len(plants)} plants, {len(nuked)} nuke-zone, "
          f"{len(meat)} creatures")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    build("pts" if ap.parse_args().pts else "live")
