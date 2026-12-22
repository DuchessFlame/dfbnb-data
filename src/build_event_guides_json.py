#!/usr/bin/env python3
r"""
build_event_guides_json.py - step-by-step guides for one-boss events (Duchess, 22 Dec 2026)

Pages:  /df/activities/<slug>/<slug>-guide/   and   /df/public-events/<slug>/<slug>-guide/
Data:   dist/event_guides/<slug>.json + _index.json   (drawn by df-bnb-activity-guide.js)
Layout: the Battle Bots Guide mock-up (skill: event-quest-guide).

WHERE EACH PART COMES FROM
    data/event_guides/<slug>.json   WORDS ONLY: the intro, step titles and step text, tile
                                    labels, image file names. No numbers: a number in the
                                    text is written as a {token} and filled in from the exports.
    QUST2 _Quests / _Objectives / _Aliases / _ScriptProps / _EventRules
                                    blurb, objective lines, timers, join radius, late joining,
                                    start rules, the boss and its level range, enemy waves
    NPC / CURV / BPTD (build_boss_stats_json.Game)   level, health, weak spot, limbs
    LVLI via rng76                  boss inventory and every drop rate (no rate maths here
                                    except multiplying rng76's own numbers down the list tree)
    KYWD _Refs, NPC _Refs, WAVE     creature types and which enemies each wave spawns
    CHAL + dist/challenges/challenges.json   "Counts as", Challenges & Badges and their links
    dist/activities|events/by_page  regions, locations, rewards link, public event flag lines

TOKENS in the words files
    {timer}          the event timer                    "15 minutes"
    {obj:40}         objective 40's own countdown       "10 seconds"
    {prop:Name}      a script property's GLOB, as time  "10 seconds"
    {num:Name}       a script property as a number
    {boss}           the boss's name
    {radius}         join radius in metres
    {count:40}       the total in objective 40's text   (.../40)
    {glob:Name}      a GLOB's value
    {spell:Name:0}   the strength of a spell's effect 0
    {note:240}       the "$100" in the designer's note on stage 240
    {spots:LocRef}   how many places in the event's location carry that marker
    {worth:LocRef}   the amount in the marker's own name (..._Dollars_20 -> 20)
    In a paragraph or list line, [words](/df/...) makes a link.

MAP PICTURE
    Every guide starts with the event's map notification picture:
    /wp-content/uploads/guide-images/event-notifications/<slug>.avif
    (PC: Guides and Stuff\.Event Notification Images). "map" in the words file
    can name another picture.

SPAWN PAGES
    data/event_guides/spawns/<event>-<page>.json -> dist/event_guides/spawns/ : where event
    pick-ups can be, drawn by df-bnb-collectable-locations.js at
    /df/public-events/<event>/<page>/. Directions are hand-written; the number of spots is
    checked against the event location's markers in the LCTN export.

STALE WORDS. Every words file carries "checked": a fingerprint of the event's objectives,
stages and waves when the words were last read against the event. When a patch changes any of
them the build still runs, prints REVIEW and lists the page under "review" in _index.json.
After re-reading the words, run:  python src/build_event_guides_json.py --accept <slug>

Usage
    python src/build_event_guides_json.py                 every guide
    python src/build_event_guides_json.py --only its-a-trap
    python src/build_event_guides_json.py --accept its-a-trap   (or --accept all)
PTS: dfbnb-pts-build.yml swaps tsv/ for the PTS exports and moves dist/ to dist/pts/ after, so
it runs this same command with DFBNB_PTS_LABEL=1.
"""
from __future__ import annotations

import argparse
import csv
import glob
import hashlib
import json
import os
import re
import sys

_ARGV = sys.argv[1:]
sys.argv = sys.argv[:1]                 # build_boss_stats_json reads argv when imported

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import build_boss_stats_json as B       # noqa: E402
import rng76                            # noqa: E402
import tsv_source                       # noqa: E402
from prune_outputs import prune_outputs  # noqa: E402

csv.field_size_limit(2 ** 31 - 1)
WORDS = os.path.join(ROOT, "data", "event_guides")
OUT = os.path.join(ROOT, "dist", "event_guides")
SITE = "https://theduchessflame.com"
MAPS = "/wp-content/uploads/guide-images/event-notifications/"
UNITS_TO_M = 0.0143                     # game units -> metres
CATEGORY = {"activities": "Activities", "public-events": "Public Events"}

# words, not data -------------------------------------------------------------
NOT_HERE = re.compile(                  # creature matches, but the challenge is about something else
    r"Human-like|Treasure Hunter|Suicider|\bduring\b.*(Event|Day)\b", re.I)
KEYWORD_WORDS = {                       # ActorType keyword / race -> what a player calls it
    "ActorTypeBossType": "Tough Enemy", "ActorTypeHuge": "Huge Monster",
    "ActorTypeHumanlike": "Human-like Creature", "ActorTypeAquatic": "Aquatic Creature",
    "ActorTypeArthropods": "Arthropod", "ActorTypeGraftonMonster": "Grafton Monster",
    "ActorTypeWendigoColossus": "Wendigo Colossus", "ActorTypeScorchbeastQueen": "Scorchbeast Queen",
    "ActorTypeScorchbeast": "Scorchbeast", "DLC03_ActorTypeHermitCrab": "Hermit Crab",
    "ActorTypeVertibot": "Vertibot", "SentryBotRace": "Sentry Bot", "HandyRace": "Mr. Handy",
    "EyeBotRace": "Eyebot", "UltraciteAbominationRace": "Ultracite Titan",
    "ScorchBeastRace": "Scorchbeast", "MutatedWolfRace": "Wolf", "VertibirdRace": "Vertibot",
    "ActorTypeSuperMutant": "Super Mutant", "ActorTypeFeralDog": "Canine", "ActorTypeDog": "Canine",
    "ActorTypeGlowing": "Glowing Creature", "crGlowing": "Glowing Creature", "ActorTypeAlbino": "Albino Creature",
    "ActorTypeMutatedWolf": "Wolf",
}
# too broad to list as "this event helps with"; they still show under Counts as
BROAD = {"ActorTypeCreature", "ActorTypeCreatureNoPrey", "ActorTypeAnimal", "ActorTypeRobot",
         "ActorTypeRobotNoTurret", "ActorTypeHumanlike", "ActorTypeBossType", "ActorTypeHuge",
         "ActorTypeAquatic", "ActorTypeArthropods", "ActorTypeHuman", "HumanRace", "GhoulRace",
         "ActorTypeFlying", "ActorTypeForButchersBountyPerk", "ActorTypeWeaponsExpertGatheringBuff"}
# challenge stat types that name a creature by themselves
STAT_CREATURE = {
    "Scorchbeasts Killed": "ActorTypeScorchbeast", "Scorched Killed": "ActorTypeScorched",
    "Sentry Bots Destroyed": "ActorTypeSentryBot", "Assaultrons Destroyed": "ActorTypeAssaultron",
    "Mutated Wolves Killed": "ActorTypeMutatedWolf", "Canines Killed": "ActorTypeDog",
    "Super Mutants Killed": "ActorTypeSuperMutant", "Mole Miners Killed": "ActorTypeMoleMiner",
    "Molerats Killed": "ActorTypeMolerat", "Feral Ghouls Killed": "ActorTypeFeralGhoul",
    "Eyebots Destroyed": "ActorTypeEyebot", "Mr. Handys Destroyed": "ActorTypeMrHandy",
    "Mothmen Killed": "ActorTypeMothman", "Deathclaws Killed": "ActorTypeDeathclaw",
    "Yao Guais Killed": "ActorTypeYaoGuai", "Snallygasters Killed": "ActorTypeSnallygaster",
    "Stingwings Killed": "ActorTypeStingwing", "Mirelurks Killed": "ActorTypeMirelurk",
    "Total Cryptids Killed": "ActorTypeCryptid", "Total Robots Killed": "ActorTypeRobot",
    "Total Animals Killed": "ActorTypeAnimal", "Total Creatures Killed": "ActorTypeCreature",
    "Total Insects Killed": "ActorTypeBug", "Angler Killed": "ActorTypeAngler",
    "Brahmin Slaughtered": "ActorTypeBrahmin", "Rad Stags Slaughtered": "ActorTypeRadStag",
}
KILL_STATS = set(STAT_CREATURE) | {"Total Enemies Killed", "Mutated Enemies Killed"}
FIGHT_STATS = KILL_STATS | {"Critical Shots Hit"}
PAGE_TAGS = {"combat": "Combat", "world": "World", "social": "Social", "character": "Character",
             "survival": "Survival", "daily": "Daily", "weekly": "Weekly"}
SCOUTS = {"scouts-tadpole": "tadpole", "scouts-possum": "possum"}
RACE_WORDS = {                          # enemies the game names by level, listed by what they are
    "ScorchedRace": "Scorched", "FeralGhoulRace": "Feral Ghoul", "FeralGhoulGlowingRace": "Feral Ghoul",
    "MoleMinerRace": "Mole Miner", "MoleratRace": "Mole Rat", "ProtectronRace": "Protectron",
    "AssaultronRace": "Assaultron", "SuperMutantRace": "Super Mutant", "MutatedWolfRace": "Wolf",
}
LIST_WORDS = {                          # long leveled lists shown as one row
    "LLS_Loot_Explosives_All": "Grenade or mine", "LL_Grenades_15": "Grenade",
    "LL_Chems_Any": "Chem", "LLC_Junk_SuperCommon": "Common junk item", "LL_Junk_Bones": "Bones",
    "LL_Food_Packaged": "Packaged food", "LL_WeaponUser_Loot": "The weapon and armour it uses",
    "LLS_Mods_Weapons_Ranged_AntiScorchBeast": "Plan: Ultracite weapon receiver",
    "LL_Recipes_Mods_PowerArmor_Ultracite": "Plan: Ultracite power armour mod",
    "LLS_Creature_ScorchbeastQueen_Recipes": "Plan: Ultracite power armour mod or jet pack",
    "LLS_Loot_Rads_All": "RadAway or Rad-X",
}
GROUP_WORDS = [                         # group heading by leveled list name (first match wins)
    (r"Boss_Component|Robot_Components", "Boss components"), (r"^LLS?_Scrap|_Scrap_", "Scrap"),
    (r"Caps", "Caps"), (r"Stimpak", "Healing"), (r"^LL_Ammo_", "Ammo it always drops"),
    (r"Parts|Meats?|_Wolf$", "Creature parts"), (r"Recipes|Mods_", "Plans"), (r"Weapon", "Weapons"),
    (r"Explosives|Grenades|Chems|Junk|BaseItem|Supermutant|Assaultron|PWM", "Other loot"),
]
HEAVY = [("FusionCore_LowChance", "Fusion Core", "a weapon that uses fusion cores is equipped"),
         ("PlasmaCore_LowChance", "Plasma Core", "a weapon that uses plasma cores is equipped"),
         ("MiniNuke_LowChance", "Mini Nuke", "a weapon that uses mini nukes is equipped"),
         ("Missile_LowChance", "Missile", "a weapon that uses missiles is equipped")]
BUNDLES = {
    "LLC_Creature_Armor_Boss_Cond": "Armour bundle", "LLC_Creature_Weapons_Boss_Cond": "Weapon bundle",
    "LLC_Creature_Ammo_Boss_Cond": "Ammo bundle", "LLC_Creature_PowerArmor_Boss_Cond": "Power armour bundle"}
BUNDLE_ITEMS = [                        # what a bundle's entries are called
    (r"^LLS_Armor_Boss", "an armour piece"), (r"^LLS_Weapon_Ranged_Boss", "a ranged weapon"),
    (r"PowerArmor_TSeries", "a T-series power armour piece"), (r"Explosives", "explosives"),
    (r"^LL_Stimpak", "1\u20133 Stimpaks"), (r"Recipes_Armor|Armor_Mods_Recipes", "an armour plan"),
    (r"Recipes_Weapons|Weapons_Ranged_Mods", "a weapon plan"), (r"Scrap_Uncommon", "uncommon scrap")]
CONTEXT = "LL_Ammo_Loot_Contextual_OpenWorld"
IMMUNE = [("ImmuneToRadiation", "Radiation"), ("ImmuneToPoison", "Poison"), ("BleedImmune", "Bleed"),
          ("ImmuneParalysis", "Paralysis")]
VARIANT = [("crGlowing", "Glowing"), ("ActorTypeAlbino", "Albino"), ("crInfected", "Infected")]
_WARN: list[str] = []


def warn(msg):
    _WARN.append(msg)
    print("  [warn]", msg)


def rows(pattern, keep=None, exclude=None):
    return B.read_rows(tsv_source.newest(pattern, channel="live", exclude=exclude), keep)


def num(v):
    return f"{int(round(v)):,}"


def pct(rate):
    v = round(rate * 100 + 1e-7, 2)
    return (f"{v:.2f}".rstrip("0").rstrip(".") or "0") + "%"


def secs(n):
    n = int(round(float(n)))
    m, s = divmod(n, 60)
    out = []
    if m:
        out.append(f"{m} minute" + ("" if m == 1 else "s"))
    if s or not m:
        out.append(f"{s} second" + ("" if s == 1 else "s"))
    return " ".join(out)


def words_for(token):
    if token in KEYWORD_WORDS:
        return KEYWORD_WORDS[token]
    s = re.sub(r"^(DLC\d+_|E\d\d\w_|XPD_)?(ActorType)?", "", token)
    s = re.sub(r"Race$", "", s)
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s)


class Data:
    def __init__(self):
        self.g = B.Game()
        self.rng = rng76.Rng76Data.from_tsv_root(os.path.join(ROOT, "tsv"))
        self.R, self.L = self.rng.resolver, self.rng.lvli
        self.list_id = {self.L.edid_for(f): f for f in self.L.entries_by_list}
        q = "QUST2_Export_*_"
        self.quest = {r["FormID"]: r for r in rows(q + "Quests.tsv")}
        self.obj, self.alias, self.prop, self.rule, self.stage = {}, {}, {}, {}, {}
        for store, name in ((self.obj, "Objectives"), (self.alias, "Aliases"), (self.prop, "ScriptProps"),
                            (self.rule, "EventRules"), (self.stage, "Stages")):
            for r in rows(q + name + ".tsv"):
                store.setdefault(r["QuestFormID"], []).append(r)
        self.notes = {(r["QuestFormID"], r["Index"]): r["Text"] for r in rows("QUST2_Export_*_RewardQuests.tsv")
                      if r["RowKind"] == "StageNote"}
        self.spots = {}                         # (location, marker type) -> how many places
        self.placed = {}                        # placed reference -> editorID of what stands there
        for r in rows("LCTN_Export_*_LCSR.tsv", keep={"LCTN_FormID", "LocRefType_EDID", "Ref_FormID", "Ref_Display"}):
            self.spots.setdefault((r["LCTN_FormID"], r["LocRefType_EDID"]), set()).add(r["Ref_FormID"])
            m = re.search(r"\(Places (\w+)", r["Ref_Display"] or "")
            if m:
                self.placed[r["Ref_FormID"]] = m[1]
        self.spell_size = {}
        for r in rows("SPEL_Export_*_EFFECTS.tsv"):
            g = (r["MAGG_Global"] or "").split(" ")[-1]
            self.spell_size[(r["SPEL_EDID"], r["EffectIndex"])] = self.g.glob.get(g) if g else float(r["EFIT_Magnitude"] or 0)
        # creature keywords (own + race), waves
        self.kw, self.wave_of_kw = {}, {}
        for r in rows("KYWD_Export_*_Refs.tsv"):
            if r["RefSignature"] in ("NPC_", "RACE"):
                self.kw.setdefault(r["RefEDID"], set()).add(r["KeywordEDID"])
            elif r["RefSignature"] == "WAVE":
                self.wave_of_kw.setdefault(r["KeywordEDID"], []).append(r["RefEDID"])
        self.race_name = {r["RNAM_EDID"]: r["RNAM_Name"] for r in self.g.npc.values() if r.get("RNAM_EDID")}
        self.perks = {}
        for r in rows("NPCSP_Export_*_Perks.tsv"):
            self.perks.setdefault(r["NPCEDID"], set()).add(r["PerkEDID"])
        self.inv = {}
        for r in rows("NPCSP_Export_*_Inventory.tsv"):
            self.inv.setdefault(r["NPCEDID"], []).append(r)
        self.perk_level = {}
        for r in rows("PERKEP_Export_*.tsv", keep={"PERK_EDID", "EntryPoint", "Function", "Value"}):
            m = r["Value"].strip() and re.match(r"Mod NPC Normalized (Min|Max)", r["EntryPoint"], re.I)
            if m:
                self.perk_level.setdefault(r["PERK_EDID"], {})[m[1].lower()] = (r["Function"], float(r["Value"]))
        self.mgef_perk = {r["EDID"]: r.get("PerkToApply", "") for r in self._mgef()}
        self.spell_mgef = {}
        for r in rows("SPEL_Export_*_EFFECTS.tsv"):
            v = list(r.values())
            self.spell_mgef.setdefault(v[1], []).append(v)
        self.no4 = {r["Entry_EDID"] for r in rows("FLST_Export_*_Entries.tsv")
                    if r["FLST_EDID"] == "EpicCreatureAbilityKeywordList_4Star_Disallowed"}
        self.quest_lists = {}
        for r in rows("FLST_Export_*_Entries.tsv"):
            if r["Entry_Sig"] == "QUST" and "SpecificEvent" in r["FLST_EDID"]:
                self.quest_lists.setdefault(r["FLST_EDID"], set()).add(r["Entry_FormID"])
        self.old_counts = {}
        for r in rows("LVLOCNT_Export_*.tsv"):
            self.old_counts.setdefault((r["LVLI_FormID"], r["Ref_FormID"]), []).append(int(r["Count"]))
        self.ammo = {}
        for w in self.g.weap.values():
            m = re.search(r'^(\w+) "([^"]+)" \[AMMO:', w.get("DNAM_Ammo", "") or "")
            if m:
                self.ammo[m[1]] = m[2]
        self._challenges()

    def _mgef(self):
        path = tsv_source.newest("MGEF_Export_*.tsv", channel="live", exclude="Explosions")
        out = []
        for r in B.read_rows(path):
            p = next((v for v in r.values() if v and re.match(r"crModNormalizedLevel\w+$", v)), "")
            out.append({"EDID": r.get("EDID") or list(r.values())[1], "PerkToApply": p})
        return out

    # challenges that are live, with the checklist page each one sits on
    def _challenges(self):
        pages = json.load(open(os.path.join(ROOT, "dist", "challenges", "challenges.json"), encoding="utf-8"))["pages"]
        where = {}

        def walk(it, page, parent):
            where.setdefault(it.get("form_id"), []).append((page, parent))
            for c in it.get("children") or []:
                if isinstance(c, dict):
                    walk(c, page, it.get("full"))
        for page in list(PAGE_TAGS) + list(SCOUTS):
            for it in (pages.get(page) or {}).get("items", []):
                walk(it, page, None)
        self.chal = []
        for r in rows("CHAL_Export_*.tsv"):
            if r["FormID"] not in where or re.match(r"(CUT_|zzz|DEL_|ATX_)", r["EDID"]):
                continue
            conds = [r[k] for k in r if re.match(r"Cond\d+$", k) and r[k]]
            self.chal.append({"id": r["FormID"], "text": r["FULL"].strip(), "stat": r["SNAM"], "conds": conds,
                              "where": where[r["FormID"]]})
        # every creature type a live kill challenge asks for
        self.kill_types = {STAT_CREATURE[c["stat"]] for c in self.chal if c["stat"] in STAT_CREATURE}
        for c in self.chal:
            if c["stat"] in KILL_STATS:
                self.kill_types |= {t for t, _o, _n in self.targets(c["conds"])}

    @staticmethod
    def targets(conds):
        """[(keyword or race, ORed with next, negated)] - conditions on the creature itself."""
        out = []
        for c in conds:
            p = c.split("|")
            if len(p) > 5 and p[2] in ("HasKeyword", "GetIsRace") and p[-2] in ("Target", "Target List"):
                neg = (p[0][:1] == "0") == p[1].startswith("1")
                out.append((p[5].split(" ")[0], p[0][3:4] == "1", neg))
        return out

    def types_of(self, npc):
        """Every keyword and race a creature carries: its own, its template's, its race's."""
        out, cur, seen = set(), npc, set()
        race = self.g.race_of(npc)
        while cur and cur in self.g.npc and cur not in seen:
            seen.add(cur)
            out |= self.kw.get(cur, set())
            cur = self.g.npc[cur].get("TPLT_EDID", "")
        out |= self.kw.get(race, set()) | {race}
        if "queen" not in npc.lower():          # ScorchBeastRace carries the Queen's keyword for every Scorchbeast
            out.discard("ActorTypeScorchbeastQueen")
        return out


class Guide:
    def __init__(self, d: Data, slug: str, w: dict):
        self.d, self.slug, self.w, self.fid = d, slug, w, w["quest"]
        self.q = d.quest.get(self.fid)
        if not self.q:
            raise KeyError(f"quest {self.fid} not in the export")
        self.cat = w["category"]
        page = os.path.join(ROOT, "dist", "events" if self.cat == "public-events" else "activities",
                            "by_page", f"{slug}-all-rewards.json")
        doc = json.load(open(page, encoding="utf-8"))
        self.page, self.keys = doc["page"], doc["keys"]
        self.rules = d.rule.get(self.fid, [])
        self.props = d.prop.get(self.fid, [])
        self.boss = w["boss"]["npc"]
        if self.boss not in d.g.npc:
            raise KeyError(f"boss {self.boss} not in the NPC export")
        self.boss_name = w["boss"].get("name") or d.g.npc[self.boss]["FULL"] or d.g.display_name(self.boss)

    # ---- facts ------------------------------------------------------------
    def timer(self):
        t = next((r for r in self.rules if r["Kind"] == "Timer"), None)
        return float(t["Value"]) if t else None

    def obj_timer(self, i):
        t = next((r for r in self.rules if r["Kind"] == "ObjTimer" and r["Index"] == str(i)), None)
        if not t:
            raise KeyError(f"objective {i} has no countdown")
        return float(t["Value"])

    def prop(self, name):
        r = next((r for r in self.props if r["Property"] == name), None)
        if not r:
            raise KeyError(f"no script property {name}")
        return r["GlobValue"] or r["Value"]

    def objective(self, i):
        t = next((r["ObjectiveText"] for r in self.d.obj.get(self.fid, [])
                  if r["ObjectiveIndex"] == str(i) and r["ObjectiveText"].strip()), None)
        if t is None:
            raise KeyError(f"no objective {i}")
        return t

    def objective_line(self, i):
        t = self.objective(i)
        t = re.sub(r"\s*-?\s*\([^()]*<[^()]*\)", "", t)          # (<Variable=...>/40)
        t = re.sub(r"<Alias=ParentLocation>\s*", "", t)
        return re.sub(r"\s{2,}", " ", re.sub(r"<[^>]*>", "", t)).strip()

    def fill(self, text):
        def sub(m):
            k, _, a = m[1].partition(":")
            if k == "timer":
                return secs(self.timer())
            if k == "obj":
                return secs(self.obj_timer(a))
            if k == "prop":
                return secs(self.prop(a))
            if k == "num":
                return f"{float(self.prop(a)):g}"
            if k == "boss":
                return self.boss_name
            if k == "radius":
                return str(int(round(float(self.radius()) * UNITS_TO_M)))
            if k == "count":
                n = re.search(r"/\s*(\d+)", self.objective(a))
                if not n:
                    raise KeyError(f"objective {a} has no total")
                return n[1]
            if k == "glob":
                return f"{self.d.g.glob[a]:g}"
            if k == "spell":
                ed, _, i = a.partition(":")
                return f"{self.d.spell_size[(ed, i or '0')]:g}"
            if k == "note":
                n = re.search(r"\$(\d+)", self.d.notes.get((self.fid, a), ""))
                if not n:
                    raise KeyError(f"no $ amount in the note on stage {a}")
                return n[1]
            if k in ("spots", "worth"):
                n = self.places(a)
                return str(n if k == "spots" else int(re.search(r"(\d+)$", a)[1]))
            raise KeyError(f"unknown token {m[0]}")
        return re.sub(r"\{([a-z]+(?::[^}]+)?)\}", sub, text)

    def marked(self, marker):
        """Placed references in the event's location that carry the marker."""
        locs = {m for l in self.page.get("regionLocations", []) for m in re.findall(r"\[LCTN:(\w+)\]", l["location"])}
        return set().union(*(self.d.spots.get((x, marker), set()) for x in locs))

    def places(self, marker):
        n = len(self.marked(marker))
        if not n:
            raise KeyError(f"no {marker} in the event's location")
        return n

    def radius(self):
        for n in ("ActivityEnterRadius", "ExtraEntranceRadius[0].EntranceRadius"):
            r = next((r for r in self.props if r["Property"] == n), None)
            if r and float(r["Value"]) > 0:
                return r["Value"]
        raise KeyError("no join radius")

    def late_stage(self):
        r = next((r for r in self.props if r["Property"] == "EventStageDisableLateJoin"), None)
        return int(float(r["Value"])) if r else None

    def fingerprint(self):
        parts = sorted({f"O{r['ObjectiveIndex']}|{r['ObjectiveText']}" for r in self.d.obj.get(self.fid, [])})
        parts += sorted({f"S{r['StageIndex']}|{r['StageFlags']}|{r['LogText']}" for r in self.d.stage.get(self.fid, [])})
        parts += sorted(f"R{r['Kind']}|{r['Index']}|{r['Text']}|{r['SetsStage']}" for r in self.rules)
        parts += sorted(self.wave_npcs()) + [str(self.late_stage())]
        return hashlib.sha1("\n".join(parts).encode()).hexdigest()[:12]

    def waves(self):
        out = {}
        for r in self.props:
            m = re.match(r"EncounterWaves\[(\d+)\]\.(\w+)$", r["Property"])
            if m:
                out.setdefault(int(m[1]), {})[m[2]] = r["Value"]
        return out

    def wave_npcs(self, keep=None):
        out = []
        for i, wv in sorted(self.waves().items()):
            if keep is not None and i not in keep:
                continue
            kw = (wv.get("EncounterTypeKeyword", "").split(":") + ["", ""])[1]
            for wave in self.d.wave_of_kw.get(kw, []):
                for npc in self.d.g.members_of(wave, "WAVE"):
                    if npc not in out:
                        out.append(npc)
        return out

    # ---- boss -------------------------------------------------------------
    def levels(self):
        lo, hi = self.d.g.level_range(self.boss)
        al = self.w["boss"].get("alias")
        perks = []
        if al:
            row = next((r for r in self.d.alias.get(self.fid, []) if r["AliasName"] == al), None)
            if not row:
                raise KeyError(f"alias {al} not on the quest")
            for sp in re.findall(r"ALSP=\w+:(\w+):SPEL", row["FillLinks"]):
                for e in self.d.spell_mgef.get(sp, []):
                    perks += [self.d.mgef_perk[v] for v in e if self.d.mgef_perk.get(v)]
        own = [p for p in self.d.perks.get(self.boss, ()) if p in self.d.perk_level]
        for p in perks + own:                       # Set Value first (the event's), then Add Value (its own)
            f = self.d.perk_level.get(p, {})
            for side in ("min", "max"):
                if side in f:
                    fn, v = f[side]
                    if side == "min":
                        lo = v if fn == "Set Value" else lo + v
                    else:
                        hi = v if fn == "Set Value" else hi + v
        cap = max(100, int(max([v for p in perks for k, (fn, v) in self.d.perk_level.get(p, {}).items()] or [0])))
        if own:                                     # +10 / +25 still stops at the event cap (Matt, 27 Oct 2026)
            hi = min(hi, max(cap, 125))
        return int(lo), int(hi)

    def legendary(self):
        """(shown text, stars or None, drops legendary?)"""
        lg = self.w["boss"].get("legendary") or {}
        for wv in self.waves().values():
            kw = (wv.get("EncounterTypeKeyword", "").split(":") + ["", ""])[1]
            if wv.get("BossWave") not in ("1", "True") or "BossEpicChance" not in wv:
                continue
            if not any(self.boss in self.d.g.members_of(x, "WAVE") for x in self.d.wave_of_kw.get(kw, [])):
                continue
            ch = float(wv["BossEpicChance"])
            if ch <= 0:
                return "No", None, False
            if ch >= 1:
                st = int(float(wv.get("BossEpicLevel", 0))) or lg.get("stars")
                return ("Yes, %d\u2605" % st if st else "Yes"), st, True
        if lg.get("is") is True:
            st = lg.get("stars")
            return ("Yes, %d\u2605" % st if st and not lg.get("hideStars") else "Yes"), st, True
        if lg.get("is") is False:
            return "No", None, False
        return "Not confirmed yet", None, False

    def boss_block(self):
        d, g = self.d, self.d.g
        lo, hi = self.levels()
        src = g.stats_source(self.boss)
        hp = lambda lv: g.av(src, "Health", lv)[0]
        types = d.types_of(self.boss)
        leg, stars, drops = self.legendary()
        counts = []
        for t in sorted(t for t in d.kill_types if t in types):
            wd = words_for(t)
            if wd not in counts:
                counts.append(wd)
        if drops:
            counts.append("Legendary Creature")
        cams = []
        for c in d.chal:
            if c["stat"] == "Camera Picture Taken" and not re.search("CNDF:", " ".join(c["conds"])):
                for t, _o, neg in d.targets(c["conds"]):
                    if t in types and not neg and words_for(t) not in cams:
                        cams.append(words_for(t))
        bp = g.body_parts(self.boss, hp(lo), hp(hi))
        limbs = self._limbs(bp["limbs"]) if bp else []
        weak = [l for l in limbs if l["weak"]]
        if weak:
            nm = " and ".join(l["name"].replace(" (each)", "") for l in weak)
            nm = nm[:1] + nm[1:].lower()
            wtxt = f"{nm}, which take{'' if nm.endswith('s') else 's'} {weak[0]['mult']:g}\u00d7 damage"
        else:
            wtxt = "None"
        have = types | d.perks.get(self.boss, set())
        imm = [w for k, w in IMMUNE if k in have]
        imm = ", ".join(imm[:1] + [x.lower() for x in imm[1:]]) or "None"
        imm = re.sub(r", (?=[^,]+$)", " and ", imm)
        race = g.race_of(self.boss)
        meta = [["Type", self.w["boss"].get("type") or words_for(race)], ["Counts as", ", ".join(sorted(counts))]]
        if cams:
            meta.append(["Camera challenges", ", ".join(sorted(cams))])
        meta += [["Legendary", leg], ["Can spawn as 4\u2605", "No" if types & d.no4 else "Yes"],
                 ["Level", f"{lo}\u2013{hi}" if lo != hi else str(lo)], ["Health", f"{num(hp(lo))}\u2013{num(hp(hi))}"],
                 ["Weak spot", wtxt], ["Immune to", imm]]
        for lab, txt in self.w["boss"].get("extra", []):
            meta.append([lab, self.fill(txt)])
        v = next((w for k, w in VARIANT if k in types), "")
        if v:
            meta.append(["Variant", v])
        steps = [x for x in (10, 25, 50, 75, 100, 125, 150, 200) if lo < x < hi and x - lo >= 5 and hi - x >= 5]
        table = [[x, num(hp(x))] for x in [lo] + steps + ([hi] if hi != lo else [])]
        return {"name": self.boss_name, "npc": g.npc[self.boss]["FormID"], "meta": meta,
                "levels": [lo, hi], "health": table, "noun": self.w["boss"].get("noun", "creature"),
                "limbs": [{"name": l["name"], "via": l["via"], "health": f"{num(l['lo'])}\u2013{num(l['hi'])}",
                           "share": f"{l['pct']:g}%", "mult": f"\u00d7{l['mult']:g}", "weak": l["weak"]} for l in limbs],
                "inventory": self.inventory(stars, drops)}

    @staticmethod
    def _limbs(raw):
        out = []
        for l in raw:
            nm = l["name"]
            m = re.match(r"(.+) (Left|Right)$", nm)
            if m:
                nm = m[1] + "s (each)"
            if nm == "Left Leg" and l["alsoHitVia"] == ["Right Leg"]:
                nm = "Legs"
            via = "incl. feet" if any("eet" in v or "oot" in v for v in l["alsoHitVia"]) else ""
            row = {"name": nm, "pct": l["pct"], "mult": l["mult"], "lo": l["hpMin"], "hi": l["hpMax"],
                   "weak": l["weakSpot"], "via": via}
            same = next((o for o in out if o["name"] == nm and o["pct"] == row["pct"]), None)
            if not same:
                out.append(row)
        legs = next((o for o in out if o["name"] == "Legs (each)"), None)
        back = next((o for o in out if o["name"] == "Back Leg"), None)
        if legs and back and (legs["pct"], legs["mult"]) == (back["pct"], back["mult"]):
            legs["name"] = "Legs (each of 3)"
            out.remove(back)
        return sorted(out, key=lambda o: not o["weak"])

    # ---- inventory --------------------------------------------------------
    def item_name(self, ref, name):
        ed = ref.split(":")[1] if ":" in ref else ref
        if ed in self.d.ammo:
            return self.d.ammo[ed]
        name = re.sub(r"^Ammo (?=[A-Z])", "", name or ed)
        return name

    def entries(self, lid):
        """[(ref, edid, sub list id, chance to pass its own roll, quantity, conditions)]"""
        d, seen, out = self.d, {}, []
        for e in d.L.entries_by_list.get(lid, []):
            m = d.L.math_by_entry.get((lid, e.get("EntryIndex")))
            if not m:
                continue
            _pw, cn = d.R._entry_pick_and_cn(m, e, lid)
            ref = e["LVLO_Reference"]
            qty = d.R._entry_qty(e)
            if not (e.get("LVIV_Quantity") or "").strip():      # old-format entry: real count is in LVLOCNT
                key = (lid, ref.split(":")[0])
                n = seen.get(key, 0)
                old = d.old_counts.get(key, [])
                if n < len(old):
                    qty = old[n]
                seen[key] = n + 1
            out.append((ref, ref.split(":")[1], (m.get("SubLVLI_FormID") or "").strip(), cn, qty,
                        d.R._entry_conditions(e)))
        return out

    def leaves(self, lid):
        """rng76's resolved items, with the real counts of old-format entries put back."""
        items = self.d.R.resolve_deep(lid)
        flat = self.entries(lid)
        if len(items) == len(flat) and not any(s for _r, _e, s, *_x in flat):
            items = [dict(it, qty=f[4]) for it, f in zip(items, flat)]
        return items

    def mode(self, lid):
        fl = self.d.L.flags_for(lid)
        if fl["use_all"]:
            mc = self.d.L.max_count_for(lid, self.d.R.globs, self.d.R.curvs)
            return "all" if mc != 1 else "first"
        return "one"

    def inventory(self, stars, drops):
        d, lid = self.d, self.d.g.npc[self.boss]["INAM_FormID"]
        groups, rolls, direct = [], [], []
        self.bundle = False

        def add(title, sub, rws):
            old = next((x for x in groups if x["title"] == title and x["sub"] == sub), None)
            if old and not re.search("one pick|first one", sub):
                old["rows"] += rws
            elif rws:
                groups.append({"title": title, "sub": sub, "rows": rws})

        def title_for(ed):
            return next((t for p, t in GROUP_WORDS if re.search(p, ed)), "Other loot")

        def walk(ref, ed, sub, ch, qty, depth=0):
            if ed == CONTEXT:
                rolls.append(ch)
                return
            if ed == "LLC_Creature_Boss":
                self._bundles(sub, ch, groups)
                return
            if not sub:
                nm = d.rng.names.resolve(ref.split(":")[0], ed)
                direct.append({"item": self.item_name(ref, nm), "qty": str(max(qty, 1)), "rate": pct(ch)})
                return
            if ed in LIST_WORDS:
                empty = 1.0
                its = d.R.resolve_deep(sub)
                if self.mode(sub) == "all":
                    for it in its:
                        empty *= 1 - min(it["dropRate"], 1)
                    got = 1 - empty
                else:
                    got = min(sum(it["dropRate"] for it in its), 1)
                kinds = len({it["formid"] for it in its})
                via = f"one of {kinds}" if ed.startswith("LLS_Mods") or "Recipes" in ed else ""
                if qty > 1:
                    via = (via + " \u00b7 " if via else "") + f"list rolls {qty} times"
                add(title_for(ed), "", [{"item": LIST_WORDS[ed], "via": via, "qty": "1", "rate": pct(got * ch)}])
                return
            ents = self.entries(sub)
            its = self.leaves(sub)
            # a list that only wraps other lists: open it
            wraps = [x for x in ents if x[2]]
            if any(x[1] in (CONTEXT, "LLE_Creature_Boss_Large", "LLE_Creature_Boss_Medium", "LLC_Creature_Boss")
                   for x in wraps) or (self.mode(sub) == "all" and len(its) > 14 and depth < 3
                                       and len({i["formid"] for i in its}) > 1):
                for x in ents:
                    walk(x[0], x[1], x[2], ch * x[3], x[4], depth + 1)
                return
            mode = self.mode(sub)
            rws = {}
            kinds = {it["formid"] for it in its}
            gated = any("HasLearnedRecipe" in c for it in its for c in it["conditions"])
            repeat = len(ents) > 1 and len({(x[1], round(x[3], 4)) for x in ents}) == 1 and ents[0][2] and mode == "all"
            if len(kinds) == 1 and len(its) > 5:
                q = sorted({it["qty"] * 1 for it in its if it["qty"]})
                one = ents[0][3] if repeat else min(sum(it["dropRate"] for it in its if it["qty"]), 1)
                sub_txt = (f"list rolls {len(ents)} times" if repeat else
                           f"list rolls {qty} times \u00b7 one pick per roll" if qty > 1 else "one pick")
                nm = self.item_name(its[0]["formid"] + ":" + its[0]["edid"], its[0]["name"])
                add(title_for(ed), sub_txt, [{"item": nm, "qty": f"{q[0]}\u2013{q[-1]}" if len(q) > 1 else str(q[0]),
                                              "rate": pct(one * ch)}])
                return
            subs = {x[2] for x in ents}
            if mode == "one" and len(ents) > 1 and len(subs) == 1 and ents[0][2]:      # same list at different chances
                walk(ents[0][0], ents[0][1], ents[0][2], ch * sum(x[3] for x in ents) / len(ents), qty, depth + 1)
                return
            if mode == "all" and len(ents) > 1 and any(subs) and len(its) > len(ents) and depth < 3:
                for x in ents:                                  # items stay together, each list gets its own group
                    if x[2]:
                        walk(x[0], x[1], x[2], ch * x[3], x[4], depth + 1)
                ents = [x for x in ents if not x[2]]
                its = [it for it in its if any(x[1] == it["edid"] for x in ents)]
                if not its:
                    return
            if len(its) > 14:
                warn(f"{self.slug}: {ed} has {len(its)} items and no name in LIST_WORDS")
            for it in its:
                if not it["qty"] and it["sig"] != "BOOK":
                    continue                                   # a 0-count entry gives nothing
                nm = self.item_name(it["formid"] + ":" + it["edid"], it["name"])
                k = (nm, it["qty"] or 1)
                if mode == "one" and k in rws:
                    rws[k]["r"] += it["dropRate"]
                elif k in rws:
                    rws[(nm, it["qty"], len(rws))] = {"r": it["dropRate"], "q": it["qty"]}
                else:
                    rws[k] = {"r": it["dropRate"], "q": it["qty"] or 1}
            txt = {"one": "one pick", "all": "each item rolls independently", "first": "first one that passes its roll"}[mode]
            if qty > 1:
                txt = f"list rolls {qty} times \u00b7 " + (txt + " per roll" if mode == "one" else txt)
            if gated:
                txt += " \u00b7 plans only drop until you've learned them"
            add(title_for(ed), txt, [{"item": k[0], "qty": str(v["q"]), "rate": pct(v["r"] * ch)}
                                     for k, v in sorted(rws.items(), key=lambda kv: (kv[0][0], -round(kv[1]["r"], 4) if mode != "one" else 0))
                                     if v["r"] * ch > 0])

        if self.mode(lid) != "all":
            warn(f"{self.slug}: death list is not 'use all'")
        carried = [r for r in d.inv.get(self.boss, []) if r["ItemSig"] in ("BOOK", "NOTE", "KEYM", "MISC", "ALCH")]
        for ref, ed, sub, cn, qty, _c in self.entries(lid):
            walk(ref, ed, sub, cn, qty)
        head = []
        if carried:
            head.append({"title": "Always carries", "sub": "", "rows": [
                {"item": ("Note: " if r["ItemSig"] in ("BOOK", "NOTE") else "") +
                 re.sub(r"^Note: ", "", d.rng.names.resolve(r["ItemFormID"], r["ItemEDID"])),
                 "qty": r["Count"], "rate": "100%"} for r in carried]})
        if drops:
            head.append(self._legendary_rows(stars))
        if direct:
            head.append({"title": "Death loot", "sub": "each item rolls independently", "rows": direct})
        if rolls or self.bundle:
            groups.append(self._ammo(rolls))
        return head + groups

    def _bundles(self, lid, ch, groups):
        ents = self.entries(lid)
        rws, cond = [], ""
        for ref, ed, sub, cn, _q, _c in ents:
            bits, extra = [], []
            if "Ammo" in ed:
                e = self.entries(sub)
                sure = sum(max(x[4], 1) for x in e if x[3] >= 1)
                maybe = [x for x in e if x[3] < 1]
                bits = [f"{sure} ammo rolls" + (f", plus {len(maybe)} more at {pct(maybe[0][3])} each" if maybe else "")]
            else:
                for x in self.entries(sub):
                    wd = next((t for p, t in BUNDLE_ITEMS if re.search(p, x[1])), None)
                    if not wd:
                        warn(f"{self.slug}: bundle entry {x[1]} has no words")
                        continue
                    (bits if x[3] >= 1 else extra).append(wd if x[3] >= 1 else f"{pct(x[3])} chance of {wd}")
            if len(bits) > 1:
                bits = [", ".join(bits[:-1]) + " and " + bits[-1]]
            txt = bits[0] + (", plus a " + " and a ".join(extra) if extra else "")
            rws.append({"item": BUNDLES.get(ed, ed), "via": txt, "qty": "varies", "rate": pct(ch * cn / len(ents))})
        lvl = None
        for e in self.d.L.entries_by_list.get(lid, []):
            m = re.search(r":(\w*MinLvl\w*):GLOB", " ".join(str(v) for v in e.values()))
            if m:
                lvl = self.d.g.glob.get(m[1])
        if lvl:
            rws.append({"cond": f"you are level {lvl:g} or higher (below that, each of the other "
                                f"{len(ents) - 1} bundles is {pct(ch / (len(ents) - 1))})"})
        groups.append({"title": "Boss loot", "sub": "one of four bundles \u00b7 each item in a bundle rolls independently",
                       "rows": rws})
        self.bundle = True

    def _ammo(self, rolls):
        """Contextual ammo, summed up: what you get depends on the weapon in your hands."""
        d, G = self.d, self.d.g.glob
        ents = self.entries(d.list_id[CONTEXT])
        base = ents[0][3]
        rolls = sorted((r for r in rolls), reverse=True)
        first = rolls[0] if rolls else 1.0
        rws = [{"item": "Ammo for your weapon", "via": "" if rolls else "of each ammo roll in the ammo bundle",
                "qty": "varies", "rate": pct(base * first)}]
        for r in rolls[1:]:
            rws.append({"item": "Second ammo drop", "qty": "varies", "rate": pct(base * r)})
        tiers = sorted((int(G[k]), G[k.replace("LevelMin", "Chance")] / 100) for k in G
                       if re.match(r"ContextualAmmo_ExtraAmmo_Tier\d\dLevelMin$", k))
        bits = []
        for i, (lv, c) in enumerate(tiers):
            hi = f"\u2013{tiers[i + 1][0] - 1}" if i + 1 < len(tiers) else "+"
            bits.append(f"Lv {lv}{hi}: {pct(c * first)}")
        cs = [c * first for _l, c in tiers]
        rws.append({"item": "Bonus ammo", "via": "chance depends on your level: " + " \u00b7 ".join(bits),
                    "qty": "varies", "rate": f"{pct(min(cs))[:-1]}\u2013{pct(max(cs))}"})
        inner = {x[1]: x for x in self.entries(ents[0][2])}
        for key, name, cond in HEAVY:
            ed = "LLS_Contextual_Ammo_" + key
            allow = G.get("ContextualAmmo_AllowRegularDrop" + key.split("_")[0], 0)
            if ed in inner and allow:
                rws.append({"item": name, "via": "of each ammo roll", "qty": "1",
                            "rate": pct(sum(i["dropRate"] for i in d.R.resolve_deep(inner[ed][2])))})
                rws.append({"cond": cond})
        if "LLS_Contextual_Ammo_Melee_StimpakDiluted" in inner and G.get("ContextualAmmo_AllowStimpakDilutedMeleeFallback"):
            rws.append({"item": "Stimpak: Diluted", "via": "of each ammo roll", "qty": "1",
                        "rate": pct(G["ContextualAmmo_Chance_StimpakDilutedMeleeFallback"] / 100)})
            rws.append({"cond": "a melee weapon is equipped"})
        return {"title": "Ammo", "sub": "matched to the weapon you have equipped", "rows": rws}

    def _legendary_rows(self, stars):
        d, G = self.d, self.d.g.glob
        names = {"LegendaryItems_LL_Armor_All": "Armour Piece", "LegendaryItems_LL_PowerArmor_All": "Power Armour Piece",
                 "LegendaryItems_LL_Weapons_Melee_All": "Melee Weapon", "LegendaryItems_LL_Weapons_Ranged_All": "Ranged Weapon"}
        ents = [x for x in self.entries(d.list_id["LegendaryItems_LL_Creatures_AllItems"])
                if stars == 4 or not any("Rank4Keyword" in c for c in x[5])]
        if any(x[1] not in names for x in ents):
            warn(f"{self.slug}: new entry in the legendary drop list")
        share = 1 / len(ents)
        order = [n for n in names if any(x[1] == n for x in ents)]
        if not stars:
            return {"title": "Legendary drop", "sub": f"guaranteed drop of one item \u00b7 {len(order)} items \u00b7 star count not confirmed yet",
                    "rows": [{"item": f"Legendary {names[n]}", "qty": "1", "rate": pct(share)} for n in order]}
        at = [G.get(f"SQ_Epic_Creature_Star{stars}_Rank{r}_Global", 0) for r in range(1, stars + 1)] + [0]
        rws = [{"item": f"{r}\u2605 Legendary {names[n]}", "qty": "1", "rate": pct(share * (at[r - 1] - at[r]))}
               for r in range(1, stars + 1) for n in order if at[r - 1] - at[r] > 0]
        return {"title": "Legendary drop", "sub": f"guaranteed drop of one item \u00b7 {len(rws)} items", "rows": rws}

    # ---- challenges -------------------------------------------------------
    def challenges(self):
        d = self.d
        only = self.w.get("challengeEnemies")               # events that draw from dozens of random creatures
        npcs = [self.boss] + (only if only is not None else self.wave_npcs())
        for r in d.alias.get(self.fid, []):
            npcs += re.findall(r"ALCO=\w+:(\w+):NPC_", r["FillLinks"])
        npcs += self.w.get("alsoFight", [])
        friends = set(self.w.get("friendly", []))           # can be photographed, not killed
        glow = {"ActorTypeGlowing", "crGlowing"}
        types = lambda n: d.types_of(n) - (set() if n == self.boss else glow)
        npcs = [n for n in dict.fromkeys(npcs) if n in d.g.npc]
        kinds = [types(n) for n in npcs if n not in friends]
        shots = [types(n) for n in npcs]
        regions = {l["region"] for l in self.page.get("regionLocations", [])}
        badges, life, rota = {}, {}, {}
        for c in d.chal:
            if not (c["id"] in self.w.get("alsoCounts", []) or self._fits(c, kinds, shots, regions)):
                continue
            for page, parent in c["where"]:
                if page in SCOUTS:
                    b = badges.setdefault(parent or c["text"], {"url": f"/df/scouts/{SCOUTS[page]}/checklist/", "steps": []})
                    if c["text"] not in b["steps"]:
                        b["steps"].append(c["text"])
                else:
                    tag = {"label": PAGE_TAGS[page], "url": f"/df/challenges/{page}/"}
                    box = (rota if page in ("daily", "weekly") else life).setdefault(c["text"], [])
                    if tag not in box:
                        box.append(tag)
        order = {"Daily": 0, "Weekly": 1}

        def fold(rws):
            """Four or more 'Kill Scorched with ...' lines with the same tags become one line with sub-bullets."""
            out, seen = [], {}
            for x in rws:
                m = re.match(r"((?:Kill|Destroy) .+? with) (.+)$", x["text"])
                k = m and (m[1], json.dumps(x["tags"]))
                same = [y for y in rws if k and y["text"].startswith(m[1] + " ") and y["tags"] == x["tags"]]
                if len(same) < 4:
                    out.append(x)
                elif k not in seen:
                    seen[k] = {"text": m[1] + ":", "tags": x["tags"], "steps": [m[2]]}
                    out.append(seen[k])
                else:
                    seen[k]["steps"].append(m[2])
            return out
        lst = lambda box: fold([{"text": t, "tags": sorted(v, key=lambda x: order.get(x["label"], 0))}
                           for t, v in sorted(box.items(), key=lambda kv: re.sub(r"^Epic(:| -) ", "", kv[0]).lower())])
        return {"badges": [dict(v, name=k, steps=sorted(v["steps"])) for k, v in sorted(badges.items())],
                "lifetime": lst(life), "rotation": lst(rota), "note": self.w.get("challengeNote", "")}

    def _fits(self, c, kinds, shots, regions):
        listed = re.search(r"\|IsInList\|.*?\|(Challenge_Quests_SpecificEvent_\w+)", " ".join(c["conds"]))
        if listed:
            return self.fid in self.d.quest_lists.get(listed[1], ())
        if NOT_HERE.search(c["text"]):
            return False
        camera = c["stat"] == "Camera Picture Taken"
        if not camera and c["stat"] not in FIGHT_STATS and not c["stat"].startswith("Limbs Crippled"):
            return False
        for x in c["conds"]:
            p = x.split("|")
            if p[2] == "GetInCurrentLocation":
                m = re.search(r'"([^"]+)"', x)
                if not (m and any(m[1].replace("The ", "") == r.replace("The ", "") for r in regions)):
                    return False
            elif p[2] in ("IsTrueForConditionForm", "GetIsID", "IsInList", "IsPlayerInCampOwned", "GetPublicEventHasMutation") \
                    or (p[2] == "IsFalloutWorlds" and p[0][:1] == "1"):
                return False
        tg = self.d.targets(c["conds"])
        stat = STAT_CREATURE.get(c["stat"])
        for types in shots if camera else kinds:
            if stat and stat not in types:
                continue
            ok, group, exact = True, False, bool(stat and stat not in BROAD)
            for t, ored, neg in tg:
                hit = (t in types) != neg
                group = group or hit
                if hit and not neg and t not in BROAD:
                    exact = True
                if not ored:
                    ok, group = ok and group, False
            if ok and exact and (tg or stat):
                return True
        return False

    # ---- page -------------------------------------------------------------
    def header(self):
        by = {}
        for l in self.page.get("regionLocations", []):
            loc = re.sub(r"\s*\[LCTN:\w*\]?|\s*>\s*$", "", l["location"]).strip()
            by.setdefault(l["region"], []).append(loc)
        out = {"places": [{"region": r, "locations": sorted(dict.fromkeys(v))} for r, v in sorted(by.items())], "flags": []}
        if self.cat == "public-events":
            ban = self.page.get("banners") or []
            find = lambda k: next((b for b in ban if k in (b.get("style") or "")), None)
            pc = find("party-crasher")
            line = re.sub(r"^Party Crasher:\s*", "", " ".join(pc["lines"])) if pc else "No."
            who = self.crasher()                                # the banner can carry the record's name, not the creature's
            line = re.sub(r"^.*?(?=\s\d+(\.\d+)?% chance)", who[0], line) if pc and who else line
            mut = find("mutated") or any(t.get("tier") == "mutated" for t in self.page["baseRewards"]["tiers"])
            out["flags"] = [["Party Crashers", line], ["Mutated Public Event", "Yes." if mut else "No."],
                            ["Invaders Event Take Over", "Yes." if find("invaders") else "No."]]
        return out

    def enemy_name(self, npc):
        """A levelled enemy with no name of its own: 'LvlGulperScorched' -> Scorched Gulper, else its race."""
        m = re.match(r"Lvl(\w+?)Scorched$", npc)
        if m:
            return "Scorched " + re.sub(r"(?<=[a-z])(?=[A-Z])", " ", m[1])
        return RACE_WORDS.get(self.d.g.race_of(npc), "")

    def mutations(self):
        """Mutation names, when this event is on the Mutated Public Events list."""
        path = os.path.join(ROOT, "dist", "mutated_events", "mutated_events_all_rewards.json")
        doc = json.load(open(path, encoding="utf-8"))["byPage"]["mutated-events-all-rewards"]
        if self.page["name"] not in doc["publicEvents"]:
            return []
        names = {m if isinstance(m, str) else m.get("name", "") for pk in doc["packs"] for m in pk.get("mutations", [])}
        return sorted(n for n in names if n)

    def crasher(self):
        """(name, chance) from the party crasher script, or None."""
        vals = {r["Property"]: r for r in self.props}
        big = vals.get("RA_PartyCrasherSpawnChance_Bigfoot")
        if big and "LvlBigfoot_PartyCrasher" in vals:
            return "Bigfoot", float(big["GlobValue"])
        npc, ch = vals.get("SpawnList[0].CreatureToSpawn"), vals.get("SpawnList[0].SpawnChance")
        if npc and ch:
            return self.d.g.display_name(npc["Value"].split(":")[1]), float(ch["GlobValue"] or 0)
        return None

    def sections(self):
        out, n = [], 0
        img = lambda f, label: {"file": f[0], "caption": self.fill(f[1]), "label": label}
        for s in self.w["sections"]:
            tag = s.get("tag", "")
            if not tag:
                n += 1
            label = f"Step {n} image" if not tag else f"{tag} image"
            kick = s["kicker"] if "kicker" in s else " \u00b7 ".join(dict.fromkeys(self.objective_line(i) for i in s.get("objectives", [])))
            body = []
            for b in s["body"]:
                if isinstance(b, str):
                    body.append({"p": self.fill(b)})
                elif "list" in b:
                    body.append({"list": [self.fill(x) for x in b["list"]]})
                elif "enemies" in b:
                    names = self.w.get("enemyNames", {})
                    seen = []
                    for npc in self.wave_npcs(b["enemies"] or None):
                        if npc == self.boss:
                            continue
                        nm = names.get(npc) or self.d.g.npc[npc]["FULL"] or self.enemy_name(npc)
                        if not nm:
                            warn(f"{self.slug}: enemy {npc} has no name")
                            nm = words_for(self.d.g.race_of(npc))
                        if nm not in seen:
                            seen.append(nm)
                    body.append({"list": sorted(seen)})
                    if self.mutations():
                        body.append({"p": "When the event runs as a Mutated Public Event, the enemies also have one of these mutations:"})
                        body.append({"list": self.mutations()})
                elif "rewards" in b:
                    body.append({"rewards": SITE + self.keys[0].rstrip("/") + "/", "name": self.w.get("rewardsName") or self.page["name"]})
            out.append({"step": n if not tag else None, "tag": tag, "title": self.fill(s["title"]),
                        "kicker": kick, "body": body, "images": [img(f, label) for f in s.get("images", [])]})
        pc = self.crasher()
        if pc and pc[1] > 0:
            who = ("an " if pc[0].startswith("Uninvited") else "") + pc[0]
            he = self.w.get("crasherPronoun", "He")
            sec = {"step": None, "tag": "Chance to spawn", "title": pc[0], "kicker": "", "body": [
                {"p": f"When the event completes there is a {pct(pc[1])} chance that {who} turns up as a party crasher. "
                      f"{he} arrives after {self.w.get('crasherWhen') or f'the {self.boss_name} is dead'}, so {he.lower()} doesn't affect whether the event is successful."}],
                "images": [{"file": "chance-to-spawn-party-crasher.avif", "caption": pc[0] + ".", "label": "Party crasher image"}]}
            wrong = next((i for i, x in enumerate(out) if x["tag"] == "If it goes wrong"), len(out))
            out.insert(wrong, sec)
        return out

    def tiles(self):
        out = [[dt, self.fill(dd)] for dt, dd in self.w["tiles"]]
        late = self.late_stage()
        if late != self.w.get("lateStage"):
            warn(f"{self.slug}: late joining now closes at stage {late}, words were written for {self.w.get('lateStage')}")
        if len(out) != 6:
            warn(f"{self.slug}: {len(out)} tiles, expected 6")
        return out

    def build(self):
        blurb = self.w.get("blurb") or self.q["DESC"].strip()
        if "<" in blurb:
            warn(f"{self.slug}: blurb still has a placeholder")
        name = self.w.get("name") or self.page["name"]
        ok = self.w.get("checked") == self.fingerprint()
        if not ok:
            print(f"  [REVIEW] {self.slug}: the event changed since the words were checked")
        return {"slug": self.slug, "category": self.cat, "name": name, "quest": self.fid,
                "title": f"{CATEGORY[self.cat]} - {name} Guide", "blurb": blurb, "header": self.header(),
                "imageBase": f"/wp-content/uploads/guide-images/{self.cat}/{self.slug}/",
                "map": MAPS + (self.w.get("map") or self.slug + ".avif"),
                "intro": [self.fill(t) for t in self.w["intro"]], "tiles": self.tiles(), "boss": self.boss_block(),
                "sections": self.sections(), "challenges": self.challenges(),
                "pts": os.environ.get("DFBNB_PTS_LABEL") == "1", "review": not ok}


def building_groups(d, g, w, key):
    """layout "buildings" (Most Wanted cutouts and safes): one group per building, its
    cutouts as one entry and one entry per safe. The safe's kind and what it pays come
    from the game; every safe and cutout must be written, or the build warns."""
    kinds, pays = w["safe_names"], {}
    for m in w["markers"]["safes"]:
        for ref in g.marked(m):
            pays[ref] = int(re.search(r"(\d+)$", m)[1])
    def img(f):
        return "" if not f else f if f.startswith("/") else w["imageBase"] + f
    regions, cutouts, seen = [], 0, set()
    for grp in w["groups"]:
        locs, c = [], grp.get("cutouts")
        if c:
            cutouts += c["count"]
            locs.append({"marker": f"{c['count']} cutout{'' if c['count'] == 1 else 's'}", "count": 0, "spawns": [{
                "label": f"{grp['name']} cutouts", "map_number": 1, "directions": c["directions"],
                "image_top": img(grp["photo"]), "image_bottom": img(c["closeup"])}]})
        for i, s in enumerate(grp["safes"], 1):
            if s["ref"] not in pays:
                warn(f"{key}: safe {s['ref']} in {grp['name']} is no longer in the event")
                continue
            seen.add(s["ref"])
            kind = next(v for k, v in kinds.items() if d.placed.get(s["ref"], "").startswith(k))
            locs.append({"marker": f"Safe {i} \u2013 {kind} ({pays[s['ref']]} Buckaroos)", "count": 0, "spawns": [{
                "label": f"{grp['name']} safe {i}", "map_number": len(locs) + 1, "directions": s["directions"],
                "image_top": "" if c or i > 1 else img(grp["photo"]), "image_bottom": img(s["closeup"])}]})
        n = len(grp["safes"])
        pill = [f"{c['count']} cutout{'' if c['count'] == 1 else 's'}"] if c else []
        regions.append({"region": grp["name"], "pill": ", ".join(pill + [f"{n} safe{'' if n == 1 else 's'}"]), "locations": locs})
    have = g.places(w["markers"]["cutouts"])
    if have != cutouts:
        warn(f"{key}: {have} cutouts in the game, {cutouts} written")
    for ref in sorted(set(pays) - seen):
        warn(f"{key}: safe {ref} is in the game but not written")
    return regions, {"cutouts": have, "safes": len(pays)}


def spawn_page(d, path):
    """data/event_guides/spawns/<event>-<page>.json -> the JSON df-bnb-collectable-locations.js reads."""
    w = json.load(open(path, encoding="utf-8"))
    key = os.path.basename(path)[:-5]
    ev = os.path.join(WORDS, w["event"] + ".json")
    g = Guide(d, w["event"], json.load(open(ev, encoding="utf-8")))
    regions, total, extra = [], 0, {}
    if w.get("layout") == "buildings":
        regions, n = building_groups(d, g, w, key)
        for k, v in n.items():
            w["page_line"] = w["page_line"].replace("{" + k + "}", str(v))
        total = sum(len(r["locations"]) for r in regions)
        extra = {"hide_empty": True, "look": [{"url": w["imageBase"] + f, "name": t} for f, t in w.get("look") or []]}
    for grp in w["groups"] if w.get("layout") != "buildings" else []:
        n = g.places(grp["marker"])
        if n != len(grp["spots"]):
            warn(f"{key}: {grp['name']} has {n} spots in the game, {len(grp['spots'])} written")
        locs = []
        for i, s in enumerate(grp["spots"], 1):
            locs.append({"marker": f"{grp['name']} {i} \u2013 {s['place']}", "count": 0, "spawns": [{
                "label": f"{grp['name']} {i}", "map_number": i, "directions": g.fill(s["directions"]),
                "image_top": w["imageBase"] + s["photo"] if s.get("photo") else "",
                "image_bottom": w["imageBase"] + s["closeup"] if s.get("closeup") else ""}]})
        total += len(locs)
        regions.append({"region": grp["name"], "locations": locs})
    return key, {"set": key, "name": w["name"], "page_title": w["title"], "category": CATEGORY[g.cat],
                 "item_word": w["item_word"], "item_singular": w["item_singular"], "track": False, "blurb_quote": w.get("blurb_quote", ""),
                 "page_line": g.fill(w["page_line"]), "count_line": g.fill(w["count_line"]),
                 "guide": {"text": w.get("guide_text", g.page["name"] + " Guide"), "url": f"/df/{g.cat}/{w['event']}/{w['event']}-guide/"},
                 "tick": w["tick"], "slots": w["slots"], "open_all": True, **extra, "total": total, "regions": regions}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only")
    ap.add_argument("--accept", help="words re-read against the event: store the new fingerprint (slug or all)")
    a = ap.parse_args(_ARGV)
    d = Data()
    os.makedirs(OUT, exist_ok=True)
    done, failed = [], []
    for path in sorted(glob.glob(os.path.join(WORDS, "*.json"))):
        slug = os.path.basename(path)[:-5]
        if a.only and slug != a.only:
            continue
        w = json.load(open(path, encoding="utf-8"))
        try:
            g = Guide(d, slug, w)
            if a.accept in (slug, "all"):
                w["checked"] = g.fingerprint()
                with open(path, "w", encoding="utf-8", newline="\n") as fh:
                    json.dump(w, fh, ensure_ascii=False, indent=2)
                    fh.write("\n")
            doc = g.build()
        except (KeyError, FileNotFoundError) as e:
            print(f"  [FAIL] {slug}: {e}")
            failed.append(slug)
            continue
        with open(os.path.join(OUT, slug + ".json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(doc, fh, ensure_ascii=False, separators=(",", ":"))
        done.append(doc)
        print(f"  [ok] {slug}")
    spawns = []
    os.makedirs(os.path.join(OUT, "spawns"), exist_ok=True)
    for path in sorted(glob.glob(os.path.join(WORDS, "spawns", "*.json"))):
        if a.only and not os.path.basename(path).startswith(a.only):
            continue
        try:
            key, doc = spawn_page(d, path)
        except (KeyError, FileNotFoundError) as e:
            print(f"  [FAIL] {os.path.basename(path)}: {e}")
            failed.append(os.path.basename(path)[:-5])
            continue
        with open(os.path.join(OUT, "spawns", key + ".json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump(doc, fh, ensure_ascii=False, separators=(",", ":"))
        spawns.append(key)
        print(f"  [ok] {key} ({doc['total']} spots)")
    if not a.only:
        # a guide that failed this time keeps its last good file
        prune_outputs(OUT, [x["slug"] for x in done] + failed, tag="[event_guides]")
        prune_outputs(os.path.join(OUT, "spawns"), spawns + failed, tag="[event_guides/spawns]")
        with open(os.path.join(OUT, "_index.json"), "w", encoding="utf-8", newline="\n") as fh:
            json.dump({"pages": [{"slug": x["slug"], "category": x["category"], "title": x["title"]} for x in done],
                       "spawnPages": spawns,
                       "review": [x["slug"] for x in done if x["review"]], "failed": failed, "warnings": _WARN,
                       "sources": {k: v for k, v in sorted(B.USED.items())}}, fh, ensure_ascii=False, indent=1)
    print(f"[event_guides] {len(done)} built, {len(failed)} failed, {len(_WARN)} warnings")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
