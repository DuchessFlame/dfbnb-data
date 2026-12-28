"""Crippling guide + calculator data (Kat 22 Dec 2026).

/bnb/systems/crippling/  ->  dist/systems/crippling.json   (df-bnb-crippling.js reads it)

Every number on the page comes from the game files on every build:
  enemies     BPTD HealthPercent x the enemy's max HP = the limb's HP (same rule as
              build_boss_stats_json.body_parts, whose Game class is reused here). Max HP = the
              Health curve on the NPC's PRPS at a level.
  limb cards  SPEL abilities that raise STAT_DmgLimbs through ME_Perk_LimbDamage. That magic effect is a
              Peak Value Modifier: cards on the SAME magic effect don't add up, only the biggest counts
              (Ask the Devs #37, same rule as the damage calculators). So Enforcer + Modern Renegade = 75.
  basher      PERKEP "Mod Outgoing Limb Bash Damage"
  mutation    SPEL Mutation_TwistedMuscles -> STAT_DmgLimbs_Melee. PERK STAT_DamagePerk multiplies by it
              separately, and only for WeaponTypeMelee1H / 2H / AutomaticMelee.
  gear        OMOD actor values STAT_DmgLimbs (Crippling 2*, heavy melee heads), ENCH The Debilitator.
  target      SPEL / OMOD on STAT_DmgVsCrippled and STAT_DmgPerCrippled (Peak rule again for the cards).
  you         STAT_LimbDamageResistance sources + "Mod Incoming Limb Damage" perk entries.
  immune      NPCs with IgnoreCrippledLimbs = 1 or NoCripplePerk (Hideouts are left out: PTS only).

NOT in any file on the PC (server-side): the exact order limb damage bonuses and resistances are applied in.
The page asks for the damage number the player SEES on that limb, so resistances and the limb's own damage
multiplier are already in it.

Usage:  python src/build_crippling_json.py [--pts]
"""
from __future__ import annotations
import csv, datetime, json, os, re, sys
from collections import defaultdict

csv.field_size_limit(10 ** 9)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import tsv_source  # noqa: E402
import build_boss_stats_json as boss  # noqa: E402

CHANNEL = tsv_source.channel_of()
OUT = os.path.join(ROOT, "dist", *(["pts"] if CHANNEL == "pts" else []), "systems", "crippling.json")
warnings: list[str] = []
sources: dict[str, str] = {}
LEVELS = [1, 5] + list(range(10, 201, 10))

# (name on the page, NPC record). The record gives the race (limbs) and the HP curve.
ENEMIES = [
    ("Angler", "LvlAngler"), ("Assaultron", "LvlAssaultron"), ("Behemoth", "EncSMBehemoth01Template"),
    ("Blood Eagle", "EncBloodEagle01Template"), ("Cargobot", "EncVertibot01Template"),
    ("Cave Cricket", "EncCaveCricket01Template"), ("Deathclaw", "EncDeathclaw01Template"),
    ("Feral Ghoul", "encFeralGhoul01"), ("Flatwoods Monster", "EncFlatwoodsMonster01Template"),
    ("Floater", "EncFloaterGnasher01Template"), ("Fog Crawler", "LvlFogCrawler"),
    ("Grafton Monster", "EncGrafton01Template"), ("Gulper", "DLC03_EncGulper01Template"),
    ("Hermit Crab", "LvlHermitCrab"), ("Honey Beast", "EncHoneyBeast01Template"),
    ("Mega Sloth", "EncMegaSloth01Template"), ("Mirelurk", "EncMirelurkCrab_Template"),
    ("Mirelurk Hunter", "EncMirelurkHunter01"), ("Mirelurk King", "EncMirelurkKing01"),
    ("Mirelurk Queen", "EncMirelurkQueen01"), ("Mole Miner", "EncMoleMiner_Template"),
    ("Mole Rat", "EncMolerat01Template"), ("Mothman", "EncMothman01Combatant"), ("Ogua", "LvlOgua"),
    ("Protectron", "EncProtectron01Template"), ("Radscorpion", "EncRadscorpion01Template"),
    ("Raider", "EncRaider01Template"), ("Robobrain", "LvlRobobrain"), ("Scorchbeast", "EncScorchbeast01Template"),
    ("Scorched", "EncScorched_Template"), ("Sentry Bot", "EncSentryBot01Template"),
    ("Sheepsquatch", "EncSheepsquatch01Template"), ("Snallygaster", "EncSnallygaster01Template"),
    ("Super Mutant", "EncSuperMutant_Template"), ("Wendigo", "EncWendigo01Template"),
    ("Yao Guai", "EncYaoGuai02Template"),
    ("Boss: Scorchbeast Queen", "EncScorchbeastQueen01Template"),
    ("Boss: Storm Goliath", "EncStormBoss"),
    ("Boss: Ultracite Titan", "EncUltraciteAbomination"),
    ("Boss: Wendigo Colossus", "EncWendigoColossus01Template"),
]
# Every OTHER enemy type with limbs is found by itself (28 Dec 2026): one row per race,
# from the race's own Enc template, named from the game. ENEMIES above only picks the record
# and name for the races Kat set up by hand. These words tidy game names that read oddly
# (a size or rank, not the creature) - wording only, a new enemy still gets a row without one.
AUTO_NAMES = {"Small Forager Ant": "Rad Ant", "Radstag Yearling": "Radstag", "Bloodbug Hatchling": "Bloodbug",
              "Radrat Pup": "Radrat", "Liberator Mk I": "Liberator", "Machinegun Turret Mk I": "Machine Gun Turret",
              "Gulper Devourer": "Gulper", "Vicious Wolf": "Wolf", "Wild Mongrel": "Mongrel", "Lost Dweller": "Lost", "Lost Welder": "Lost",
              "Communist Soldier": "Ghoul Soldier", "EN06 Guardian": "Boss: EN06 Guardian",
              "Ultracite Terror": "Boss: Ultracite Terror", "Overgrown Elderwood": "Boss: Overgrown Elderwood",
              "Drifter": "Boss: The Drifter", "The Drifter": "Boss: The Drifter"}
# not enemies you fight: critters, CAMP pets, cut / test records
NOT_ENEMY = re.compile(r"^(CUT_|ZZZ_|zzz|POST_|DEL_|E\d\d[A-Z]_)|Critter|Pet\d|_NoActorCap|Test", re.I)
NOT_ENEMY_RACE = re.compile(r"Pet|Critter|Cat|Chicken|Brahmin|Rabbit|Squirrel|Fox|Frog|Owl|Opossum|Beaver|Pheasant|"
                            r"Firefly|Test|ZZZ|Human", re.I)
# limb cards: page id -> (SPEL, PERK stem, PCRD, weapons it works with)
LIMB_CARDS = [
    ("enforcer", "Perk_Enforcer_LimbDamageSpell", "EnforcerCard", ["gun"]),
    ("renegade", "Perk_ModernRenegade_LimbDamageSpell", "ModernRenegadeCard", ["gun"]),
    ("ogarmy", "Perk_OneGunArmy_LimbDamageSpell", "OneGunArmyCard", ["heavy"]),
    ("kneecapper", "AbPerkSluggerExpert", "SluggerExpertCard", ["melee", "unarmed"]),
    ("shatterer", "Perk_BoneShatterer_LimbDamageSpell", "GHL_BoneShattererCard", ["melee", "unarmed", "power"]),
]
TARGET_CARDS = [
    ("easytarget", "AbPerkShotgunner", "ShotgunnerCard"), ("slugger", "AbPerkSlugger", "SluggerCard"),
    ("champ", "AbPerkShotgunnerMaster", "ShotgunnerMasterCard"), ("sealer", "AbPerkArcherExpert", "ArcherExpertCard"),
    ("tormentor", "AbPerkTormentor", "TormentorCard"),
]


def num(x, d=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def tidy(v):
    v = round(float(v), 4)
    return int(v) if float(v).is_integer() else v


def read(key, pattern, exclude=None):
    path = tsv_source.newest(pattern, channel=CHANNEL, exclude=exclude, required=CHANNEL == "live")
    if path is None:
        path = tsv_source.newest(pattern, channel="live", exclude=exclude)
        warnings.append(f"no PTS {pattern} - used live {os.path.basename(path)}")
    sources[key] = os.path.basename(path)
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


# The body part records share one condition slot between odd parts (the Cargobot's boosters sit on the
# "leg" slots), so the slot's name is wrong for these. Names only - the numbers still come from the files.
LABELS = {"Cargobot": {"Legs (each)": "Boosters (each)"}, "Scorchbeast": {"Left Leg": "Legs"},
          "Boss: Scorchbeast Queen": {"Left Leg": "Legs"}, "Boss: Storm Goliath": {"Foots (each)": "Feet (each)"},
          "Sentry Bot": {"Shoulder Left": "Left Shoulder", "Shoulder Right": "Right Shoulder"}}
# friendly NPCs in the "can't be crippled" list: players never fight them
FRIENDLY = re.compile(r"Beekeeper|Historian|Butcher|Candlemaker|Baker|Musician|Decorator|Woodsman|Escortee|^Danilo$|"
                      r"^Daphne$|Kevan Asherton|Pharmabot|Census Taker|^Union |Machinegun Turret|#|DU-K3|J-0ULE|L4R-E|^Glowing ")
# races that carry IgnoreCrippledLimbs = 1 themselves (RACE properties, read from SeventySix.esm 22 Dec 2026;
# RACE has no export). Only listed while the AVIF export still shows the race using it.
RACES = {"AlienRace": "Aliens", "ZetanInvaderRace": "Zetan Invaders", "ZetanDroneRace": "Zetan Drones"}


def main():
    G = boss.Game()
    # ---- enemies ---------------------------------------------------------
    enemies = []
    for name, ed in ENEMIES:
        src = G.stats_source(ed)
        curve = ((G.prps.get(src) or {}).get("Health") or {}).get("CurveTable_EDID", "")
        bp = G.body_parts(ed, 100, 100)
        if ed not in G.npc or not curve or curve not in G.curves or not bp:
            warnings.append(f"enemy skipped: {name} ({ed}) curve={curve!r} limbs={bool(bp)}")
            continue
        limbs = [{"n": LABELS.get(name, {}).get(l["name"], l["name"]), "pct": tidy(l["pct"])} for l in bp["limbs"]
                 if l["pct"] < 100 and l["name"] not in ("Torso", "Body", "Belly", "Chest")]
        enemies.append({"n": name, "race": bp["race"], "curve": curve, "limbs": limbs,
                        "hp": [[L, round(G.curve_at(curve, L))] for L in LEVELS]})

    # ---- every other enemy type with limbs, found from the game files ----
    covered = {G.race_of(ed) for _n, ed in ENEMIES} | set(RACES)
    key = lambda n: re.sub(r"[^a-z]", "", n.lower())
    have = {key(e["n"]) for e in enemies}
    no_cripple = {ed for ed, p in G.prps.items() if num((p.get("IgnoreCrippledLimbs") or {}).get("Value")) >= 1}
    for r in read("PERK", "PERK_Export_*.tsv"):
        if r["PERK_EDID"] == "NoCripplePerk":
            no_cripple |= set(re.findall(r"[0-9A-F]{8}:(\w+?):NPC_", r["Refs_Flat"]))
    no_cripple_names = {key(G.npc[e].get("FULL") or "") for e in no_cripple if e in G.npc} - {""}
    size = defaultdict(int)
    for ed in G.npc:
        size[G.race_of(ed)] += 1
    best = {}
    for ed in G.npc:
        race = G.race_of(ed)
        if (not race or race in covered or race not in G.bptd or NOT_ENEMY.search(ed)
                or NOT_ENEMY_RACE.search(race) or not re.match(r"^([A-Z0-9]+_)?Enc", ed)):
            continue
        src = G.stats_source(ed)
        if ed in no_cripple or src in no_cripple:
            continue                     # can't be crippled: it shows in that list instead
        curve = ((G.prps.get(src) or {}).get("Health") or {}).get("CurveTable_EDID", "")
        if not curve or curve not in G.curves:
            continue
        rank = ("Template" not in ed, len(ed), ed)
        if race not in best or rank < best[race][0]:
            best[race] = (rank, ed, curve)
    # the biggest family first, so it keeps the name when two races share one (turrets)
    for race, (_r, ed, curve) in sorted(best.items(), key=lambda x: (-size[x[0]], x[0])):
        bp = G.body_parts(ed, 100, 100)
        limbs = [{"n": l["name"], "pct": tidy(l["pct"])} for l in (bp or {}).get("limbs", [])
                 if l["pct"] < 100 and l["name"] not in ("Torso", "Body", "Belly", "Chest")]
        if not limbs:
            continue
        game = G.display_name(ed)
        name = AUTO_NAMES.get(game, game)
        if key(name) in have or key(name) in no_cripple_names or FRIENDLY.search(name):
            continue
        have.add(key(name))
        enemies.append({"n": name, "race": bp["race"], "curve": curve, "limbs": limbs,
                        "hp": [[L, round(G.curve_at(curve, L))] for L in LEVELS]})
        if game not in AUTO_NAMES:
            print(f"  [crippling] found by itself: {name} ({ed})")
    enemies.sort(key=lambda e: (e["n"].startswith("Boss: "), e["n"].lower()))

    bad = [e["n"] for e in enemies if not e["limbs"]]
    if bad:
        # 18 Dec 2026: the PTS BPTD export came out with every HealthPercent = 0. Keep the last good limbs.
        last = {}
        for path in (OUT, os.path.join(ROOT, "dist", "systems", "crippling.json")):
            if os.path.exists(path):
                with open(path, encoding="utf-8") as f:
                    last.update({e["n"]: e["limbs"] for e in json.load(f)["enemies"] if e["limbs"]})
        for e in enemies:
            e["limbs"] = e["limbs"] or last.get(e["n"], [])
        warnings.append(f"BPTD export has no limb health for {len(bad)} enemies - kept the last good limbs")
        bad = [e["n"] for e in enemies if not e["limbs"]]

    # ---- cards -----------------------------------------------------------
    spel = defaultdict(list)
    for r in read("SPEL", "SPEL_Export_*_EFFECTS.tsv"):
        spel[r["SPEL_EDID"]].append(r)
    mgef = {r["EDID"]: r for r in read("MGEF", "MGEF_Export_*.tsv", exclude="_Explosions")}
    pcrd = {r["PCRD_EDID"]: r for r in read("PCRD", "PCRD_Export_*.tsv")}
    perkep = read("PERKEP", "PERKEP_Export_*.tsv")
    props = defaultdict(list)
    for r in read("OMODPROP", "OMOD_Export_*_Properties.tsv"):
        props[r["OMOD_EDID"]].append(r)
    omod = {r["OMOD_EDID"]: r for r in read("OMOD", "OMOD_Export_*.tsv", exclude="_Properties")}

    def is_peak(edid):
        return any((v or "").strip() == "Peak Value Modifier" for v in mgef.get(edid, {}).values())

    def card(pc):
        r = pcrd[pc]
        ranks = [x.split("|") for x in r["Ranks_Flat"].split("||") if "|" in x]
        return {"n": next((r.get(f"Rank_{i}_MalePerk_FULL") for i in (2, 1) if r.get(f"Rank_{i}_MalePerk_FULL")), pc),
                "special": r["DATA_Special"], "ghoul": r["DATA_RaceRestriction"] == "Ghoul",
                "cost": [int(num(x[0].strip())) for x in ranks]}

    def magnitudes(sp, av):
        """one value per rank, lowest first"""
        vals = [num(e["EFIT_Magnitude"]) for e in spel.get(sp, []) if e["EFID_MGEF_EDID"] == av]
        if not vals:
            warnings.append(f"no {av} on {sp}")
        return [tidy(v) for v in sorted(vals)]

    LD = "ME_Perk_LimbDamage"
    limb_cards = []
    for cid, sp, pc, works in LIMB_CARDS:
        c = card(pc)
        limb_cards.append(dict(c, id=cid, ranks=magnitudes(sp, LD), works=works))
    if not is_peak(LD):
        warnings.append("ME_Perk_LimbDamage is no longer a Peak Value Modifier: the cards may add up now, check the page")

    target = []
    for cid, sp, pc in TARGET_CARDS:
        c = card(pc)
        per = cid == "tormentor"
        av = "abPerkFortifyDmgPerCrippled" if per else "abPerkFortifyDmgCrippled"
        e = next((x for x in spel.get(sp, []) if x["EFID_MGEF_EDID"] == av), None)
        ranks = magnitudes(sp, av)
        out = dict(c, id=cid, perLimb=per, peak=is_peak(av), ranks=ranks)
        if e and e["CVTO_CURV_EDID"]:
            out["ranks"] = []
            out["perProjectile"] = [[tidy(x), tidy(y)] for x, y in G.curves[e["CVTO_CURV_EDID"]]]
        target.append(out)

    def ep(perk, entry):
        for r in perkep:
            if r["PERK_EDID"] == perk and r["EntryPoint"] == entry:
                return num(r["Value"])
        warnings.append(f"no {entry} on {perk}")
        return 1.0

    bash = dict(card("BasherCard"), ranks=[tidy(round((ep(p, "Mod Outgoing Limb Bash Damage") - 1) * 100, 2)) for p in ("Basher01", "Basher02")])
    tm = magnitudes("Mutation_TwistedMuscles", "Mutation_TwistedMuscleLimbDamage")

    def omod_av(ed, av):
        for p in props.get(ed, []):
            if p["Value1"].startswith(av + " "):
                cv = boss.clean_edid(p["CurveTable"])
                return tidy(G.curve_at(cv, 50)) if cv in G.curves else tidy(num(p["Value2"]))
        warnings.append(f"no {av} on {ed}")
        return 0

    def mods_with(parent):
        pid = omod[parent]["OMOD_FormID"]
        return sorted({r["FULL"] for r in omod.values() if pid in (r["Includes_Flat"] or "") and r["FULL"]
                       and not re.match(r"zzz|CUT|DEL|POST", r["OMOD_EDID"], re.I) and "TEMPLATE" not in r["OMOD_EDID"]})

    heavy = [{"pct": omod_av(p, "STAT_DmgLimbs"), "mods": mods_with(p)}
             for p in ("_PARENT_mod_melee_GENERIC_Heavy", "_PARENT_mod_melee_GENERIC_ExtraHeavy")]
    gear = {
        "crippling": omod_av("mod_Legendary_Weapon2_DmgLimbs", "STAT_DmgLimbs"),
        "heavy": heavy,
        "debilitator": [[tidy(x), tidy(y)] for x, y in G.curves.get("Debilitator_Bonus", [])],
        "bully": omod_av("mod_Legendary_Weapon4_Bully", "STAT_DmgPerCrippled"),
        "crushingBlow": omod_av("mod_Custom_CrushingBlow", "STAT_DmgPerCrippled"),
        "fracturers": omod["mod_Legendary_Weapon4_Fracturers"]["DESC"],
    }

    # ---- your own limbs ----------------------------------------------------
    inc = "Mod Incoming Limb Damage"
    you = {
        "skeleton": [[tidy(x), tidy(y)] for x, y in G.curves["AdamantiumSkeletonBonus"]],
        "adamantium": omod_av("mod_Legendary_Armor3_ReducedLimbDamage", "STAT_LimbDamageResistance"),
        "strengthened": omod_av("PARENT_mod_Armor_Lining_ResistanceLimbDamage", "STAT_LimbDamageResistance"),
        "whiteRussian": tidy(round((1 - ep("Alcohol_ReduceLimbDamage_Perk", inc)) * 100, 2)),
        "birdBones": tidy(round((ep("Mutation_IncreasedLimbDamage_Perk", inc) - 1) * 100, 2)),
        "boneWorms": tidy(round((ep("SURV_Disease_BoneWorms_Perk", inc) - 1) * 100, 2)),
    }

    # ---- can't be crippled -------------------------------------------------
    immune = {ed for ed, p in G.prps.items() if num((p.get("IgnoreCrippledLimbs") or {}).get("Value")) >= 1}
    for r in read("PERK", "PERK_Export_*.tsv"):
        if r["PERK_EDID"] == "NoCripplePerk":
            immune |= set(re.findall(r"[0-9A-F]{8}:(\w+?):NPC_", r["Refs_Flat"]))
    ign = next((r for r in read("AVIF", "AVIF_Export_*.tsv") if r["EDID"] == "IgnoreCrippledLimbs"), {})
    used = " ".join(v or "" for v in ign.values())
    names = sorted({v for k, v in RACES.items() if f":{k}:RACE" in used} |
                   {G.npc[e]["FULL"] for e in immune if e in G.npc and not FRIENDLY.search(G.npc[e]["FULL"]) and G.npc[e]["FULL"]
                    and not re.match(r"HIDE|zzz|CUT|DEL|Loot|POST|Test", e, re.I)})

    vats = next((re.search(r"([\d.]+)\s*$", r["Conditions"]) for r in perkep if r["EntryPoint"] == "Set VATS Target Limbs"), None)
    data = {
        "version": 1, "channel": CHANNEL,
        "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources": sources, "vatsPerception": tidy(num(vats.group(1), 5)) if vats else 5,
        "enemies": enemies, "limbCards": limb_cards, "limbCardsPeak": is_peak(LD), "basher": bash,
        "twistedMuscles": {"normal": tm[0], "team": tm[-1]}, "gear": gear, "targetCards": target,
        "you": you, "immune": names, "warnings": warnings,
    }
    # never publish a half-empty page
    if len(enemies) < 30 or bad or any(not c["ranks"] for c in limb_cards) or not gear["crippling"]:
        # keep the last good file instead of stopping the whole site build for one guide
        print(f"::warning::[crippling] not written, kept the last good file: {warnings}")
        return
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[crippling] {len(enemies)} enemies -> {OUT}")
    for w in warnings:
        print("  WARN", w)


if __name__ == "__main__":
    main()
