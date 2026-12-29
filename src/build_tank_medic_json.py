"""Tank Medic build page data (Kat 29 Dec 2026).

/bnb/builds/tank-medic/  ->  dist/builds/tank_medic.json   (df-bnb-tank-medic.js reads it)
                             --pts -> dist/pts/builds/tank_medic.json

Every number on the page comes from the game files on every build; the page JS only holds the words.
  Max Health   dist/calculators/hp_calculator.json (NPC_ / RACE / GMST) + CURV LifeGiverBonus + SPEL SURV_Hunger_Ability
  damage taken hit x (hit x f<Type>DamageFactor / resist) ^ f<Type>ArmorDmgReductionExp   (GMST, dist/exe_settings.json)
  cards        PCRD (cost at top rank), PERKEP, SPEL, CURV. Three numbers only exist in the card text: Born Survivor's
               20 seconds, Field Surgeon's 60% and Hardy / Class Freak wording is checked against PERKEP.
  suits        ARMO piece curves at level 50, same as the Pain Train page
  legendary    OMOD / PERKEP / CURV / GLOB / AVLIM records of each mod
  weapon mods  OMOD properties, with the parent mods each one includes added in
  food, chems  dist/calculators/food_buff_calculator.json. Stimpaks: dist/calculators/healing_calculator.json
  Syringers    ENCH EnchSyringer_*, SPEL MtnM01_Debuff_Karma. Karma's "Reduce Fists Damage" effect lowers AttackDamageMult,
               which is all of the target's weapon damage, so the game's own "-50% Damage" text is right.
  raid waves   PERK RD01_Enc02_D2 / D3_Enemy_Perk

  team range   dist/legendary_mod_index.json

Runs after the food buff, healing and HP calculators, the exe settings and the Legendary Mod Index.
Usage:  python src/build_tank_medic_json.py [--pts]
"""
from __future__ import annotations
import csv, datetime, json, os, re, sys

csv.field_size_limit(10 ** 9)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import tsv_source  # noqa: E402

CHANNEL = tsv_source.channel_of()
LIVE = os.path.join(ROOT, "dist")
DIST = os.path.join(LIVE, "pts") if CHANNEL == "pts" else LIVE
OUT = os.path.join(DIST, "builds", "tank_medic.json")
LEVEL = 50
warnings: list[str] = []
sources: dict[str, str] = {}
missing: list[str] = []

# page card id -> (PCRD record, points the build was planned with). A changed cost is a warning, because the build may no longer add up.
CARDS = {
    "team-medic": ("TeamMedicCard", 3), "friendly-fire": ("FriendlyFireCard", 3), "emt": ("EMTCard", 2), "healing-hands": ("HealingHandsCard", 1),
    "dry-nurse": ("DryNurseCard", 1), "injector": ("InjectorCard", 1), "revenant": ("RevenantCard", 1), "philanthropist": ("PhilanthropistCard", 3),
    "born-survivor": ("BornSurvivorCard", 3), "power-armor-reboot": ("LGN_PowerArmorReboot_Card", 0), "mysterious-savior": ("MysteriousSaviorCard", 3),
    "rejuvenated": ("RejuvenatedCard", 2), "what-rads": ("LGN_WhatRads_Card", 0), "photosynthetic": ("PhotosyntheticCard", 2),
    "electric-absorption": ("LGN_ElectricAbsorption_Card", 0), "first-aid": ("FirstAidCard", 1), "field-surgeon": ("FieldSurgeonCard", 2),
    "lifegiver": ("LifegiverCard", 2), "legendary-endurance": ("LGN_ExtraEndurance_Card", 0), "legendary-charisma": ("LGN_ExtraCharisma_Card", 0),
    "iron-stomach": ("IronStomachCard", 1), "natural-resistance": ("NaturalResistanceCard", 1), "vaccinated": ("VaccinatedCard", 1),
    "bullet-shield": ("BulletShieldCard", 3), "ricochet": ("RicochetCard", 1), "hardy": ("FireproofCard", 3), "suppressor": ("SuppressorCard", 3),
    "bodyguards": ("BodyguardsCard", 1), "magnetic-personality": ("MagneticPersonalityCard", 2), "junk-shield": ("JunkShieldCard", 1),
    "strange-in-numbers": ("StrangeInNumbersCard", 1), "class-freak": ("ClassFreakCard", 3), "power-patcher": ("PowerPatcherCard", 3),
    "taking-one-for-the-team": ("LGN_TakingOneForTheTeam_Card", 0), "bullet-storm": ("HeavyGunnerCard", 3), "bringing-the-big-guns": ("HeavyGunnerMasterCard", 3),
    "lock-and-load": ("LockAndLoadCard", 2), "action-girl": ("ActionBoyGirlCard", 3), "one-gun-army": ("OneGunArmyCard", 3), "wound-salter": ("GladiatorCard", 3),
    "shotgun-champ": ("ShotgunnerMasterCard", 3), "easy-target": ("ShotgunnerCard", 3), "tormentor": ("TormentorCard", 2), "bloody-mess": ("BloodyMessCard", 1),
}
FOOD = {"pie": "Pumpkin Pie", "chew": "Chew Stick", "bombs": "Brain Bombs", "puree": "Glowing Fungus Puree", "tato": "Tato Soup",
        "soot": "Infused Soot Flower Tea", "company": "Company Tea", "medx": "Med-X", "radshield": "RadShield", "bobble": "Bobblehead: Medicine",
        "eelgrass": "Spicy Eelgrass Soup", "salad": "River Salad"}
# food -> the stats the page shows for it, in order
FOOD_STATS = {"pie": ["max_hp"], "chew": ["luck"], "bombs": ["int"], "puree": ["er"], "tato": ["poison_res"], "soot": ["ap"], "company": ["ap_regen", "disease_res"],
              "medx": ["dr"], "radshield": ["rad_res"], "bobble": ["stimpak_heal"], "eelgrass": ["max_hp"], "salad": ["poison_res"]}
SUITS = {"t65": ("T-65", "Armor_PowerArmor_T65"), "hellcat": ("Hellcat", "Armor_PowerArmor_Hellcat"),
         "vulcan": ("Vulcan", "RD01_Armor_PowerArmor_EnclaveVulcan"), "t60": ("T-60", "Armor_PowerArmor_T60")}


def num(x, d=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def tidy(v):
    if isinstance(v, (list, tuple)):
        return [tidy(x) for x in v]
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return v
    v = round(float(v), 4)
    return int(v) if v.is_integer() else v


def need(name, v):
    """A number the page can't do without."""
    if v is None or v == [] or (isinstance(v, (list, tuple)) and None in v):
        missing.append(name)
    return tidy(v)


def read(key, pattern, exclude=None):
    path = tsv_source.newest(pattern, channel=CHANNEL, exclude=exclude, required=CHANNEL == "live")
    if path is None:
        path = tsv_source.newest(pattern, channel="live", exclude=exclude)
        warnings.append(f"no PTS {pattern} - used live {os.path.basename(path)}")
    sources[key] = os.path.basename(path)
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def jload(rel):
    for base in (DIST, LIVE):
        p = os.path.join(base, *rel.split("/"))
        if os.path.exists(p):
            if base != DIST:
                warnings.append(f"no PTS {rel} - used live")
            with open(p, encoding="utf-8") as f:
                return json.load(f)
    raise SystemExit(f"[tank_medic] {rel} is missing - run its build first")


def curve_at(pts, x):
    if not pts:
        return None
    if x <= pts[0][0]:
        return pts[0][1]
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if x <= x1:
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return pts[-1][1]


def group(rows, key):
    out: dict[str, list] = {}
    for r in rows:
        out.setdefault(r[key], []).append(r)
    return out


def main():
    curves: dict[str, list] = {}
    for r in read("CURV", "CURV_Export_*_POINTS.tsv"):
        x, y = num(r["X"]), num(r["Y"])
        if x is not None and y is not None:
            curves.setdefault(r["EDID"], []).append([x, y])
    if CHANNEL == "pts":   # curves the PTS points export doesn't have come from live
        with open(tsv_source.newest("CURV_Export_*_POINTS.tsv", channel="live"), encoding="utf-8-sig", errors="replace", newline="") as f:
            extra: dict[str, list] = {}
            for r in csv.DictReader(f, delimiter="\t"):
                if r["EDID"] not in curves and num(r["X"]) is not None and num(r["Y"]) is not None:
                    extra.setdefault(r["EDID"], []).append([num(r["X"]), num(r["Y"])])
            curves.update(extra)
    perkep = group(read("PERKEP", "PERKEP_Export_*.tsv"), "PERK_EDID")
    spel = group(read("SPEL", "SPEL_Export_*_EFFECTS.tsv"), "SPEL_EDID")
    prop = group(read("OMODP", "OMOD_Export_*_Properties.tsv"), "OMOD_EDID")
    omod = {r["OMOD_EDID"]: r for r in read("OMOD", "OMOD_Export_*.tsv", exclude="Properties")}
    ench = {r["ENCH_EDID"]: r for r in read("ENCH", "ENCH_Export_*.tsv")}
    glob = {r["EDID"]: num(r.get("FLTV")) for r in read("GLOB", "GLOB_Export_*.tsv")}
    avlim = {r["EDID"]: num(r["Default"]) for r in read("AVLIM", "AVLIM_Export_*.tsv")}
    pcrd = {r["PCRD_EDID"]: r for r in read("PCRD", "PCRD_Export_*.tsv")}
    perk_rows = read("PERK", "PERK_Export_*.tsv")
    pk, pd = (next(c for c in perk_rows[0] if w in c) for w in ("EDID", "DESC"))
    desc = {r[pk]: r[pd] or "" for r in perk_rows}
    mgef = {r["EDID"]: r for r in read("MGEF", "MGEF_Export_*.tsv")}
    exe = {s["name"]: s for s in jload("exe_settings.json")["settings"]}

    # ---- lookups -------------------------------------------------------------
    def cv(name):
        return need(f"curve {name}", curves.get(name))

    def ep(perk, entry, has="", pick=max):
        v = [num(r["Value"]) for r in perkep.get(perk, []) if r["EntryPoint"] == entry and has in (r["Conditions"] or "")]
        v = [x for x in v if x is not None]
        return pick(v) if v else None

    def cut(name, perk, entry):   # x0.55 -> 45 (% less)
        v = ep(perk, entry)
        return need(name, None if v is None else 100 - v * 100)

    def eff(name, sp, mg=None, field="EFIT_Magnitude", has="", pick=max):
        v = [num(r[field]) for r in spel.get(sp, []) if (mg is None or r["EFID_MGEF_EDID"] == mg) and has in (r["Conditions"] or "")]
        v = [x for x in v if x is not None]
        return need(name, pick(v) if v else None)

    def said(name, perk, rx):   # a number only the card text has
        m = re.search(rx, desc.get(perk, ""))
        return need(name, num(m.group(1)) if m else None)

    def chance(name, perk, has=""):
        for r in perkep.get(perk, []):
            m = re.search(r"GetRandomPercent[^|]*?([\d.]+)\s*(?:\||$)", r["Conditions"] or "")
            if m and has in r["Conditions"]:
                return need(name, num(m.group(1)))
        return need(name, None)

    def props(ed, seen=()):   # a mod and every parent mod it includes
        out = list(prop.get(ed, []))
        for inc in re.findall(r'(\S+) "+[^\[]*\[OMOD', (omod.get(ed) or {}).get("Includes_Flat") or ""):
            if inc not in seen:
                out += props(inc, seen + (ed,))
        return out

    def mod(name, ed, p, has=""):   # a % the mod adds, or an actor value
        rows = [r for r in props(ed) if r["PropertyName"] == p and has in (r["Value1"] or "")]
        v = [num(r["Value2"]) if has else num(r["Value1"]) for r in rows]
        return need(name, sum(v) if v and None not in v else None)

    def modpct(name, ed, p, has=""):
        v = mod(name, ed, p, has)
        return None if v is None else tidy(v * 100)

    def enc(name, ed, mg, col):
        r = ench.get(ed) or {}
        for i in range(1, 20):
            if r.get(f"Effect_{i}_MGEF_EID") == mg:
                return need(name, num(r.get(f"Effect_{i}_{col}")))
        return need(name, None)

    def gm(name):
        s = exe.get(name) or {}
        return need(name, num(s.get("esm_value") if s.get("esm_value") is not None else s.get("exe_default")))

    # ---- cards ---------------------------------------------------------------
    cards = {}
    for cid, (ed, planned) in CARDS.items():
        r = pcrd.get(ed)
        if not r:
            missing.append(f"card {ed}")
            continue
        ranks = [int(num(r.get(f"Rank_{i}_CardRank"), 0)) for i in range(1, 6) if (r.get(f"Rank_{i}_MalePerk_EDID") or "")]
        lgn = ed.startswith("LGN_")
        pts = 0 if lgn else max(ranks or [0])
        if pts != planned:
            warnings.append(f"{ed} now costs {pts}, the build was planned with {planned} - check the points on every tab")
        cards[cid] = {"special": None if lgn else r["DATA_Special"], "points": pts, "ranks": len(ranks), "human": r["DATA_RaceRestriction"] == "Human"}

    rj = "CT_Legendary_Armor_RejuvenatorT"
    hunger = [r for r in spel.get("SURV_Hunger_Ability", []) if r["EFID_MGEF_EDID"] == "AbFortifyHealth"]
    rads = [num(m.group(1)) for r in hunger for m in [re.search(r"GetValue\(Rads [^)]*\) <= ([\d.]+)", r["Conditions"] or "")] if m]
    weapx = {(r["EDID"], r["Field"]): num(r["Value"]) for r in read("WEAPX", "WEAPX_Export_*.tsv")}
    dnam = {r["WEAP_EDID"]: num(r["DNAM_Capacity"]) for r in read("WEAP_DNAM", "WEAP_Export_*_DNAM.tsv") if r["WEAP_EDID"] in ("PepperShaker", "Minigun", "GaussMinigun")}
    tags = next((r["Keywords"] for r in read("WEAP", "WEAP_Export_*_Base.tsv") if r["WEAP_EDID"] == "PepperShaker"), "")
    for k in ("WeaponTypeHeavyGun", "WeaponTypeShotgun", "WeaponTypeAutomatic", "WeaponTypeRanged"):
        if k not in tags:
            warnings.append(f"Pepper Shaker lost {k} - check Bullet Shield, One Gun Army and Shotgun Champ")
    pellets = need("Pepper Shaker pellets", weapx.get(("PepperShaker", "Projectiles")))
    reboot = eff("Reboot cooldown", "PowerArmorRebootCooldown", field="EFIT_Duration")
    less = sum(ep(f"LGN_PowerArmorReboot_Perk0{i}", "Mod Spell Duration") or 0 for i in (2, 3, 4))
    if not less:
        missing.append("Reboot ranks")
    heal = {i["name"]: i for i in jload("calculators/healing_calculator.json")["sources"]["stimpaks"]["items"]}

    val = {
        "stim": need("Stimpak", (heal.get("Stimpak") or {}).get("totalHp")), "super": need("Super Stimpak", (heal.get("Stimpak: Super") or {}).get("totalHp")),
        "ff": eff("Friendly Fire", "PerkFriendlyFire03Spell"), "ffSecs": eff("Friendly Fire time", "PerkFriendlyFire03Spell", field="EFIT_Duration"),
        "emt": eff("E.M.T.", "EMTCooldown", field="EFIT_Duration"),
        "nurse": chance("Dry Nurse", "DryNurse01"),
        "inject": eff("Injector", "PerkInjector01Spell"), "injectSecs": eff("Injector time", "PerkInjector01Spell", field="EFIT_Duration"),
        "revenant": eff("Revenant", "PerkRevenantSpell"), "revenantSecs": eff("Revenant time", "PerkRevenantSpell", field="EFIT_Duration"),
        "born": need("Born Survivor", max([num(m) * 100 for r in spel.get("AbPerkBornSurvivor", []) for m in re.findall(r"GetRadsHealthPercentage\([^)]*\) <= ([\d.]+)", r["Conditions"] or "")] or [0]) or None),
        "bornSecs": said("Born Survivor time", "BornSurvivor03", r"every (\d+)\s?s"),
        "reboot": need("Reboot", (reboot or 0) + less or None),
        "rads": need("Rejuvenated rads", max(rads) if rads else None),
        "whatRR": eff("What Rads", "LGN_WhatRads_RadResist_Spell04"), "whatClear": eff("What Rads heal", "LGN_WhatRads_RestoreRads_Spell04"),
        "photo": eff("Photosynthetic", "AbPerkPhotosynthetic", "abRestoreHealth"),
        "electric": chance("Electric Absorption", "LGN_ElectricAbsorption_Perk04"),
        "field": said("Field Surgeon", "FieldSurgeon01", r"(\d+)% faster"),
        "lgn": eff("Legendary Endurance", "AbLgnPerkEndurance", pick=sum), "lgnCha": eff("Legendary Charisma", "AbLgnPerkCharisma", pick=sum),
        "shield": eff("Bullet Shield", "PerkBulletShield"), "shieldSecs": eff("Bullet Shield time", "PerkBulletShield", field="EFIT_Duration"),
        "hardy": cut("Hardy", "Fireproof03", "Mod Incoming Explosion Damage"),
        "supp": eff("Suppressor", "PerkTargetDebuffSpell"), "suppSecs": eff("Suppressor time", "PerkTargetDebuffSpell", field="EFIT_Duration"),
        "magnetic": eff("Magnetic Personality", "AbPerkMagneticPersonality", has="GetPlayerTeammateCount(00 00 00 00, 00 00 00 00) = 1.000000"),
        "freak": cut("Class Freak", "ClassFreak03", "Mod Spell Magnitude"), "patcher": cut("Power Patcher", "PowerPatcher03", "Mod Item Condition Loss"),
        "taking": need("Taking One", (ep("LGN_TakingOneForTheTeam_DamageIncrease_Perk04", "Mod Incoming Weapon Damage") or 1) * 100 - 100 or None),
        "bigGuns": eff("Big Guns", "AbPerkHeavyGunner", "abAmmoSpenderFortifyStacks", has="HeavyGunnerMaster01"),
        "load": need("Lock and Load", (ep("LockAndLoad01", "Mod Ammo Spender Max Reload Stack Mult") or 0) * 100 or None),
        "action": eff("Action Boy", "AbPerkActionBoyGirl"),
        "army": eff("One Gun Army", "Perk_OneGunArmy_LimbDamageSpell"),
        "armyAuto": chance("One Gun Army automatic", "OneGunArmy03", "WeaponTypeAutomatic [KYWD:0004A0A2]) 10000000 1.0"), "armySlow": None,
        "salter": eff("Wound Salter", "AbPerkGladiator"), "easy": eff("Easy Target", "AbPerkShotgunner"), "tormentor": eff("Tormentor", "AbPerkTormentor"),
        "pellets": pellets, "champ": need("Shotgun Champ", curve_at(curves.get("ShotgunnerMasterBonus"), pellets or 1)),
        "champEach": need("Shotgun Champ each", curve_at(curves.get("ShotgunnerMasterBonus"), 1)),
        "luster": need("Blood Luster", (ep("GladiatorMaster01", "Mod Spell Magnitude") or 1) * 100 - 100 or None),
        "lusterTime": cut("Blood Luster time", "GladiatorMaster01", "Mod Spell Duration"),
        "healingHands": eff("Healing Hands", "PerkHealingHandsSpell"),
        "spiritual": None,
    }
    # One Gun Army: one stagger chance for automatic guns, another for the rest
    for r in perkep.get("OneGunArmy03", []):
        c = r["Conditions"] or ""
        m, a = re.search(r"GetRandomPercent\(\) \d+ ([\d.]+)", c), re.search(r"WeaponTypeAutomatic[^)]*\) \d+ ([\d.]+)", c)
        if m and a:
            val["armyAuto" if num(a.group(1)) else "armySlow"] = tidy(num(m.group(1)))
    if "One Gun Army automatic" in missing and val["armyAuto"] is not None:
        missing.remove("One Gun Army automatic")
    need("One Gun Army stagger", [val["armyAuto"], val["armySlow"]])
    ck = {"life": cv("LifeGiverBonus"), "iron": cv("IronStomachBonus"), "natural": cv("NaturalResistanceBonus"), "body": cv("BodyguardsBonus"),
          "aid": cv("FirstAidBonus"), "ric": cv("RicochetBonus"), "junk": cv("JunkShieldDRBonus"), "junkLuck": cv("JunkShieldScaleBonus"),
          "rej": cv(rj + "5"), "rejPlain": cv(rj + "3"), "sen": cv("CT_Legendary_Armor_Sentinel"), "slay": cv("CT_Legendary_Armor_LessDMGRobots"),
          "over": cv("CT_Legendary_Armor_Overeater"), "hellcat": cv("CT_Hellcat_Bonus")}
    for other in ("Players", "Ghouls", "SuperMutants"):   # the page shows one number for all four
        if curves.get(f"CT_Legendary_Armor_LessDMG{other}") != curves.get("CT_Legendary_Armor_LessDMGRobots"):
            warnings.append(f"armour mod against {other} is no longer the same as the others - the page shows the robot one")
    sp = [r for r in spel.get("AbPerkSpiritualHealer", [])]
    sc = next((curves.get(r["CVTO_CURV_EDID"]) for r in sp if r["CVTO_CURV_EDID"]), None)
    val["spiritual"] = need("Spiritual Healer", curve_at(sc, 15) if sc else None)

    # ---- health and hits -------------------------------------------------------
    hp = jload("calculators/hp_calculator.json")["maxHp"]
    thirst = [num(r["EFIT_Magnitude"]) for r in spel.get("SURV_Thirst_Ability", []) if r["EFID_MGEF_EDID"] == "AbFortifyEndurance"]
    base = {"hp": need("base Health", hp["player"]["value"] + hp["race"]["value"]), "perEnd": need("Health per Endurance", hp["perEndurance"]["value"]),
            "fullHp": need("full hunger Health", max(num(r["EFIT_Magnitude"]) for r in hunger) if hunger else None),
            "fullEnd": need("full thirst Endurance", max(thirst) if thirst else None),
            "phys": [gm("fPhysicalDamageFactor"), gm("fPhysicalArmorDmgReductionExp"), gm("fPhysicalMinDamageReduction")],
            "nrg": [gm("fEnergyDamageFactor"), gm("fEnergyArmorDmgReductionExp"), gm("fEnergyMinDamageReduction")]}

    # ---- mutations --------------------------------------------------------------
    norm, team = "UseNormalVersion", "UseSuperVersion"
    mut = {"scaly": [eff("Scaly Skin", "Mutation_ScalySkin", "Mutation_FortifyDamageResist", has=h) for h in (norm, team)],
           "scalyAp": eff("Scaly Skin AP", "Mutation_ScalySkin", "Mutation_ReduceActionPoints"),
           "grounded": [eff("Grounded", "Mutation_Grounded", "Mutation_FortifyEnergyResist", has=h) for h in (norm, team)],
           "herd": [eff("Herd Mentality", "Mutation_HerdMentality", "Mutation_FortifyEndurance_Hidden", has=h) for h in (norm, team)],
           "herdAlone": eff("Herd Mentality alone", "Mutation_HerdMentality", "Mutation_ReduceEndurance_Hidden"),
           "chems": None}

    # ---- food and chems -----------------------------------------------------------
    items = {i["n"]: i for i in jload("calculators/food_buff_calculator.json")["items"]}
    food, diet = {}, None
    for k, n in FOOD.items():
        i = items.get(n)
        if not i:
            missing.append(n)
            continue
        fx = []
        for s in FOOD_STATS[k]:
            f = next((f for f in i["fx"] if f["s"] == s and not f.get("neg") and f["d"]), None)
            if not f:
                missing.append(f"{n} {s}")
                continue
            h = (f.get("dm") or {}).get("h")
            diet = diet or h
            fx.append({"s": s, "v": tidy(f["m"]), "x": tidy(h) if h else [1, 1], "secs": f["d"]})
        food[k] = {"n": n, "fx": fx, "season": i.get("season"), "slot": (i.get("dgAll") or [None])[0]}
        if k not in ("eelgrass", "salad") and i.get("season"):
            warnings.append(f"{n} is seasonal now - the main pick has to be something you can get all year")
    need("Herbivore", diet)
    if (food.get("eelgrass") or {}).get("slot") != (food.get("pie") or {}).get("slot"):
        warnings.append("Spicy Eelgrass Soup no longer replaces Pumpkin Pie - fix What Stacks")

    # ---- power armour -------------------------------------------------------------
    armo = {r["ARMO_EDID"]: r for r in read("ARMO", "ARMO_Export_*_ARMOUR.tsv")}
    suits = {}
    for k, (n, pre) in SUITS.items():
        out = {"n": n}
        for key, col in (("dr", "DAMA_Physical_Curve"), ("er", "DAMA_Energy_Curve")):
            v = [curve_at(curves.get((armo.get(f"{pre}_{x}") or {}).get(col) or "", []), LEVEL) for x in ("Helmet", "Torso", "ArmLeft", "ArmRight", "LegLeft", "LegRight")]
            out[key] = need(f"{n} {key}", None if None in v else round(sum(v)))
        suits[k] = out
    pa = {"int": mod("Internal Database", "_PARENT_mod_PowerArmor_GENERIC_Int", "Actor Values", "Intelligence"),
          "emergency": cut("Emergency Protocols", "PA_EmergencyProtocols", "Mod Incoming Weapon Damage"),
          "emergencyAt": need("Emergency Protocols health", next((num(m.group(1)) * 100 for r in perkep.get("PA_EmergencyProtocols", []) for m in [re.search(r"GetValuePercent[^|]*\) \d+ ([\d.]+)", r["Conditions"] or "")] if m), None))}

    # ---- legendary mods -------------------------------------------------------------
    cond = "Legendary_Weapon_ConductorsPlayerRestoreSpell"
    lgn = {"endPA": mod("Endurance 2 star", "mod_Legendary_PowerArmor2_StatEndurance", "Actor Values", "Endurance"),
           "healthy": need("Healthy", glob.get("BOUNTY_LegendaryHealthBonus")),
           "doctor": need("Doctor's", (ep("LegendaryIncreaseHealingPerk", "Mod Spell Magnitude") or 1) * 100 - 100 or None),
           "aegis": need("Aegis", avlim.get("Legendary_Aegis_FortifyPhysicalResists")), "aegisEl": need("Aegis elemental", avlim.get("Legendary_Aegis_FortifyElementalResists")),
           "rejTeam": eff("Rejuvenator's team", "Legendary_PowerArmor_RejuvenatorsTeamAP&HPSpell", pick=min),
           "vamp": eff("Vampire's", "Legendary_VampireRegen"), "vampSecs": eff("Vampire's time", "Legendary_VampireRegen", field="EFIT_Duration"),
           "medic": mod("Medic's", "mod_Legendary_Weapon1_Medic", "ActorValues", "LGND_Medic"),
           "suppressors": eff("Suppressor's", "Legendary_DebuffDamageSpell"), "suppressorsSecs": eff("Suppressor's time", "Legendary_DebuffDamageSpell", field="EFIT_Duration"),
           "explosive": mod("Explosive", "mod_Legendary_Weapon2_Guns_ExplosiveBullets", "ActorValues", "LGND_ExplosivePayload"),
           "rapid": modpct("Rapid", "mod_Legendary_Weapon2_Guns_RoF", "Speed"),
           "endGun": mod("Endurance 3 star", "mod_Legendary_Weapon3_StatEndurance", "ActorValues", "Endurance"),
           "condNow": eff("Conductor's", cond, "RestoreHealthGeneric"),
           "condSecs": eff("Conductor's time", cond, "Legendary_Weapon_ConductorsApplyRestorePlayerHealthPerkEffect", field="EFIT_Duration"),
           "condEach": eff("Conductor's over time", cond, "Legendary_Weapon_ConductorsApplyRestorePlayerHealthPerkEffect"),
           "severing": mod("Severing", "SDOW_mod_Legendary_Weapon4_Severing", "ActorValues", "STAT_DmgVsBleeding")}

    # ---- normal weapon mods -------------------------------------------------------------
    gm_, pep, mini, fl = "mod_GaussMinigun_", "mod_PepperShaker_", "mod_Minigun_", "mod_Flamer_"
    gun = {
        "caps": {"gauss": need("Gauss Minigun belt", dnam.get("GaussMinigun")), "mini": need("Minigun belt", dnam.get("Minigun")), "pep": need("Pepper Shaker belt", dnam.get("PepperShaker"))},
        "penta": {"rate": modpct("Penta rate", gm_ + "Barrel_Penta", "Speed"), "dmg": modpct("Penta damage", gm_ + "Barrel_Penta", "DamageBonusMult"), "range": modpct("Penta range", gm_ + "Barrel_Penta", "MaxRange")},
        "cap": {"energy": modpct("Capacitor energy", gm_ + "Tesla_Capacitor", "DamageTypeValues", "dtEnergy"), "dmg": modpct("Capacitor damage", gm_ + "Tesla_Capacitor", "AttackDamage"), "ammo": modpct("Capacitor ammo", gm_ + "Tesla_Capacitor", "AmmoCapacity")},
        "primeG": {"dmg": modpct("Prime Capacitor damage", gm_ + "Tesla_AntiScorchBeast", "DamageBonusMult"), "rate": modpct("Prime Capacitor rate", gm_ + "Tesla_AntiScorchBeast", "Speed")},
        "sight": {"gauss": modpct("Gauss sights", gm_ + "Scope_SightReflex", "AimModelConeIronSightsMultiplier"), "mini": modpct("Minigun sight", mini + "Scope_SightReflex", "AimModelConeIronSightsMultiplier"),
                  "pep": modpct("Pepper Shaker sight", pep + "Scope_SightReflex", "AimModelConeIronSightsMultiplier")},
        "tri": {"dmg": modpct("Tri damage", mini + "Barrel_TriBarrel", "DamageBonusMult"), "range": modpct("Tri range", mini + "Barrel_TriBarrel", "MaxRange"), "rate": modpct("Tri rate", mini + "Barrel_TriBarrel", "Speed")},
        "primeM": {"dmg": modpct("Prime Barrel damage", mini + "Barrel_AntiScorchBeast", "DamageBonusMult")},
        "hex": {"rate": modpct("Hex rate", pep + "Barrel_Hex", "Speed")}, "dual": {"dmg": modpct("Dual damage", pep + "Barrel_Dual", "DamageBonusMult")},
        "shred": {"range": None},
        "long": {"range": modpct("Flamer Long Barrel", fl + "BarrelHose_Long", "MaxRange")}, "napalm": {"dmg": modpct("Napalm Tank", fl + "Receiver_TankNapalm", "DamageTypeValues", "dtFire")},
        "huge": {"ammo": modpct("Huge Tank", fl + "MagTank_ExtraLarge", "AmmoCapacity"), "reload": modpct("Huge Tank reload", fl + "MagTank_ExtraLarge", "ReloadSpeed")},
    }
    sh = [num(r["Value1"]) for r in props(mini + "Muzzle_Shredder") if r["PropertyName"] == "MaxRange"]
    gun["shred"]["range"] = need("Shredder range", sum(sh) * 100 if sh else None)

    # ---- Syringers ------------------------------------------------------------------------
    ka, kd = "EnchSyringer_Karma", "MtnM01_Debuff_Karma"
    half = eff("Karma damage", kd, "ReduceUnarmedDMG")
    if (mgef.get("ReduceUnarmedDMG") or {}).get("ActorValue") != "AttackDamageMult":
        warnings.append("Karma no longer lowers AttackDamageMult - check that the target still does less damage")
    syr = {"end": tidy((enc("Endangerol", "EnchSyringer_Endangerol", "EndangerolDamageDamageResistEffect_Contact", "Magnitude") or 0) * 100),
           "endSecs": enc("Endangerol time", "EnchSyringer_Endangerol", "EndangerolDamageDamageResistEffect_Contact", "Duration"),
           "bleedSecs": enc("Bleedout time", "EnchSyringer_Bleedout", "modWeapBleedEffect", "Duration"),
           "venomSecs": enc("Venom time", "EnchSyringer_RadscorpionVenom", "DamageHealthPoison_Contact", "Duration"),
           "karUp": enc("Karma first", ka, "FortifyDamageResist_Contact", "Magnitude"), "karUpDmg": enc("Karma first damage", ka, "FortifyDamageAll_Contact", "Magnitude"),
           "karUpSecs": enc("Karma first time", ka, "FortifyDamageResist_Contact", "Duration"),
           "karDown": eff("Karma", kd, "ReduceDamageResist"), "karDownSecs": eff("Karma time", kd, "ReduceDamageResist", field="EFIT_Duration"),
           "karDmg": tidy((half or 0) * 100)}
    # how far the team mods reach: the Legendary Mod Index text, so both pages say the same. Daytime: CNDF Day_Condition.
    text = {(m["star"], m["name"]): " ".join(d["text"] for d in m["desc"]) for m in jload("legendary_mod_index.json")["mods"]}
    for k, n in (("aegisFt", "Aegis"), ("condFt", "Conductor's")):
        m = re.search(r"within (\d+)\s?ft", text.get((4, n), ""))
        lgn[k] = need(f"{n} range", num(m.group(1)) if m else None)
    day = next((r for r in read("CNDF", "CNDF_Export_*.tsv") if r["EDID"] == "Day_Condition"), {})
    val["day"] = need("daytime hours", sorted(num(c.split("|")[1]) for k, c in day.items() if re.fullmatch(r"Cond\d+", k or "") and c and "GameHour" in c))
    raid = {"wave2": need("Drill wave 2", (ep("RD01_Enc02_D2_Enemy_Perk", "Mod Incoming Spell Magnitude") or 0) * 100 or None),
            "wave3": need("Drill wave 3", (ep("RD01_Enc02_D3_Enemy_Perk", "Mod Incoming Spell Magnitude") or 0) * 100 or None)}
    hf = [num(m.group(1)) for m in [re.search(r"(\d+(?:\.\d+)?)%", (next((i.get("notes") for i in jload("calculators/healing_calculator.json")["sources"]["mutations"]["items"] if i["name"] == "Healing Factor"), "") or ""))] if m]
    mut["chems"] = need("Healing Factor chems", hf[0] if hf else None)

    data = {"version": 1, "channel": CHANNEL, "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "cards": cards, "val": val, "curves": ck, "base": base, "mut": mut, "diet": tidy(diet), "food": food, "suits": suits, "pa": pa,
            "lgn": lgn, "gun": gun, "syr": syr, "raid": raid, "sources": sources, "warnings": warnings}
    if missing:
        # keep the last good file instead of stopping the whole site build for one page
        print(f"::warning::[tank_medic] not written, kept the last good file. Missing: {missing}")
        return
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[tank_medic] {CHANNEL}: {len(cards)} cards, T-65 {suits['t65']['dr']} DR -> {OUT}")
    for w in warnings:
        print("  WARN", w)


if __name__ == "__main__":
    main()
