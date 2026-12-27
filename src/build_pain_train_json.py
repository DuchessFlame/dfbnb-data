"""Pain Train build page data (Kat 27 Dec 2026).

/bnb/builds/pain-train/  ->  dist/builds/pain_train.json   (df-bnb-pain-train.js reads it)
                             --pts -> dist/pts/builds/pain_train.json

Every number on the page comes from the game files on every build; the page JS only holds the words.
  the hit     Pain Train hits with a hidden weapon, WEAP PainTrainWeapon [008450EF]. Its only keyword is
              WeaponTypeUnarmed (Fists), so it takes STAT_DmgAll + STAT_DmgMelee + STAT_DmgMeleeUnarmed
              (PERKEP STAT_DamagePerk). Base damage = its damage curve at level 50.
  rank        PERKEP STAT_DamagePerk, GetIsID(PainTrainWeapon): damage x (1 + 0.05 x the PainTrain stat).
              The perk gives 1 / 2 / 3, each Choo-Choo's piece gives +1 (OMOD) and one bleed step
              (CURV PainTrainBleedBonus).
  Strength    dist/calculators/melee_damage_calculator.json (GMST fDamageStrengthMult) + the 10 every power
              armour frame gives (ENCH EnchPowerArmor_Abilities -> PowerArmorStrengthEffect).
  shared      Adrenaline, Nerd Rage, Iron Fist, Bullet Storm, ghoul cards, mutations, held weapon mods, food
              and chems are read from the melee / ranged damage calculator JSON, so all three pages agree.
  limits      Kill Streak stops at Fallout76.exe uKillStreakLimit (dist/exe_settings.json).
              Tenderizer stops at AVLIM PerkTenderizerCurrentDebuff.
  SPECIAL     PCRD: the points a card costs at its top rank = its last CardRank.
  suits       ARMO piece curves (CT_Player_Armor_Universal_Tier*) at level 50. Every full set is over 1,000 Damage
              Resistance, where Iron Fist stops, so extra resistance never adds damage.
U.S. Covert Ops 8: the page uses the 25% the game shows (the perk record behind it says 50%).
Underarmour is left out: power armour takes it off (Kat 27 Dec 2026).
Shown but not added to the total: Tesla / Hydraulic Bracers (the game adds them in its own code).

Runs after the melee / ranged damage and food buff calculator builds.
Usage:  python src/build_pain_train_json.py [--pts]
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
OUT = os.path.join(DIST, "builds", "pain_train.json")
warnings: list[str] = []
sources: dict[str, str] = {}
missing: list[str] = []
LEVEL = 50

# page card id -> PCRD record
CARDS = {
    "pain-train": "PainTrainCard", "iron-fist": "IronFistCard", "bullet-storm": "HeavyGunnerCard",
    "bringing-the-big-guns": "HeavyGunnerMasterCard", "adrenaline": "AdrenalineCard", "nerd-rage": "NerdRageCard",
    "incisor": "IncisorCard", "blood-luster": "GladiatorMasterCard", "wound-salter": "GladiatorCard",
    "bloody-mess": "BloodyMessCard", "exploding-palm": "LGN_ExplodingPalm_Card",
    "collateral-damage": "LGN_CollateralDamage_Card", "tormentor": "TormentorCard", "deal-sealer": "ArcherExpertCard",
    "glow-sight": "GlowSightCard", "exterminator": "ExterminatorCard",
    "taking-one-for-the-team": "LGN_TakingOneForTheTeam_Card", "follow-through": "LGN_FollowThrough_Card",
    "tenderizer": "TenderizerCard", "barbarian": "BarbarianCard", "iron-stomach": "IronStomachCard",
    "junk-shield": "JunkShieldCard", "bodyguards": "BodyguardsCard", "strange-in-numbers": "StrangeInNumbersCard",
    "legendary-strength": "LGN_ExtraStrength_Card", "solar-powered": "SolarPoweredCard", "radicool": "RadicoolCard",
    "power-sprinter": "LGN_PowerSprinter_Card", "radiation-power": "GHL_RadiationPowerCard",
    "science-monster": "GHL_ScienceMonsterCard", "party-boy": "PartyBoyGirlCard", "united-ordeal": "GHL_UnitedOrdealCard",
    "action-boy": "ActionBoyGirlCard", "lifegiver": "LifegiverCard", "thirst-quencher": "ThirstQuencherCard",
    "legendary-agility": "LGN_ExtraAgility_Card", "legendary-endurance": "LGN_ExtraEndurance_Card",
}
WEAPON_MODS = ["Bloodied", "Adrenal", "Junkie's", "Mutant's", "Aristocrat's", "Juggernaut's", "Nocturnal", "Gourmand's"]
MEALS = ["Tasty Yao Guai Roast", "Tasty Mutton Meat Pie", "Tasty Mutant Hound Stew"]
# rows in the Strength and damage tables. Names only: amounts, lengths and what replaces what come from the files.
BUFFS = {"wellington": "Deathclaw Wellington", "fern": "Steeped Fern Flower Tea", "mire": "Vintage Mire Magic Moonshine",
         "whiskey": "Whiskey", "bufftats": "Bufftats", "bobstr": "Bobblehead: Strength", "candy": "Nuka Victory Candy",
         "sugar": "Sugar-Free Nukashine", "nuka": "Vintage Nukashine", "fury": "Fury", "psychobuff": "Psychobuff", "psychotats": "Psychotats",
         "bobble": "Bobblehead: Unarmed", "grog": "Grognak the Barbarian 1", "covert": "U.S. Covert Operations Manual 8",
         "pemmican": "Pemmican", "squirrel": "Squirrel On A Stick", "burnt": "Radhog Burnt Ends", "angler": "Poached Angler", "grinder": "Cranberry Meatball Grinder"}
BODY = {"end": "end", "agi": "agi", "ap": "ap", "ap_regen": "back", "max_hp": "hp"}   # food buff calculator stat -> page
REACHES = {"STAT_DmgAll", "STAT_DmgMelee", "STAT_DmgMeleeUnarmed"}


def num(x, d=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def tidy(v):
    if v is None:
        return None
    v = round(float(v), 4)
    return int(v) if v.is_integer() else v


def need(name, v):
    """A number the page can't do without."""
    if v is None or v == []:
        missing.append(name)
    return tidy(v) if isinstance(v, (int, float)) else v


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
    raise SystemExit(f"[pain_train] {rel} is missing - run its build first")


def curve_at(pts, x):
    if not pts:
        return None
    if x <= pts[0][0]:
        return pts[0][1]
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if x <= x1:
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return pts[-1][1]


def main():
    melee, ranged = jload("calculators/melee_damage_calculator.json"), jload("calculators/ranged_damage_calculator.json")

    curves: dict[str, list] = {}
    for r in read("CURV", "CURV_Export_*_POINTS.tsv"):
        x, y = num(r["X"]), num(r["Y"])
        if x is not None and y is not None:
            curves.setdefault(r["EDID"], []).append([x, y])
    if CHANNEL == "pts":   # the PTS points export can be older than the rest: fill curves it doesn't have from live
        extra: dict[str, list] = {}
        with open(tsv_source.newest("CURV_Export_*_POINTS.tsv", channel="live"), encoding="utf-8-sig", errors="replace", newline="") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                if r["EDID"] not in curves and num(r["X"]) is not None and num(r["Y"]) is not None:
                    extra.setdefault(r["EDID"], []).append([num(r["X"]), num(r["Y"])])
        curves.update(extra)
    perkep: dict[str, list] = {}
    for r in read("PERKEP", "PERKEP_Export_*.tsv"):
        perkep.setdefault(r["PERK_EDID"], []).append(r)
    omod: dict[str, list] = {}
    for r in read("OMOD", "OMOD_Export_*_Properties.tsv"):
        omod.setdefault(r["OMOD_EDID"], []).append(r)
    spel: dict[str, list] = {}
    for r in read("SPEL", "SPEL_Export_*_EFFECTS.tsv"):
        spel.setdefault(r["SPEL_EDID"], []).append(r)
    pcrd = {r["PCRD_EDID"]: r for r in read("PCRD", "PCRD_Export_*.tsv")}
    glob = {r["EDID"]: num(r.get("Value") or r.get("FLTV")) for r in read("GLOB", "GLOB_Export_*.tsv") if r.get("EDID")}

    def ep(perk, entry, has=""):
        for r in perkep.get(perk, []):
            if r["EntryPoint"] == entry and has in (r["Conditions"] or ""):
                return num(r["Value"])
        return None

    def chance(perk):
        for r in perkep.get(perk, []):
            m = re.search(r"GetRandomPercent[^|&;]*?([\d.]+)\s*$", r["Conditions"] or "") or \
                re.search(r"GetRandomPercent\D*(?:\d{8}\s+)?([\d.]+)", r["Conditions"] or "")
            if m:
                return num(m.group(1))
        return None

    def av(mod, stat):
        for r in omod.get(mod, []):
            if r["PropertyName"] == "Actor Values" and (r["Value1"] or "").startswith(stat + " "):
                return num(r["Value2"])
        return None

    def mags(sp, mgef=None):
        return [num(r["EFIT_Magnitude"], 0) for r in spel.get(sp, []) if mgef is None or r["EFID_MGEF_EDID"] == mgef]

    # ---- the hidden weapon -------------------------------------------------
    base = [r for r in read("WEAP", "WEAP_Export_*_Base.tsv") if r["WEAP_EDID"] == "PainTrainWeapon"]
    dnam = [r for r in read("WEAP_DNAM", "WEAP_Export_*_DNAM.tsv") if (r.get("WEAP_EDID") or r.get("EDID")) == "PainTrainWeapon"]
    tags = re.findall(r"(WeaponType\w+)", base[0]["Keywords"]) if base else []
    if tags != ["WeaponTypeUnarmed"]:
        warnings.append(f"PainTrainWeapon keywords changed: {tags} - check which bonuses still reach it")
    curve = next((m.group(1) for r in dnam for v in r.values() for m in [re.search(r"\b(CT_Player_Damage_\w+)", v or "")] if m), None)
    if not curve:
        missing.append("PainTrainWeapon damage curve")

    # ---- cards ---------------------------------------------------------------
    cards = {}
    for cid, ed in CARDS.items():
        r = pcrd.get(ed)
        if not r:
            missing.append(f"card {ed}")
            continue
        ranks = [int(num(r.get(f"Rank_{i}_CardRank"), 0)) for i in range(1, 6) if (r.get(f"Rank_{i}_MalePerk_EDID") or "")]
        lgn = ed.startswith("LGN_")
        cards[cid] = {"special": None if lgn else r["DATA_Special"], "points": 0 if lgn else max(ranks or [0]),
                      "ranks": len(ranks), "level": int(num(r["DATA_MinLevel"], 0)), "ghoul": ed.startswith("GHL_"),
                      "human": r["DATA_RaceRestriction"] == "Human"}

    mc = {c["id"]: c for c in melee["cards"]}
    storm = next(c for c in ranged["cards"] if c["id"] == "bstorm")
    tc = {c["n"]: c for c in melee["targetCards"]}

    def tfx(card, t):
        return next((max(f["ranks"]) for f in (tc.get(card) or {}).get("fx", []) if f["t"] == t), None)

    # ---- held weapon mods -------------------------------------------------------
    one = {x["n"]: x for x in melee["legendary"]["1"]}
    weapon = []
    for n in WEAPON_MODS:
        o = next((o for o in (one.get(n) or {}).get("outs", []) if o.get("k") == "pile" and o.get("av") in REACHES), None)
        if not o:
            warnings.append(f"held weapon mod {n} no longer raises a stat Pain Train uses - left off")
            continue
        weapon.append({"n": n, "in": o.get("in"), "curve": o.get("curve"), "v": o.get("v")})

    # ---- food, drinks, chems, magazines, bobbleheads -----------------------------------
    # amounts: melee damage calculator (it already drops effects tied to one weapon). Length, Damage Resistance and
    # "only one of these at a time" (the dispel keywords): food buff calculator.
    items = {i["n"]: i for i in melee["items"]}
    fbc = {i["n"]: i for i in jload("calculators/food_buff_calculator.json")["items"]}

    carn_x = next((f["dm"]["c"] for i in melee["items"] for f in i["fx"] if f.get("dm") and f["dm"].get("c", [0])[0] > 1), [2, 2.5])

    def item(n):
        a, b = items.get(n), fbc.get(n)
        if not b:
            return None
        fx, bx = (a or {}).get("fx", []), b.get("fx", [])
        dmg = sum(f["v"] for f in fx if f["av"] in REACHES) or sum(f["m"] for f in bx if f["s"] == "dmg_fistknife")
        st = next((f for f in fx if f["av"] == "Strength"), {})
        dm = st.get("dm") or {}
        diet = "Carnivore" if dm.get("c", [0])[0] > 1 else "Herbivore" if dm.get("h", [0])[0] > 1 else None
        extra = {BODY[f["s"]]: tidy(f["m"]) for f in bx if f["s"] in BODY and f["d"] and not f.get("neg")}
        if b.get("t") == "alcohol":
            extra = {}
        if not dmg and not st and not extra:
            return None
        if not diet and "Meat" in (b.get("diet") or []) and extra:
            diet = "Carnivore"
            dm = {"c": carn_x}
        keep = [f for f in bx if not f.get("neg") and f["d"]]
        return {"n": n, "dmg": tidy(dmg), "str": tidy(st.get("v", 0)), "dr": tidy(sum(f["m"] for f in bx if f["s"] == "dr")),
                "secs": max([f["d"] for f in keep] or [0]), "slot": (b.get("dgAll") or ["Nukashine" if "Nukashine" in n else None])[0], "diet": diet,
                "dietX": dm.get("c" if diet == "Carnivore" else "h") if diet else None, "party": st.get("pm"), "body": extra}

    buffs = {}
    for k, n in BUFFS.items():
        v = item(n)
        if v:
            buffs[k] = v
        else:
            warnings.append(f"{n} no longer raises Strength or damage here - left off")

    meal = [items[n] for n in MEALS if n in items]
    mfx = next((f for f in (meal[0]["fx"] if meal else []) if f["av"] in REACHES), None) or {}
    carn = (mfx.get("dm") or {}).get("c") or []

    # mutations that take Strength away
    lose = [{"n": n, "v": tidy(m[0])} for n, sp in (("Egg Head", "Mutation_EggHead"), ("Eagle Eyes", "Mutation_EagleEyes"))
            for m in [mags(sp, "Mutation_ReduceStrength")] if m]

    # Power Sprinter: its ranks were reworked on the test server (18 Dec 2026), so read whatever each rank does
    sprint = {"ap": None, "dmg": None, "dr": None, "core": None}
    v = [num(r["Value"]) for i in (1, 2, 3, 4) for r in perkep.get(f"LGN_PowerSprinter_Perk0{i}", []) if r["EntryPoint"] == "Mod Sprint AP Drain Rate"]
    if v:
        sprint["ap"] = tidy(100 - min(v) * 100)
    for i in (1, 2, 3, 4):
        for r in perkep.get(f"LGN_PowerSprinter_Perk0{i}", []):
            if r["EntryPoint"] == "Mod Weapon DMG Bonus Mult" and "PainTrainWeapon" in (r["Conditions"] or ""):
                sprint["dmg"] = tidy(num(r["Value"], 0) * 100)
            elif r["EntryPoint"] == "Mod Incoming Weapon Damage":
                sprint["dr"] = tidy(100 - num(r["Value"], 1) * 100)
            elif r["EntryPoint"] == "Apply On Kill Spell":
                sprint["core"] = tidy(max(mags("PowerSprinterOnKillEffect") or [0])) or None

    # ---- limits -----------------------------------------------------------------
    exe = {s["name"]: s for s in jload("exe_settings.json")["settings"]}
    ks = exe.get("uKillStreakLimit") or {}
    kills = ks.get("esm_value") if ks.get("esm_value") is not None else ks.get("exe_default")
    try:
        lim = {r["EDID"]: num(r["Max"]) for r in read("AVLIM", "AVLIM_Export_*.tsv")}
    except (SystemExit, FileNotFoundError, TypeError):
        lim = {}
    ench = next((r for r in read("ENCH", "ENCH_Export_*.tsv") if "EnchPowerArmor_Abilities" in r.values()), {})
    cells = [v or "" for v in ench.values() if isinstance(v, str)]
    pa_str = num(cells[cells.index("PowerArmorStrengthEffect") + 1]) if "PowerArmorStrengthEffect" in cells else None

    # HP, AP, sprinting and the armour picks that don't change the hit
    # sprint cost = fSprintActionPointsDrainMult x (fSprintActionPointsEndBase + fSprintActionPointsEndMult x END), Fallout76.exe 140b12f70
    ap = jload("calculators/ap_calculator.json")
    base_hp = jload("specials_stats.json")["player"]["baseHealth"]

    def gm(n):
        s = exe.get(n) or {}
        return num(s.get("esm_value") if s.get("esm_value") is not None else s.get("exe_default"))

    def last(c, i=-1):
        return (curves.get(c) or [[0, None]])[i][1]

    live = {
        "hp": {"base": need("base HP", base_hp["player"]["value"] + base_hp["race"]["value"]), "per": need("HP per END", base_hp["perEndurance"]["value"]),
               "lifegiver": need("LifeGiver", curves.get("LifeGiverBonus"))},
        "ap": {"base": need("base AP", ap["maxAp"]["base"]["value"]), "per": need("AP per AGI", ap["maxAp"]["perAgility"]["value"]),
               "thirst": need("Thirst Quencher", ap["maxAp"]["thirstQuencher"]["points"]), "refill": need("AP refill", ap["refresh"]["base"]["value"]),
               "actionBoy": need("Action Boy", ap["refresh"]["actionBoy"][-1]["value"]), "nerd": need("Nerd Rage AP", ap["refresh"]["nerdRage"]["points"]),
               "powered": need("Powered", ap["refresh"]["powered"]["value"]), "kinetic": need("Kinetic Servos", ap["refresh"]["kineticServos"]["value"]),
               "core": need("Core Assembly", ap["refresh"]["coreAssembly"]["value"])},
        "sprint": {"base": need("sprint base", gm("fSprintActionPointsEndBase")), "end": need("sprint END", gm("fSprintActionPointsEndMult"))},
        "lgn": need("Legendary SPECIAL", max(ap["maxAp"]["legendaryAgility"]["ranks"])),
        "adrenalDR": need("Adrenal armour", curve_at(curves.get("CT_Legendary_Armor_Adrenal", []), num(kills, 10))),
        "bolster": need("Bolstering", 100 - (last("CT_Legendary_Armor_Bolstering05", 0) or 1) * 100 or None),
        "cavalier": need("Cavalier's", 100 - (last("CT_Legendary_Armor_Cavalier") or 1) * 100 or None),
        "runner": need("Runner's", num(next((v for r in read("ENCH2", "ENCH_Export_*.tsv") if r.get("ENCH_EDID") == "ench_LegendaryArmor_Runner" for v in [r.get("Effect_1_Magnitude")]), None))),
        "optimized": need("Optimized Servos", 100 - (ep("PA_OptimizedServos", "Mod Sprint AP Drain Rate") or 1) * 100 or None),
    }

    # mods that boost you while you hold the weapon. Amounts: melee damage calculator + dist/legendary_mod_index.json
    index = {(m["star"], m["name"]): m for m in jload("legendary_mod_index.json")["mods"]}

    def held(star, name):
        o = next((o for x in melee["legendary"][str(star)] if x["n"] == name for o in x["outs"]), {})
        v = o.get("cap") or o.get("v") or (max(q[1] for q in o["curve"]) if o.get("curve") else None)
        if v is None and (star, name) in index:   # read the top of its Values table
            nums = [num(x) for t in index[(star, name)]["values"] for row in t["rows"] for x in re.findall(r"\+([\d.]+)", row[-1])]
            v = max(nums) if nums else None
        return need(f"{name} ({star} star)", v)

    def belts():   # biggest ammo belts, for Bullet Storm: a plain Minigun, and a Gauss Minigun with the Tesla Coil Dynamo
        cap = {r["WEAP_FULL"]: num(r["DNAM_Capacity"]) for r in read("WEAPD", "WEAP_Export_*_DNAM.tsv") if r["WEAP_EDID"] in ("Minigun", "GaussMinigun")}   # the ones players craft
        more = next((num(r["Value1"]) for r in read("OMODP2", "OMOD_Export_*_Properties.tsv") if r["OMOD_EDID"] == "mod_GaussMinigun_Tesla_Dynamo" and r["PropertyName"] == "AmmoCapacity"), 0)
        return {"belt": need("Minigun belt", tidy(cap.get("Minigun"))), "bigBelt": need("Gauss Minigun belt", tidy(cap.get("Gauss Minigun", 0) * (1 + more)))}

    kf = next((r for r in read("ENCH3", "ENCH_Export_*.tsv") if r.get("ENCH_EDID") == "ench_Kingfisher"), {})
    held_mods = {"instigating": held(1, "Instigating"), "executioner": held(1, "Executioner's"), "slayer": held(1, "Ghoul Slayer's"), "furious": held(1, "Furious"),
                 "stat": held(3, "Strength"), "barbarian": min(tidy(num(kills, 10)), 10), "tarnished": held(4, "Tarnished"), "polished": held(4, "Polished"),
                 "severing": held(4, "Severing"), "bully": held(4, "Bully's"), "element": held(4, "Pyromaniac's"), "encircler": held(4, "Encircler's"),
                 "fencer": held(4, "Fencer's"), "retaliator": held(4, "Retaliator's"), "fish": need("Kingfisher", glob.get("Kingfisher_DamageBonus")),
                 **belts(), "scrip": need("Scrip, unique 1-3 star", index[(1, "Bloodied")].get("attachUnique")), "scrip4": need("Scrip, unique 4 star", index[(4, "Tarnished")].get("attachUnique")),
                 "fishMax": need("Kingfisher fish", num(kf.get("Effects_Count"))), "farmhand": need("The Farmhand", curves.get("Farmhand_Bonus"))}

    # Barbarian: Damage Resistance on live, less damage taken with a melee weapon held on the PTS (Dec 2026).
    # The perk says which; the amounts are left off if the curve export is older than the change.
    barb_cut = None
    if any(r["EntryPoint"] == "Mod Incoming Weapon Damage" for r in perkep.get("Barbarian01", [])):
        bc = curves.get("BarbarianBonus", [])
        barb_cut = [tidy(100 - curve_at(bc, x) * 100) for x in (15, 30)] if bc and max(y for _, y in bc) <= 1 else []

    # Junk Shield: how much junk fills it, and light junk that can't be traded, so it stays with you when you die
    jc = curves.get("JunkShieldDRBonus") or [[None, None]]
    misc = {r["EDID"]: r for r in read("MISC", "MISC_Export_*.tsv")}
    junk = {"full": need("Junk Shield junk", jc[-1][0]), "res": need("Junk Shield", jc[-1][1]),
            "keep": [{"n": misc[e]["FULL"], "w": need(e, num(misc[e]["Weight"]))} for e in ("c_Steel_Vault94_scrap", "LegendaryModule")
                     if "NonPlayerTradable" in (misc.get(e, {}).get("Keywords") or "")]}
    need("junk you keep", junk["keep"])

    # full power armour sets: the six pieces' own curves at level 50
    armo = {r["ARMO_EDID"]: r for r in read("ARMO", "ARMO_Export_*_ARMOUR.tsv")}

    def suit(name, pre, **more):
        out = {"n": name}
        for key, col in (("dr", "DAMA_Physical_Curve"), ("er", "DAMA_Energy_Curve")):
            v = [curve_at(curves.get((armo.get(f"{pre}_{x}") or {}).get(col) or "", []), LEVEL) for x in ("Helmet", "Torso", "ArmLeft", "ArmRight", "LegLeft", "LegRight")]
            out[key] = need(f"{name} {key}", None if None in v else round(sum(v)))
        return {**out, **more}

    vul = next((r for r in read("ENCH4", "ENCH_Export_*.tsv") if r.get("ENCH_EDID") == "RD01_PowerArmor_Torso_EnclaveVulcanEnch"), {})
    hell = need("Hellcat bonus", curves.get("CT_Hellcat_Bonus") or []) or [[None, 0]]
    suits = [
        suit("Vulcan", "RD01_Armor_PowerArmor_EnclaveVulcan", core=need("Vulcan core", (num(vul.get("Effect_1_Magnitude")) or 0) * 100 or None), ap=need("Vulcan AP", num(vul.get("Effect_2_Magnitude")))),
        suit("T-65", "Armor_PowerArmor_T65"),
        suit("Hellcat", "Armor_PowerArmor_Hellcat", solo=tidy(100 - hell[0][1] * 100), team=tidy(100 - hell[-1][1] * 100), mates=tidy(hell[-1][0])),
        suit("T-60", "Armor_PowerArmor_T60"),
    ]

    M = melee["mutations"]
    rad = [r for r in spel.get("AbPerkRadicool", []) if "CUT_" not in (r["Conditions"] or "")]
    data = {
        "version": 1, "channel": CHANNEL,
        "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "hit": {
            "level": LEVEL, "tags": tags, "base": need("base damage", curve_at(curves.get(curve or "", []), LEVEL)),
            "ranks": cards.get("pain-train", {}).get("ranks"),
            "perRank": need("per rank", (ep("STAT_DamagePerk", "Mod Weapon Attack Damage", "PainTrainWeapon") or 0) * 100 or None),
        },
        "choo": {"rank": need("Choo-Choo's rank", av("mod_Legendary_PowerArmor4_ChooChoo", "PainTrain")),
                 "bleed": need("Choo-Choo's bleed", [[tidy(x), tidy(y)] for x, y in curves.get("PainTrainBleedBonus", [])])},
        "lgnPA": {
            "raging": need("Raging", min(mags("HTO_Legendary_Armor_RagingSpell") or [0]) or None),
            "ranger": need("Ranger's", glob.get("Legendary_Ranger_DamageBonus")),
            "bruiser": need("Bruiser's", glob.get("Legendary_Bruiser_DamageBonus")),
            "strength": need("2 star Strength", melee["strength"]["paLegendary"]),
        },
        "strength": {"per": need("Strength per point", melee["strength"]["unarmedPer"]), "pa": need("power armour Strength", pa_str),
                     "legendary": need("Legendary Strength", max(melee["strength"]["legendaryPerk"])),
                     "solar": need("Solar Powered", max(mags("AbPerkSolarPowered", "AbPerkFortifyStrength") or [0]) or None),
                     "radicool": need("Radicool", sum(num(r["EFIT_Magnitude"], 0) for r in rad) or None), "max": tidy(lim.get("Strength") or 100)},
        "paMods": {
            "motion": need("Motion-Assist", av("_PARENT_mod_PowerArmor_GENERIC_Str", "Strength")),
            "tesla": need("Tesla Bracers", av("_PARENT_mod_PowerArmor_GENERIC_ShockDMG", "UnarmedEnergyDamage")),
            "hydraulic": need("Hydraulic Bracers", av("_PARENT_mod_PowerArmor_GENERIC_Unarmed", "UnarmedDamage")),
            "rusty": need("Rusty Knuckles", [tidy(x) for x in mags("SpellPowerArmor_CommonArm")]),
            "rustySecs": tidy(max([num(r["EFIT_Duration"], 0) for r in spel.get("SpellPowerArmor_CommonArm", [])] or [0])),
            "sprint": need("Overdrive Servos", av("_PARENT_mod_PowerArmor_GENERIC_SprintBoost", "SprintSpeedMult")),
        },
        "curves": {"adrenaline": need("Adrenaline", mc["adren"]["curve"]), "nerd": need("Nerd Rage", mc["nerd"]["curve"]),
                   "iron": need("Iron Fist", mc["iron"]["curve"]), "storm": need("Bullet Storm", storm["rankCurves"][-1]),
                   "reaction": need("Adrenal Reaction", M["adrenal"]["normal"]), "reactionTeam": need("Adrenal Reaction team", M["adrenal"]["sin"])},
        "limits": {"kills": need("Kill Streak limit", num(kills)), "stacks": need("stacks", storm["maxStacks"]), "bigGuns": need("Big Guns", storm["bigGunsStacks"]),
                   "ammoPerStack": tidy(num((exe.get("uAmmoSpenderAmmoUsePerStack") or {}).get("esm_value"), 30)),
                   "tenderizer": need("Tenderizer limit", lim.get("PerkTenderizerCurrentDebuff"))},
        "vals": {
            "salter": need("Wound Salter", tfx("Wound Salter", "bleeding")), "sealer": need("Deal Sealer", tfx("Deal Sealer", "bleeding")),
            "tormentor": need("Tormentor", tfx("Tormentor", "limbs")), "glow": need("Glow Sight", max(mags("AbPerkGlowSight") or [0]) or None),
            "incisor": need("Incisor", 100 - (ep("Incisor03", "Mod Target Damage Resistance") or 1) * 100 or None),
            "exterminator": need("Exterminator", 100 - (ep("Exterminator03", "Mod Target Damage Resistance") or 1) * 100 or None),
            "lusterBleed": need("Blood Luster", (ep("GladiatorMaster01", "Mod Spell Magnitude") or 1) * 100 - 100 or None),
            "lusterTime": need("Blood Luster time", 100 - (ep("GladiatorMaster01", "Mod Spell Duration") or 1) * 100 or None),
            "palm": need("Exploding Palm", chance("LGN_ExplodingPalm_Perk04")), "collateral": need("Collateral Damage", chance("LGN_CollateralDamage_Perk04")),
            "taking": need("Taking One", ep("LGN_TakingOneForTheTeam_DamageIncrease_Perk04", "Mod Incoming Weapon Damage")),
            "follow": need("Follow Through", ep("FollowThroughDamageDebuffPerk04", "Mod Incoming Weapon Damage")),
            "barbarian": None if barb_cut is not None else need("Barbarian", curve_at(curves.get("BarbarianBonus", []), 15)),
            "barbCut": barb_cut, "junk": junk,
            "stomach": need("Iron Stomach", curve_at(curves.get("IronStomachBonus", []), 15)),
            "radpow": need("Radiation Power", max(mc["radpow"]["ranks"])), "scimon": need("Science Monster", max(mc["scimon"]["ranks"])),
            "talons": need("Talons", M["talons"]["normal"]), "talonsTeam": need("Talons team", M["talons"]["sin"]),
            "twisted": need("Twisted Muscles", M["twisted"]["normal"]), "twistedTeam": need("Twisted team", M["twisted"]["sin"]),
            "feral": need("Feral", (M.get("feral") or {}).get("v")),
        },
        "meal": {"names": [m["n"] for m in meal], "v": need("meal", mfx.get("v")), "carnivore": need("Carnivore", carn)},
        "buffs": buffs, "loseStrength": lose, "sprinter": sprint,
        "herd": need("Herd Mentality", melee["strength"]["herd"]),
        "ordeal": need("United Ordeal", max(melee["strength"]["unitedOrdeal"] or [0]) or None),
        "live": live, "suits": suits, "held": held_mods, "weapon": weapon, "cards": cards, "sources": sources, "warnings": warnings,
    }
    if missing:
        # keep the last good file instead of stopping the whole site build for one page
        print(f"::warning::[pain_train] not written, kept the last good file. Missing: {missing}")
        return
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[pain_train] {CHANNEL}: base {data['hit']['base']}, {len(cards)} cards -> {OUT}")
    for w in warnings:
        print("  WARN", w)


if __name__ == "__main__":
    main()
