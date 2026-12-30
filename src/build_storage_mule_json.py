"""Storage Mule data (Kat 30 Dec 2026).

/bnb/builds/storage-mule/            (df-bnb-storage-mule.js)
/df/farming/food-storage-mule/       (food storage mule guide, same file)
  ->  dist/builds/storage_mule.json        --pts -> dist/pts/builds/storage_mule.json

Every number on both pages comes from the game files on every build; the page JS only holds the words.
  base, per STR     GMST fAVDCarryWeightBase / fAVDCarryWeightMult           (dist/calculators/carry_weight_calculator.json)
  over the limit    GMST fAbsolutePlayerInventoryWeightLimit
  lightest an item  exe fMinItemWeightMult (dist/exe_settings.json)
  Strong Back       CURV StrongBackBonus
  Strength          OMOD legendary / underarmour style / servos, SPEL perk abilities, ENCH power armour frame, CURV Unyielding
  sets, Hauler's    ENCH Excavator / Union torso (both need the full six pieces: CNDF PowerArmor_Set_*), HTO_ench_LegendaryArmor_Hauler
  pets              GLOB WorldPets_Buff_All_PetCarrier01-03, levels from dist/world_pet_rewards.json
  weight cuts       PERKEP "Mod Item Weight", OMOD Legendary_Armor_Weight*Value
  spoiling          SPEL AbPerkGoodWithSalt, ENCH EnchBackpack_Effect_Refrigerated
  food and drinks   dist/specials_stats.json, ALCH weights

Runs after the carry weight calculator, specials_stats, exe_settings and the world pet rewards.
Usage:  python src/build_storage_mule_json.py [--pts]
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
OUT = os.path.join(DIST, "builds", "storage_mule.json")
warnings: list[str] = []
sources: dict[str, str] = {}
missing: list[str] = []

# page card id -> (PCRD record, points the build was planned with). A changed cost is a warning: the build may no longer add up.
CARDS = {
    "strong-back": ("StrongbackCard", 2), "traveling-pharmacy": ("TravelingPharmacyCard", 2), "pack-rat": ("PackRatCard", 2),
    "arms-keeper": ("ArmsKeeperCard", 2), "bandolier": ("BandolierCard", 2), "ordnance-express": ("OrdnanceExpressCard", 2),
    "martial-artist": ("MartialArtistCard", 3), "thru-hiker": ("ThruHikerCard", 2), "solar-powered": ("SolarPoweredCard", 2),
    "radicool": ("RadicoolCard", 1), "starched-genes": ("StarchedGenesCard", 1), "travel-agent": ("TravelAgentCard", 1),
    "strange-in-numbers": ("StrangeInNumbersCard", 1), "good-with-salt": ("GoodWithSaltCard", 2), "batteries-included": ("BatteriesIncludedCard", 2),
    "curator": ("CuratorCard", 1), "legendary-strength": ("LGN_ExtraStrength_Card", 0),
}
STYLES = {"BOS": "Brotherhood", "Marine": "Marine", "SecretService": "Secret Service", "Muni": "Civil Engineer"}
WEIGH = ["Yao Guai Pastry", "Canned Smoked Mirelurk Fillets", "Deathclaw Steak", "Brain Bombs", "Tato Soup", "Company Tea", "Cranberry Relish",
         "Nuka-Cola Quantum", "Canned Meat Stew", "Stimpak"]


def num(x, d=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def tidy(v):
    if isinstance(v, dict):
        return {k: tidy(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [tidy(x) for x in v]
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return v
    v = round(float(v), 4)
    return int(v) if v.is_integer() else v


def need(name, v):
    if v is None or v == [] or (isinstance(v, (list, tuple)) and None in v):
        missing.append(name)
    return tidy(v)


def path_of(key, pattern):
    p = tsv_source.newest(pattern, channel=CHANNEL, required=CHANNEL == "live")
    if p is None:
        p = tsv_source.newest(pattern, channel="live")
        warnings.append(f"no PTS {pattern} - used live {os.path.basename(p)}")
    sources[key] = os.path.basename(p)
    return p


def read(key, pattern):
    with open(path_of(key, pattern), encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def jload(rel):
    for base in (DIST, LIVE):
        p = os.path.join(base, *rel.split("/"))
        if os.path.exists(p):
            if base != DIST:
                warnings.append(f"no PTS {rel} - used live")
            with open(p, encoding="utf-8") as f:
                return json.load(f)
    raise SystemExit(f"[storage_mule] {rel} is missing - run its build first")


def main():
    cw = jload("calculators/carry_weight_calculator.json")
    stats = jload("specials_stats.json")["stats"]
    exe = jload("exe_settings.json")

    gmst = {}
    with open(path_of("GMST", "GMST_Export_*.tsv"), encoding="utf-8-sig", errors="replace") as f:
        for line in f:
            c = line.rstrip("\n").split("\t")
            if len(c) > 3:
                gmst[c[1]] = num(c[3])

    def find_exe(o):
        if isinstance(o, dict):
            if "fMinItemWeightMult" in o:
                e = o["fMinItemWeightMult"]
                return num(e.get("esm_value")) or num(e.get("exe_default")) if isinstance(e, dict) else num(e)
            if o.get("name") == "fMinItemWeightMult" or o.get("setting") == "fMinItemWeightMult":
                return num(o.get("esm_value")) or num(o.get("exe_default"))
            it = o.values()
        elif isinstance(o, list):
            it = o
        else:
            return None
        for x in it:
            if isinstance(x, (dict, list)):
                r = find_exe(x)
                if r is not None:
                    return r
        return None

    curves: dict[str, list] = {}
    for r in read("CURV", "CURV_Export_*_POINTS.tsv"):
        if r["EDID"] in ("StrongBackBonus", "CT_Legendary_Armor_LowHealthIncreasesStats", "LegendaryPerkSlotCount"):
            curves.setdefault(r["EDID"], []).append([num(r["X"]), num(r["Y"])])
    for k in curves:
        curves[k].sort()

    omod: dict[str, list] = {}
    for r in read("OMOD", "OMOD_Export_*_Properties.tsv"):
        omod.setdefault(r["OMOD_EDID"], []).append(r)

    def av(edid, stat):
        for r in omod.get(edid, []):
            if (r["Value1"] or "").startswith(stat + " "):
                return num(r["Value2"])
        return None

    spel: dict[str, list] = {}
    for r in read("SPEL", "SPEL_Export_*_EFFECTS.tsv"):
        spel.setdefault(r["SPEL_EDID"], []).append(r)

    def mags(edid, mgef):
        return [(num(r["EFIT_Magnitude"]), r["Conditions"] or "", num(r["EFIT_Duration"])) for r in spel.get(edid, []) if r["EFID_MGEF_EDID"] == mgef]

    ench = {}
    for r in read("ENCHFX", "ENCHFX_Export_*.tsv"):
        ench.setdefault(r["ENCH_EDID"], {})[r["MGEF_EDID"]] = num(r["Magnitude"])

    glob = {}
    with open(path_of("GLOB", "GLOB_Export_*.tsv"), encoding="utf-8-sig", errors="replace") as f:
        for line in f:
            c = line.split("\t", 3)
            if len(c) > 2:
                glob[c[1]] = num(c[2])

    # ---- cards ----------------------------------------------------------------
    perk = {}
    for r in read("PERK", "PERK_Export_*.tsv"):
        perk.setdefault(r["PERK_EDID"], (r["FULL"], r["DESC"]))
    pcrd = {r["PCRD_EDID"]: r for r in read("PCRD", "PCRD_Export_*.tsv")}
    cards = {}
    for cid, (edid, planned) in CARDS.items():
        r = pcrd.get(edid)
        if not r:
            missing.append("card " + edid)
            continue
        n = int(num(r["RankCount"], 0))
        cost = [int(num(r[f"Rank_{i}_CardRank"], 0)) for i in range(1, n + 1)]
        if cost[-1] != planned:
            warnings.append(f"{edid} now costs {cost[-1]}, the build was planned with {planned}")
        cards[cid] = {"name": need("name of " + edid, r[f"Rank_{n}_MalePerk_FULL"] or r["Rank_1_MalePerk_FULL"] or None), "special": "Legendary" if edid.startswith("LGN_") else r["DATA_Special"],
                      "points": cost[-1], "ranks": n, "level": int(num(r["DATA_MinLevel"], 0)), "human": r["DATA_RaceRestriction"] == "Human"}

    # ---- weight cuts ----------------------------------------------------------
    cut: dict[str, float] = {}
    party = None
    for r in read("PERKEP", "PERKEP_Export_*.tsv"):
        if r["EntryPoint"] == "Mod Item Weight" and r["Function"] == "Add Value":
            cut[r["PERK_EDID"]] = num(r["Value"])
        elif r["PERK_EDID"] == "PartyBoy02" and r["Function"] == "Multiply Value" and party is None:
            party = num(r["Value"])

    def off(*edids):
        v = [cut.get(e) for e in edids]
        return None if None in v else round(-100 * sum(v))

    # ---- strength -------------------------------------------------------------
    leg, run = [], 0
    for m, _c, _d in mags("AbLgnPerkStrength", "AbLgnPerkFortifyStrength"):
        run += m
        leg.append(run)
    herd_solo = [m for m, c, _ in mags("Mutation_HerdMentality", "Mutation_ReduceStrength_Hidden") if "IsMemberOfAPlayerTeam" in c]
    herd = [m for m, _c, _d in mags("Mutation_HerdMentality", "Mutation_FortifyStrength_Hidden")]
    radi = sorted(int(float(re.search(r"> ([\d.]+)", c).group(1))) for m, c, _ in mags("AbPerkRadicool", "AbPerkFortifyStrength") if "HasPerk" not in c)
    lose = {}
    for mut, label in (("Mutation_EggHead", "Egg Head"), ("Mutation_EagleEyes", "Eagle Eyes"), ("Mutation_BirdBones", "Bird Bones")):
        v = mags(mut, "Mutation_ReduceStrength")
        lose[label] = v[0][0] if v else None

    sb = {b["id"]: b.get("rows", []) for b in stats["str"]["boost"]}

    def buff(bid, name, pick="Strength"):
        for r in sb.get(bid, []):
            if r["name"] == name:
                for e in r["effects"]:
                    if e["text"].endswith(" " + pick) or e["text"].startswith("+") and pick in e["text"]:
                        return {"name": name, "v": e["magnitude"] if e.get("magnitude") else num(re.search(r"\d+", e["text"]).group()), "time": e.get("duration")}
        missing.append(name)
        return None

    sfood = [{"name": r["dish"], "diet": r["diet"], "base": r["base"], "mut": r["mutation"], "sin": r["sin"], "secs": r["durationSec"]}
             for r in sb.get("food", []) if not r.get("seasonal")]
    hunger = [m for m, _c, _d in mags("SURV_Hunger_Ability", "AbFortifyStrength")]

    # ---- pets -----------------------------------------------------------------
    pets = jload("world_pet_rewards.json")
    lv: dict[str, dict] = {}

    def walk(o):
        if isinstance(o, dict):
            m = re.match(r"Pet Carrier (\d)$", str(o.get("name", "")))
            if m and o.get("level") and ":" in str(o.get("id")):
                lv.setdefault(str(o["id"]).split(":")[0], {})[int(m.group(1))] = o["level"]
            for x in o.values():
                walk(x)
        elif isinstance(o, list):
            for x in o:
                walk(x)
    walk(pets)
    levels = sorted({tuple(d[k] for k in sorted(d)) for d in lv.values()})
    if len(levels) != 1:
        warnings.append(f"pets unlock Pet Carrier at different levels: {lv}")

    # ---- food weights ---------------------------------------------------------
    weights = {}
    for r in read("ALCH", "ALCH_Export_*.tsv"):
        if r["FULL"] in WEIGH and r["FULL"] not in weights:
            weights[r["FULL"]] = num(r["Weight"])

    foods = [f for f in cw["foods"] if f["stacks"] != "FortifyCarryWeight" and not f.get("seasonal")]
    booster = next((f for f in cw["foods"] if f["stacks"] == "FortifyCarryWeight"), None)
    pack = {b["label"]: b["points"] for b in cw["backpacks"]}
    hc = next((m["points"] for m in cw["backpackMods"] if m["label"] == "High Capacity"), None)
    lin = {l["label"]: [l["torso"], l["limb"]] for l in cw["linings"]}
    salt = [round(100 * m) for m, _c, _d in mags("AbPerkGoodWithSalt", "abPerkReduceFoodSpoilageEffect")]

    out = {
        "version": 1,
        "generated": datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat(),
        "channel": CHANNEL,
        "base": need("base", cw["base"]["value"]),
        "perStr": need("per STR", cw["perStrength"]["value"]),
        "strongBack": need("Strong Back", curves.get("StrongBackBonus")),
        "overLimit": need("over limit", gmst.get("fAbsolutePlayerInventoryWeightLimit")),
        "minWeight": need("min item weight", find_exe(exe)),
        "slots": need("legendary slots", [y for _x, y in curves.get("LegendaryPerkSlotCount", [])]),
        "str": {
            "legendary": need("Legendary Strength", leg),
            "unyielding": need("Unyielding", curves.get("CT_Legendary_Armor_LowHealthIncreasesStats")),
            "armour2": need("2* Strength", av("mod_Legendary_Armor2_StatStrength", "Strength")),
            "pa2": need("2* Strength PA", av("mod_Legendary_PowerArmor2_StatStrength", "Strength")),
            "weapon3": need("3* Strength weapon", av("mod_Legendary_Weapon3_StatStrength", "Strength") or next((num(re.search(r"\d+", r["effect"]).group()) for r in sb.get("legendary", []) if r["name"] == "Strength" and r["weapon"]), None)),
            "frame": need("power armour frame", ench.get("EnchPowerArmor_Abilities", {}).get("PowerArmorStrengthEffect")),
            "servos": need("Motion-Assist Servos", av("_PARENT_mod_PowerArmor_GENERIC_Str", "Strength")),
            "style": {lab: need("style " + lab, av("mod_armor_UnderArmor_style_" + k, "Strength")) for k, lab in STYLES.items()},
            "radicool": need("Radicool", radi),
            "solar": need("Solar Powered", (mags("AbPerkSolarPowered", "AbPerkFortifyStrength") or [(None,)])[0][0]),
            "herd": need("Herd Mentality", [-(herd_solo or [0])[0], *herd[:2]]),
            "hunger": need("hunger", hunger),
            "lose": tidy(lose),
            "food": tidy(sfood),
            "bobblehead": buff("bobbleheads", "Strength Bobblehead"),
            "chems": [buff("chems", n) for n in ("Bufftats", "Psychobuff", "Buffout", "X-Cell")],
            "whiskey": buff("alcohol", "Whiskey"),
            "mire": buff("alcohol", "Vintage Mire Magic Moonshine"),
            "drinks": sorted(r["name"] for r in sb.get("alcohol", []) + sb.get("nuka-cola", []) if any(e["text"] == "+1 Strength" for e in r["effects"])),
            "ordeal": need("United Ordeal", max((m for m, _c, _d in mags("GHL_AbPerkUnitedOrdeal", "AbPerkFortifyStrength")), default=None)),
            "holotape": need("Grognak & the Ruby Ruins", (mags("Magazine_Holotape_GrognakSpell", "FortifyStrength") or [(None,)])[0][0]),
            "bench": need("Weight Bench", glob.get("ATX_SPECIAL_BuffMagnitudeGlobal")),
            "candy": next(({"name": r["dish"], "v": r["base"], "secs": r["durationSec"]} for r in sb.get("food", []) if r["dish"] == "Nuka Victory Candy"), None),
        },
        "party": need("Party Boy", party),
        "packs": need("backpacks", list(pack.values())) and pack,
        "highCapacity": need("High Capacity", hc),
        "linings": need("linings", list(lin.values())) and lin,
        "shocks": need("Calibrated Shocks", (cw.get("calibratedShocks") or {}).get("value")),
        "sets": {"excavator": need("Excavator", ench.get("EnchPowerArmor_Generic_Excavator_Torso", {}).get("AbFortifyCarryWeight")),
                 "union": need("Union", ench.get("EnchPowerArmor_Generic_Union_Torso", {}).get("AbFortifyCarryWeight"))},
        "haulers": need("Hauler's", ench.get("HTO_ench_LegendaryArmor_Hauler", {}).get("AbPerkFortifyCarryWeight")),
        "marsupial": need("Marsupial", [m for m, _c, _d in mags("Mutation_Marsupial", "Mutation_FortifyCarryWeight")]),
        "pets": {"v": need("Pet Carrier", [glob.get(f"WorldPets_Buff_All_PetCarrier0{i}") for i in (1, 2, 3)]), "levels": list(levels[-1]) if levels else [], "kinds": sorted(lv)},
        "foods": tidy([{k: f[k] for k in ("dish", "diet", "durationSec", "base", "mutation", "sin")} for f in foods]),
        "booster": tidy({"v": booster["base"], "secs": booster["durationSec"]}) if booster else need("Booster", None),
        "lager": need("Rad Ant Lager", None) if not cw["alcohol"] else tidy({"v": cw["alcohol"][0]["value"], "time": cw["alcohol"][0]["duration"]}),
        "magazine": need("Grognak 9", None) if not cw["magazines"] else tidy({"name": cw["magazines"][0]["name"], "v": cw["magazines"][0]["value"], "time": cw["magazines"][0]["duration"]}),
        "twist": need("Nuka-Cola Twist", (mags("NukaColaTwist_Effect12", "FortifyCarryWeight") or [(None,)])[0][0]),
        "twistEffects": len([k for k in spel if k.startswith("NukaColaTwist_Effect")]),
        "giftBag": need("Gift Bag", glob.get("SCORE_Lunchbox_Effect_CarryCapacityBonus")),
        "cuts": {"food": need("Thru-hiker", off("ThruHiker01", "ThruHiker02")), "chems": need("Traveling Pharmacy", off("TravelingPharmacy01", "TravelingPharmacy02")),
                 "junk": need("Pack Rat", off("PackRat01", "PackRat02")), "weapons": need("Arms Keeper", off("ArmsKeeper01", "ArmsKeeper02")),
                 "melee": need("Martial Artist", off("MartialArtist01", "MartialArtist02", "MartialArtist03")), "ballistic": need("Bandolier", off("Bandolier01", "Bandolier02")),
                 "energy": need("Batteries Included", off("BatteriesIncluded01", "BatteriesIncluded02")), "explosives": need("Ordnance Express", off("OrdnanceExpress01", "OrdnanceExpress02")),
                 "grocers": need("Grocer's", off("WST_Backpack_Relief_Perk")), "chemists": need("Chemist's", off("WST_Backpack_Pillager_Perk")), "scrapRat": need("Scrap Rat", off("ATX_Backpack_ScrapRat_Perk"))},
        "armourCut": {k: need("3* " + k, av("mod_Legendary_Armor3_" + e, "Legendary_Armor_" + e + "Value"))
                      for k, e in (("food", "WeightFoodDrinkChems"), ("junk", "WeightJunk"), ("weapons", "WeightWeapons"), ("ammo", "WeightAmmo"))},
        "spoil": {"salt": need("Good With Salt", salt), "fridge": need("Refrigerated", (lambda v: v and round(100 * v))(ench.get("EnchBackpack_Effect_Refrigerated", {}).get("Backpack_ReduceFoodSpoilageEffect")))},
        "weights": tidy(weights),
        "cards": cards,
        "sources": sources,
        "warnings": warnings,
    }
    if missing:
        # keep the last good file instead of stopping the whole site build for one page
        print(f"::warning::[storage_mule] not written, kept the last good file. Missing: {missing}")
        return
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(f"wrote {os.path.relpath(OUT, ROOT)}  warnings={warnings}")


if __name__ == "__main__":
    main()
