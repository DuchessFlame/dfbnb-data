"""Farming Build data (Kat 1 Jan 2027).

/bnb/builds/farming/   (df-bnb-farming-build.js)
  ->  dist/builds/farming_build.json        --pts -> dist/pts/builds/farming_build.json

Every number on the page comes from the game files on every build; the page JS only holds the words.
  loot cards     PERKEP Green Thumb, WoodChucker, Butcher's Bounty, and the Luck steps in the conditions of
                 Can Do!, Cap Collector, Pharma Farma and Scrounger. CURV for how much more you get
  magazines      dist/harvest_boosts.json
  Excavator ore  PERKEP PowerArmorPerk_Excavator_MiningYield (needs both arms)
  Onslaught      PERKEP "Mod Max Consecutive Hits Allowed", CURV GuerrillaMasterBonus / GuerrillaExpertBonus, GLOB Perk_WeaponBonus3
                 Furious damage a stack: dist/legendary_mod_index.json. Stack timer: exe fConsecutiveHitTimerDefault
  Bullet Storm   CURV HeavyGunnerDamageBonus3, exe / GMST uAmmoSpenderAmmoUsePerStack, most stacks: dist/builds/pain_train.json
  speed cards    SPEL AbPerkGunRunner / AbPerkPortablePower / AbPerkFullCharge (the card text only shows the rank 1 number)
  suits          ARMO piece curves at level 50
  tank numbers   dist/builds/tank_medic.json.   carry weight: dist/builds/storage_mule.json.   plans: dist/plan_master.json

Runs after builds_data, harvest_boosts, legendary_mod_index, plan_master, pain_train, tank_medic and storage_mule.
Usage:  python src/build_farming_build_json.py [--pts]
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
OUT = os.path.join(DIST, "builds", "farming_build.json")
LEVEL = 50
warnings: list[str] = []
missing: list[str] = []
sources: dict[str, str] = {}

# page id -> (card name in the game, points the build was planned with). A changed cost is a warning: the build may no longer add up.
CARDS = {
    "bullet-storm": ("Bullet Storm", 3), "bringing": ("Bringing the Big Guns", 3), "lock": ("Lock and Load", 2), "strong": ("Strong Back", 2),
    "pack": ("Pack Rat", 2), "portable": ("Portable Power", 3), "bandolier": ("Bandolier", 2), "arms": ("Arms Keeper", 2), "sturdy": ("Sturdy Frame", 2),
    "charge": ("Full Charge", 2), "butcher": ("Butcher's Bounty", 3), "thumb": ("Green Thumb", 1), "life": ("LifeGiver", 2), "shield": ("Bullet Shield", 3),
    "iron": ("Iron Stomach", 1), "natural": ("Natural Resistance", 1), "starched": ("Starched Genes", 1), "vacc": ("Vaccinated", 1), "rejuv": ("Rejuvenated", 2),
    "photo": ("Photosynthetic", 2), "supp": ("Suppressor", 3), "travel": ("Travel Agent", 1), "salt": ("Good With Salt", 2), "batteries": ("Batteries Included", 2),
    "curator": ("Curator", 1), "born": ("Born Survivor", 3), "g1": ("Guerrilla", 3), "g2": ("Guerrilla Expert", 2), "g3": ("Guerrilla Master", 3),
    "s2": ("Gunslinger Expert", 2), "runner": ("Gun Runner", 2), "cando": ("Can Do!", 1), "cap": ("Cap Collector", 1), "pharma": ("Pharma Farma", 1),
    "scroung": ("Scrounger", 1), "wood": ("WoodChucker", 1), "junk": ("Junk Shield", 1), "ric": ("Ricochet", 1), "freak": ("Class Freak", 3),
    "army": ("One Gun Army", 3), "luckdraw": ("Luck of the Draw", 3), "storm": ("Storm Chaser", 2), "l-luck": ("Legendary Luck", 0), "l-str": ("Legendary Strength", 0),
    "l-end": ("Legendary Endurance", 0), "l-reboot": ("Power Armor Reboot", 0), "l-elec": ("Electric Absorption", 0), "l-rads": ("What Rads?", 0),
}
# cards named in the swap lists: name -> what the page calls its cost
SWAPS = {"super": "Super Duper", "scrapper": "Scrapper", "chemist": "Chemist", "ammosmith": "Ammosmith", "bargain": "Hard Bargain", "glowing": "Glowing Hunter",
         "mags": "Pannapictagraphist", "bobbles": "Percepti-Bobble", "stashes": "Fortune Finder", "mystery": "Mystery Meat"}
LUCK = {"can": ("CanDo01", "CanDoBonus"), "cap": ("CapCollector01", "CapCollectorBonus"), "aid": ("PharmaFarma01", "PharmaFarmaBonus"), "ammo": ("Scrounger01", "ScroungerBonus")}
SUITS = {"exc": "Armor_PowerArmor_Excavator", "t65": "Armor_PowerArmor_T65", "ss": "Armor_SecretService"}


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


def read(key, pattern):
    p = tsv_source.newest(pattern, channel=CHANNEL, required=CHANNEL == "live")
    if p is None:
        p = tsv_source.newest(pattern, channel="live")
        warnings.append(f"no PTS {pattern} - used live {os.path.basename(p)}")
    sources[key] = os.path.basename(p)
    with open(p, encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def jload(rel):
    for base in (DIST, LIVE):
        p = os.path.join(base, *rel.split("/"))
        if os.path.exists(p):
            if base != DIST:
                warnings.append(f"no PTS {rel} - used live")
            with open(p, encoding="utf-8") as f:
                return json.load(f)
    raise SystemExit(f"[farming_build] {rel} is missing - run its build first")


def curve_at(p, x):
    if not p:
        return None
    if x <= p[0][0]:
        return p[0][1]
    for a, b in zip(p, p[1:]):
        if x <= b[0]:
            return a[1] + (b[1] - a[1]) * (x - a[0]) / (b[0] - a[0])
    return p[-1][1]


def find(o, test):
    """first dict anywhere in o that passes the test"""
    if isinstance(o, dict):
        if test(o):
            return o
        o = list(o.values())
    if isinstance(o, list):
        for x in o:
            if isinstance(x, (dict, list)):
                r = find(x, test)
                if r is not None:
                    return r
    return None


def main():
    tank, mule, bd = jload("builds/tank_medic.json"), jload("builds/storage_mule.json"), jload("builds/builds_data.json")
    boosts = {b["key"]: b for g in jload("harvest_boosts.json")["boosts"].values() for b in g}
    plans, index, exe = jload("plan_master.json"), jload("legendary_mod_index.json"), jload("exe_settings.json")

    curves: dict[str, list] = {}
    for r in read("CURV", "CURV_Export_*_POINTS.tsv"):
        if num(r["X"]) is not None and num(r["Y"]) is not None:
            curves.setdefault(r["EDID"], []).append([num(r["X"]), num(r["Y"])])
    for c in curves.values():
        c.sort()
    perkep: dict[str, list] = {}
    for r in read("PERKEP", "PERKEP_Export_*.tsv"):
        perkep.setdefault(r["PERK_EDID"], []).append(r)
    spel: dict[str, list] = {}
    for r in read("SPEL", "SPEL_Export_*_EFFECTS.tsv"):
        spel.setdefault(r["SPEL_EDID"], []).append(r)
    glob = {list(r.values())[1]: num(list(r.values())[2]) for r in read("GLOB", "GLOB_Export_*.tsv")}
    armo = {r["ARMO_EDID"]: r for r in read("ARMO", "ARMO_Export_*_ARMOUR.tsv")}
    dyn = [r for r in read("OMOD", "OMOD_Export_*_Properties.tsv") if r["OMOD_EDID"] == "mod_GaussMinigun_Tesla_Dynamo"]

    def ep(name, edid, entry):
        return need(name, next((num(r["Value"]) for r in perkep.get(edid, []) if r["EntryPoint"] == entry), None))

    def chances(name, edid):
        v = []
        for r in perkep.get(edid, []):
            m = re.search(r"GetRandomPercent\(\) \d+ ([\d.]+)", r["Conditions"] or "")
            if m:
                v.append(num(m.group(1)))
        return need(name, v)

    def top(name, edid, mgef):   # the highest rank's number
        return need(name, max((num(r["EFIT_Magnitude"], 0) for r in spel.get(edid, []) if r["EFID_MGEF_EDID"] == mgef), default=None))

    perks = {p["name"]: p for p in bd["perks"]}
    lgn = {p["name"] for p in bd["legendaryPerks"]}

    def text_num(name):
        m = re.search(r"(\d+)", (perks.get(name) or {"ranks": [{"desc": ""}]})["ranks"][-1]["desc"])
        return need(name, num(m.group(1)) if m else None)

    cards = {}
    for cid, (n, planned) in CARDS.items():
        is_l = n in lgn
        if not is_l and n not in perks:
            missing.append(f"card {n}")
            continue
        cost = 0 if is_l else int(perks[n]["ranks"][-1]["cost"])
        if cost != planned:
            warnings.append(f"{n} costs {cost}, the build was planned with {planned}")
        cards[cid] = {"n": n, "s": "Legendary" if is_l else perks[n]["special"], "c": cost}
    swaps = {k: need(n, num((perks.get(n) or {"ranks": [{"cost": None}]})["ranks"][-1]["cost"])) for k, n in SWAPS.items()}

    def suit(pre):
        parts = ["Torso", "ArmLeft", "ArmRight", "LegLeft", "LegRight"] + (["Helmet"] if "PowerArmor" in pre else [])
        v = [[curve_at(curves.get((armo.get(f"{pre}_{x}") or {}).get(c) or ""), LEVEL) for x in parts] for c in ("DAMA_Physical_Curve", "DAMA_Energy_Curve")]
        return need(pre, [None if None in x else round(sum(x)) for x in v])

    def plan(name):
        return find(plans, lambda o: o.get("kind") == "plan" and o.get("name") == name and o.get("obtain_routes")) or {"obtain_routes": []}

    gauss = {(r.get("vendor_detail") or {}).get("vendor"): (r.get("vendor_detail") or {}).get("cost") for r in plan("Plan: Gauss Minigun")["obtain_routes"]}
    fixer = next((r["rate"] * 100 for r in plan("Plan: The Fixer")["obtain_routes"] if "Encryptid" in r["route"]), None)
    fur = find(index, lambda o: o.get("name") == "Furious" and "applies" in o)
    fur = re.search(r"\+(\d+)% damage per stack", json.dumps(fur or {}))
    timer = find(exe, lambda o: o.get("name") == "fConsecutiveHitTimerDefault") or {}
    demon = next((v.get("normal") for m in bd["mutations"] if m["name"] == "Speed Demon" for v in m["variants"] if "Move Speed" in v["text"]), None)
    bw4 = re.search(r"(\d+)%", (boosts.get("backwoodsman_4") or {}).get("effect", ""))
    hits, harv = "Mod Max Consecutive Hits Allowed", "Mod ingredients harvested"
    storm = curves.get("HeavyGunnerDamageBonus3") or [[0, 0]]
    per_stack = find(exe, lambda o: o.get("name") == "uAmmoSpenderAmmoUsePerStack") or {}
    foods = [f for f in mule["foods"] if f["dish"] == "Yao Guai Pastry"]
    tv, g = tank["val"], tank["gun"]

    data = {
        "version": 1, "generated": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"), "channel": CHANNEL, "cards": cards, "swaps": swaps,
        "loot": {"thumb": ep("Green Thumb", "GreenThumb01", harv), "wood": ep("WoodChucker", "Woodchucker01", harv),
                 "ore": ep("Excavator ore", "PowerArmorPerk_Excavator_MiningYield", harv), "tune": ep("Tune-Up", "ATX_COMP_Mechanic_Perk_Harvest", harv),
                 "meat": need("Butcher's Bounty", ((boosts.get("butchers_bounty") or {}).get("ranks") or [None])[-1]), "mag": need("Backwoodsman 1", (boosts.get("backwoodsman_1") or {}).get("chance")),
                 "bw4": need("Backwoodsman 4", num(bw4.group(1)) if bw4 else None), "magMins": need("magazine time", (boosts.get("backwoodsman_1") or {}).get("minutes")), "teaMins": need("Gamma Green Tea", (boosts.get("gamma_tea") or {}).get("minutes")),
                 "luck": {k: {"pct": chances(p, p), "curve": need(c, curves.get(c))} for k, (p, c) in LUCK.items()}},
        "ons": {"furious": ep("Furious stacks", "Legendary_Weapon_DmgConsecutiveHits", hits), "fper": need("Furious damage", num(fur.group(1)) if fur else None),
                "gexp": ep("Guerrilla Expert", "GuerrillaExpert01", hits), "gmas": ep("Guerrilla Master", "GuerrillaMaster01", hits), "sexp": ep("Gunslinger Expert", "GunslingerExpert01", hits),
                "per": need("GuerrillaMasterBonus", curve_at(curves.get("GuerrillaMasterBonus"), 1)), "rel": need("GuerrillaExpertBonus", (curve_at(curves.get("GuerrillaExpertBonus"), 1) or 0) * 100 or None),
                "base": need("Guerrilla", glob.get("Perk_WeaponBonus3")), "timer": need("Onslaught timer", num(timer.get("esm_value")) or num(timer.get("exe_default")))},
        "bs": {"per": need("Bullet Storm", storm[-1][1] / storm[-1][0] if storm[-1][0] else None), "max": need("Bullet Storm stacks", num(jload("builds/pain_train.json")["limits"]["stacks"])), "big": need("Bringing the Big Guns", tv["bigGuns"]), "ammo": need("rounds a stack", num(per_stack.get("esm_value")) or num(per_stack.get("exe_default"))),
               "belt": g["caps"]["gauss"], "mini": g["caps"]["mini"], "dyn": need("Tesla Coil Dynamo", next((num(r["Value1"]) * 100 for r in dyn if r["PropertyName"] == "AmmoCapacity"), None)), "load": tv["load"]},
        "gun": {"penta": g["penta"], "explosive": tank["lgn"]["explosive"], "bullion": need("Gauss Minigun cost", [num(gauss.get("Mortimer")), num(gauss.get("Minerva"))]), "fixer": need("The Fixer plan", fixer)},
        "suits": {k: suit(p) for k, p in SUITS.items()},
        "curves": {k: tank["curves"][k] for k in ("life", "iron", "junk", "junkLuck", "ric", "over")}, "base": tank["base"],
        "val": {**{k: tv[k] for k in ("born", "bornSecs", "photo", "shield", "shieldSecs", "supp", "suppSecs", "freak", "reboot", "electric", "whatRR", "hardy", "day")},
                "emergency": tank["pa"]["emergency"], "emergencyAt": tank["pa"]["emergencyAt"], "int": tank["pa"]["int"], "demon": need("Speed Demon", demon), "herd": mule["str"]["herd"],
                "run": top("Gun Runner", "AbPerkGunRunner", "AbPerkFortifyMoveSpeedEffect"), "port": top("Portable Power", "AbPerkPortablePower", "AbPerkFortifyMoveSpeedEffect"),
                "charge": need("Full Charge", (top("Full Charge", "AbPerkFullCharge", "abPerkReducePABatterySprintDrainEffect") or 0) * 100), "salt": mule["spoil"]["salt"][-1],
                "curator": ep("Curator", "Curator01", "Mod Spell Duration"), "sturdy": need("Sturdy Frame", (1 - (ep("Sturdy Frame", "SturdyFrame02", "Mod Incoming Stagger") or 1)) * 100),
                "bargain": ep("Hard Bargain", "HardBargain01", "Mod Barter Charisma"), "ammosmith": need("Ammosmith", ((ep("Ammosmith", "Ammosmith02", "Mod Crafting Return Quantity") or 1) - 1) * 100),
                "super": text_num("Super Duper"), "glowing": text_num("Glowing Hunter")},
        "carry": {"base": mule["base"], "per": mule["perStr"], "sb": mule["strongBack"], "min": mule["minWeight"], "exc": mule["sets"]["excavator"], "shock": mule["shocks"], "haul": mule["haulers"], "mars": mule["marsupial"][0],
                  "pet": mule["pets"]["v"][-1], "petLvl": mule["pets"]["levels"][-1], "frame": mule["str"]["frame"], "lgn": mule["str"]["legendary"][-1], "food": need("Yao Guai Pastry", foods) and tidy(foods[0]),
                  "boost": mule["booster"], "pack": tidy((curve_at(mule["packs"]["Standard backpack"], LEVEL) or 0) + (curve_at(mule["highCapacity"], LEVEL) or 0)), "lining": mule["linings"]["Deep Pocketed"],
                  "full": mule["str"]["hunger"][0], "style": mule["str"]["style"]["Brotherhood"], "cuts": mule["cuts"], "cut3": mule["armourCut"]["food"], "gun3": mule["str"]["weapon3"], "arm2": mule["str"]["pa2"]},
        "sources": sources, "warnings": warnings}
    if missing:
        # keep the last good file instead of stopping the whole site build for one page
        print(f"::warning::[farming_build] not written, kept the last good file. Missing: {missing}")
        return
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[farming_build] {CHANNEL}: {len(cards)} cards, Excavator {data['suits']['exc'][0]} DR -> {OUT}")
    for w in warnings:
        print("  WARN", w)


if __name__ == "__main__":
    main()
