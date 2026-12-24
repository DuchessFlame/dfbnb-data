#!/usr/bin/env python3
"""
build_build_damage_calculator_json.py - what the Build Damage Calculator needs on top of the
Melee and Ranged Damage Calculator data (Kat 25 Dec 2026).

Page: /bnb/calculators/build-damage-calculator/ (df-bnb-damage-calculator.js, third page mode).
Writes dist/calculators/build_damage_calculator.json (--pts: dist/pts/calculators/...).
Runs AFTER build_melee_damage_calculator_json.py and its --ranged run. The page loads this file plus
melee_ / ranged_damage_calculator.json, awareness_bar.json and weak_spot_multipliers.json.

Where every number comes from
  weapons.x     tsv/WEAPX_Export_* (tools/esm_weapon_fire_extract.py): Speed, firing-loop time, automatic /
                bolt-lever-pump flags, projectiles, bolt animation length.
  weapons.dots  ENCH effects on the weapon record itself (Referenced By ":WEAP") with archetype Damage and a
                duration: built-in bleed / burn, amount a second by level.
  launchers     WEAP + WEAPX Explosion (AMMO > PROJ > EXPL damage curve).
  cards         PERKEP entry points, SPEL effects, GLOB. Curves from CURV points.
  legendary     OMOD properties: Rapid, Explosive, Stalker's, Heavy Hitter's, Pin-Pointer's.
  limits        GMST iVATSConcentratedFireBonus (20) and uAmmoSpenderAmmoUsePerStack (30),
                AVLIM PerkTenderizerCurrentDebuff (40), PERKEP Mod Max Consecutive Hits Allowed (Onslaught).
  power attack  RACE ATKD (WEAPX): 1.5, power armour 2.
Checked 25 Dec 2026: fire rates match 50 of 50 guns in the Nukes & Dragons database.
"""
from __future__ import annotations
import csv, datetime, glob, json, os, re, sys

csv.field_size_limit(10 ** 9)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TSV = os.path.join(ROOT, "tsv")
PTS = "--pts" in sys.argv
DIST = os.path.join(ROOT, "dist", "pts") if PTS else os.path.join(ROOT, "dist")
OUT = os.path.join(DIST, "calculators", "build_damage_calculator.json")
WARN = []

# An automatic gun's firing loop is 20 shots long; 2.2 s is its length on every automatic except the Gatling Gun
# (WEAPX AnimSeconds + wpnfireauto .hkx). Guns made automatic by a receiver use the same loop.
LOOP_SHOTS, LOOP_SECONDS = 20, 2.2
# No fire rate in the files that can be trusted (charge / draw time, or one shot then a reload): the player types it.
TYPE_IT_IN = {"RegularBow", "CompoundBow", "Blackpowder_Pistol", "Blackpowder_Pistol_Blunderbuss", "BlackPowder_Rifle",
              "BlackPowder_Rifle_Dragon", "ThirstZapper", "Cryolator", "Fatman", "MissileLauncher", "Broadsider", "M79"}
# Bolt / revolver guns whose 0.3 s on the weapon record already gives the right rate (checked against the database).
RECORD_TIME_OK = {"Nitro", "PipeBoltAction", "PipeRevolver"}
LAUNCHERS = [("Fatman", "Fat Man"), ("MissileLauncher", "Missile Launcher"), ("AutoGrenadeLauncher", "Auto Grenade Launcher"),
             ("Broadsider", "Broadsider"), ("GammaGun", "Gamma Gun"), ("M79", "M79 Grenade Launcher")]
RESIST_WORD = {"FireResist": "fire", "EnergyResist": "energy", "PoisonResist": "poison", "FrostResist": "cryo",
               "DamageResist": "physical", "RadResistExposure": "radiation"}
EXPL_WORD = {"Physical": "physical", "dtPhysical": "physical", "dtEnergy": "energy", "dtRadiationExposure": "radiation",
             "dtFire": "fire", "dtCryo": "cryo", "dtPoison": "poison"}


def warn(m):
    WARN.append(m); print("[build_dmg] WARN", m, file=sys.stderr)


def newest(pattern):
    try:
        sys.path.insert(0, os.path.join(ROOT, "src")); import tsv_source; key = tsv_source.export_key
    except Exception:  # noqa: BLE001
        key = os.path.getmtime
    fs = glob.glob(os.path.join(TSV, "pts", pattern)) if PTS else []
    if PTS and not fs: warn(f"no PTS {pattern} - live one used")
    fs = fs or glob.glob(os.path.join(TSV, pattern))
    if not fs: raise SystemExit(f"missing export {pattern}")
    return max(fs, key=key)


def rows(path):
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def fnum(v, d=None):
    try: return float(str(v).strip())
    except (TypeError, ValueError): return d


def tidy(v):
    v = round(v, 4); return int(v) if v == int(v) else v


def main():
    src = {k: newest(p) for k, p in {
        "weapx": "WEAPX_Export_*.tsv", "curv": "CURV_Export_*_POINTS.tsv", "gmst": "GMST_Export_*.tsv", "glob": "GLOB_Export_*.tsv",
        "perkep": "PERKEP_Export_*.tsv", "spel": "SPEL_Export_*_EFFECTS.tsv", "ench": "ENCH_Export_*[0-9].tsv",
        "mgef": "MGEF_Export_*[0-9].tsv", "avlim": "AVLIM_Export_*.tsv", "omod": "OMOD_Export_*_Properties.tsv",
        "dnam": "WEAP_Export_*_DNAM.tsv", "base": "WEAP_Export_*_Base.tsv"}.items()}
    calc = {k: json.load(open(os.path.join(DIST, "calculators", f"{k}_damage_calculator.json"), encoding="utf-8")) for k in ("ranged", "melee")}

    curves = {}
    for r in rows(src["curv"]):
        x, y = fnum(r.get("X")), fnum(r.get("Y"))
        if x is not None and y is not None: curves.setdefault(r["EDID"].strip(), []).append([x, y])
    for c in curves.values(): c.sort()

    def curve(n):
        if n not in curves: warn(f"curve {n} missing")
        return curves.get(n, [])

    gmst = {r["EDID"].strip(): fnum(r.get("Value")) for r in rows(src["gmst"])}
    gl = {r["EDID"].strip(): fnum(r.get("FLTV")) for r in rows(src["glob"])}
    ep, spel, omod = {}, {}, {}
    for r in rows(src["perkep"]): ep.setdefault(r["PERK_EDID"].strip(), []).append(r)
    for r in rows(src["spel"]): spel.setdefault(r["SPEL_EDID"].strip(), []).append(r)
    for r in rows(src["omod"]): omod.setdefault(r["OMOD_EDID"].strip(), []).append(r)
    lim = {}
    with open(src["avlim"], encoding="utf-8-sig", errors="replace", newline="") as f:
        for r in csv.reader(f, delimiter="\t"):
            if len(r) > 4: lim[r[1]] = fnum(r[4])

    def got(v, what):
        if v is None: warn(f"{what}: nothing found")
        return 0 if v is None else tidy(v)

    # ---- perk card readers ----------------------------------------------------------
    def spell_ranks(spell, mgef):
        """one amount per rank: the magnitude, or the GLOB it points at"""
        out = []
        for r in spel.get(spell, []):
            if r.get("EFID_MGEF_EDID") != mgef: continue
            g = re.search(r"[0-9A-F]{8} (\S+)", r.get("MAGG_Global") or "")
            out.append(gl.get(g.group(1)) if g else fnum(r.get("EFIT_Magnitude")))
        if not out or None in out: warn(f"spell {spell} {mgef}: amounts not found")
        return [tidy(v) for v in out if v is not None]

    def spell_curve(spell, mgef):
        c = next((r.get("CVTO_CURV_EDID") for r in spel.get(spell, []) if r.get("EFID_MGEF_EDID") == mgef and r.get("CVTO_CURV_EDID")), None)
        if not c: warn(f"spell {spell} {mgef}: no curve"); return []
        return curve(c)

    def entry(perk, point, fn=None):
        v = next((fnum(r["Value"]) for r in ep.get(perk, []) if r["EntryPoint"] == point and (not fn or r["Function"] == fn)), None)
        if v is None: warn(f"perk {perk}: no '{point}'")
        return v

    def pct_ranks(perks, point, fn, less=0):
        return [tidy(((entry(p, point, fn) or 0) - less) * 100) for p in perks]

    def linked(perk, spell):
        """the card really gives this ability (AbPerkGunslingerMaster exists but nothing uses it)"""
        ok = any((r.get("Ability_EDID") or "") == spell for r in ep.get(perk, []))
        if not ok: warn(f"{perk} no longer gives {spell}")

    for p, s in (("Commando01", "AbPerkCommando"), ("Rifleman01", "AbPerkRifleman"), ("Guerrilla01", "AbPerkGuerrilla"),
                 ("GuerrillaMaster01", "AbPerkGuerrillaMaster"), ("Gunslinger01", "AbPerkGunslinger"), ("GunslingerExpert01", "AbPerkGunslingerExpert"),
                 ("CommandoMaster01", "AbPerkCommandoMaster"), ("ShotgunnerMaster01", "AbPerkShotgunnerMaster"),
                 ("DemolitionExpert01", "AbPerkDemolitionExpert"), ("Science01", "AbPerkScience"), ("MisterSandman01", "AbPerkMisterSandman"),
                 ("ConcentratedFire01", "AbPerkConcentratedFire"), ("SluggerMaster01", "AbPerkSluggerMaster"),
                 ("GHL_RadioactiveStrength01", "GHL_AbPerkRadioactiveStrength"), ("GHL_FaultySpots01", "GHL_AbPerkFaultySpots")): linked(p, s)

    cx = {"GuerrillaMasterBonus": spell_curve("AbPerkGuerrillaMaster", "abPerkFortifyDmgClose"),
          "GunSlingerExpertBonus": spell_curve("AbPerkGunslingerExpert", "AbPerkFortifyDmgWeakSpot"),
          "ShotgunnerMasterBonus": spell_curve("AbPerkShotgunnerMaster", "abPerkFortifyDmgCrippled"),
          "ScienceBonus": spell_curve("AbPerkScience", "AbPerkFortifyDmgMultEnergy")}

    def at1(c):
        p = [y for x, y in cx[c] if x == 1]; return tidy(p[0]) if p else 0

    hits = "Mod Max Consecutive Hits Allowed"
    ons = {k: got(entry(p, hits, "Add Value"), p) for k, p in (("gse", "GunslingerExpert01"), ("gue", "GuerrillaExpert01"), ("gum", "GuerrillaMaster01"), ("gsm", "GunslingerMaster01"))}
    tend_per = got(next((fnum(r["EFIT_Magnitude"]) for r in spel.get("PerkTenderizer01Spell", [])), None), "Tenderizer")
    tend_max = got(lim.get("PerkTenderizerCurrentDebuff"), "Tenderizer limit")
    sneak = "Mod Sneak Attack Mult"

    def card(i, n, s, on, ranks, helptext, show=None, **kw):
        if not ranks: warn(f"card {n}: no ranks")
        c = {"id": i, "n": n, "s": s, "on": on, "ranks": ranks, "help": helptext, **kw}
        if show is not None: c["show"] = show
        return c

    cards = [
        card("cm", "Center Masochist", "Perception", "gun", spell_ranks("AbPerkCommando", "AbPerkFortifyDmgTorso"), "Shots to the torso.", ""),
        card("dr", "Down Ranger", "Perception", "gun", spell_ranks("AbPerkRifleman", "abPerkFortifyDmgFar"), "Enemies far away.", ""),
        card("gu", "Guerrilla", "Agility", "gun", spell_ranks("AbPerkGuerrilla", "abPerkFortifyDmgClose"), "Enemies up close.", ""),
        card("gue", "Guerrilla Expert", "Agility", "gun", [1], f"+{ons['gue']} max Onslaught stacks. Its faster reload isn\u2019t counted."),
        card("gum", "Guerrilla Master", "Agility", "gun", [1], f"+{at1('GuerrillaMasterBonus')}% per Onslaught stack up close, and +{ons['gum']} max stacks."),
        card("gs", "Gunslinger", "Agility", "gun", spell_ranks("AbPerkGunslinger", "AbPerkFortifyDmgWeakSpot"), "Weak spots only.", ""),
        card("gse", "Gunslinger Expert", "Agility", "gun", [1], f"+{at1('GunSlingerExpertBonus')}% weak spot damage per Onslaught stack, and +{ons['gse']} max stacks."),
        card("gsm", "Gunslinger Master", "Agility", "gun", [1], f"+{ons['gsm']} max Onslaught stacks. They build over time and every hit uses one."),
        card("ss", "Smart Shot", "Perception", "gun", pct_ranks(["RiflemanMaster01"], "Mod Weak Body Part Damage Mult", "Multiply Value", 1), "Weak spots, aiming with a scope.", ""),
        card("nc", "Number Cruncher", "Perception", "", spell_ranks("AbPerkCommandoMaster", "abPerkFortifyDmgAP"), ""),
        card("sc", "Shotgun Champ", "Strength", "gun", [1], f"+{at1('ShotgunnerMasterBonus')}% per pellet on crippled targets."),
        card("demo", "Demolition Expert", "Intelligence", "gun", spell_ranks("AbPerkDemolitionExpert", "AbPerkFortifyDmgExplosives"), "Explosions only.", ""),
        card("sci", "Science!", "Intelligence", "", [1], "Energy damage. Grows with your Intelligence."),
        card("co", "Covert Operative", "Agility", "gun", pct_ranks([f"CovertOperative0{i}" for i in (1, 2, 3)], sneak, "Add Value"), "Sneak attacks with guns and bows.", " sneak"),
        card("nin", "Ninja", "Agility", "sneaky", pct_ranks(["Ninja01", "Ninja02"], sneak, "Add Value"), "Sneak attacks with melee and bows.", " sneak"),
        card("ms", "Mister Sandman", "Agility", "gun", spell_ranks("AbPerkMisterSandman", "abPerkFortifySneakAttackBonus"), "Sneak attacks with a silenced gun.", " sneak"),
        card("cf", "Concentrated Fire", "Perception", "", spell_ranks("AbPerkConcentratedFire", "AbPerkFortifyConcentratedFireRank"), "V.A.T.S. only. More damage for every shot in a row at one body part."),
        card("tend", "Tenderizer", "Charisma", "", [tend_per], f"+{tend_per}% damage taken for every hit, up to +{tend_max}%."),
        card("ft", "Follow Through", "legendary card", "", pct_ranks([f"FollowThroughDamageDebuffPerk0{i}" for i in (1, 2, 3, 4)], "Mod Incoming Weapon Damage", "Multiply Value", 1), "For 10 seconds after a ranged sneak hit.", ""),
        card("hh", "Heavy Hitter", "Strength", "melee", spell_ranks("AbPerkSluggerMaster", "AbPerkFortifyPowerAttack"), "Power attacks. Not power tools or fists.", ""),
        card("rs", "Radioactive Strength", "Strength", "melee", spell_ranks("GHL_AbPerkRadioactiveStrength", "AbPerkFortifyPowerAttack"), "Ghoul power attacks, using up Glow.", "", ghoul=1),
        card("fs", "Faulty Spots", "Luck", "", spell_ranks("GHL_AbPerkFaultySpots", "AbPerkFortifyDmgWeakSpot"), "Ghouls, weak spots only.", "", ghoul=1)]
    for c in cards:
        if c["id"] == "nc": c["help"] = f"+{c['ranks'][0] if c['ranks'] else 0}% for every AP the weapon costs."

    # ---- weapons ----------------------------------------------------------------------
    wx = {}
    race = {}
    for r in rows(src["weapx"]):
        if r["Signature"] == "WEAP": wx.setdefault(r["EDID"], {})[r["Field"]] = r["Value"]
        elif r["Field"] == "PowerAttack": race[r["EDID"]] = fnum(r["Value"])

    def fire(e):
        x = wx.get(e)
        if not x: warn(f"{e} not in WEAPX"); return {}
        o = {"spd": fnum(x.get("Speed")), "anim": fnum(x.get("AnimSeconds"))}
        if "Automatic" in x: o["auto"] = 1
        if "Manual" in x: o["man"] = 1
        if "Projectiles" in x: o["np"] = int(x["Projectiles"])
        if "ManualSeconds" in x: o["manT"] = fnum(x["ManualSeconds"])
        elif "Manual" in x and e not in TYPE_IT_IN | RECORD_TIME_OK and "Automatic" not in x: warn(f"{e}: bolt / lever gun with no animation length")
        if e in TYPE_IT_IN: o["noRate"] = 1
        return o

    mgef = {}
    for r in rows(src["mgef"]):
        mgef[r["EDID"].strip()] = ((r.get("Archetype") or "").strip(), RESIST_WORD.get(re.sub(r"\s*\".*|\s*\[AVIF.*", "", r.get("ResistValue") or "").strip(), ""))
    known = {w["e"] for k in calc for w in calc[k]["weapons"]}
    dots = {}
    with open(src["ench"], encoding="utf-8-sig", errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter="\t"); h = next(rd)
        for r in rd:
            on = {c.split(":")[1] for c in r if c.endswith(":WEAP")} & known
            if not on: continue
            d = dict(zip(h, r))
            for i in range(1, 9):
                m = (d.get(f"Effect_{i}_MGEF_EID") or "").strip()
                if not m: break
                secs, cv = fnum(d.get(f"Effect_{i}_Duration"), 0), (d.get(f"Effect_{i}_CURV_EID") or "").strip()
                a, t = mgef.get(m, ("", ""))
                if a == "Damage" and t and cv and secs > 0:
                    for e in sorted(on): dots.setdefault(e, []).append({"t": t, "d": secs, "curve": curve(cv)})

    weapons = {}
    for e in sorted(known):
        weapons[e] = {"x": fire(e)}
        if e in dots: weapons[e]["dots"] = dots[e]

    dn = {r["WEAP_EDID"]: r for r in rows(src["dnam"])}; base = {r["WEAP_EDID"]: r for r in rows(src["base"])}
    launchers = []
    for e, n in LAUNCHERS:
        d, b, ex = dn.get(e), base.get(e), (wx.get(e) or {}).get("Explosion")
        if not d or not b or not ex: warn(f"launcher {n}: record or explosion missing"); continue
        tags = sorted(set(re.findall(r"(WeaponType\w+)", b.get("Keywords") or "")))
        lv = sorted({int(x) for x in re.findall(r"\d+", b.get("EILV_Levels") or "")} - {0}) or [int(fnum(b.get("EILV_Level"), 50))]
        boom = []
        for q in ex.split(" | "):
            t, c = q.split(":")
            if t not in EXPL_WORD: warn(f"launcher {n}: damage type {t}?"); continue
            boom.append({"t": EXPL_WORD[t], "curve": curve(c)})
        launchers.append({"n": n, "e": e, "cls": "pistol" if "WeaponTypePistol" in tags else "heavy", "tags": tags, "curve": [], "base": 0,
                          "levels": lv, "extra": [], "crit": fnum(d.get("CRDT_CritDamageMult")), "charge": fnum(d.get("CRDT_CritChargeBonus"), 0),
                          "sneak": fnum(d.get("WSAM_SneakAttackMult")), "ap": fnum(d.get("DNAM_ActionPointCost")), "delay": fnum(d.get("DNAM_AttackDelaySeconds")),
                          "mag": fnum(d.get("DNAM_Capacity")), "aps": fnum(d.get("DNAM_AmmoPerShot")), "boom": boom, "x": fire(e), "mods": []})

    # ---- legendary mods the other two pages leave off ------------------------------------
    def prop(mod, name, av=None):
        for r in omod.get(mod, []):
            if r["PropertyName"] != name: continue
            if av is None: return fnum(r["Value1"])
            if (r["Value1"] or "").startswith(av): return fnum(r["Value2"])
        return None
    leg = {"rapidGun": prop("mod_Legendary_Weapon2_Guns_RoF", "Speed"), "rapidMelee": prop("mod_Legendary_Weapon2_Melee_SwingSpeed", "Speed"),
           "pinpointer": prop("mod_Legendary_Weapon4_Guns_PinPointers", "ActorValues", "STAT_DmgVsWeakSpot"),
           "stalker": prop("mod_Legendary_Weapon1_Guns_AccuracyNotInCombat", "ActorValues", "STAT_SneakAttackBonus"),
           "explosive": prop("mod_Legendary_Weapon2_Guns_ExplosiveBullets", "ActorValues", "LGND_ExplosivePayload"),
           "heavyHitters": prop("mod_Legendary_Weapon2_Melee_DamagePowerAttack", "ActorValues", "STAT_DmgPowerAttack")}

    done = {n for _, n in LAUNCHERS}
    out = {"version": 1, "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "channel": "pts" if PTS else "live",
           "loopShots": LOOP_SHOTS, "loopSeconds": LOOP_SECONDS, "power": got(race.get("HumanRace"), "power attack"), "powerPA": got(race.get("PowerArmorRace"), "power armour power attack"),
           **{k: got(v, k) for k, v in leg.items()},
           "tendPer": tend_per, "tendMax": tend_max, "cfMax": got(gmst.get("iVATSConcentratedFireBonus"), "Concentrated Fire limit"),
           "stormAmmo": got(gmst.get("uAmmoSpenderAmmoUsePerStack"), "Bullet Storm ammo"), "onsAdd": ons, "curves": cx, "cards": cards,
           "missing": sorted({n for k in calc for n in calc[k].get("laterWeapons", [])} - done), "weapons": weapons, "launchers": launchers,
           "sources": {k: os.path.basename(v) for k, v in src.items()}, "warnings": WARN}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f: json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[build_dmg] wrote {os.path.relpath(OUT, ROOT)}: {len(weapons)} weapons, {len(launchers)} launchers, {len(cards)} cards, {len(dots)} with bleed / burn, warnings {len(WARN)}")


if __name__ == "__main__":
    main()
