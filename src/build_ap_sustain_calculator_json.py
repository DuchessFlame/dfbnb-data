"""AP Sustain Calculator data (Kat 18 Dec 2026, requested by Souls Diesonb).

/bnb/specials-stats/ap-regen/ap-sustain-calculator/  ->  dist/calculators/ap_sustain_calculator.json
(df-bnb-ap-sustain-calculator.js reads it; loaded by the router in df-bnb-bnb-calculators.js).

The page answers "can I keep shooting in V.A.T.S. without running out of AP?":
  AP spent a shot = the weapon's V.A.T.S. AP cost x every cost change you have
  AP back a shot  = AP a second / shots a second          (AP refresh, Rushing, Radioactive-Powered,
                                                           Rejuvenator's, food - from the AP Refresh
                                                           Calculator page, saved in the browser)
                  + AP back on a crit / shots per crit     (V.A.T.S. Crit & Luck Calculator page)
                  + AP back on a kill / shots per kill     (+ Grim Reaper's Sprint: chance x max AP)
Every number below comes from the game files.

AP back (found by scanning EVERY perk entry "Apply Combat Hit Spell" / "Apply On Kill Spell" whose
spell restores ActionPoints - a new one after a patch shows up in warnings until it's added here):
  on a crit  Conductor's 4* weapon   PERK Legendary_Weapon_ConductorsPlayerPerk (GetLastHitCritical = 1)
                                     -> SPEL Legendary_Weapon_ConductorsPlayerRestoreSpell: RestoreActionPoints
                                     (no duration = in one go) + ...ApplyRestorePlayerAPPerkEffect (magnitude a
                                     second x duration). Teammates within range get ...TeamRestoreSpell.
  on a kill  Inertial 2* weapon      PERK LegendaryAPViaKillPerk (weapon keyword HasLegendary_Weapon_APViaKill),
                                     SPEL LegendaryAPViaKillSpell magnitude = actor value LGND_APOnKill, which
                                     the OMOD adds (mod_Legendary_Weapon2_APViaKill)
             Slug Buster             same perk, OMOD mod_Custom_SlugBuster adds LGND_APOnKill
             Fish Sauce (food)       PERK APReplenishOnKillFood_Perk, SPEL APReplenishOnKillFood_Spell;
                                     ALCH SeasonalFish_Meal_WinterFishSauce adds the perk (duration = how long)
             Grim Reaper's Sprint    dist/calculators/ap_calculator.json refills.grimReaper (chance by Luck
                                     that a V.A.T.S. kill fills the whole AP bar)
AP cost (perk entry "Mod VATS Attack Action Points" + OMOD AttackActionPointCost):
  V.A.T.S. Optimized 3*   OMOD mod_Legendary_Weapon3_VATSCostAP  AttackActionPointCost MUL+ADD
  Scanner's 4* PA         PERK Legendary_PowerArmor_ScannersPerk Multiply by WornApparelHasKeywordCount
  Combo-Breaker's 4*      PERK Legendary_Weapon_ComboBreakerPerk Set 0 on GetRandomPercent < GLOB
                          Legendary_ComboBreaker_ChanceToNotUseAPDefault / ...Auto (melee only)
  Blood Sacrifice!        PERK LGN_BloodSacrifice_Perk01-04 (legendary perk): V.A.T.S. takes HP instead
                          of AP, cost x value
  Jelly Fingers           PERK SURV_Disease_JellyFingers_Perk (disease, guns and bows)
AP refresh while shooting (dist/exe_settings.json, read from Fallout76.exe - not in the ESM):
  fDamagedAPRegenDelay             seconds AP refresh stops after AP goes down (spending AP)
  fCombatActionPointsRegenRateMult AP refresh x this in combat
  How the server uses these is a dev question (Kat to confirm); the page counts both.
Weapons: dist/calculators/vats_crit_calculator.json crit.weapons (player weapons) + WEAP DNAM
ActionPointCost.

Usage:  python src/build_ap_sustain_calculator_json.py [--pts]
"""
from __future__ import annotations
import csv, datetime, json, os, re, sys
from collections import defaultdict

csv.field_size_limit(10 ** 9)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import tsv_source  # noqa: E402

CHANNEL = tsv_source.channel_of()
DIST = os.path.join(ROOT, "dist", "pts") if CHANNEL == "pts" else os.path.join(ROOT, "dist")
OUT = os.path.join(DIST, "calculators", "ap_sustain_calculator.json")
warnings: list[str] = []
sources: dict[str, str] = {}
DEV = re.compile(r"^(zzz|ZZZ|DEL|CUT|TEST|Test|HIDE)", re.I)


def tidy(v):
    v = float(v)
    return int(v) if v.is_integer() else round(v, 4)


def num(x, d=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def read(key, pattern, exclude=None):
    path = tsv_source.newest(pattern, channel=CHANNEL, exclude=exclude, required=CHANNEL == "live")
    if path is None:
        path = tsv_source.newest(pattern, channel="live", exclude=exclude)
        warnings.append(f"no PTS {pattern} - used live {os.path.basename(path)}")
    sources[key] = os.path.basename(path)
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def dist_json(name):
    p = os.path.join(DIST, "calculators", name)
    if not os.path.exists(p):
        p = os.path.join(ROOT, "dist", "calculators", name)
        warnings.append(f"no {CHANNEL} {name} - used live")
    sources[name] = os.path.relpath(p, ROOT).replace("\\", "/")
    return json.load(open(p, encoding="utf-8"))


def main():
    mgef = {r["EDID"]: r for r in read("MGEF", "MGEF_Export_*.tsv", exclude="_Explosions")}
    spel = defaultdict(list)
    for r in read("SPEL", "SPEL_Export_*_EFFECTS.tsv"):
        spel[r["SPEL_EDID"]].append(r)
    perkep = read("PERKEP", "PERKEP_Export_*.tsv")
    omod = {r["OMOD_EDID"]: r for r in read("OMOD", "OMOD_Export_*.tsv", exclude="_Properties")}
    props = defaultdict(list)
    for r in read("OMODPROP", "OMOD_Export_*_Properties.tsv"):
        props[r["OMOD_EDID"]].append(r)
    glob = {r["EDID"]: num(r["FLTV"]) for r in read("GLOB", "GLOB_Export_*.tsv")}
    alch = {r["ALCH_EDID"]: r for r in read("ALCH", "ALCH_Export_*.tsv", exclude="_Effects")}
    alchfx = defaultdict(list)
    for r in read("ALCHFX", "ALCH_Export_*_Effects.tsv"):
        alchfx[r["ALCH_EDID"]].append(r)
    weap = {r["WEAP_EDID"]: r for r in read("WEAP", "WEAP_Export_*_DNAM.tsv")}
    vcc = dist_json("vats_crit_calculator.json")
    apc = dist_json("ap_calculator.json")

    def is_ap(m):
        x = mgef.get(m)
        return bool(x) and x.get("ActorValue") == "ActionPoints" and x.get("Archetype") == "Value Modifier"

    def ap_spell(name):
        """AP a spell puts back: (in one go, a second, seconds, actor value it reads)."""
        inst = per = secs = 0.0
        maga = ""
        for e in spel.get(name, []):
            if not is_ap(e["EFID_MGEF_EDID"]):
                continue
            mag, dur = num(e["EFIT_Magnitude"]), num(e["EFIT_Duration"])
            if e.get("MAGA_AVIF_EDID"):
                maga = e["MAGA_AVIF_EDID"]
            if mag < 0:
                continue
            if dur > 0:
                per += mag; secs = max(secs, dur)
            else:
                inst += mag
        return inst, per, secs, maga

    def spell_of(raw):
        m = re.search(r"Spell=([^\s\[]+)", raw or "")
        return m.group(1) if m else ""

    def omod_name(edid):
        o = omod.get(edid)
        if not o:
            warnings.append(f"OMOD {edid} not found")
            return "", 0
        m = re.search(r"Weapon(\d)|Armor(\d)", edid)
        return o["FULL"], int(next(g for g in m.groups() if g)) if m else 0

    def omod_av(edid, av):
        for p in props.get(edid, []):
            if p["PropertyName"] == "ActorValues" and av in p["Value1"]:
                return num(p["Value2"])
        return None

    # --- every perk entry that puts AP back on a hit / crit / kill --------------------------
    known = {"Legendary_Weapon_ConductorsPlayerPerk", "LegendaryAPViaKillPerk", "APReplenishOnKillFood_Perk"}
    skipped = {
        "RTSV_Stormslasher_OneShotPerk": "Stormslasher only, magnitude 0 in the files",
        "LegendarySpookedAPPerk": "no legendary mod gives it (no OMOD)",
    }
    perks_found = defaultdict(list)
    for r in perkep:
        if r["EntryPoint"] not in ("Apply Combat Hit Spell", "Apply On Kill Spell"):
            continue
        sp = spell_of(r.get("Raw", ""))
        inst, per, secs, maga = ap_spell(sp)
        if not (inst or per or maga):
            continue
        perks_found[r["PERK_EDID"]].append((r, sp))
    for p in perks_found:
        if p not in known and p not in skipped and not DEV.match(p):
            warnings.append(f"NEW AP-restoring perk {p} - add it to build_ap_sustain_calculator_json.py")

    on_crit, on_kill = [], []
    # Conductor's
    for r, sp in perks_found.get("Legendary_Weapon_ConductorsPlayerPerk", []):
        if "GetLastHitCritical" not in r.get("Conditions", "") and "GetLastHitCritical" not in r.get("Raw", ""):
            warnings.append("Conductor's: no longer crit-only - check the page wording")
        inst, per, secs, _ = ap_spell(sp)
        if not (inst or per):
            continue
        name, star = omod_name("mod_Legendary_Weapon4_Conductors")
        team = any(is_ap(e["EFID_MGEF_EDID"]) for e in spel.get("Legendary_Weapon_ConductorsTeamRestoreSpell", []))
        on_crit.append({"key": "conductors", "name": name or "Conductor's", "star": star or 4, "kind": "weapon legendary",
                        "instant": tidy(inst), "perSec": tidy(per), "secs": tidy(secs), "total": tidy(inst + per * secs),
                        "team": team, "src": {"type": "PERK+SPEL", "edid": f"Legendary_Weapon_ConductorsPlayerPerk / {sp}"}})
        break
    if not on_crit:
        warnings.append("Conductor's not found")

    # Inertial + Slug Buster (actor value LGND_APOnKill from the weapon mod)
    if "LegendaryAPViaKillPerk" in perks_found:
        _, sp = perks_found["LegendaryAPViaKillPerk"][0]
        _, _, _, maga = ap_spell(sp)
        for edid, key, kind in (("mod_Legendary_Weapon2_APViaKill", "inertial", "weapon legendary"),
                                ("mod_Custom_SlugBuster", "slugBuster", "unique weapon")):
            v = omod_av(edid, maga or "LGND_APOnKill")
            if not v:
                warnings.append(f"{edid}: no {maga or 'LGND_APOnKill'}")
                continue
            name, star = omod_name(edid)
            on_kill.append({"key": key, "name": name, "star": star if kind == "weapon legendary" else 0, "kind": kind,
                            "ap": tidy(v), "src": {"type": "OMOD+PERK", "edid": f"{edid} / LegendaryAPViaKillPerk"}})
    else:
        warnings.append("Inertial / Slug Buster perk (LegendaryAPViaKillPerk) not found")

    # food that adds the AP-on-kill perk
    if "APReplenishOnKillFood_Perk" in perks_found:
        _, sp = perks_found["APReplenishOnKillFood_Perk"][0]
        inst, _, _, _ = ap_spell(sp)
        add_mgef = {e for e, x in mgef.items() if x.get("PerkToApply") == "APReplenishOnKillFood_Perk"}
        for a, effs in alchfx.items():
            hit = [e for e in effs if e["MGEF_EDID"] in add_mgef]
            if not hit or DEV.match(a):
                continue
            mins = num(hit[0]["EFIT_Duration"]) / 60
            on_kill.append({"key": "food_" + a, "name": alch.get(a, {}).get("FULL") or a, "star": 0, "kind": "food",
                            "ap": tidy(inst), "minutes": tidy(mins),
                            "src": {"type": "ALCH+PERK", "edid": f"{a} / APReplenishOnKillFood_Perk"}})
    else:
        warnings.append("AP-on-kill food perk not found")

    grs = (apc.get("refills") or {}).get("grimReaper")
    grim = {"name": "Grim Reaper's Sprint", "special": "Luck", "points": grs["points"], "src": grs.get("src")} if grs else None
    if not grim:
        warnings.append("Grim Reaper's Sprint missing from ap_calculator.json")

    # --- AP cost changes -------------------------------------------------------------------
    cost = {}
    vo = next((p for p in props.get("mod_Legendary_Weapon3_VATSCostAP", []) if p["PropertyName"] == "AttackActionPointCost"), None)
    if vo:
        name, star = omod_name("mod_Legendary_Weapon3_VATSCostAP")
        cost["vatsOptimized"] = {"name": name, "star": star, "mult": tidy(1 + num(vo["Value1"])),
                                 "src": {"type": "OMOD", "edid": "mod_Legendary_Weapon3_VATSCostAP"}}
    else:
        warnings.append("V.A.T.S. Optimized cost change not found")

    vats_rows = [r for r in perkep if r["EntryPoint"] == "Mod VATS Attack Action Points"]
    sc = {}
    for r in vats_rows:
        if r["PERK_EDID"] == "Legendary_PowerArmor_ScannersPerk":
            m = re.search(r"WornApparelHasKeywordCount\([^)]*\)\s+\d+\s+([\d.]+)", r.get("Conditions", ""))
            if m:
                sc[int(float(m.group(1)))] = tidy(num(r["Value"]))
    if sc:
        name, star = omod_name("mod_Legendary_PowerArmor4_Scanners")
        cost["scanners"] = {"name": name, "star": star, "pieces": [1] + [sc.get(i, sc[max(k for k in sc if k <= i)] if any(k <= i for k in sc) else 1) for i in range(1, 7)],
                            "src": {"type": "PERK", "edid": "Legendary_PowerArmor_ScannersPerk"}}
    else:
        warnings.append("Scanner's not found")

    cb = [r for r in vats_rows if r["PERK_EDID"] == "Legendary_Weapon_ComboBreakerPerk"]
    if cb:
        name, star = omod_name("mod_Legendary_Weapon4_Melee_ComboBreaker")
        cost["comboBreaker"] = {"name": name, "star": star,
                                "chance": tidy(glob.get("Legendary_ComboBreaker_ChanceToNotUseAPDefault", 0)),
                                "chanceAuto": tidy(glob.get("Legendary_ComboBreaker_ChanceToNotUseAPAuto", 0)),
                                "src": {"type": "PERK+GLOB", "edid": "Legendary_Weapon_ComboBreakerPerk"}}
    bs = {}
    for r in vats_rows:
        m = re.match(r"LGN_BloodSacrifice_Perk0(\d)$", r["PERK_EDID"])
        if m:
            bs[int(m.group(1))] = tidy(num(r["Value"]))
    if bs:
        cost["bloodSacrifice"] = {"name": "Blood Sacrifice!", "ranks": [bs[k] for k in sorted(bs)],
                                  "src": {"type": "PERK", "edid": "LGN_BloodSacrifice_Perk01-04"}}
    jf = next((r for r in vats_rows if r["PERK_EDID"] == "SURV_Disease_JellyFingers_Perk"), None)
    if jf:
        cost["jellyFingers"] = {"name": "Jelly Fingers", "mult": tidy(num(jf["Value"])),
                                "src": {"type": "PERK", "edid": "SURV_Disease_JellyFingers_Perk"}}
    seen = {"Legendary_PowerArmor_ScannersPerk", "Legendary_Weapon_ComboBreakerPerk", "SURV_Disease_JellyFingers_Perk",
            "Legendary_Weapon_AccuracyNotInCombat", "LegendaryCommonWeaponPerkBACKUP", "RTSV_Stormslasher_StormwalkerPerk",
            "Burn_Bounty_Jazz_APCostUp"}
    for r in vats_rows:
        p = r["PERK_EDID"]
        if p not in seen and not p.startswith("LGN_BloodSacrifice_Perk") and not DEV.match(p):
            warnings.append(f"NEW V.A.T.S. AP cost perk {p} - add it to build_ap_sustain_calculator_json.py")
            seen.add(p)

    # --- AP refresh while shooting (exe settings) ------------------------------------------
    regen = {}
    ep = os.path.join(DIST, "exe_settings.json")
    if not os.path.exists(ep):
        ep = os.path.join(ROOT, "dist", "exe_settings.json")
    try:
        es = {x["name"]: x for x in json.load(open(ep, encoding="utf-8"))["settings"]}
        sources["exe_settings"] = os.path.relpath(ep, ROOT).replace("\\", "/")
        for k, name in (("pause", "fDamagedAPRegenDelay"), ("combatMult", "fCombatActionPointsRegenRateMult")):
            x = es.get(name)
            if not x:
                warnings.append(f"exe setting {name} missing")
                continue
            v = num(x.get("esm_value"), None) if x.get("in_esm") else None
            regen[k] = tidy(v if v is not None else x["exe_default"])
            regen[k + "Src"] = name
    except (OSError, KeyError, ValueError) as e:
        warnings.append(f"exe_settings.json not read ({e}) - AP refresh pause / combat rate left out")

    # --- weapons -----------------------------------------------------------------------------
    weapons, names = [], set()
    for w in vcc.get("crit", {}).get("weapons", []):
        r = weap.get(w["e"])
        if not r or w["n"] in names:
            continue
        c = num(r.get("DNAM_ActionPointCost"))
        if c <= 0:
            continue
        names.add(w["n"])
        weapons.append({"n": w["n"], "e": w["e"], "cls": w.get("cls", ""), "ap": tidy(c),
                        "autoMelee": "WeaponTypeAutomaticMelee" in (w.get("tags") or [])})
    weapons.sort(key=lambda x: x["n"].lower())
    if not weapons:
        warnings.append("no weapons with an AP cost")

    out = {
        "version": 1,
        "generated": datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat(),
        "channel": CHANNEL,
        "sources": sources,
        "pages": {"ap": "/bnb/specials-stats/ap-regen/ap-refresh-calculator/",
                  "vats": "/bnb/specials-stats/vats-crits/vats-crit-luck-calculator/"},
        "onCrit": on_crit,
        "onKill": on_kill,
        "grimReaper": grim,
        "cost": cost,
        "regen": regen,
        "weapons": weapons,
        "warnings": warnings,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(f"wrote {os.path.relpath(OUT, ROOT)}: crit {[x['name'] for x in on_crit]}, kill {[x['name'] for x in on_kill]}, "
          f"cost {list(cost)}, weapons {len(weapons)}, warnings={warnings}")


if __name__ == "__main__":
    main()
