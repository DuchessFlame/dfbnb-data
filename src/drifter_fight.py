"""How The Drifter fights - one set of facts for the Drifter Guide and Drifter Boss Stats.

Everything the exports carry is read per build. The CONST block holds what no
export carries; it was read from the PTS game files on 27 Dec 2026 (combat
script DrifterCombatantScript.pex, AVIF, EXPL, PROJ, ENCH, CNDF) and needs a
re-check when the PTS changes him.
"""
VARIANTS = {"Hard": "HIDE_LvlDrifter_Combatant_Hard", "Marked": "HIDE_LvlDrifter_Combatant_Marked"}
WATCHER = "HIDE_LvlDrifter_Watcher"
CONST = {
    "killMax": 10,                    # AVIF DrifterKillstreakAV maximum
    "weaponSwap": [25, 40],           # script WeaponSwapMinTime / MaxTime, seconds
    "introSeconds": 30,               # HIDEDrifterScript intro beats 20 + 5 + 5
    # WEAP HIDE_crDrifterM79 -> PROJ HIDE_crProjectileGrenadeLauncher_Drifter -> EXPL
    # HIDE_crExplosionGrenade_Crackler: his launcher fires Crackler blasts.
    "blastCurve": "CT_Creatures_Damage_Universal_Tier45",
    "blastWeapons": ["HIDE_crDrifterM79", "HIDE_crDrifterGrenade_Crackler"],
    # ENCH ench_crGrenade_Crackler (the burn is skipped while you wear something
    # with SURV_DiseasePrevention_Inhalation).
    "burnCurve": "CT_Creatures_Damage_Universal_Tier20", "burnSeconds": 10,
    "drLoss": 400, "accuracyLoss": 50, "debuffSeconds": 15,
}


def _f(v, d=0.0):
    try:
        return float(str(v).split("=")[-1])
    except (TypeError, ValueError):
        return d


def facts(rows, globs):
    """rows(pattern) -> list of dicts from the newest export; globs: EDID -> value."""
    out = dict(CONST)
    props = {}
    for r in rows("NPCSP_Export_*_ScriptProps.tsv"):
        if r.get("NPCEDID") in VARIANTS.values():
            props[(r["NPCEDID"], r["Property"])] = r.get("Value")
    dflt = {r["Property"]: r["Default"] for r in rows("NPCSP_Export_*_ScriptDefaults.tsv")
            if r.get("Script") == "Drifter:DrifterCombatantScript"}
    on = lambda k, p: str(props.get((VARIANTS[k], p), dflt.get(p, ""))).lower() in ("1", "true")
    out["phase2"] = {k: on(k, "EnablePhase2") for k in VARIANTS}
    out["killStreak"] = {k: on(k, "EnableKillStreak") for k in VARIANTS}
    out["killDecay"] = _f(dflt.get("KillStreakDecayTimer"), 30)
    perks = {}
    for r in rows("NPCSP_Export_*_Perks.tsv"):
        for k, e in VARIANTS.items():
            if r.get("NPCEDID") == e:
                perks.setdefault(k, set()).add(r.get("PerkEDID"))
    has = lambda p: {k: p in perks.get(k, ()) for k in VARIANTS}
    out["lastLaugh"] = has("LastLaugh01")
    out["immune"] = [n for n, p in (("poison", "ImmuneToPoison"), ("radiation", "ImmuneToRadiation")) if all(has(p).values())]
    out["noStagger"] = all(has("HIDE_AbDrifter_NoStaggerPerk").values())
    out["killBonus"] = next((round(_f(r.get("EPFD_Float")) * 100) for r in rows("PERK_Export_*.tsv")
                             if r.get("PERK_EDID") == "DrifterAbilityPerk" and r.get("EPFD_Float")), None)
    names = {"AbPerkFortifyMoveSpeedEffect": "move", "AbPerkFortifyMeleeSpeedEffect": "melee",
             "AbPerkFortifyReloadSpeedMult": "reload", "abFortifyDamageAll": "damage"}
    out["enrage"] = {names[r["EFID_MGEF_EDID"]]: round(_f(r["EFIT_Magnitude"]) * 100) for r in rows("SPEL_Export_*_EFFECTS.tsv")
                     if r.get("SPEL_EDID") == "HIDE_AbDrifter_EnrageSpell" and r.get("EFID_MGEF_EDID") in names}
    g = globs.get("HIDE_Drifter_EnragedMagnitude")
    out["enrageBlast"] = int(g) if g is not None else None
    t = globs.get("HIDE_Drifter_EncounterTimer")
    out["fightSeconds"] = int(t) if t is not None else None
    parts = {r["BPTN_PartName"]: r for r in rows("BPTD_Export_*.tsv") if r.get("BPTD_EDID") == "HIDE_Drifter_BodyPartData"}
    if "NOMAD System" in parts:
        out["nomad"] = {"pct": _f(parts["NOMAD System"]["HealthPercent"]), "vats": _f(parts["NOMAD System"]["ToHitChance"]),
                        "torsoVats": _f((parts.get("Torso") or {}).get("ToHitChance"))}
    if "Head" in parts:
        out["headMult"] = _f(parts["Head"]["DamageMult"], 1)
    return out
