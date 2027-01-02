#!/usr/bin/env python3
"""
build_build_menu_items_json.py - every CAMP Build Menu object that no other CAMP
builder covers, for the Services / Water / Producers pages (Oct 2026), and the
whole Resources > Food tab for the Food page (Dec 2026, food_items()).

Walks the game's own Build Menu (workshop.json via WORKSHOP_Export) for the
sections in SECTIONS, expands each recipe to the objects it places (a recipe's
CNAM is the object itself, or a workshop_LL_* list of variants - one item per
variant), and keeps every object that is NOT already an item in another CAMP
dist JSON, in workshop_producers.json, or in a data/camp/*.json "excluded"
table. So a Decontamination Shower or a Water Purifier gets a full expand the
moment it is in the menu, and an item that later gets its own builder drops
out of here on its own. Nothing is typed.

Per item, all from the exports (camp-item-expands skill):
  name / description / image   ENTM (the variant's Atom Shop entitlement, from
                               the list entry's HasEntitlement condition or the
                               recipe's COBJ2 condition), else the object FULL,
                               else the recipe's CNAM_FULL. Image: art the site
                               already hosts (reusable_images), else the ETDI
                               stem under camp-items/<page>/.
  How to Obtain                build_camp_items_json.resolve_obtain + the
                               9-route builder, plan from COBJ GNAM -> BOOK.
  Output & Effects             - produces items: RESO whose actor value is one
                                 of the CONT's *ResourceAV properties -> produce
                                 LVLI via rng76 + the NAM4 interval GLOB;
                               - dispenses items: a script LVLI property
                                 (ATX_NukaMysteryMachine::pColaDispensed) via
                                 rng76, with RequiredCaps and the cooldown
                                 spell's duration;
                               - a spell on use (DrinkingSpell / DeconArchSpell
                                 script properties) -> SPEL effects;
                               - PlayerRechargerKeyword -> recharges the core
                                 type in its own name.
  Technical                    crafting from COBJ FVPA; Build Limit per Camp /
                               Workshop from the WorkshopCount GLOBs that
                               reference the recipe; Power Required (PowerRequired
                               property or a WorkshopCanBePowered keyword);
                               Flamingo Units (WorkshopBudgetObjectMultiplier).
  Page                         camp_build_menu.annotate(items, "build-menu").

Output: dist/build_menu_items.json  (--pts: dist/pts/, reads tsv/pts/)

  python src/build_build_menu_items_json.py
  python src/build_build_menu_items_json.py --pts
"""
import argparse
import collections
import csv
import datetime
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)

# Scoreboard items also sold in the Atomic Shop (data/camp/build_menu_items.json).
try:
    with open(os.path.join(REPO, "data", "camp", "build_menu_items.json"), encoding="utf-8") as _f:
        ATOM_SHOP_RELEASES = {k: v for k, v in json.load(_f).get("atom_shop_releases", {}).items()
                              if not k.startswith("_")}
except FileNotFoundError:
    ATOM_SHOP_RELEASES = {}
ATX_SHOP_LINE = "Can be purchased with certain bundles from the Atom Shop."
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import tsv_source                         # noqa: E402
import camp_build_menu                    # noqa: E402
import camp_budget                        # noqa: E402
import buff_effects                       # noqa: E402
import build_camp_items_json as C         # noqa: E402  shared CAMP helpers

csv.field_size_limit(10 ** 9)

# Build Menu sections this builder fills (sub-category keyword suffix -> page).
SECTIONS = {
    "Utility_Services":    "services",
    "Resources_Water":     "water",
    "Resources_Producers": "producers",
}
# Resources > Food is built by food_items() below: one row per recipe (all of
# it, nothing skipped as "covered"), with the plant's grow-back time and the
# boosts that work on it (src/harvest_boosts.py).
FOOD_SECTION = "Resources_Food"
# Every CAMP dist JSON whose items are already covered by another builder.
COVERED_FILES = ("buff-stations.json", "resource_producers.json", "collectrons.json",
                 "workshop_producers.json", "weather_stations.json", "repair-bots.json",
                 "allies.json", "pets.json", "cryos.json", "fridges.json", "dispensers.json")
OUT_NAME = "build_menu_items.json"
# "How to Unlock" guide pages (Dec 2026): Build Menu section -> page key.
# unlock_items() sorts every object there into base game / skin / own item.
UNLOCK_SECTIONS = {
    "Power_Generators": "unlock-generators",
    "Resources_Water":  "unlock-water-purifiers",
}
# "HasLearnedRecipe(... [COBJ:x] ...) = 1" in a list entry or a recipe condition,
# and the same for "only in a Shelter".
LEARN_LVLI = re.compile(r"HasLearnedRecipe\(.*?\[COBJ:([0-9A-Fa-f]{8})\].*?\)\s*\S+\s+1\.0")
LEARN_COBJ = re.compile(r"\|1\.0+\|HasLearnedRecipe\|[^;]*?\[COBJ:([0-9A-Fa-f]{8})\]")
SHELTER_LVLI = re.compile(r"HasKeyword\(.*?Keyword_ShelterWorkshop.*?\)\s*\S+\s+1\.0")
SHELTER_COBJ = re.compile(r"\|1\.0+\|HasKeyword\|[^;]*?Keyword_ShelterWorkshop")
IMG_BASE = "/wp-content/uploads/guide-images/camp-items/{}"
DEAD = re.compile(r"^(zzz|del_|cut_|test|qa_|debug)|duplicate\d*$|_takenfromatx$", re.I)
FID_RE = re.compile(r"\b([0-9A-Fa-f]{8})\b")
COND_ENTM = re.compile(r"\[ENTM:([0-9A-Fa-f]{8})\]")
COND_CNDF = re.compile(r"\[CNDF:([0-9A-Fa-f]{8})\]")


def fid(v):
    m = FID_RE.search(v or "")
    return m.group(1).upper() if m else ""


def rows(path):
    if not path:
        return
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        yield from csv.DictReader(f, delimiter="\t")


def newest(pattern, ch, **kw):
    return tsv_source.newest(pattern, channel=ch, required=False, **kw)


# ---------------------------------------------------------------- load
class Data:
    def __init__(self, ch):
        self.ch = ch
        self.tsv = os.path.join(REPO, "tsv", "pts") if ch == "pts" else os.path.join(REPO, "tsv")
        menu_path = newest("WORKSHOP_Export_*.json", ch) or tsv_source.newest("WORKSHOP_Export_*.json")
        self.menu = json.load(open(menu_path, encoding="utf-8"))
        self.cobj = {fid(r["COBJ_FormID"]): r for r in rows(newest("COBJ_Export_*.tsv", ch))}
        cndf = collections.defaultdict(set)
        for r in rows(newest("CNDF_Export_*.tsv", ch)):
            for k, v in r.items():
                if k and k.startswith("Cond") and v:
                    cndf[fid(r.get("FormID"))] |= {e.upper() for e in COND_ENTM.findall(v)}

        def entms(text):
            out = [e.upper() for e in COND_ENTM.findall(text or "")]
            for c in COND_CNDF.findall(text or ""):
                out += sorted(cndf.get(c.upper(), ()))
            return out
        self.cobj_entm = collections.defaultdict(list)
        self.learn_how, self.cobj_learn = {}, {}
        self.entry_learn, self.shelter_only = collections.defaultdict(list), set()
        for r in rows(newest("COBJ2_Export_*.tsv", ch)):
            cf, cond = fid(r.get("COBJ_FormID")), r.get("Conditions") or ""
            self.cobj_entm[cf] += entms(cond)
            self.learn_how[cf] = (r.get("LRNM_LearnMethod") or "").strip()
            self.cobj_learn[cf] = [x.upper() for x in LEARN_COBJ.findall(cond)]
            if SHELTER_COBJ.search(cond):
                self.shelter_only.add(cf)
        self.kids = collections.defaultdict(list)
        self.entry_entm = collections.defaultdict(list)
        for r in rows(newest("LVLI_Export_*_LVLI_Entries.tsv", ch)):
            c = fid(r.get("LVLO_Reference"))
            if not c:
                continue
            self.kids[fid(r.get("LVLI_FormID"))].append(c)
            for k, v in r.items():
                if k and k.startswith("Cond") and v and ("ENTM:" in v or "CNDF:" in v):
                    self.entry_entm[c] += entms(v)
                if k and k.startswith("Cond") and v and "HasLearnedRecipe" in v:
                    self.entry_learn[c] += [x.upper() for x in LEARN_LVLI.findall(v)]
                if k and k.startswith("Cond") and v and SHELTER_LVLI.search(v):
                    self.shelter_only.add(c)
        self.entm = {fid(r["FormID"]): r for r in rows(newest("ENTM_Export_*.tsv", ch))}
        # placed objects: FormID -> (sig, row) with a uniform view
        self.obj = {}
        for pat, sig, fk, ek, nk, kwfmt in (
                ("ACTI_Export_*_ACTI.tsv", "ACTI", "ACTI_FormID", "ACTI_EDID", "ACTI_FULL", "KW_{}"),
                ("FURN_Export_*_FURN.tsv", "FURN", "FURN_FormID", "FURN_EDID", "FURN_FULL", "KW_{}"),
                ("CONT_Export_*.tsv", "CONT", "FormID", "EDID", "FULL", "KW{}"),
                ("MISC_Export_*.tsv", "MISC", "FormID", "EDID", "FULL", None)):
            for r in rows(newest(pat, ch, exclude=["Sally", "_Refs"])):
                f = fid(r.get(fk))
                if not f:
                    continue
                kws = [r.get(kwfmt.format(i)) or "" for i in range(1, 12)] if kwfmt else []
                props = {}
                for i in range(1, 7):
                    av = (r.get(f"Prop_{i}_AV") or "").strip()
                    if av:
                        props[av] = C.safe_float(r.get(f"Prop_{i}_Val") or "")
                self.obj[f] = {"sig": sig, "edid": (r.get(ek) or "").strip(),
                               "full": (r.get(nk) or "").strip(), "kw": " ".join(kws),
                               "props": props, "vmad": r.get("VMAD_Scripts") or "",
                               "premium": "premium" in (r.get("XALG_Flags") or "").lower()}
        self.book = {fid(r["FormID"]): r for r in rows(newest("BOOK_Export_*.tsv", ch, exclude=["_Locations"]))}
        # Filled cells only: GLOB is thousands of Ref columns wide, and the blank
        # ones alone took 1.5 GB.
        glob_rows = [{k: v for k, v in r.items() if v or k == "EDID"}
                     for r in rows(newest("GLOB_Export_*.tsv", ch))]
        self.glob_rows = glob_rows
        self.glob_index = C.build_index(glob_rows, "FormID")
        # Magic effects: description (<mag>), flags (bit 2 = detrimental) and
        # the resist actor value, for the "spell on use" rows (decon shower).
        self.mgef = {fid(r.get("MGEF_FormID")): r
                     for r in rows(newest("MGEF_Export_*.tsv", ch, exclude=["_Explosions"]))}
        self.avif_full = {(r.get("EDID") or "").strip(): C.clean_str(r.get("FULL") or "")
                          for r in rows(newest("AVIF_Export_*.tsv", ch, exclude=["_Refs"]))}
        # CAMP budget cost, pack-ins included (src/camp_budget.py).
        import camp_budget
        self.budget = camp_budget.Budget(ch)
        # WorkshopCount GLOBs -> the recipes they limit (same rule as the buff stations)
        self.limits = collections.defaultdict(list)
        for r in glob_rows:
            e = (r.get("EDID") or "")
            if "workshopcount" not in e.lower() or DEAD.search(e):
                continue
            val = C.safe_float(r.get("FLTV") or "")
            if val is None:
                continue
            for k, v in r.items():
                parts = (v or "").split(":")
                if k and k.lower().startswith("ref") and len(parts) >= 3 and parts[2] == "COBJ":
                    self.limits[parts[0].upper()].append((e, int(val)))
        # RESO by actor value, for collectors
        self.reso_by_av = collections.defaultdict(list)
        for r in rows(newest("RESO_Export_*.tsv", ch)):
            av = C.extract_avif_edid(C.clean_str(r.get("NAM1_ActorValue") or ""))
            if av and not C.starts_cut(r.get("EDID") or ""):
                self.reso_by_av[av.upper()].append(r)
        # SPEL effects
        self.spel = collections.defaultdict(list)
        for r in rows(newest("SPEL_Export_*_EFFECTS.tsv", ch)):
            self.spel[fid(r.get("SPEL_FormID"))].append(r)
        # covered / excluded FormIDs
        dist = os.path.join(REPO, "dist", "pts") if ch == "pts" else os.path.join(REPO, "dist")
        self.dist = dist
        self.covered = set()
        for name in COVERED_FILES:
            p = os.path.join(dist, name)
            if not os.path.exists(p):
                p = os.path.join(REPO, "dist", name)
            try:
                items = json.load(open(p, encoding="utf-8")).get("items") or []
            except Exception:
                continue
            for it in items:
                for k, v in it.items():
                    if (k == "formId" or k.endswith("FormId")) and v:
                        self.covered.add(str(v).upper()[-8:])
        for p in glob.glob(os.path.join(REPO, "data", "camp", "*.json")):
            try:
                self.covered |= {str(k).upper() for k in (json.load(open(p, encoding="utf-8")).get("excluded") or {})}
            except Exception:
                pass
        self.rng = None

    def resolver(self):
        if self.rng is None:
            from rng76 import Rng76Data
            self.rng = Rng76Data.from_tsv_root(self.tsv).resolver
        return self.rng


# ---------------------------------------------------------------- output
def _fmt_secs(s):
    s = int(round(s))
    if s >= 3600 and s % 3600 == 0:
        return f"{s // 3600} hour{'s' if s // 3600 != 1 else ''}"
    if s >= 3600 and s % 60 == 0:
        h, m = divmod(s // 60, 60)
        return f"{h} hour{'s' if h != 1 else ''} {m} min"
    if s >= 60:
        m = s / 60
        return f"{m:g} min"
    return f"{s}s"


_ROBOT = re.compile(r"RobotFaction.*?=\s*1\.0", re.I)


def _who(cond):
    """Who a spell effect applies to, from its conditions: robots only, not
    robots, players only. Empty when it applies to everyone."""
    m = re.search(r"GetInFaction\(RobotFaction[^)]*\)\s*=\s*([01])", cond)
    if m:
        return " (robots only)" if m.group(1) == "1" else " (not robots)"
    if re.search(r"GetIsPlayer\([^)]*\)\s*=\s*1", cond):
        return " (players only)"
    return ""


def spell_rows(D, spel_fid):
    """One labelled row per effect of a spell cast on use (the game's own MGEF
    names and magnitudes). Hunger / thirst show the meter seconds and minutes."""
    out = []
    for r in D.spel.get(spel_fid, []):
        mgef = (r.get("EFID_MGEF_EDID") or "")
        name = (r.get("EFID_MGEF_FULL") or "").strip()
        mag = C.safe_float(r.get("EFIT_Magnitude") or "") or 0.0
        dur = C.safe_float(r.get("EFIT_Duration") or "") or 0.0
        robots = bool(_ROBOT.search(r.get("Conditions") or ""))
        who = _who(r.get("Conditions") or "")
        m = D.mgef.get(fid(r.get("EFID_MGEF_FormID")), {})
        desc = C.clean_str(m.get("DNAM_MagicItemDescription") or "")
        flags = m.get("DATA_Flags") or ""
        resist = re.search(r'"([^"]+)"', m.get("ResistValue") or "")
        label = re.sub(r"\s*(Effect)?(DUPLICATE\d*)?$", "", name).strip() or name
        if mgef.startswith("SURV_Drink_Effect"):
            out.append(f"Quenches Thirst: {mag:g} ({_fmt_secs(mag)})")
        elif mgef.startswith("SURV_Food_Effect"):
            out.append(f"Satisfies Hunger: {mag:g} ({_fmt_secs(mag)})")
        elif "DiseaseVector" in mgef:
            out.append(f"Disease Chance: {mag:g}%")
        elif mgef.startswith("RestoreHealth"):
            total = mag * dur if dur > 1 else mag
            out.append(f"Restores Health: {total:g}" + (f" over {_fmt_secs(dur)}" if dur > 1 else ""))
        elif name and not name.startswith(("SURV_", "zzz")):
            # The effect's own in-game description with the magnitude filled
            # in ("Remove <mag> points of Radiation."), else a detrimental
            # effect with a resist value is damage of that type, else the
            # figure (or Yes for a no-magnitude effect such as a cure).
            if "<mag>" in desc:
                val = desc.replace("<mag>", f"{mag:g}").replace("<dur>", _fmt_secs(dur)).rstrip(".")
                val = re.sub(r"^(Remove|Restore|Increase|Reduce|Cure)\b", lambda x: x.group(1) + "s", val)
            elif len(flags) > 2 and flags[2] == "1" and resist and mag:
                kind = re.sub(r"\s*Resistance$", "", resist.group(1)).strip()
                val = f"{mag:g} {kind} damage"
            else:
                val = f"{mag:g}" if mag else "Yes"
            if dur > 1 and "<dur>" not in desc:
                val += f" for {_fmt_secs(dur)}"
            out.append(f"{label}{who}: {val}")
    return out


def vmad_props(vmad):
    """'Script::Prop=FID:EDID:SIG##...' -> {Prop: (fid, edid, sig) or raw value}"""
    out = {}
    for part in (vmad or "").split("##"):
        if "::" not in part or "=" not in part:
            continue
        key, val = part.split("::", 1)[1].split("=", 1)
        bits = val.split(":")
        out[key.strip()] = (bits[0].upper(), bits[1], bits[2]) if len(bits) >= 3 else val.strip()
    return out


def output_for(D, o, name):
    """-> (outputInfo, outputRows, production, outputNotes)"""
    info, out_rows, production, notes = "", [], None, []
    props = vmad_props(o["vmad"])
    # dispensers (mystery machines, vending machines)
    lv = props.get("pColaDispensed")
    if isinstance(lv, tuple):
        drops = C.consolidate_drops(C.resolve_drops_via_rng76(D.resolver(), lv[0]))
        production = {"intervalHours": None, "intervalDisplay": "", "resourceName": "",
                      "resourceEdid": "", "drops": drops, "modes": [
                          {"name": "Default", "resoFormId": "", "lvliFormId": lv[0],
                           "resourceName": "", "drops": drops}]}
        cost = props.get("RequiredCaps")
        if cost and not isinstance(cost, tuple):
            out_rows.append(f"Cost per Use: {C._thousands(cost)} Caps")
        cd = props.get("CooldownSpell")
        if isinstance(cd, tuple):
            durs = [C.safe_float(r.get("EFIT_Duration") or "") or 0 for r in D.spel.get(cd[0], [])]
            if durs and max(durs) > 0:
                out_rows.append(f"Cooldown: {_fmt_secs(max(durs))}")
                if isinstance(props.get("CooldownKeyword"), tuple):
                    # the cooldown sits on the player, shared by every machine using this spell
                    note = buff_effects.player_cooldown_note(
                        C.clean_str(D.spel[cd[0]][0].get("SPEL_FULL") or ""), max(durs))
                    if note:
                        notes.append(note)
        info = "Pay to dispense one random item from the list below."
    # collectors / purifiers: RESO whose actor value is one of the CONT's
    # properties (Water, DirtyWater, ResourceAV_*). The property value is how
    # many the object makes per collection.
    if production is None and o["sig"] == "CONT":
        resos = [(av, r) for av in o["props"] for r in D.reso_by_av.get(av.upper(), [])]
        if resos:
            av, r = resos[0]
            amount = o["props"].get(av)
            if amount:
                out_rows.append(f"Amount per Collection: {amount:g}")
            lvli = C.extract_lvli_formid(C.clean_str(r.get("NAM2_Produce") or ""))
            drops = C.consolidate_drops(C.resolve_drops_via_rng76(D.resolver(), lvli)) if lvli else []
            hours, disp = None, ""
            g = C.extract_glob_formid(C.clean_str(r.get("NAM4_Interval") or ""))
            if g:
                hours = C.glob_fltv(D.glob_index, g)
                disp = C.interval_display(hours) if hours is not None else ""
            production = {"intervalHours": hours, "intervalDisplay": disp,
                          "resourceName": C.resource_name_for_reso(r) if hasattr(C, "resource_name_for_reso") else "",
                          "resourceEdid": "", "drops": drops,
                          "modes": [{"name": "Default", "resoFormId": fid(r.get("FormID")),
                                     "lvliFormId": lvli or "", "resourceName": "", "drops": drops}]}
    # a spell on use: drinking water, decontamination
    bucket = ""
    for key in ("DrinkingSpell", "DeconArchSpell"):
        sp = props.get(key)
        if isinstance(sp, tuple):
            out_rows += spell_rows(D, sp[0])
            if key == "DrinkingSpell":
                bucket = "Drinking Water"   # you drink straight from it
    if "playerrechargerkeyword" in o["kw"].lower():
        core = "Plasma Cores" if "plasma" in (name + o["edid"]).lower() else "Fusion Cores"
        info = f"Recharges {core} placed in it while it is powered."
        # Recharger stash groups (DFOB WorkshopStashActivatorGroupTypeRecharger
        # -> FLST of GLOBs): the group GLOB for this core type is how many cores
        # it holds; the ChargeRate GLOB (DFOB ...RechargerChargeRate_DO) is the
        # charge added per minute, in percent (1 = 1% a minute, 100 minutes
        # from empty to full, which matches players' timings).
        word = core[:-1].replace(" ", "").lower()          # fusioncore / plasmacore
        hold = rate = None
        for g in D.glob_rows:
            refs = " ".join(v or "" for k, v in g.items() if k and k.lower().startswith("ref"))
            e = (g.get("EDID") or "")
            if "WorkshopStashActivatorGroupType_Recharger:FLST" in refs and e.lower().endswith(word):
                hold = C.safe_float(g.get("FLTV") or "")
            if "WorkshopStashActivatorGroupRechargerChargeRate_DO:DFOB" in refs:
                rate = C.safe_float(g.get("FLTV") or "")
        if hold:
            out_rows.append(f"Holds: {hold:g} {core}")
        if rate:
            full = 100 / rate
            out_rows.append(f"Charge Rate: {rate:g}% per minute")
            out_rows.append(f"Empty to Full: {_fmt_secs(full * 60)}")
    return info, out_rows, production, notes, bucket


# ---------------------------------------------------------------- items
def build_info(D, recipe, o, obj_fid=""):
    camp = work = None
    for e, val in D.limits.get(recipe, []):
        if re.search(r"_camp$", e, re.I):
            camp = val
        else:
            work = val
    lims = D.limits.get(recipe, [])
    if camp is None and work is not None and len(lims) == 1:
        camp = work
    p = o["props"]
    # Power: the PowerRequired property is the power units it draws. A
    # powerable object with no figure still needs power, so it says Yes.
    pw = p.get("PowerRequired")
    if pw:
        power = f"{pw:g}"
    elif "workshopcanbepowered" in o["kw"].lower():
        power = "Yes"
    else:
        power = "No"
    flam = D.budget.cost(obj_fid, p)
    return ("Build Limit per Camp: {}\nBuild Limit per Workshop: {}\nPower Required: {}\n"
            "Flamingo Units: {}").format(
        camp if camp is not None else "—", work if work is not None else "—",
        power, camp_budget.fmt(flam))


def leaves(D, f, seen):
    if f in seen:
        return []
    seen.add(f)
    if f in D.kids:
        out = []
        for c in D.kids[f]:
            out += leaves(D, c, seen)
        return out
    return [f]


def make_item(D, page, recipe, obj_fid, entm_fid):
    o = D.obj.get(obj_fid) or {"sig": "", "edid": "", "full": "", "kw": "", "props": {},
                              "vmad": "", "premium": False}
    cobj = D.cobj.get(recipe, {})
    e = D.entm.get(entm_fid) if entm_fid else None
    name = (C.clean_str((e or {}).get("FULL") or "") or o["full"]
            or C.clean_str(cobj.get("CNAM_FULL") or ""))
    if not name:
        return None
    entm_edid = C.clean_str((e or {}).get("EDID") or "") or o["edid"]
    gnam = fid(cobj.get("GNAM_FormID"))
    book = C.parse_book_for_plan(D.book.get(gnam), D.glob_index)
    obtain = C.resolve_obtain(entm_edid if e else (o["edid"] if o["premium"] else ""), book)
    if not e and not o["premium"] and book.get("planName"):
        obtain["display"] = "Craftable at a C.A.M.P. after learning {}.".format(book["planName"])
    # Server folder per page: Producers + Water -> resource-generators, Services ->
    # utility-services (Kat's FileZilla folders, 17 Dec 2026).
    folder = {"producers": "resource-generators", "water": "resource-generators",
              "services": "utility-services", "unlock-generators": "generators",
              "unlock-water-purifiers": "water"}.get(page, page)
    # Mystery machines (pay caps, get one random item) have their own page and
    # picture folder (Duchess, 20 Dec 2026). The script property says what one is.
    mystery = isinstance(vmad_props(o["vmad"]).get("pColaDispensed"), tuple)
    if mystery:
        folder = "mystery-machines"
    C.IMAGE_SETS.setdefault("camp-items-" + folder, {
        "base": IMG_BASE.format(folder), "ext": ".avif", "main_from": "etdi"})
    info, out_rows, production, notes, bucket = output_for(D, o, name)
    item = {
        "formId": entm_fid or obj_fid,
        "entmFormId": entm_fid or "",
        "cobjFormId": recipe,
        "edid": entm_edid,
        "displayName": name,
        "description": C.clean_desc((e or {}).get("DESC") or ""),
        "imageUrl": C.image_webp_url(e, "camp-items-" + folder) if e else None,
        "imageCarousel": C.image_carousel_urls(e, "camp-items-" + folder) if e else [],
        "howToObtain": obtain,
        "obtainRoutes": C.build_obtain_routes(obtain, book),
        "tradeable": obtain.get("tradeable"),
        "planName": book.get("planName") or "",
        "craftingRequirements": C.fvpa_to_array(C.effective_fvpa(cobj)) if cobj else [],
        "buildInfo": build_info(D, recipe, o, obj_fid),
        "outputInfo": info,
        "outputRows": out_rows,
        "outputNotes": notes,
        "seasonNumber": C.parse_season_from_edid(entm_edid),
        "status": "live",
        "cutContent": False,
    }
    if o["sig"]:
        item[o["sig"].lower() + "FormId"] = obj_fid
    if mystery:
        item["mysteryMachine"] = True
    if production:
        item["production"] = production
        item["intervalDisplay"] = production.get("intervalDisplay") or ""
    drops = (production or {}).get("drops") or []
    item["bucket"] = bucket or C.classify_producer_bucket(drops, o["edid"], entm_edid, name.replace(" ", ""))
    tech = []
    if e:
        tech += [f"ENTM EDID: {entm_edid}", f"ENTM FormID: {entm_fid}"]
    if o["edid"]:
        tech += [f"{o['sig']} EDID: {o['edid']}", f"{o['sig']} FormID: {obj_fid}"]
    if D.budget.is_pkin(obj_fid):
        tech += [f"PKIN EDID: {D.budget.pkin[obj_fid]['edid']}", f"PKIN FormID: {obj_fid}"]
        tech += [f"Pack-in Piece: {e} ({s}) = {camp_budget.fmt(c)} Flamingo Units"
                 for e, s, c in D.budget.pieces(obj_fid)]
    tech += [f"COBJ EDID: {cobj.get('COBJ_EDID', '')}", f"COBJ FormID: {recipe}"]
    # Atom Shop re-release (Duchess, 21 Dec 2026): a Scoreboard item Bethesda
    # later sold in the Atomic Shop under the same entitlement (AmmoPoints Ammo
    # Converter, 500 Atoms). The sale isn't in any export, so it's kept in
    # data/camp/build_menu_items.json.
    rel = ATOM_SHOP_RELEASES.get(entm_fid or "")
    if rel:
        for r in item["obtainRoutes"]:
            if r.get("route") == "Atom Shop":
                r.update(populated=True, lines=[ATX_SHOP_LINE], tradeable=False, dropRate="N/A")
        tech.append(f"Atom Shop Release: {rel}")
    item["technicalNotes"] = "\n".join(tech)
    return item


# ---------------------------------------------------------------- food
def _minutes(hours):
    m = round(hours * 60, 1)
    return f"{m:g} min"


def food_items(D, recipes):
    """One item per Resources > Food recipe. What it gives, how fast it grows
    back and which boosts work all come from the flora record it places:
      flora -> its resource actor value (AVIF refs) -> RESO -> NAM4 interval GLOB.
    Every crop carries the one "Food" value, so they share a single timer; each
    pot plant has a value (and timer) of its own."""
    import harvest_boosts
    HB = harvest_boosts.Boosts(D.ch, animals=False)
    cat = harvest_boosts.catalogue(HB)["plants"]
    # actor value EDID -> the flora that carry it
    av_flora = collections.defaultdict(set)
    # Read by position: the Ref columns make this one thousands of cells wide.
    with open(newest("AVIF_Export_*.tsv", D.ch, exclude=["_Refs"]), encoding="utf-8", errors="replace") as f:
        ix = next(f).rstrip("\n").split("\t").index("EDID")
        for ln in f:
            c = ln.rstrip("\n").split("\t")
            if len(c) > ix and c[ix].strip().upper() in D.reso_by_av:
                av_flora[c[ix].strip()] |= {v[:8].upper() for v in c if v.endswith(":FLOR")}
    # A crop with several looks is a form list of pack-ins, not a leveled list.
    members = collections.defaultdict(list)
    for r in rows(newest("FLST_Export_*_Entries.tsv", D.ch)):
        members[fid(r["FLST_FormID"])].append(fid(r["Entry_FormID"]))
    learn = {fid(r["COBJ_FormID"]): r.get("LRNM_LearnMethod") or ""
             for r in rows(newest("COBJ2_Export_*.tsv", D.ch))}
    plan_img = {}
    try:
        pm = json.load(open(os.path.join(REPO, "dist", "plan_master.json"), encoding="utf-8"))
        for p in pm.get("items") or []:
            c = ((p.get("cobj") or {}).get("formid") or "").upper()
            if c and p.get("images"):
                plan_img[c] = p["images"][0]
    except OSError:
        pass
    pages = {u["name"]: u["url"] for u in HB.plants()[0] if u.get("url")}
    out = []
    for recipe in recipes:
        cobj = D.cobj.get(recipe, {})
        if not cobj or DEAD.search(cobj.get("COBJ_EDID") or ""):
            continue
        objs = leaves(D, fid(cobj.get("CNAM_FormID")), set())
        objs = [x for of in objs for x in (members.get(of) or [of])]
        flora = []
        for of in objs:
            if D.budget.is_pkin(of):
                for p in D.budget.pkin[of]["pieces"]:
                    if p["sig"] == "FLOR":
                        flora.append(p["base"])
                    elif p["sig"] == "LVLI":       # normal plant or its nuke-zone swap
                        flora += [x for x in leaves(D, p["base"], set()) if x in HB.flora
                                  and not harvest_boosts.NUKED.search(HB.flora[x]["edid"])]
            elif of in HB.flora:
                flora.append(of)
        flora = [f for f in dict.fromkeys(flora) if f in HB.flora]
        if not flora:
            print(f"::warning::[food] {cobj.get('COBJ_EDID')} places no plant - skipped", file=sys.stderr)
            continue
        it = make_item(D, "food", recipe, objs[0], "")
        if not it:
            continue
        name = it["displayName"]
        parts = [p.split(":") for p in (cobj.get("FVPA") or "").split("|") if p]
        if len(parts) == len(it["craftingRequirements"]):
            for c, p in zip(it["craftingRequirements"], parts):
                c["name"] = HB.by_edid.get(p[0]) or c["name"]
        b = [HB.flora_boosts(f) for f in flora]
        picked = b[0]["item_name"] or name
        qtys = sorted({x["qty"] for x in b})
        av = next((a for a in sorted(av_flora) if flora[0] in av_flora[a]), None)
        reso = D.reso_by_av[av.upper()][0] if av else None
        g = C.extract_glob_formid(C.clean_str(reso.get("NAM4_Interval") or "")) if reso else None
        hours = C.glob_fltv(D.glob_index, g) if g else None
        if not hours:
            raise SystemExit(f"[food] no grow-back time found for {name} ({flora[0]}) - nothing written")
        shared = len(av_flora[av]) > 1
        it["formId"] = recipe if shared else fid(reso.get("FormID"))   # pots keep their old id, so ticks survive
        it["intervalDisplay"] = ""
        it["outputInfo"] = ""
        give = f"{qtys[0]}" if len(qtys) == 1 else f"{qtys[0]} or {qtys[-1]}, depending on the size of the plant"
        it["outputRows"] = [f"You Get: {picked}", f"Amount per Harvest: {give}"]
        if shared:
            it["outputRows"] += [f"Grows Back: One crop every {_minutes(hours)}",
                                 f"Per Hour: About {round(1 / hours)}, shared by all your crops"]
            it["outputNotes"] = []      # how the shared timer works is in the page's intro card
        else:
            it["outputRows"] += [f"Grows Back: Every {_minutes(hours)}", f"Per Hour: {1 / hours:g}"]
            it["outputNotes"] = ["This pot has its own timer. It doesn't share one with your crops."]
        it["growBack"] = _minutes(hours)
        # boosts: yes only when they work on every version the recipe places
        works = {"backwoodsman_4": "bwn4", "gamma_tea": "gamma_tea", "turbo_fert": "turbo",
                 "green_thumb": "green_thumb", "tune_up": "green_thumb", "verdant": "verdant"}
        it["harvestBoosts"] = [{"name": c["name"], "type": c["type"], "effect": c["effect"],
                                "works": all(x[works[c["key"]]] for x in b), "stacks": c["stacks"]}
                               for c in cat]
        on = {c["name"] for c in it["harvestBoosts"] if c["works"]}
        adds = sum(n in on for n in ("Backwoodsman 4", "Gamma Green Tea", "Verdant Season"))
        mult = 1
        for k, n in (("green_thumb", "Green Thumb"), ("tune_up", "Sam's Tune-Up")):
            if n in on:
                mult *= int(HB.perk[k]["amount"])
        it["harvestBest"] = {"base": qtys[-1], "total": (qtys[-1] * (1 + sum(
            n in on for n in ("Backwoodsman 4", "Verdant Season"))) + ("Gamma Green Tea" in on)) * mult,
            "adds": adds}
        if "picked up" in learn.get(recipe, ""):
            need = C.clean_str(cobj.get("GNAM_FULL") or "") or picked
            it["obtainRoutes"].insert(0, {"route": "Picking It Up", "populated": True, "lines": [
                f"Unlocks the first time you pick up {need}. There is no plan to learn."],
                "tradeable": None, "dropRate": None})
            it["noPlan"] = True         # so Crafting Requirements doesn't invent a "Plan: Corn"
            it["howToObtain"]["display"] = f"Unlocks the first time you pick up {need}."
        if not it.get("imageUrl"):
            # Pots: their plan picture. Crops: renders named after the item in
            # camp-items/food/ (local: .CAMP Items\\Food).
            it["imageUrl"] = plan_img.get(recipe) or (
                IMG_BASE.format("food") + "/" + re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") + ".avif")
        # A crop you can build in more than one shape: corn.avif, corn-2.avif ...
        # in the order the build menu holds them (src/render_game_model.py renders).
        if len(objs) > 1 and "/camp-items/food/" in it["imageUrl"]:
            it["imageVariants"] = [it["imageUrl"][:-5] + f"-{n}.avif" for n in range(2, len(objs) + 1)]
        url = next((pages[n] for n in (name, name.replace(" Plant", ""), picked,
                                       picked.replace("Wild ", "")) if n in pages), "")
        if url:
            it["guideUrl"], it["guideTitle"], it["guideKind"] = url, f"{name} farming", "guide"
        it["bucket"] = "Crops" if shared else "Pot Plants"
        it["technicalNotes"] += "".join(
            f"\nFLOR EDID: {HB.flora[f]['edid']}\nFLOR FormID: {f}" for f in flora
            if f != objs[0]) + (f"\nRESO EDID: {reso.get('EDID')}\nRESO FormID: {fid(reso.get('FormID'))}")
        out.append(it)
    return out


# ---------------------------------------------------------------- how to unlock
AWARDED = re.compile(r'Awarded on completion of "([^"]+?)\.?"', re.I)


def _plan_name(D, recipe):
    g = fid((D.cobj.get(recipe) or {}).get("GNAM_FormID"))
    return (C.parse_book_for_plan(D.book.get(g), D.glob_index).get("planName") or "") if g in D.book else ""


def _plans_needed(D, recipes):
    """Plan names for the recipes a condition asks for (any ONE is enough).
    A recipe everybody knows from the start (Medium Generator) asks for nothing."""
    names = [_plan_name(D, r) for r in recipes]
    return [] if not all(names) else list(dict.fromkeys(names))


def _set_route(it, label, lines, tradeable=False):
    """Fill one How to Obtain row and clear the generic Atom Shop guess."""
    routes = it["obtainRoutes"]
    r = next((x for x in routes if x["route"] == label), None)
    if r is None:
        r = {"route": label}
        routes.insert(0, r)
    r.update(route=label, populated=True, lines=lines, tradeable=tradeable, dropRate="N/A")


def _challenge_lines(D, chal):
    """A recipe learned from a challenge: what to do, from the CHAL record."""
    rec = {fid(r.get("FormID")): r for r in rows(newest("CHAL_Export_*.tsv", D.ch))}
    r = rec.get(chal)
    if not r:
        return ["Reward for completing a challenge."]

    def say(x):
        what = re.sub(r"^Complete\s+", "", C.clean_str(x.get("FULL") or ""))
        return f"Complete {x.get('TNAM')} {what}"
    out = [f"{say(r)} ({C.clean_str(r.get('ENAM') or '')} {C.clean_str(r.get('CNAM') or '').lower()} challenge)."]
    before = rec.get(fid((re.search(r"\[CHAL:([0-9A-F]{8})\]", r.get("ANAM") or "") or [""])[0]))
    if before:
        out.append(f"Requires: {say(before)} first")
    return out


def _quest_steps(D, name):
    """A reward quest's objectives, in order, as numbered lines."""
    out = []
    for r in rows(newest("QUST2_Export_*_RewardQuests.tsv", D.ch)):
        v = list(r.values())
        if len(v) > 5 and (v[2] or "").strip() == name and v[3] == "Objective" and (v[5] or "").strip():
            out.append(f"{len(out) + 1}. {v[5].strip()}")
    return out


def unlock_items(D, items):
    """The two How to Unlock pages. Every object in UNLOCK_SECTIONS gets
        unlock = {page, kind, skinOf, needs, power, radiates, shelterOnly}
    kind, straight from how the game's build lists are put together:
      base  no entitlement: the in-game object (known from the start, a plan, a
            challenge, or a quest that hands out the entitlement)
      skin  entitlement variant on the SAME recipe as a base object, so the
            recipe has to be learned first. `needs` = the plans that do it.
      own   entitlement object with a recipe of its own.
    Objects other builders cover still get a row here (pages = this page only)."""
    have = {i.get(k): i for i in items for k in ("contFormId", "actiFormId", "furnFormId") if i.get(k)}
    for cat in D.menu:
        for sub in cat.get("SubCategories") or []:
            sedid = sub["CategoryKeyword"]["FormEditorID"]
            page = next((p for k, p in UNLOCK_SECTIONS.items() if sedid.endswith(k)), None)
            for rec in (sub.get("Recipes") or []) if page else []:
                recipe = "%08X" % int(rec["FormID"])
                cobj = D.cobj.get(recipe, {})
                if DEAD.search(cobj.get("COBJ_EDID") or ""):
                    continue
                objs = [o for o in leaves(D, fid(cobj.get("CNAM_FormID")), set())
                        if o in D.obj and not DEAD.search(D.obj[o]["edid"])]
                got = []
                for of in objs:
                    ents = D.entry_entm.get(of) or D.cobj_entm.get(recipe) or []
                    ents = [x for x in ents if x in D.entm and not DEAD.search(D.entm[x].get("EDID") or "")]
                    it = have.get(of) or make_item(D, page, recipe, of, ents[0] if ents else "")
                    if it and (page != "unlock-water-purifiers" or it["bucket"] == "Purified Water"):
                        got.append((of, ents[0] if ents else "", it))
                base = next((o for o, e, _ in got if not e), "")
                how = D.learn_how.get(recipe, "").lower()
                for of, ent, it in got:
                    p = D.obj[of]["props"]
                    asked = D.entry_learn.get(of) or D.cobj_learn.get(recipe) or []
                    if asked:
                        needs = _plans_needed(D, asked)
                    else:
                        needs = [_plan_name(D, recipe)] if "plan" in how and _plan_name(D, recipe) else []
                    won = AWARDED.search((D.entm.get(ent) or {}).get("DESC") or "")
                    kind = "base" if not ent or won else ("skin" if base else "own")
                    it["unlock"] = {"page": page, "kind": kind, "needs": needs,
                                    "skinOf": D.obj[base]["full"] if kind == "skin" else "",
                                    "power": p.get("PowerGenerated"),
                                    "radiates": bool(p.get("PowerRadiation")),
                                    "shelterOnly": of in D.shelter_only or recipe in D.shelter_only}
                    if ent and not C.clean_str(D.entm[ent].get("KEYWORDS") or "") \
                            and "KEYWORDS" in D.entm[ent]:
                        it["status"] = "unreleased"     # no store category yet
                    if p.get("PowerGenerated"):
                        it["outputRows"] = [f"Power Made: {p['PowerGenerated']:g}"]
                        if p.get("PowerRadiation"):
                            it["outputRows"].append("Radiates Power: Yes, no wires needed nearby")
                        if it["unlock"]["shelterOnly"]:
                            it["outputRows"].append("Where: Shelters only")
                    if kind == "base":
                        if won:
                            it["obtainRoutes"] = C.build_obtain_routes({"method": "default"}, {})
                            _set_route(it, "Quests", [f"Reward for completing the quest {won.group(1)}."]
                                       + _quest_steps(D, won.group(1)))
                            it["howToObtain"]["display"] = f"Reward for completing {won.group(1)}."
                        elif "challenge" in how:
                            _set_route(it, "Challenges", _challenge_lines(D, fid(cobj.get("GNAM_FormID"))))
                        elif not needs:
                            _set_route(it, "Unlocked by Default",
                                       ["Every character can build this from the start. There is no plan to learn."], None)
                        if needs:
                            it["planName"] = it["planName"] or needs[0]
                            if it["howToObtain"].get("method") == "default":
                                it["howToObtain"]["display"] = needs[0]
                        if not it.get("imageUrl"):
                            it["imageUrl"] = (IMG_BASE.format("generators" if page == "unlock-generators" else "water")
                                              + "/" + D.obj[of]["edid"].lower() + ".avif")
                    if not needs:
                        it["noPlan"] = True
                    if it not in items:
                        items.append(it)
    return items


def unlock_finish(D, items):
    """After the plan sources are in: where each store item comes from, the
    place names of the Overseer's Caches, and each source's drop conditions."""
    import camp_plan_routes
    idx = camp_plan_routes.index(D.dist)
    place = {}
    for r in rows(newest("CONT_Placements_*.tsv", D.ch)):
        n = C.clean_str(r.get("LocationName") or r.get("CellName") or "")
        if n:
            place.setdefault(fid(r.get("BaseFormID")), n)
    for it in items:
        u = it.get("unlock")
        if not u:
            continue
        for c in it.get("craftingRequirements") or []:      # "Plastic_scrap" -> "Plastic"
            c["name"] = re.sub(r"_scrap$", "", c.get("name") or "", flags=re.I)
        by = {r["route"]: r for r in it["obtainRoutes"] if r.get("populated")}
        src = []
        if "Scoreboard" in by:
            src.append(f"Season {it['seasonNumber']} Scoreboard" if it.get("seasonNumber") else "Scoreboard")
        if "Limited Time Bundle" in by:
            src.append("Limited Time Bundle")
        if "Atom Shop" in by:
            src.append("Atom Shop (Fallout 1st)" if "Fallout 1st" in " ".join(by["Atom Shop"]["lines"]) else "Atom Shop")
        u["from"] = " or ".join(src)
        if u["kind"] != "base":
            continue
        plan = idx.plan_for(it) or {}
        for row in plan.get("obtain_ledger") or []:
            r = by.get(row.get("label"))
            if not r:
                continue
            for i in row.get("routes") or []:
                pr = plan["obtain_routes"][i]
                spot = next((place[c] for c in pr.get("conts") or [] if c in place), "")
                if spot:
                    r["lines"] = [ln.replace(f"Source: {pr['route']} -", f"Source: {pr['route']} at {spot} -")
                                  for ln in r["lines"]]
                # Gold Bullion: who, how much, and which of Minerva's lists.
                vd = pr.get("vendor_detail") or {}
                if vd.get("cost"):
                    r["lines"] = [ln for ln in r["lines"] if not ln.startswith(f"Source: {pr['route']}")]
                    r["lines"] += [f"Vendor: {vd['vendor']}" + (f" ({vd['location']})" if vd.get("location") else ""),
                                   f"Cost: {int(vd['cost']):,} {vd.get('currency') or 'Gold Bullion'}"]
                    if vd.get("reputation"):
                        r["lines"].append(f"Reputation: {vd['reputation']}")
                    if vd.get("stock"):
                        r["lines"].append(f"Availability: {vd['stock']}")
                    r["dropRate"] = "N/A"
                for c in pr.get("conditions") or []:
                    note = f"Note: {str(c).rstrip('.')}"
                    if note not in r["lines"]:
                        r["lines"].append(note)
    return items


# Store unlocks: the item lands on the account, it can't be traded.
BOUND_ROUTES = {"Scoreboard", "Atom Shop", "Limited Time Bundle", "Fallout 1st"}


def set_tradeable(items):
    """Tradeable = can the PLAN be traded (Duchess, 17 Dec 2026). Each plan
    route already carries its plan's own flag (BOOK keywords, via the plan
    checklist / gold vendor data); store routes are bound. The item row says
    Yes when any way of getting it gives a tradeable plan, No when none does."""
    for it in items:
        flags = []
        for r in it.get("obtainRoutes") or []:
            if not r.get("populated"):
                continue
            if r.get("tradeable") is None and r.get("route") in BOUND_ROUTES:
                r["tradeable"] = False
            flags.append(r.get("tradeable"))
        if any(f is True for f in flags):
            it["tradeable"] = True
        elif flags and all(f is False for f in flags):
            it["tradeable"] = False


def camp_guides():
    """{title: url} of the written CAMP guide pages (template "guide" under the
    CAMP category in tsv/guide_index.tsv). An item whose name contains a guide's
    title links to it - "My Personal Terminal" -> the Personal Terminal guide."""
    out = {}
    path = os.path.join(REPO, "tsv", "guide_index.tsv")
    for r in rows(path if os.path.exists(path) else None):
        if r.get("parentId") == "df-tc-camp" and r.get("template") == "guide" and r.get("title"):
            out[r["title"]] = (r.get("url") or "", r["title"], "guide")
        # Calculators too (Duchess, 17 Dec 2026): "Ammo Converter Calculator"
        # links from any item whose name holds "Ammo Converter".
        t = r.get("title") or ""
        if r.get("parentId") == "df-tc-calculators" and t.endswith(" Calculator"):
            out[t[:-len(" Calculator")]] = (r.get("url") or "", t, "calculator")
    return out


def build(ch):
    D = Data(ch)
    guides = camp_guides()
    C.HOSTED = C.load_reusable_images(D.dist)
    # fallout76_seasons.tsv is a hand-kept reference table that lives in tsv/
    # only; PTS reads the same season names.
    seasons = D.tsv if os.path.exists(os.path.join(D.tsv, "fallout76_seasons.tsv")) \
        else os.path.join(REPO, "tsv")
    C._load_season_themes(seasons)
    items, seen = [], set()
    for cat in D.menu:
        for sub in cat.get("SubCategories") or []:
            sedid = sub["CategoryKeyword"]["FormEditorID"]
            if sedid.endswith(FOOD_SECTION):
                items += food_items(D, ["%08X" % int(rec["FormID"]) for rec in sub.get("Recipes") or []])
                continue
            page = next((p for k, p in SECTIONS.items() if sedid.endswith(k)), None)
            if not page:
                continue
            for rec in sub.get("Recipes") or []:
                recipe = "%08X" % int(rec["FormID"])
                cobj = D.cobj.get(recipe, {})
                if DEAD.search(cobj.get("COBJ_EDID") or "") or recipe in D.covered:
                    continue
                cnam = fid(cobj.get("CNAM_FormID"))
                objs = leaves(D, cnam, set()) if cnam else []
                for of in objs:
                    o = D.obj.get(of, {})
                    if of in seen or of in D.covered or DEAD.search(o.get("edid") or ""):
                        continue
                    ents = D.entry_entm.get(of) or (D.cobj_entm.get(recipe) if len(objs) == 1 else [])
                    ents = [x for x in ents if x in D.entm and not DEAD.search(D.entm[x].get("EDID") or "")]
                    ent = ents[0] if ents else ""
                    if ent and ent in D.covered:
                        continue
                    it = make_item(D, page, recipe, of, ent)
                    if it:
                        for key, (url, title, kind) in guides.items():
                            if url and key.lower() in it["displayName"].lower():
                                it["guideUrl"], it["guideTitle"] = url, title
                                it["guideKind"] = kind
                        seen.add(of)
                        items.append(it)
    # One row per item as a player sees it: variants of one object that share
    # an entitlement (the open / closed Camden Park bin) or a name (a Gold
    # Bullion vendor copy of the Chicken Coop) collapse to the first, an
    # entitled one preferred.
    items.sort(key=lambda i: (not i["entmFormId"], i["displayName"].lower()))
    kept, keys = [], set()
    for i in items:
        k = (i["entmFormId"] or "", ) if i["entmFormId"] else ("name", i["displayName"].lower())
        nk = ("name", i["displayName"].lower())
        if k in keys or nk in keys:
            continue
        keys |= {k, nk}
        kept.append(i)
    items = unlock_items(D, kept)
    camp_build_menu.annotate(items, "build-menu", D.tsv)
    for i in items:
        if i.get("unlock"):
            # An object another builder covers is on that builder's pages already.
            if any(i.get(k) in D.covered for k in ("formId", "contFormId", "actiFormId") if i.get(k)):
                i["pages"] = []
            i["pages"] = i["pages"] + [i["unlock"]["page"]]
    items = [i for i in items if i.get("pages")]
    items.sort(key=lambda i: i["displayName"].lower())
    # Generative Gold Bullion route (src/gold_vendor.py, Duchess 17 Dec 2026).
    # This builder had none, so the Ammo Converter (Mortimer / Minerva) and
    # every other gold-vendor Build Menu item read "N/A".
    import gold_vendor
    _gv = gold_vendor.index(ch)
    _gv.apply_to_items(items, "build menu item")
    _gv.report_unstocked(items, "build menu item")
    # Plan-checklist sources + Limited Time Bundles (camp_plan_routes.py).
    import camp_plan_routes
    camp_plan_routes.enrich(items, D.dist, "build-menu")
    unlock_finish(D, items)
    set_tradeable(items)
    out = {"generatedAt": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
           "type": "build_menu_items", "count": len(items), "items": items}
    os.makedirs(D.dist, exist_ok=True)
    path = os.path.join(D.dist, OUT_NAME)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    by = collections.Counter(p for i in items for p in i["pages"])
    print(f"[OK] {os.path.relpath(path, REPO)}: {len(items)} items {dict(by)}")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    a = ap.parse_args()
    sys.exit(build("pts" if a.pts else "live"))
