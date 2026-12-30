#!/usr/bin/env python3
r"""
build_hideouts_json.py - dist/hideouts/hideouts.json for the Hideouts category
(World Pets / Hideouts PTS, Oct 2026; Hideouts planned for 2027).

Feeds df-bnb-hideouts.js on four pages:
  /df/hideouts/hideouts-guide/       how runs work, difficulties, bonus objectives
  /df/hideouts/hideout-leads/        where each lead drops + Tinker's Workbench recipes
  /df/hideouts/hideout-locations/    every Hideout with a map marker
  /df/hideouts/<hideout>/{guide,cache-locations,button-locations,wildcard-spawn,lore}/
                                     one set of pages per Hideout (27 Dec 2026); its
                                     boss-stats page reads boss_stats/hideouts.json
  /df/hideouts/hideout-all-rewards/  completion rewards, Fallen Deputy's Packs,
                                     Hideout Caches, The Drifter
(Boss stats are their own page: build_boss_stats_json.py -> boss_stats/hideouts.json.)

EVERY RATE COMES FROM rng76 (drop-rate-engine skill §12): pools are resolved with
Rng76Resolver.resolve_deep on the reward list, and lead sources with appearance_prob.
GMRW chance conditions are not baked in (§7) - the page states them.

Inputs - all from exports, nothing typed per item:
  GMRW_Export      HIDE_QuestReward_GMRW (completion + bonus objective rows, keyed by
                   quest stage: 1000/1010/1020/1030 = difficulty), Drifter GMRWs,
                   HIDE_QuestReward_Intro_CantonBreadcrumb_GMRW
  BOOK_Export      HIDELead* (the four leads, FULL = "Hideout Lead: <Difficulty>")
  COBJ_Export      HIDE_co_Lead_* (Tinker's Workbench recipes, FVPA components)
  LVLI exports     reward lists + HIDE_LL_*_Leads source lists (via rng76)
  GLOB / CURV      caps values and XP curves
  QUEST_Export     intro quest name ("Chasing A Lead")
  FLST_Entries     HIDELocationFormlist (every Hideout, incl. ones with no marker yet)
  data/hideouts/containers_<channel>.tsv  CONT -> inventory LVLI (Hideout Cache,
                   Drifter Loot Bag) - the CONT export has no inventory column, so
                   this is read once from the ESM (esm notes in that file's header).
  data/hideouts/caches_<channel>.tsv      every Hideout Cache spot, numbered (written by
                   render_hideout_cache_maps.py from the ESM); feeds places[].caches
  data/server_listing.tsv                 cache maps / photos show only once uploaded
  data/hideouts/points_<channel>.tsv      hidden buttons + wildcard spawns, and
  data/hideouts/settings_<channel>.tsv    recommended levels + quest script numbers (both
                   written by render_hideout_point_maps.py from the ESM)
  data/hideouts/enemy_types_ / wildlife_<channel>.tsv, lore_<channel>.json
                   what each enemy is + which legendary effects work on it, each Hideout's
                   wildlife, its notes / holotapes / terminals (read_hideout_enemies_lore.py)
  data/hideouts/locations_<channel>.tsv   map markers (esm_scan_placements.py --names)

Channel: DFBNB_CHANNEL=pts reads tsv/pts and the *_pts data files. Writes
OUT_DIR/hideouts/hideouts.json (default dist/); the PTS workflow relocates to dist/pts/.
If the channel has no Hideout data (live, today) it writes nothing and exits 0.
"""
import csv, json, os, re, sys, datetime
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import drifter_fight
import strange_encounters
import tsv_source
import build_cobj_recipes_json as cobj_recipes   # shared FVPA + curve-table reader
from rng76 import Rng76Data, prettify_lvli_label, parse_randompercent_multiplier

csv.field_size_limit(10 ** 9)
CHANNEL = tsv_source.channel_of()
OUT_DIR = os.environ.get("OUT_DIR", os.path.join(REPO, "dist"))
DATA = os.path.join(REPO, "data", "hideouts")
IMAGE_BASE = "/wp-content/uploads/guide-images/hideouts/"
TSV_ROOT = os.path.join(REPO, "tsv", "pts") if CHANNEL == "pts" else os.path.join(REPO, "tsv")
# Quest stage -> difficulty key, as HIDE_QuestReward_GMRW conditions use them.
STAGE_DIFF = {"1000": "Easy", "1010": "Medium", "1020": "Hard", "1030": "Marked"}
DIFF_ORDER = ["Easy", "Medium", "Hard", "Marked"]
# The stage the completion row carries is the difficulty; any second stage on a
# pack row is the bonus objective that paid it out.
_LEG = re.compile(r"LegendaryItems_(?:Drifter_)?(\w+?)_Rank(\d)$")
_KIND = {"Armor": "Armour", "PowerArmor": "Power Armour", "Weapons_Melee": "Melee Weapon",
         "Weapons_Ranged": "Ranged Weapon", "Weapons": "Weapon", "AllItems": "Item"}


def rows(pattern, exclude=None):
    p = tsv_source.newest(pattern, channel=CHANNEL, exclude=exclude, required=False)
    if not p:
        return []
    with open(p, encoding="utf-8", errors="replace") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


def ref_parts(s):
    """'0094F836:HIDE_LL_QuestRewards_Easy:LVLI' -> (fid, edid, sig)."""
    p = (s or "").split(":")
    return (p[0], p[1] if len(p) > 1 else "", p[2] if len(p) > 2 else "") if p and p[0] else ("", "", "")


def item_label(name, edid):
    if name == "Utility Repair Kit Improved":      # EDID fallback; this is its in-game name
        return "Improved Repair Kit"
    m = _LEG.search(edid or "")
    if m:   # drop-rate-engine §16: star before "Legendary"
        kind = _KIND.get(m.group(1), re.sub(r"(?<!^)(?=[A-Z])", " ", m.group(1).replace("_", " ")))
        return f"{m.group(2)}★ Legendary {kind}"
    return name or edid


# The lists that hand leads out, in reader words: list -> (order, name, how, page).
# Lock numbers are the game's own: Novice / Advanced / Expert / Master = Level 0 / 1 / 2 / 3
# (GMST sWorkshopLockEasy..VeryHard + sLockLevelNameEasy..VeryHard). A list that is not
# here keeps its cleaned EDID and "Loot", and is printed in the build log.
LEAD_FROM = {
    "LL_GlobalRewards_DailyQuest": (1, "Daily quests", "Quest reward", "/df/quests/when-will-i-get-this-daily/"),
    "BountyHunt_GruntHunt_LL_QuestRewards": (2, "Grunt Hunts", "Quest reward", "/df/bounty-hunting/grunt-hunts/"),
    "RA_LL_Rewards_Activities": (3, "Activities", "Event reward", "/df/activities/"),
    "LLC_Safe_Prewar_Unlocked": (5, "Safe - unlocked", "Search the container", ""),
    "LLE_Safe_Prewar_Novice": (6, "Safe - Novice (Level 0)", "Search the container", ""),
    "LLE_Safe_Prewar_Advanced": (7, "Safe - Advanced (Level 1)", "Search the container", ""),
    "LLE_Safe_Prewar_Expert": (8, "Safe - Expert (Level 2)", "Search the container", ""),
    "LLE_Safe_Prewar_Master": (9, "Safe - Master (Level 3)", "Search the container", ""),
    "Container_Loot_Office_Prewar_ChanceEmpty": (10, "Filing cabinets and desks", "Search the container", ""),
    "BountyHunt_HeadHunt_LL_QuestRewards": (1, "Head Hunts", "Quest reward", "/df/bounty-hunting/head-hunts/"),
    "RA_LL_Rewards_PublicEvents": (2, "Public Events", "Event reward", "/df/public-events/"),
}


def lead_chance(E, parent, lead_list):
    """% chance one roll of `parent` gives the lead in `lead_list`.

    Worked out here, not with appearance_prob (27 Dec 2026): rng76 skips a
    GetRandomPercent on a single-entry list (Head Hunts) and a list's own ChanceNone
    (filing cabinets). Its other lead problem, reading the minimum level
    HIDE_Lead_MinLevel (20) as 20% nothing, was fixed in rng76 the same day. Chance = list gate x entry gate x lead entry gate; the
    entries of the lead list exclude each other (seasonal / not seasonal), so the best one
    is the chance."""
    def gate(entry):
        g = E.R.extract_grp_chance(E.R._entry_conditions(entry))
        return 1.0 if g is None else g
    def list_gate(fid):
        ref = ((E.d.lvli.list_by_formid.get(fid) or {}).get("LVLG_ChanceNoneGlobal") or "").split(":")[0].strip()
        return 1.0 - (E.d.globs.value(ref) or 0) / 100.0 if ref else 1.0
    inner = max((gate(x) for x in E.d.lvli.entries_by_list.get(lead_list, [])), default=0)
    outer = max((gate(x) for x in E.d.lvli.entries_by_list.get(parent, [])
                 if ref_parts(x.get("LVLO_Reference"))[0].upper() == lead_list.upper()), default=0)
    return list_gate(parent) * outer * list_gate(lead_list) * inner * 100


def lead_extras(E, leads):
    """Vendor stock of leads, and what the first Hideout quest pays in leads."""
    shop, first = [], []
    # "PerDiem_PurchaseLimit_..." in the shop entry's quantity slot = how many a player can
    # buy a day; the number is that stat's start value (AVLIM export). 30 Dec 2026.
    day = {r["EDID"]: r["Default"] for r in rows("AVLIM_Export_*.tsv")}
    for fid, edid in E.d.lvli.edid_by_formid.items():
        if edid == "Vendor_HIDE_MarshalCantonVendor":
            for x in E.d.lvli.entries_by_list.get(fid, []):
                t = ref_parts(x.get("LVLO_Reference"))[0].upper()
                if t in leads:
                    shop.append({"lead": leads[t], "vendor": "Marshal Canton", "place": "The Trading Post, Skyline Valley",
                                 "needs": "Chasing A Lead" if "HIDE_Intro_CantonBreadcrumb" in str(x) else "",
                                 "perDay": int(float(day.get(ref_parts(x.get("LVIG_QuantityGlobal"))[1]) or 0)) or None,
                                 "minLevel": int(E.d.globs.value(ref_parts(x.get("LVOG_ChanceNoneGlobal"))[0]) or 0) or None})
    for g in rows("GMRW_Export_*.tsv"):
        if g.get("EDID") == "HIDE_QuestReward_Intro_CantonBreadcrumb_GMRW":
            t = ref_parts(g.get("RewardedItem"))[0].upper()
            if t in leads:
                q = list(g.values())[list(g.keys()).index("RewardedItem") + 1]   # the amount column follows the item
                first.append({"lead": leads[t], "qty": int(float(q or 1))})
    return shop, first


def clean_label(edid):
    """Readable pool name from a list EDID (display only; the EDID stays in the JSON)."""
    s = re.sub(r"^(?:HIDE_|SDOW_|RA_|BURN_|Burn_)+", "", edid or "")
    s = re.sub(r"^(?:cr)?LL[SDCIE]?_", "", s)
    s = re.sub(r"^(?:Drifter_Rewards_|Rewards_(?:PublicEvents_|Activities_|General_)?|Loot_|Systemic_Rewards_|DailyOps_)", "", s)
    s = re.sub(r"_(?:All|List|Normal|Common)$", "", s)
    words = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", s.replace("_", " ")).split()
    fix = {"Lli": "", "Lls": "", "Ll": "", "LL": "", "Bobbleheadbox": "Bobblehead Box",
           "Treasurynotes": "Treasury Notes", "Legendaryitems": "Legendary Items", "Improvedbait": "Improved Bait"}
    words = [fix.get(w, w) for w in words]
    return " ".join(w for w in words if w).strip() or edid


def merge_items(items):
    """Same item listed by several entries of one list -> one row, rates added
    (they are competing outcomes of the same roll), quantities kept as a range."""
    out = {}
    for i in items:
        k = i["name"]
        if k in out:
            o = out[k]
            o["dropRate"] = round(o["dropRate"] + i["dropRate"], 2)
            o["qtyMin"] = min(o["qtyMin"], i["qty"] or 1); o["qtyMax"] = max(o["qtyMax"], i["qty"] or 1)
        else:
            out[k] = dict(i, qtyMin=i["qty"] or 1, qtyMax=i["qty"] or 1)
    return sorted(out.values(), key=lambda i: (-i["dropRate"], i["name"]))


def fmt(x):
    return round(float(x) * 100, 2)


class Engine:
    def __init__(self):
        self.d = Rng76Data.from_tsv_root(TSV_ROOT)
        self.R = self.d.resolver

    def name(self, fid, edid=""):
        return self.d.names.resolve(fid, edid) or edid

    def pools(self, list_fid):
        """One pool per top-level entry of list_fid (grouping only). Each item's
        number is rng76's appearance_prob(list_fid, item): the chance the item is
        in the haul at least once when the WHOLE reward list is rolled once - the
        question a reader asks, and safe for independent (Use All) and exclusive
        (pick-one / waterfall) lists alike. Repeated entries for one item become
        one row with a quantity range."""
        refs, order = Counter(), []
        for e in self.d.lvli.entries_by_list.get(list_fid, []):
            fid, edid, sig = ref_parts(e.get("LVLO_Reference"))
            if not fid:
                continue
            if fid not in refs:
                order.append((fid, edid, sig))
            refs[fid] += 1
        out = []
        for fid, edid, sig in order:
            leaves = self.R.resolve_deep(fid) if sig == "LVLI" else [
                {"formid": fid, "name": self.name(fid, edid), "edid": edid, "qty": 1}]
            byf = {}
            for it in leaves:
                f = it["formid"].upper()
                q = it.get("qty") or 1
                if f not in byf:
                    byf[f] = {"formid": it["formid"], "name": item_label(it.get("name"), it.get("edid")),
                              "qtyMin": q, "qtyMax": q}
                else:
                    byf[f]["qtyMin"] = min(byf[f]["qtyMin"], q); byf[f]["qtyMax"] = max(byf[f]["qtyMax"], q)
            items = []
            for f, row in byf.items():
                raw = self.R.appearance_prob(list_fid, row["formid"])
                if raw > 1.0000001:
                    # A probability cannot pass 100%. This is an rng76 edge case (seen on
                    # the contextual-ammo lists, Oct 2026) - reported, NOT patched here:
                    # rng76 changes need Duchess's OK (drop-rate-engine skill).
                    print(f"  [rng76 >100%] {self.d.lvli.edid_for(list_fid)} -> {row['name']}: {raw:.4f} (shown as 100%)")
                    row["capped"] = True
                    raw = 1.0
                row["dropRate"] = fmt(raw)
                if row["dropRate"] > 0:
                    items.append(row)
            items.sort(key=lambda i: (-i["dropRate"], i["name"]))
            names = {i["name"] for i in items}
            label = next(iter(names)) if len(names) == 1 else clean_label(edid)
            label = {"Chems Rare": "Rare Chems", "Contextual Ammo Type": "Ammo"}.get(label, label)
            out.append({"label": label + (f" (\u00d7{refs[fid]})" if refs[fid] > 1 else ""),
                        "edid": edid, "rolls": refs[fid], "items": items,
                        "chance": self.pool_chance(list_fid, fid, sig, items)})
        return out

    def pool_chance(self, list_fid, fid, sig, items):
        """% chance this reward list gives anything at all (the number on its header)."""
        if not items:
            return 0
        best = max(i["dropRate"] for i in items)
        if len(items) == 1:
            return best
        miss = 1.0
        for e in self.d.lvli.entries_by_list.get(list_fid, []):
            if ref_parts(e.get("LVLO_Reference"))[0] != fid:
                continue
            gate = self.R.extract_grp_chance(self.R._entry_conditions(e))
            if gate is None:
                m = self.d.lvli.math_by_entry.get((list_fid, e.get("EntryIndex")))
                gate = 1.0
                if m:
                    pw, cn = self.R._entry_pick_and_cn(m, e, list_fid)
                    gate = pw * cn
            any_ = self.R.appearance_prob(fid, [i["formid"] for i in items]) if sig == "LVLI" else 1.0
            miss *= 1.0 - min(1.0, gate * any_)
        return max(best, fmt(1.0 - miss))


def glob_val(globs, ref):
    fid, edid, _ = ref_parts(ref)
    v = globs.get(edid)
    return int(round(v)) if v is not None else None


# ─────────────────────────────────────────────────────────────────────────────
# The Drifter — his own pages (Drifter Guide / Drifter All Rewards, Oct 2026)
# ─────────────────────────────────────────────────────────────────────────────
# How he fights comes from src/drifter_fight.py, shared with Drifter Boss Stats.
_POOL_LABEL_FIX = {"XPDThe Pitt": "The Pitt Rewards", "Unique Named Armor": "Unique Named Armour"}


def _decode_cond(c):
    """Raw CHAL condition 'flags|value|Func|..|..|Param|..|..|..|RunOn|' -> display line."""
    b = (c or "").split("|")
    if len(b) < 10 or not b[2]:
        return ""
    func, run = b[2], (b[9] or "").strip()
    if func in ("IsFalloutWorlds", "GetIsForm"):
        return ""
    param = re.sub(r'\s+"[^"]*"\s*', " ", b[5] or "").strip()
    try:
        v = float(b[1]); val = str(int(v)) if v.is_integer() else str(v)
    except ValueError:
        val = b[1]
    return f"{'' if run in ('', 'Subject') else run}.{func}({param}) = {val}"


def drifter_extras(drifter, globs, recipes, misc, locs, in_files):
    gv = globs.get
    hi = gv("HIDE_Renorm_MaxLVL_Drifter_Boss")
    mk = gv("HIDE_Renorm_MaxLVL_Drifter_Marked_Boss")
    drifter["levels"] = {k: int(v) for k, v in (("Hard", hi), ("Marked", mk or hi)) if v} or None
    drifter["spawnChance"] = {k: round(gv(g), 2) for k, g in (("Hard", "HIDEDrifterChanceHardGlobal"),
                                                              ("Marked", "HIDEDrifterChanceMarkedGlobal")) if gv(g) is not None}
    drifter["randomEncounter"] = (gv("HIDE_LCP_Drifter_RE_Toggle") or 0) >= 1

    def words(t):
        return {w for w in re.findall(r"[a-z]+", re.sub(r"(?<=[a-z])(?=[A-Z])", " ", t).lower()) if len(w) >= 5}
    names = [l["name"] for l in locs] + list(in_files)
    spawn = []
    for r in rows("FLST_Export_*_Entries.tsv"):
        m = re.match(r"^HIDE\d+([A-Za-z]+?)_DrifterKeyword_FormList$", r.get("FLST_EDID") or "")
        if not m or m.group(1) == "Tunnel":        # HIDE02Tunnel is a test cell, not a Hideout
            continue
        tok = m.group(1)
        hit = next((n for n in names if words(n) & words(tok)), None)
        nm = hit or re.sub(r"(?<=[a-z])(?=[A-Z])", " ", tok)
        if not any(x["name"] == nm for x in spawn):
            spawn.append({"name": nm, "points": 0})
        next(x for x in spawn if x["name"] == nm)["points"] += 1
    drifter["spawnHideouts"] = spawn

    drifter["fight"] = drifter_fight.facts(rows, globs)

    drifter["weapons"] = [{"name": r.get("WEAP_FULL"), "edid": r.get("WEAP_EDID"), "formid": r.get("WEAP_FormID")}
                          for r in rows("WEAP_Export_*_Base.tsv") if (r.get("WEAP_EDID") or "").startswith("HIDE_crDrifter")]
    drifter["weapons"].sort(key=lambda w: w["name"] or "")

    chals = []
    for r in rows("CHAL_Export_*.tsv"):
        # Dec 2026: the four kill-count tiers were switched off (zzz_) and replaced
        # by one challenge, HIDE_Challenge_Lifetime_Hideouts_KillDrifter.
        if not re.match(r"^HIDE_Challenge_Lifetime_(Complete_Drifter_|Hideouts_KillDrifter)", r.get("EDID") or ""):
            continue
        conds = [_decode_cond(r.get(f"Cond{i}")) for i in range(1, 30)]
        chals.append({"formId": r["FormID"], "edid": r["EDID"], "name": r.get("FULL") or "",
                      "required": int(float(r.get("TNAM") or 0)), "counter": r.get("SNAM") or "",
                      "scope": r.get("CNAM") or "Lifetime", "category": r.get("ENAM") or "",
                      "reward": (r.get("MNAM") or "").strip(),
                      "conditions_display": [c for c in conds if c and "TrueGlobal" not in c]})
    chals.sort(key=lambda c: c["required"])
    drifter["challenges"] = chals

    intel = misc.get("HIDE_DrifterIntel") or "Drifter Intel"
    uses = [r["makes"] for r in recipes if any(c["name"] == intel for c in r.get("components", []))]
    drifter["intel"] = {"name": intel, "craftChance": gv("HIDE_CriticalCrafting_DrifterIntel_Chance"),
                        "craftFrom": "Hideout Lead: Lethal", "usedIn": uses,
                        "recipes": [r for r in recipes if r["makes"] in uses]}

    # The Drifter's named armour pieces (PTS Dec 2026): the pools hand out the
    # base Secret Service piece, but his own leveled lists build it from the
    # ObjectTemplate combination that carries a modcol_custom_<Set>_<Piece>_Selector,
    # whose name is the piece's in-game name ('M53 Arm Left "Trident"').
    named = {}
    for r in rows("ARMO_Export_*_ObjectTemplate.tsv"):
        if re.match(r"^modcol_custom_\w+_Selector\b", r.get("Include_Mod") or "", re.I) \
                and (r.get("Combination_FULL") or "").strip():
            named.setdefault((r.get("ARMO_FormID") or "").strip().upper(), r["Combination_FULL"].strip())
    for coll in (drifter.get("deathLoot") or [], (drifter.get("lootBag") or {}).get("pools") or []):
        for pl in coll:
            pl["label"] = _POOL_LABEL_FIX.get(pl["label"], pl["label"])
            for it in pl.get("items") or []:
                nm = named.get((it.get("formid") or "").upper())
                if nm and it.get("name") != nm:
                    it["base"], it["name"] = it.get("name"), nm
            tok = re.sub(r"^HIDE_crLLS_Drifter_Rewards_", "", pl.get("edid") or "")
            tg = next((g for g in globs if g.startswith(f"HIDE_LCP_Drifter_{tok}Reward") and g.endswith("_Toggle")), None)
            if tg:
                pl["toggle"] = {"global": tg, "on": globs[tg] >= 1}
    bag = drifter.get("lootBag") or {}
    bag["sameAsDeathLoot"] = bool(bag.get("pools")) and bag.get("pools") == drifter.get("deathLoot")
    drifter["setBonus"] = ({"name": "Secret Settler Armor Set Bonus",
                            "text": "Wearing the full Secret Settler set reflects ballistic damage back at whoever shot you."}
                           if any(r.get("PERK_EDID") == "HIDE_SetBonus_SecretService_Drifter_ReflectivePerk"
           for r in rows("PERK_Export_*.tsv")) else None)




def uploaded():
    """Paths under wp-content/uploads that are on the server."""
    listing = os.path.join(REPO, "data", "server_listing.tsv")
    if not os.path.exists(listing):
        return set()
    with open(listing, encoding="utf-8") as fh:
        return {ln.split("\t", 1)[0].strip() for ln in fh if not ln.startswith("#")}


def hideout_files():
    """{file name: url} for everything under hideouts/ on the server. Found by file name,
    because the folder there isn't always the slug (Vault 63's is vault-63/)."""
    base = IMAGE_BASE.replace("/wp-content/uploads/", "", 1)
    return {p.rsplit("/", 1)[-1]: "/wp-content/uploads/" + p for p in uploaded() if p.startswith(base)}


def loose_mods(pl):
    """The completion lists give the mod itself, not its plan: don't call them plans."""
    if pl["label"].startswith("Weapon Mod Plans") and not any(i["name"].startswith("Plan:") for i in pl["items"]):
        pl["label"] = pl["label"].replace("Weapon Mod Plans", "Weapon Mods")
    return pl


def reward_label(t):
    """'Quest Rewards Easy Weapon Mods' / 'Hard Weapon Mods Recipes (x2)' -> 'Weapon Mod Plans (x2)'"""
    t = re.sub(r"^Quest Rewards ", "", t)
    t = re.sub(r"^(Easy|Medium|Hard|Marked) ", "", t)
    for a, b in (("Weapon Mods Recipes", "Weapon Mod Plans"), ("Weapon Mods", "Weapon Mod Plans"),
                 ("Legendaries", "Legendary Items"), ("Misc", "Supplies")):
        t = t.replace(a, b)
    return t


def pack_label(t):
    """'Fallen Deputy Pack Loot Legendaries Hard' -> 'Legendary Items'"""
    t = re.sub(r"^Fallen Deputy Pack Loot ", "", t)
    t = re.sub(r" (Easy|Medium|Hard|Marked)(?= \(|$)", "", t)
    for a, b in (("Unique Items Hideouts", "Unique Items"), ("Unique Items Existing", "Unique Items"),
                 ("Legendaries", "Legendary Items"), ("Mod Recipes", "Weapon Mod Plans"),
                 ("Common Recipes", "Common Plans"), ("Food Prepared Rare", "Rare Cooked Food")):
        t = t.replace(a, b)
    return t


def pack_loot_list(alch_edid):
    """The list a Fallen Deputy's Pack rolls when opened: pack (ALCH) -> its magic
    effect -> FestiveLeveledList on the effect's script. Followed through the files,
    not guessed from the EDID: Bethesda renamed the lists (BloodyRewardPackLoot ->
    FallenDeputyPackLoot) and the packs came out empty until 27 Dec 2026."""
    for r in rows("MGEF_Export_*.tsv", exclude=("Explosions",)):
        blob = "\t".join(v for v in r.values() if isinstance(v, str))
        if f":{alch_edid}:ALCH" in blob:
            m = re.search(r"FestiveLeveledList=([0-9A-F]{8}):", blob)
            if m:
                return m.group(1)
    return None


def rewards_checklist(E, names):
    """/df/hideouts/hideout-drifter-rewards-checklist/ (27 Dec 2026).
    challenges  every live Hideouts lifetime challenge (HIDE_Challenge_Lifetime_*;
                zzz_ = cut) with its reward
    pack        named gear and Hideout plans only a Fallen Deputy's Pack gives
    drifter     The Drifter's own gear and plans (Loot Bag + Marked quest reward)
    Rates: rng76 appearance_prob of the whole list the player triggers."""
    lv = E.d.lvli
    ed = {v: k for k, v in lv.edid_by_formid.items()}
    omod = {(r.get("OMOD_EDID") or r.get("EDID") or "").lower(): r
            for r in rows("OMOD_Export_*.tsv", exclude=("Properties", "Refs", "Keywords", "Prop"))}
    books = {r["FormID"].upper(): r for r in rows("BOOK_Export_*.tsv", exclude=("Locations",)) if r.get("FormID")}
    listing = os.path.join(REPO, "data", "server_listing.tsv")
    up = set()
    if os.path.exists(listing):
        with open(listing, encoding="utf-8") as fh:
            up = {ln.split("\t", 1)[0].strip() for ln in fh if not ln.startswith("#")}

    def slug(t):
        return re.sub(r"[^a-z0-9]+", "-", t.lower().replace("'", "")).strip("-")

    def pic(name):
        for folder in ("weapons", "armour", "armor", "body-armour", "power-armour", "workshop"):
            rel = f"guide-images/plan-checklist/{folder}/{slug(re.sub('^(Plan|Recipe): ', '', name))}.avif"
            if rel in up:
                return "/wp-content/uploads/" + rel
        return ""

    def walk(list_fid, out, seen):
        """(list that holds the item, item, stops-once-learnt) for every named reward."""
        if list_fid in seen:
            return
        seen.add(list_fid)
        for e in lv.entries_by_list.get(list_fid, []):
            fid, edid, sig = ref_parts(e.get("LVLO_Reference"))
            if edid.startswith("zzz"):
                continue
            learnt = any("HasLearnedRecipe" in (e.get(f"Cond{i}") or "") for i in range(1, 11))
            if sig == "LVLI":
                walk(fid, out, seen)
            elif sig in ("WEAP", "ARMO", "BOOK"):
                out.append((list_fid, fid, edid, sig, learnt))

    shared = {}             # base item -> the lists here that hold it

    def rate(root, holder, fid):
        """Chance of this item from one roll of root. When its base item is also in
        another list of the same root (two Recon chest pieces), read a sibling of the
        same pick-one parent instead, so the two don't add up."""
        own = E.R.appearance_prob(root, fid)
        if not own or len(shared.get(fid.upper(), ())) < 2:
            return round(own * 100, 4)
        got = []
        for parent in lv.parent_map.get(holder.upper(), set()):
            sibs = [ref_parts(x.get("LVLO_Reference")) for x in lv.entries_by_list.get(parent, [])]
            weights = {x.get("LVOV_ChanceNoneValue") for x in lv.entries_by_list.get(parent, [])}
            if len(weights) > 1 or holder.upper() not in {x[0].upper() for x in sibs}:
                continue
            for sf, _se, ss in sibs:
                leaf = sf if ss != "LVLI" else next((ref_parts(x.get("LVLO_Reference"))[0]
                                                    for x in lv.entries_by_list.get(sf, [])), None)
                if leaf and len(shared.get(leaf.upper(), ())) < 2:
                    p = E.R.appearance_prob(root, leaf)
                    if p > 0:
                        got.append(p)
        return round(min([own] + got) * 100, 4)

    def group(roots, sources):
        found, seen = {}, set()
        for r0 in roots:
            out = []
            walk(r0, out, seen)
            for holder, fid, edid, sig, learnt in out:
                shared.setdefault(fid.upper(), set()).add(holder)
                he = lv.edid_for(holder)
                key = fid.upper() if sig == "BOOK" else he
                if key in found:
                    found[key]["stops"] = found[key]["stops"] or learnt
                    continue
                base, tail = E.name(fid, edid), he.rsplit("_", 1)[-1]
                mod = omod.get("mod_custom_" + tail.lower())
                it = {"id": key, "base": "", "desc": "", "stops": learnt, "records": [[sig, fid, edid]]}
                if sig == "BOOK":
                    b = books.get(fid.upper()) or {}
                    it.update(name=b.get("FULL") or base, type="Plan",
                              tradeable="NonPlayerTradable" not in "\t".join(str(v) for v in b.values()))
                elif mod:
                    nm = (mod.get("OMOD_FULL") or mod.get("FULL") or "").strip() or re.sub(r"(?<=[a-z])(?=[A-Z])", " ", tail)
                    it.update(name=nm, base=base, type="Weapon" if sig == "WEAP" else "Armour",
                              desc=(mod.get("OMOD_DESC") or mod.get("DESC") or "").strip())
                    it["records"].append(["OMOD", mod.get("OMOD_FormID") or mod.get("FormID") or "", mod.get("OMOD_EDID") or mod.get("EDID") or ""])
                elif fid.upper() in names:      # the name the Drifter pages already use
                    it.update(name=names[fid.upper()][0], base=names[fid.upper()][1], type="Armour" if sig == "ARMO" else "Weapon")
                else:
                    it.update(name=("Dead Drop " if "DeadDrop" in he else "") + base, type="Weapon" if sig == "WEAP" else "Armour")
                it["records"].append(["LVLI", holder, he])
                it["_h"] = (holder, fid)
                it["image"] = pic(it["name"])
                found[key] = it
        for it in found.values():
            h, f = it.pop("_h")
            it["sources"] = [dict(route=rt, name=nm, rate=v) for rt, nm, root in sources
                             for v in [rate(root, h, f)] if v > 0]
        return sorted((i for i in found.values() if i["sources"]),
                      key=lambda i: ({"Weapon": 0, "Armour": 1, "Plan": 2}[i["type"]], i["name"].replace("The ", "").lower()))

    chal = []
    for r in rows("CHAL_Export_*.tsv"):
        if (r.get("EDID") or "").startswith("HIDE_Challenge_Lifetime_"):
            chal.append({"id": r["FormID"], "edid": r["EDID"], "name": re.sub(r"^Hideouts - ", "", r.get("FULL") or ""),
                         "required": int(float(r.get("TNAM") or 1)), "counter": r.get("SNAM") or "", "reward": r.get("MNAM") or ""})
    chal.sort(key=lambda c: (not c["edid"].endswith("_Intro"), c["name"].lower()))

    packs = [(n, pack_loot_list("HIDE_BloodyRewardPack_" + k)) for k, n in
             (("Easy", "Basic"), ("Medium", "Challenging"), ("Hard", "Lethal"), ("Marked", "Marked"))]
    uniq = [ed[x] for x in ("HIDE_LL_UniqueItems_Hideouts", "HIDE_LL_UniqueItems_Existing") if x in ed]
    pack_rows = group(uniq, [("Events & Activities", f"Fallen Deputy's Pack - {n}", l) for n, l in packs if l])
    bag, kill, droot = ed.get("HIDE_crLLD_Drifter_Rewards"), ed.get("HIDE_LL_DrifterKill_Marked"), []
    for x in ("HIDE_crLLS_Drifter_Rewards_UniqueNamedWeapons", "HIDE_crLLS_Drifter_Rewards_UniqueNamedArmor", "HIDE_LL_DrifterUniqueItems"):
        if x in ed:
            droot.append(ed[x])
    dsrc = [("Enemies", "The Drifter (Drifter Loot Bag)", bag), ("Quests", "Beat The Drifter in a Marked Hideout", kill)]
    shared.clear()
    drifter = [i for i in group(droot, [x for x in dsrc if x[2]]) if not i["id"].endswith("Grenade_Crackler")]
    return {"challenges": chal,
            "pack": pack_rows,
            "wildcardLoot": wildcard_loot(E),
            "titles": wildcards(E, enemy_types()),
            "drifter": drifter}


def data_tsv(name):
    path = os.path.join(DATA, f"{name}_{CHANNEL}.tsv")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


GANGS = {"Lost": "The Lost", "FEV": "Super Mutants", "Robot": "Robots",
         "Cultist": "Mothman Cultists", "RustRaider": "Rust Raiders"}


def wildcards(E, types):
    """The enemies that can drop a player title (27 Dec 2026): each gang's common and
    rare wildcard (HIDE_<gang>Wildcard_Common / _Rare). The title is on the enemy's own
    death list (INAM), stops once learnt; rate = rng76 on that list."""
    ed = {v: k for k, v in E.d.lvli.edid_by_formid.items()}
    books = {r["FormID"].upper(): r for r in rows("BOOK_Export_*.tsv", exclude=("Locations",)) if r.get("FormID")}
    out = []
    for r in rows("NPC_Export_*.tsv", exclude=("PRPS", "Refs")):
        m = re.match(r"^HIDE_(\w+?)Wildcard_(Common|Rare)$", r.get("EDID") or "")
        inam = (r.get("INAM_EDID") or "").strip()
        if not m or inam not in ed:
            continue
        for e in E.d.lvli.entries_by_list.get(ed[inam], []):
            fid, edid, sig = ref_parts(e.get("LVLO_Reference"))
            if sig != "BOOK" or "PlayerTitle" not in edid:
                continue
            b = books.get(fid.upper()) or {}
            out.append({"id": fid.upper(), "name": b.get("FULL") or E.name(fid, edid), "type": "Player Title", "base": "", "desc": "",
                        "affix": " or ".join(x for x in ("Prefix", "Suffix") if f"_{x}_" in edid),
                        "enemy": (r.get("FULL") or "").strip(), "gang": GANGS.get(m.group(1), m.group(1)), "rare": m.group(2) == "Rare", "enemyType": types.get(r["EDID"]),
                        "tradeable": "NonPlayerTradable" not in "\t".join(str(v) for v in b.values()),
                        "stops": any("HasLearnedRecipe" in (e.get(f"Cond{i}") or "") for i in range(1, 11)),
                        "image": "",
                        "sources": [{"route": "Enemies", "name": (r.get("FULL") or "").strip(), "rate": round(E.R.appearance_prob(ed[inam], fid) * 100, 4)}],
                        "records": [["BOOK", fid, edid], ["NPC_", r["FormID"], r["EDID"]], ["LVLI", ed[inam], inam]]})
    return sorted(out, key=lambda i: (i["gang"].replace("The ", ""), i["rare"], i["name"]))


def wildcard_loot(E):
    """What every wildcard drops besides its title (30 Dec 2026), from their death lists
    (HIDE_LLD_Wildcard_*). Entries on all of them = shared; one enemy's own = extras (COB-E's
    corn). The legendary list is first-match, so each difficulty has one star count; ammo rows
    that check HideoutTeamBonus_AV are the Hideout public team bonus; HasPerk = card equipped."""
    ed = {v: k for k, v in E.d.lvli.edid_by_formid.items()}
    lists = {}
    for r in rows("NPC_Export_*.tsv", exclude=("PRPS", "Refs")):
        inam = (r.get("INAM_EDID") or "").strip()
        if re.match(r"^HIDE_\w+?Wildcard_(Common|Rare)$", r.get("EDID") or "") and inam in ed:
            lists[(r.get("FULL") or "").strip()] = E.d.lvli.entries_by_list.get(ed[inam], [])
    if not lists:
        return None
    conds = lambda x: [x.get(f"Cond{i}") or "" for i in range(1, 11) if x.get(f"Cond{i}")]
    key = lambda x: (x.get("LVLO_Reference"), x.get("LVOV_ChanceNoneValue"), x.get("LVIV_Quantity"), "|".join(conds(x)))
    seen = Counter(k for v in lists.values() for k in {key(x) for x in v})
    out = {"legendary": [], "ammo": None, "teamAmmo": [], "items": [], "extras": []}
    for enemy, entries in lists.items():
        for x in entries:
            fid, edid, sig = ref_parts(x.get("LVLO_Reference"))
            if seen[key(x)] < len(lists) and sig != "BOOK":
                out["extras"].append({"enemy": enemy, "name": E.name(fid, edid), "qty": int(float(x.get("LVIV_Quantity") or 1)),
                                      "rate": 100 - float(x.get("LVOV_ChanceNoneValue") or 0)})
    for x in next(iter(lists.values())):
        if seen[key(x)] < len(lists):
            continue
        fid, edid, _ = ref_parts(x.get("LVLO_Reference"))
        rate, cs, kids = 100 - float(x.get("LVOV_ChanceNoneValue") or 0), conds(x), E.d.lvli.entries_by_list.get(fid.upper(), [])
        bonus = next((re.search(r"([\d.]+)\s*$", c) for c in cs if "HideoutTeamBonus_AV" in c), None)
        if "LegendaryItems" in edid:
            for i, diff in enumerate(DIFF_ORDER):
                for k in kids:
                    m = re.search(r"HIDE_SelectedDifficulty.*\)\s+(\d+)\s+([\d.]+)", " ".join(conds(k)))
                    if not m or (i >= float(m.group(2)) if m.group(1).startswith("11") else i == float(m.group(2))):
                        out["legendary"].append({"difficulty": diff, "stars": int(re.search(r"Rank(\d)", k["LVLO_Reference"]).group(1))})
                        break
        elif bonus:
            out["teamAmmo"].append({"bonus": float(bonus.group(1)), "rate": rate})
        elif "AmmoType" in edid:
            # One list per ammo type, picked by the weapon you hold. _LowChance = not every time.
            refs = [ref_parts(k.get("LVLO_Reference"))[1] for k in kids]
            back = [ref_parts(k.get("LVLO_Reference"))[1] for r in kids if "Fallback" in str(r.get("LVLO_Reference"))
                    for k in E.d.lvli.entries_by_list.get(ref_parts(r["LVLO_Reference"])[0].upper(), [])]
            out["ammo"] = {"lowChance": [re.sub(r"(?<=[a-z])(?=[A-Z])", " ", m.group(1)) for m in (re.match(r"^LLS_Contextual_Ammo_([A-Za-z]+)_LowChance$", e) for e in refs) if m],
                           "meleeStimpak": any("Melee_StimpakDiluted" in e for e in back)
                                           and next((float(g["FLTV"]) for g in rows("GLOB_Export_*.tsv") if g.get("EDID") == "ContextualAmmo_AllowStimpakDilutedMeleeFallback"), 0) == 1}
        else:
            leaf = {}
            for k in kids:
                f, e, s = ref_parts(k.get("LVLO_Reference"))
                if s != "LVLI":
                    leaf[f.upper()] = E.name(f, e)
            if leaf:                                    # some lists can come up empty
                rate *= min(1, sum(E.R.appearance_prob(fid.upper(), f) for f in leaf))
            qty = int(float(x.get("LVIV_Quantity") or 1))
            if qty > 1 and E.d.lvli.flags_for(fid.upper())["for_each"]:      # rolled once per item in the count
                rate = (1 - (1 - rate / 100) ** qty) * 100
            out["items"].append({"name": " or ".join(sorted(set(leaf.values()), key=len)) if leaf else re.sub(r"^.*LLS?_", "", edid),
                                 "rate": round(rate, 4), "perks": [p for c in cs for p in re.findall(r'HasPerk\(.*?"([^"]+)"', c)]})
    return out


def run_rules(globs, sett, hideouts):
    """Chances and timers the Hideout quest rolls (GLOB export + settings tsv)."""
    g = globs.get
    fl = rows("FLST_Export_*_Entries.tsv")
    haz = {}
    for r in fl:
        m = re.match(r"^HIDE0\d(\w+?)HazardKeywordFormList$", r.get("FLST_EDID") or "")
        full = (r.get("Entry_FULL") or "").strip()
        if m and full and full != "None" and not re.match(r"^Hazard \d+$", full):
            haz.setdefault(re.sub(r" Hazards$", "", r.get("FLST_FULL") or ""), []).append(full)
    # The lists use working names ("Immortality Center"); show the name players see.
    words = lambda t: {w for w in re.findall(r"[a-z]+", t.lower()) if len(w) >= 5}
    haz = [{"hideout": next((h["name"] for h in hideouts if words(h["name"]) & words(k)), k),
            "active": any(h["active"] for h in hideouts if words(h["name"]) & words(k)), "hazards": v} for k, v in haz.items()]
    mut = [(r.get("Entry_FULL") or "").strip() for r in fl if r.get("FLST_EDID") == "HIDEMutationConfigList"]
    return {"hazardChance": {k: g(f"HIDEHazardChance{k}Global") for k in DIFF_ORDER},
            "drifterChance": {k: g(f"HIDEDrifterChance{k}Global") for k in DIFF_ORDER},
            "minibossChanceLethal": sett.get("iMinibossChanceHard"),
            "gangMutated": sett.get("fPercentOfGangMutated"), "backfillMutated": sett.get("fPercentOfBackfillMutated"),
            "bossTimer": g("HIDEBonusObjectiveSecondsGlobal"), "drifterWarning": g("HIDE_Drifter_StageTimer"),
            "drifterTimer": g("HIDE_Drifter_EncounterTimer"),
            "wildcardRare": g("HIDE_WildcardWeight_Rare"), "hazards": haz, "mutations": [m for m in mut if m]}


def enemy_types():
    """NPC EDID -> {type, kind, weapon[], armour[]} (read_hideout_enemies_lore.py)."""
    sp = lambda v: [x for x in (v or "").split("|") if x]
    return {r["NPC_EDID"]: {"type": r["type"], "kind": r["kind"], "weapon": sp(r["weapon_effects"]), "armour": sp(r["armour_effects"])}
            for r in data_tsv("enemy_types")}


def npc_names():
    """HIDE_ enemy EDID -> in-game name. Placeholder names ("enc01") come back as ""."""
    bad = re.compile(r"^(enc\d+|Default.*|Material Swap.*)$", re.I)
    out = {}
    for r in rows("NPC_Export_*.tsv", exclude=("PRPS", "Refs")):
        if (r.get("EDID") or "").startswith("HIDE_"):
            f = (r.get("FULL") or "").strip()
            out[r["EDID"]] = "" if bad.match(f) else f
    return out


def enemy_photo(up, name):
    """An enemy's picture on the server, found by its name: any file under hideouts/ that ends
    -<name>.avif (hideout-super-mutant-lieutenant.avif, vault-63-miniboss-cranial-expert.avif)."""
    end = "-" + re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") + ".avif"
    hits = [u for f, u in sorted(up.items()) if f.endswith(end)]
    return next((u for u in hits if "/enemies/" in u), hits[0] if hits else "")   # the cut-outs in enemies/ win


def gang_types(types, names):
    """Per gang: every kind of enemy in it and the legendary effects that work."""
    up = hideout_files()
    role = r"(Boss|Lieutenant|CloseRange|MediumRange|LongRange|Support|Interference|Popcorn|Wildcard_Common|Wildcard_Rare)"
    out = []
    for tok, label in GANGS.items():
        seen = {}
        for e, t in types.items():
            if re.match(rf"^HIDE_{tok}{role}$", e):
                k = (t["type"], tuple(t["weapon"]), tuple(t["armour"]))
                seen.setdefault(k, {"type": t["type"], "weapon": t["weapon"], "armour": t["armour"], "kinds": set(), "enemies": []})
                seen[k]["kinds"].add(t["kind"]); seen[k]["enemies"].append(names.get(e) or "")
        for v in seen.values():
            v["kinds"] = sorted(x for x in v["kinds"] if x); v["enemies"] = sorted({x for x in v["enemies"] if x}); v["count"] = len(v["enemies"])
        # The gang's own people, for the "By Gang" section on each Hideout guide (30 Dec 2026)
        who = lambda role: next(({"name": names[e], "photo": enemy_photo(up, names[e])} for e in [f"HIDE_{tok}{role}"] if names.get(e)), None)
        out.append({"gang": label, "groups": sorted(seen.values(), key=lambda v: -v["count"]), "boss": who("Boss"), "lieutenant": who("Lieutenant"),
                    "wildcards": [dict(w, rare=r == "Rare") for r in ("Common", "Rare") for w in [who(f"Wildcard_{r}")] if w]})
    return sorted(out, key=lambda g: g["gang"].replace("The ", ""))


def places(active, locs, types, names):
    """One block per Hideout for its own pages: caches, buttons, wildcard spawn, boss
    spots, minibosses, wildlife, lore and maps. active = the quest can pick it now
    (HIDELocationFormlist). Maps and photos link only once they are on the server."""
    up = hideout_files()
    pic = lambda slug, fn: up.get(fn, "") if fn else ""
    # Duchess's own directions, one row per step, with the photo that goes under it.
    # Add as many steps as a cache needs. No photo name = no photo slot on that step.
    def directions(kind):
        steps = {}
        for r in data_tsv(f"{kind}_directions"):
            steps.setdefault((r["slug"], int(r[kind])), []).append((int(r["step"]), r["text"], r["photo"]))
        return lambda slug, n: [dict({"text": t}, **({"photo": pic(slug, p), "hasPhoto": True} if p else {}))
                                for _, t, p in sorted(steps.get((slug, n), []))]
    cache_steps, button_steps, lore_steps = directions("cache"), directions("button"), directions("lore")
    # floor_names.tsv: what each floor is called where the lowest is a basement (Forever Farm)
    with open(os.path.join(DATA, "floor_names.tsv"), encoding="utf-8") as fh:
        named = {(r["slug"], int(r["floor"])): r["name"] for r in csv.DictReader(fh, delimiter="\t")}
    lore = {}
    lp = os.path.join(DATA, f"lore_{CHANNEL}.json")
    if os.path.exists(lp):
        with open(lp, encoding="utf-8") as fh:
            lore = json.load(fh)
    # Lore checklist (29 Dec 2026): lore_order = the number each item has on the map and the
    # page (Duchess's route, a floor at a time) and its place in the story; lore_places = its
    # floor, written by render_hideout_lore_map.py. Not in lore_order = listed last.
    order = {r["ref"]: r for r in data_tsv("lore_order")}
    floors = {r["ref"]: r for r in data_tsv("lore_places")}
    for s, items in lore.items():
        items.sort(key=lambda i: int((order.get(i["ref"]) or {"lore": 999})["lore"]))
        for n, i in enumerate(items, 1):
            o, f = order.get(i["ref"]) or {}, floors.get(i["ref"]) or {}
            i.update({"n": n, "story": int(o["story"]) if o.get("story") else None, "written": o.get("written", ""),
                      "floor": int(f["floor"]) if f.get("floor") else None,
                      "floorName": (named.get((s, int(f["floor"]))) or f"Floor {f['floor']}") if f.get("floor") else "", "map": pic(s, f"{s}-lore-{n}-map.jpg"),
                      "photo": pic(s, f"{s}-lore-{n}-location.avif"), "steps": lore_steps(s, n)})
    words = lambda t: {w for w in re.findall(r"[a-z]+", t.lower()) if len(w) >= 5}
    out = {}
    for r in data_tsv("caches"):
        s = r["slug"]
        h = out.setdefault(s, {"name": r["hideout"], "slug": s, "active": r["hideout"].lower() in active, "caches": [], "points": [],
                               "bossSpots": 0, "minibossSpots": 0, "minibosses": [], "wildlife": [], "spots": [], "lore": lore.get(s, [])})
        n = int(r["n"])
        h["caches"].append({"id": r["ref"], "n": n, "level": int(r["level"]), "levels": int(r["levels"]), "floorName": named.get((s, int(r["level"])), ""),
                            "map": pic(s, f"{s}-cache-{n}-map.jpg"), "photo": pic(s, f"{s}-cache-{n}-location.avif"),
                            "closeup": pic(s, f"{s}-cache-{n}-close-up.avif"),
                            "steps": cache_steps(s, n)})
    for r in data_tsv("points"):
        h = out[r["slug"]]
        if r["kind"] in ("boss", "lieutenant", "miniboss", "wildcard") and r["on_map"] == "1":   # one Vault 63 miniboss marker is outside the building
            h["spots"].append({"kind": r["kind"], "n": int(r["n"]), "floor": r["floor"]})
        if r["kind"] in ("boss", "miniboss"):
            h[r["kind"] + "Spots"] += int(r["on_map"])
        elif r["kind"] in ("trap", "sentry", "bell", "wildcard"):
            base = f"{r['slug']}-wildcard-spawn" if r["kind"] == "wildcard" else f"{r['slug']}-button-{r['n']}"
            h["points"].append({"id": r["ref"], "kind": r["kind"], "n": int(r["n"]), "target": r["target"],
                                "sameFloorCaches": [int(x) for x in r["same_floor_caches"].split(",") if x],
                                "metresToBossSpot": int(r["metres_to_boss_spot"]),
                                "map": pic(r["slug"], r["map"]), "photo": pic(r["slug"], base + "-location.avif"),
                                "steps": button_steps(r["slug"], int(r["n"])) if r["kind"] != "wildcard" else []})
    enemy = lambda e, **kw: dict({"edid": e, "name": names.get(e) or {"PestControlBot": "Forever Farmworker", "Miniboss_FiltrationEfficiency": "Filtration Efficiency Unit",
                                                                       }.get(e.replace("HIDE_WL_", "").replace("_Walker", ""), e)}, **types.get(e, {}), **kw)
    for r in rows("FLST_Export_*_Entries.tsv"):
        m = re.match(r"^HIDE0\d(\w+?)MinibossActorFormList$", r.get("FLST_EDID") or "")
        if m:
            tok = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", m.group(1))
            h = next((x for x in out.values() if words(x["name"]) & words(tok)), None)
            if h and r.get("Entry_EDID") in types:
                e = enemy(r["Entry_EDID"])
                h["minibosses"].append(dict(e, photo=enemy_photo(up, e["name"])))
    for r in data_tsv("wildlife"):
        h = out.get(r["slug"])
        e = enemy(r["NPC_EDID"])
        dest = h["minibosses"] if "_Miniboss_" in r["NPC_EDID"] else h["wildlife"]
        if "_Miniboss_" in r["NPC_EDID"]:
            e["hidden"] = True                 # only woken by a button / the bell
        if all(x["name"] != e["name"] for x in dest):
            dest.append(e)
    KIND = (("cache-locations", "Hideout Caches"), ("button-locations", "Buttons"), ("wildcard-spawn", "Wildcard enemy spawn"), ("boss-spots", "Boss spots"), ("lore-locations", "Notes, holotapes and terminals"))
    for h in out.values():
        h["fullMaps"] = {k: {"name": h["name"], "desc": d, "file": f"{h['slug']}-{k}-map.jpg", "url": pic(h["slug"], f"{h['slug']}-{k}-map.jpg")} for k, d in KIND}
        if not any(p["kind"] != "wildcard" for p in h["points"]):
            h["fullMaps"].pop("button-locations")          # no buttons here, so no button map or page
        loc = next((x for x in locs if x["name"].lower() == h["name"].lower()), None)
        h["where"] = {"region": loc["region"], "near": loc["nearMarker"], "map": loc["map"]} if loc else None
    return sorted(out.values(), key=lambda h: (not h["active"], h["name"].lower()))


def main():
    gm_all = rows("GMRW_Export_*.tsv")
    gm = [g for g in gm_all if g.get("EDID", "").startswith("HIDE")]
    if not gm:
        print(f"[hideouts] no HIDE_ GMRW rows on {CHANNEL} - nothing to build.")
        return
    E = Engine()
    globs = {r["EDID"]: float(r["FLTV"]) for r in rows("GLOB_Export_*.tsv") if r.get("FLTV")}
    leads = {r["EDID"]: r for r in rows("BOOK_Export_*.tsv", exclude=("Locations",)) if r.get("EDID", "").startswith("HIDELead")}
    lead_by_diff = {}
    for edid, r in leads.items():
        k = edid.replace("HIDELead", "")
        lead_by_diff[k] = {"formid": r["FormID"], "edid": edid, "name": r.get("FULL", edid),
                           "difficulty": (r.get("FULL") or "").split(":")[-1].strip() or k}

    def xp_curve(ref):
        fid, edid, _ = ref_parts(ref)
        if not edid:
            return None
        pts = {L: E.d.curvs.interpolate(fid, L) for L in (50, 100, 200)}
        return {"curve": edid, "atLevel": {str(k): int(round(v)) for k, v in pts.items() if v is not None}}

    sett = {r["setting"]: float(r["value"]) for r in data_tsv("settings")}
    # Completion + bonus objective rows from HIDE_QuestReward_GMRW.
    diffs = {k: {"key": k, "name": (lead_by_diff.get(k) or {}).get("difficulty", k),
                 "lead": lead_by_diff.get(k), "completion": None, "timedBonus": None, "pack": None,
                 "recommendedLevel": int(sett["recommended_" + k]) if "recommended_" + k in sett else None} for k in DIFF_ORDER}
    pack_stages = {}
    for g in gm:
        if g["EDID"] != "HIDE_QuestReward_GMRW":
            continue
        stages = re.findall(r"GetStageDoneCurrentInstance\([^,]*,[^,]*, (\d+),", g.get("ConditionsFull") or g.get("Conditions") or "")
        diff = next((STAGE_DIFF[s] for s in stages if s in STAGE_DIFF), None)
        if not diff:
            continue
        fid, edid, sig = ref_parts(g.get("RewardedItem"))
        if sig == "LVLI":
            # A second stage = the boss was killed inside the time limit (stage 3000).
            # Until 27 Dec 2026 that row overwrote the real completion reward.
            slot = "timedBonus" if any(s not in STAGE_DIFF for s in stages) else "completion"
            diffs[diff][slot] = {"lvli": edid, "caps": glob_val(globs, g.get("NAM8_CapsGlobal")),
                                         "xp": xp_curve(g.get("XPCT_XPCurveTable")),
                                 "pools": [loose_mods(dict(pl, label=reward_label(pl["label"]))) for pl in E.pools(fid)]}
        elif sig == "ALCH":
            other = [s for s in stages if s not in STAGE_DIFF]
            pack_stages.setdefault(diff, set()).update(other)
            if not diffs[diff]["pack"]:
                loot = pack_loot_list(edid)
                diffs[diff]["pack"] = {"formid": fid, "edid": edid, "name": E.name(fid, edid),
                                       "lootList": E.d.lvli.edid_for(loot) if loot else "",
                                       "pools": [loose_mods(dict(pl, label=pack_label(pl["label"]))) for pl in E.pools(loot)] if loot else []}
            xp = xp_curve(g.get("XPCT_XPCurveTable"))
            if xp:
                diffs[diff]["pack"].setdefault("xpOnStage", {})[",".join(other)] = xp
    for k, st in pack_stages.items():
        if diffs[k]["pack"]:
            diffs[k]["pack"]["bonusObjectiveStages"] = sorted(st)

    # Hideout Caches + Drifter Loot Bag (CONT inventory from data/hideouts).
    cont = {}
    cp = os.path.join(DATA, f"containers_{CHANNEL}.tsv")
    if os.path.exists(cp):
        with open(cp, encoding="utf-8") as fh:
            for r in csv.DictReader((l for l in fh if not l.startswith("#")), delimiter="\t"):
                cont[r["CONT_EDID"]] = r
    for k in DIFF_ORDER:
        c = cont.get(f"HIDE_BonusContainer_{k}")
        diffs[k]["cache"] = ({"name": c["CONT_FULL"], "edid": c["CONT_EDID"], "lootList": E.d.lvli.edid_for(c["LVLI_FormID"]),
                              "pools": E.pools(c["LVLI_FormID"])} if c else None)

    # The Drifter.
    drifter = {"deathLoot": [], "lootBag": None, "questReward": None, "challengeReward": None, "plans": []}
    dl = next((f for f, e in E.d.lvli.edid_by_formid.items() if e == "HIDE_crLLD_Drifter_Rewards"), None)
    if dl:
        drifter["deathLoot"] = E.pools(dl)
    bag = cont.get("HIDE_Lootbag_Drifter")
    if bag:
        drifter["lootBag"] = {"name": bag["CONT_FULL"], "lootList": E.d.lvli.edid_for(bag["LVLI_FormID"]),
                              "pools": E.pools(bag["LVLI_FormID"])}
    for g in gm:
        if g["EDID"] == "HIDE_QuestReward_CapsAndXP_Drifter_GMRW":
            drifter["questReward"] = {"caps": glob_val(globs, g.get("NAM8_CapsGlobal")),
                                      "xp": glob_val(globs, g.get("NAM7_XPGlobal"))}
        elif g["EDID"] == "HIDE_ChallengeReward_Challenge_Lifetime_Drifter_GMRW" and not drifter["challengeReward"]:
            lg = ref_parts(g.get("QRLI_LegendaryItemRewardList"))
            rank = g.get("QRLR_LegendaryItemRewardRank") or ""
            drifter["challengeReward"] = {"legendaryList": lg[1], "rank": int(rank) if rank.isdigit() else None,
                                          "label": f"{rank}★ Legendary Item" if rank.isdigit() else lg[1]}
    drifter["plans"] = sorted({r.get("FULL") for r in rows("BOOK_Export_*.tsv", exclude=("Locations",))
                               if (r.get("EDID") or "").startswith("HIDE_Recipe_") and r.get("FULL")})

    # Leads: where each one drops (rng76 appearance_prob on every list that holds a
    # HIDE_LL_*_Leads list) + the Tinker's Workbench recipes.
    lead_sources = []
    for fid, edid in sorted(E.d.lvli.edid_by_formid.items(), key=lambda kv: kv[1]):
        if not (edid.startswith("HIDE_LL_") and edid.endswith("_Leads")) and edid != "HIDE_LL_CriticalCrafting_HardLead":
            continue
        inner = [ref_parts(e.get("LVLO_Reference")) for e in E.d.lvli.entries_by_list.get(fid, [])]
        targets = sorted({f for f, _, s in inner if s in ("BOOK", "MISC")})
        parents = []
        for p in sorted(E.d.lvli.parent_map.get(fid.upper(), set())):
            pe = E.d.lvli.edid_for(p)
            if pe.startswith("HIDE_"):
                continue
            order, name, how, url = LEAD_FROM.get(pe, (99, clean_label(pe), "Loot", ""))
            if pe not in LEAD_FROM:
                print("  [leads] no reader name for", pe)
            parents.append({"edid": pe, "label": name, "how": how, "url": url, "order": order,
                            "rate": round(lead_chance(E, p, fid), 4), "via": "loot list"})
        # quest rewards (GMRW) that pay this lead list out directly
        for g in gm_all:
            gf, ge, gs = ref_parts(g.get("RewardedItem"))
            if gf.upper() != fid.upper():
                continue
            conds = g.get("ConditionsFull") or g.get("Conditions") or ""
            parents.append({"edid": g.get("EDID", ""), "label": (g.get("ParentQuestDisplay") or g.get("EDID", "")).strip(),
                            "rate": fmt(max((E.R.appearance_prob(fid, t) for t in targets), default=0)),
                            "gmrwChance": round(parse_randompercent_multiplier(conds) * 100, 2), "via": "quest reward"})
        lead_sources.append({"list": edid, "label": clean_label(edid),
                             "gives": [E.name(t) for t in targets], "parents": parents})
    lead_shop, lead_first = lead_extras(E, {v["formid"].upper(): v["FULL"] if "FULL" in v else v["name"] for v in lead_by_diff.values()})
    misc = {r.get("EDID"): r.get("FULL") for r in rows("MISC_Export_*.tsv", exclude=("Refs",)) if r.get("FULL")}
    recipes = []
    curves = cobj_recipes.load_curve_tables(os.path.join(REPO, "data", "curvetables", "json"))
    for r in rows("COBJ_Export_*.tsv"):
        if (r.get("COBJ_EDID") or "").startswith("HIDE_co_Lead_"):
            comps = []
            # parse_fvpa gives the real quantity (curve Y), not the raw FVPA number.
            for ed, qty in cobj_recipes.parse_fvpa(r.get("FVPA"), curves).items():
                nm = ({"Caps001": "Caps"}.get(ed) or (leads.get(ed) or {}).get("FULL")
                      or misc.get(ed) or E.name("", ed) or ed)
                comps.append({"name": nm, "qty": qty})
            recipes.append({"makes": r.get("CNAM_FULL"), "workbench": "Tinker's Workbench" if "Tinkers" in (r.get("BNAM_EDID") or "") else r.get("BNAM_EDID"),
                            "components": comps})
    recipes.sort(key=lambda r: DIFF_ORDER.index(next((k for k, v in lead_by_diff.items() if v["name"] == r["makes"]), "Marked")))

    # Locations.
    locs, have = [], set()
    on_server = hideout_files()
    lp = os.path.join(DATA, f"locations_{CHANNEL}.tsv")
    if os.path.exists(lp):
        with open(lp, encoding="utf-8") as fh:
            for r in csv.DictReader(fh, delimiter="\t"):
                if r.get("name") in ("Vault 63",):      # the vault itself, not a Hideout
                    continue
                locs.append({"name": r["name"], "region": r["region"], "nearMarker": r["marker"],
                             "coords": [round(float(r["X"]), 1), round(float(r["Y"]), 1)],
                             # drawn by render_hideout_maps.py, uploaded under these names
                             "map": on_server.get(re.sub(r"[^a-z0-9]+", "-", r["name"].lower()).strip("-") + "-map.jpg", "")})
                have.add(r["name"].lower())
    in_files = []
    active = set()          # Hideouts the quest can pick right now
    flp = tsv_source.newest("FLST_Export_*_Entries.tsv", channel=CHANNEL, required=False)
    if flp:
        with open(flp, encoding="utf-8", errors="replace") as fh:
            for r in csv.DictReader(fh, delimiter="\t"):
                if r.get("FLST_EDID") == "HIDELocationFormlist":
                    full = (r.get("Entry_FULL") or "").strip()
                    if full and not full.isupper():
                        in_files.append(full)
                        active.add(full.lower())
    def _words(t):
        return {w for w in re.findall(r"[a-z]+", t.lower()) if len(w) >= 5}
    # A Hideout counts as mapped when it shares a real word with a marker name
    # (LCTN "Immortality Center" = marker "Vault 63 Immortality Sector").
    unmapped = [n for n in in_files if not any(_words(n) & _words(h) for h in have)]

    drifter_extras(drifter, globs, recipes, misc, locs, in_files)

    intro = next((g for g in gm if g["EDID"] == "HIDE_QuestReward_Intro_CantonBreadcrumb_GMRW"), None)
    intro_q = next((q.get("FULL - Name") for q in rows("QUEST_Export_*.tsv") if q.get("EDID") == "HIDE_Intro_CantonBreadcrumb"), "")
    steps = [{"kind": q["RowKind"].lower(), "index": int(q.get("Index") or 0), "text": q.get("Text") or ""}
             for q in rows("QUST2_Export_*_RewardQuests.tsv")
             if q.get("QuestEDID") == "HIDE_Intro_CantonBreadcrumb" and q.get("RowKind") in ("Log", "Objective")]
    msg = {m.get("MESG_EDID"): m.get("DESC") or "" for m in rows("MESGTXT_Export_*.tsv")}
    # Marshal Canton's dialogue choices, one list per turn. A choice that starts the same
    # scene again only brings the choices back; one that starts nothing ends the talk.
    lines = [x for x in rows("NPCDLG_Export_*_Lines.tsv") if x.get("QuestEDID") == "HIDE_Intro_CantonBreadcrumb"]
    talk, turns = [], {}
    for x in rows("NPCDLG_Export_*_Scenes.tsv"):
        if x.get("QuestEDID") == "HIDE_Intro_CantonBreadcrumb" and x.get("TopicRole") == "ESCS":
            ln = next((l for l in lines if l.get("TopicFormID") == x.get("TopicFormID") and l.get("PlayerPrompt")), None)
            if ln:
                to = ln.get("StartsScenes") or ""
                turns.setdefault(x["SceneEDID"], []).append({"text": ln["PlayerPrompt"].strip(),
                    "does": "end" if not to else "next"})
    for name, ch in turns.items():
        ends = any(c["does"] == "end" for c in ch)
        talk.append([dict(c, does="back" if ends and c["does"] == "next" else c["does"]) for c in ch])
    strange = strange_encounters.for_creature("drifter", CHANNEL)
    if strange:
        drifter["strange"] = strange
    # Bonus objectives, as the quest shows them ("(Bonus) Kill both Lieutenants").
    # Read every build so the guide follows the files (PTS Dec 2026 changed them).
    def _alias_words(m):
        a = re.sub(r"^(Actor|Ref|Loc)_|_(Bonus|Alias)$", "", m.group(1), flags=re.I)
        return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", a).replace("_", " ").lower()
    bonus = []
    for q in rows("QUST2_Export_*_RewardQuests.tsv"):
        t = (q.get("Text") or "").strip()
        if q.get("QuestEDID") == "HIDEHideoutQuest" and q.get("RowKind") == "Objective" \
                and t.lower().startswith("(bonus)"):
            t = re.sub(r"<Alias=([^>]+)>", _alias_words, t[len("(bonus)"):]).strip()
            bonus.append({"index": int(q.get("Index") or 0), "text": t[:1].upper() + t[1:]})
    bonus.sort(key=lambda b: b["index"])
    types, names_ = enemy_types(), npc_names()
    plc = places(active, locs, types, names_)
    doc = {
        "places": plc,
        "gangTypes": gang_types(types, names_),
        "drifterType": types.get("HIDE_LvlDrifter_Combatant_Marked"),
        "runRules": run_rules(globs, sett, plc),
        "rewardsChecklist": rewards_checklist(E, {
            i["formid"].upper(): (i["name"], i.get("base", "")) for pl in drifter["deathLoot"] for i in pl["items"]
            if i.get("base")}),
        "_meta": {"generated": datetime.date.today().isoformat(), "channel": CHANNEL,
                  "isPts": CHANNEL == "pts", "engine": "rng76"},
        "difficulties": [diffs[k] for k in DIFF_ORDER],
        "bonusObjectives": bonus,
        "drifter": drifter,
        "leads": {"items": [lead_by_diff[k] for k in DIFF_ORDER if k in lead_by_diff],
                  "sources": lead_sources, "recipes": recipes, "shop": lead_shop, "firstQuest": lead_first,
                  "drifterIntel": misc.get("HIDE_DrifterIntel") or E.name("00948FB6", "HIDE_DrifterIntel")},
        "introQuest": {"name": intro_q, "caps": glob_val(globs, intro.get("NAM8_CapsGlobal")) if intro else None,
                       "xp": xp_curve(intro.get("XPCT_XPCurveTable")) if intro else None,
                       "steps": steps, "talk": talk, "minLevel": glob_val(globs, "GLOB:HIDELeadMinLevel"),
                       "codedMessage": msg.get("HIDELeadIntroMessage", ""), "tooLow": msg.get("HIDELeadMinLevelMessage", "")},
        "locations": locs, "locationsWithoutMarker": unmapped,
        "fullMap": IMAGE_BASE + "hideout_locations.jpg",
    }
    out = os.path.join(OUT_DIR, "hideouts")
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "hideouts.json"), "w", encoding="utf-8", newline="\n") as fh:
        json.dump(doc, fh, indent=1, ensure_ascii=False)
    print(f"hideouts.json: {sum(1 for d in doc['difficulties'] if d['completion'])} completion tiers, "
          f"{sum(1 for d in doc['difficulties'] if d['pack'])} packs, {sum(1 for d in doc['difficulties'] if d['cache'])} caches, "
          f"{len(lead_sources)} lead lists, {len(recipes)} recipes, {len(locs)} locations (+{len(unmapped)} unmapped)")


if __name__ == "__main__":
    main()
