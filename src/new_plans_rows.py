#!/usr/bin/env python3
"""
new_plans_rows.py -- last touch-ups on the New Plans rows (Duchess, 2 Dec 2026).

Runs inside new_plans_sources.group_rows(), so every New Plans build (live and
PTS) gets it. Pure lookups, no rates, seconds.

1. Mods are still PLANS. A weapon or armour mod row (the recipe makes an OMOD)
   gets the blue plan picture instead of the yellow mod box, and a mod learnt
   with no plan book (scrap to learn, challenge reward) is named the way the
   game names a plan: "Plan: Jet Thrusters". Legendary mods ("Retaliator's")
   are left alone -- the game doesn't call those plans.
2. Recipes with no plan book (learnt on pick-up, challenge rewards) are named
   "Recipe: Fish Sauce". Recipes show the item they make, never the recipe
   paper; a row with no picture takes a same-named picture another page
   already hosts (FishSauce.avif from the fishing rewards).
3. Scoreboard / Atom Shop skins with no picture use their entitlement's own
   texture name to find the upload in the season folders on the server
   (and a Scoreboard plan with no picture is matched by its own EditorID,
   e.g. Plan: Mr. Moore -> score_s27_camp_ally_mrmoore.avif)
   (data/server_listing.tsv), e.g.
   season_images/season-27/score_s27_skin_weaponmodel_bow_vaulttec.avif.
   Main picture only.
4. Runs of spaces in names are tidied ("Plan:  Lightning Hit Outfit").

Since 12 Dec 2026 the same tidy also runs on dist/plan_master.json (and
underarmour.json), so the Weapon / Body Armour / Power Armour / Recipe ...
checklists follow the same rules as New Plans (Duchess: fixes given on one page
apply to every page). plan_master rows carry no type_group, so the row's own
role (weapon_role / armour_role "mod") and `type` stand in for it.
"""
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
LISTING = os.path.join(REPO, "data", "server_listing.tsv")
UPLOADS = "/wp-content/uploads/"
PLAN_ICON = UPLOADS + "guide-images/plan-checklist/plan-item-image.avif"
RECIPE_ICON = UPLOADS + "guide-images/plan-checklist/recipe-item-image.avif"

MOD_GROUPS = ("weapon-mod", "armour-mod")
_RX_MOD_BOX = re.compile(r"/(weapon|armou?r)_mod\.avif$", re.I)
_RX_LEGENDARY = re.compile(r"(^|_)mod_Legendary_", re.I)
_RX_PREFIX = re.compile(r"^(plan|recipe)\s*:", re.I)


def _season_index(path=LISTING):
    """{texture stem (lower): '/wp-content/uploads/season_images/...avif'}."""
    out = {}
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.startswith("#"):
                    continue
                rel = line.split("\t", 1)[0].strip()
                if not rel.lower().endswith(".avif") or "season_images/" not in rel:
                    continue
                stem = os.path.splitext(os.path.basename(rel))[0].lower()
                out.setdefault(stem, UPLOADS + rel.lstrip("/"))
    except OSError:
        pass
    return out


_HOSTED = None


def _norm(s):
    return re.sub(r"[^a-z0-9]+", "", (s or "").lower())


def _same_name_hosted(r, listing=LISTING):
    """A picture of the same item another page already hosts, matched on the
    item's name (Recipe: Fish Sauce -> .../fishing-challenges-rewards/
    FishSauce.avif). Only a single, unambiguous file counts; colour/scene
    variants (_c1, _l, -full) are skipped."""
    global _HOSTED
    if _HOSTED is None:
        _HOSTED = {}
        try:
            with open(listing, encoding="utf-8") as f:
                for line in f:
                    if line.startswith("#"):
                        continue
                    rel = line.split("\t", 1)[0].strip()
                    if not rel.lower().endswith(".avif"):
                        continue
                    stem = os.path.splitext(os.path.basename(rel))[0]
                    if re.search(r"(_c\d+|_l|-full)$", stem, re.I):
                        continue
                    _HOSTED.setdefault(_norm(stem), set()).add(UPLOADS + rel.lstrip("/"))
        except OSError:
            pass
    key = _norm(_RX_PREFIX.sub("", r.get("name") or ""))
    hits = _HOSTED.get(key) or set()
    return next(iter(hits)) if len(key) >= 6 and len(hits) == 1 else ""


def _group(r):
    """New Plans' type group, or the same answer from a plan_master row."""
    t = r.get("type_group") or r.get("group")
    if t:
        return t
    if r.get("weapon_role") == "mod":
        return "weapon-mod"
    if r.get("armour_role") == "mod":
        return "armour-mod"
    if r.get("weapon_role") in ("skin", "shop-skin") or r.get("armour_role") == "skin":
        return "skin"
    # plan_master's `type` is "recipe" for nearly every plan (CAMP, workshop
    # ...); only the Recipe page's rows are food / drink recipes.
    if r.get("plan_page") == "recipe" or r.get("consumable_group"):
        return "recipe"
    return r.get("plan_page") or ""


def _is_mod(r):
    t = _group(r)
    # mod bundles ("Security Baton Grip Mod Bundle #1") carry no cnam, so the
    # type group alone decides; store skins are never mods
    if r.get("shop_skin") or t == "skin":
        return False
    # an OMOD-making plan filed under Apparel (underarmour linings) or a
    # "Mod Bundle" plan with no single created object is still a mod plan
    return t in MOD_GROUPS or (r.get("cnam") or {}).get("sig") == "OMOD" \
        or bool(re.search(r"\bMod Bundle\b", r.get("name") or "", re.I))


_RX_EDID_HEAD = re.compile(r"^(SCORE_(S\d+_)?|ATX_)?Recipe_(workshop_)?", re.I)
_RX_EDID_TAIL = re.compile(r"_(Gold|Stamp|Caps)?Vendor$", re.I)


def _by_plan_edid(r, season):
    """Scoreboard art named after the plan's own EditorID:
    SCORE_Recipe_workshop_CAMP_Ally_MrMoore_GoldVendor -> camp_ally_mrmoore ->
    season_images/season-27/score_s27_camp_ally_mrmoore.avif. Only a single,
    unambiguous match counts."""
    edid = ((r.get("plan_item") or {}).get("edid") or "")
    tail = _RX_EDID_TAIL.sub("", _RX_EDID_HEAD.sub("", edid)).lower()
    if tail.count("_") < 2:
        return ""
    hits = [u for st, u in season.items()
            if st.endswith("_" + tail) and not re.search(r"_(c\d+|l)$", st)]
    return hits[0] if len(hits) == 1 else ""


def tidy(rows, listing=LISTING):
    stats = {"plan_icon": 0, "plan_named": 0, "skin_art": 0}
    season = None
    for r in rows:
        if r.get("name"):
            r["name"] = re.sub(r"\s{2,}", " ", r["name"]).strip()
        imgs = list(r.get("images") or [])
        first = str(imgs[0]) if imgs else ""

        if _is_mod(r):
            if not first or _RX_MOD_BOX.search(first):
                r["images"], r["image_source"] = [PLAN_ICON], "plan-icon"
                stats["plan_icon"] += 1
            edids = " ".join(((r.get(k) or {}).get("edid") or "") for k in ("cobj", "cnam"))
            if not r.get("plan_item") and not _RX_LEGENDARY.search(edids) \
                    and r.get("name") and not _RX_PREFIX.match(r["name"]):
                r.setdefault("game_name", r["name"])
                r["name"] = "Plan: " + r["name"]
                stats["plan_named"] += 1
            continue

        if r.get("recipe_only") and not r.get("shop_skin"):
            # food / drink recipes with no plan book read like the game's
            # recipe items: "Recipe: Fish Sauce" (Duchess, 2 Dec 2026)
            is_recipe = _group(r) == "recipe"
            if is_recipe and not r.get("plan_item") \
                    and r.get("name") and not _RX_PREFIX.match(r["name"]):
                r.setdefault("game_name", r["name"])
                r["name"] = "Recipe: " + r["name"]
                stats["recipe_named"] = stats.get("recipe_named", 0) + 1
            if not first and not is_recipe:
                r["images"], r["image_source"] = [PLAN_ICON], "plan-icon"
                stats["plan_icon"] += 1
                continue
            # Recipes show the ITEM they make, never the recipe paper
            # (Duchess, 2 Dec 2026) — falls through to the hosted-picture
            # lookups below.
            if first and first == RECIPE_ICON:
                r["images"], r["image_source"] = [], ""
                first = ""
            if first:
                continue

        if first:
            continue
        if season is None:
            season = _season_index(listing)
        tex = ((r.get("entitlement") or {}).get("texture") or "").strip().lower()
        url = season.get(tex, "") if tex else ""
        if not url and r.get("plan_item"):
            url = _by_plan_edid(r, season)
        if not url:
            url = _same_name_hosted(r, listing)
        if url:
            r["images"], r["image_source"] = [url], "season-upload"
            stats["skin_art"] += 1
    return stats
