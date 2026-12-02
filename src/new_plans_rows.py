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
   "Recipe: Fish Sauce", and get the blue plan picture if they have none.
3. Scoreboard / Atom Shop skins with no picture use their entitlement's own
   texture name to find the upload in the season folders on the server
   (data/server_listing.tsv), e.g.
   season_images/season-27/score_s27_skin_weaponmodel_bow_vaulttec.avif.
   Main picture only.
4. Runs of spaces in names are tidied ("Plan:  Lightning Hit Outfit").
"""
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
LISTING = os.path.join(REPO, "data", "server_listing.tsv")
UPLOADS = "/wp-content/uploads/"
PLAN_ICON = UPLOADS + "guide-images/plan-checklist/plan-item-image.avif"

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


def _is_mod(r):
    t = r.get("type_group") or r.get("group")
    # mod bundles ("Security Baton Grip Mod Bundle #1") carry no cnam, so the
    # type group alone decides; store skins are never mods
    return t in MOD_GROUPS and not r.get("shop_skin")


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
            if (r.get("type_group") or r.get("group")) == "recipe" and not r.get("plan_item") \
                    and r.get("name") and not _RX_PREFIX.match(r["name"]):
                r.setdefault("game_name", r["name"])
                r["name"] = "Recipe: " + r["name"]
                stats["recipe_named"] = stats.get("recipe_named", 0) + 1
            if not first:
                r["images"], r["image_source"] = [PLAN_ICON], "plan-icon"
                stats["plan_icon"] += 1
            continue

        tex = ((r.get("entitlement") or {}).get("texture") or "").strip().lower()
        if not first and tex:
            if season is None:
                season = _season_index(listing)
            url = season.get(tex)
            if url:
                r["images"], r["image_source"] = [url], "season-upload"
                stats["skin_art"] += 1
    return stats
