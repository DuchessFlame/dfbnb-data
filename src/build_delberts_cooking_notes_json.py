#!/usr/bin/env python3
"""
build_delberts_cooking_notes_json.py - Plan Checklists > Delbert's Cooking Notes
(/df/plan-checklists/delberts-cooking-notes/)                 Duchess, 18 Dec 2026

One entry per sheet-paper recipe: where it spawns, directions, photos, and what the
dish does. Renderer: df-bnb-delberts-cooking-notes.js.

HAND-KEPT   data/delberts_cooking_notes/notes.json   order, directions (Duchess's
            words), tips, photo names.
GAME FILES  everything else, re-read on every build (live = tsv/, PTS = tsv/pts/):
  BOOK2_Export     the note's placement (test cells are skipped)
  BOOK_Export      the note's in-game name
  COBJ_Export      recipe taught by the note (GNAM) -> dish (CNAM) + ingredients
                   (counts through data/curvetables)
  ALCH_Export      the dish; effects via build_farming_used_for.build_consumption
  MGEFKW / PERKEP  which effects Carnivore / Herbivore and the two food magazines
                   really multiply. A perk only touches effects with its keyword
                   (SURV_EffectTypeFoodBuff / FoodHunger / FoodHealing), so AP
                   refill and thirst stay at x1. Nothing is assumed.
  all_locations    nearest map marker + region, checked against notes.json

OUTPUT  <outdir>/delberts_cooking_notes.json
Pictures are only linked once they are on data/server_listing.tsv.

Run in CI from build_new_plans_json.py (live + PTS) and, for pictures only, from
add_plan_images.py (Refresh Images), so no workflow file changes are needed.

Usage: python src/build_delberts_cooking_notes_json.py          (live -> dist/)
       python src/build_delberts_cooking_notes_json.py --pts    (PTS -> dist/pts/)
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import math
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import tsv_source                              # noqa: E402
import build_farming_used_for as used_for      # noqa: E402
import build_cobj_recipes_json as cobj         # noqa: E402
import build_food_buff_calculator_json as food  # noqa: E402
from build_recipe_guide_json import WORKBENCH_PRETTY  # noqa: E402

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))

HAND = os.path.join(REPO, "data", "delberts_cooking_notes", "notes.json")
LISTING = os.path.join(REPO, "data", "server_listing.tsv")
CURVES = os.path.join(REPO, "data", "curvetables", "json")
OUT_NAME = "delberts_cooking_notes.json"
UPLOADS = "/wp-content/uploads/"
DISH_DIR = UPLOADS + "guide-images/plan-checklist/recipes/"
APPALACHIA = "APPALACHIA"
TEST_CELLS = re.compile(r"^(Debug|Test|zz)", re.I)

# Ingredient record -> the word a player knows (the rest come from the item's own name).
INGREDIENT_NAMES = {
    "c_Wood": "Wood", "c_Bone": "Bone",
    "LL_Meat_SquirrelMeat": "Squirrel Bits", "LL_Meat_RadstagMeat": "Radstag Meat",
    "LL_CookingFlavor_Spices": "Spices", "LL_Food_Single_VegetableCorn": "Corn",
    "LL_Food_Single_VegetableTato": "Tato", "LL_Drink_Alcohol_Bourbon": "Bourbon",
}
# Every magazine whose perk multiplies a food / drink effect (checked against all Magazine_*Perk entries, 18 Dec 2026).
MAGAZINES = (("Magazine_Backwoodsman06Perk", "Backwoodsman 6"),
             ("Magazine_Backwoodsman08Perk", "Backwoodsman 8"),
             ("Magazine_LiveAndLove03Perk", "Live & Love 3"))


def _warn(msg):
    print(f"[delberts-notes] WARNING: {msg}")


def _rows(data_dir, pattern, exclude=None, required=True):
    path = tsv_source.newest(os.path.join(data_dir, pattern), exclude=exclude, required=required)
    if not path:
        return []
    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
        return list(csv.DictReader(fh, delimiter="\t"))


# ---------------------------------------------------------------- pictures

def _listing():
    out = set()
    if os.path.exists(LISTING):
        with open(LISTING, encoding="utf-8") as fh:
            for ln in fh:
                if not ln.startswith("#"):
                    out.add(ln.split("\t", 1)[0].strip())
    return out


def link_pictures(doc, listing=None):
    """Fill every picture url that is on the server; blank the rest."""
    have = _listing() if listing is None else listing
    missing = []

    def url(u):
        if not u:
            return ""
        if u.replace(UPLOADS, "", 1) in have:
            return u
        missing.append(u)
        return ""

    base = doc["image_dir"]
    doc["intro"]["image_url"] = url(base + doc["intro"]["image"] + ".avif")
    for g in doc["groups"]:
        for n in g["notes"]:
            n["image_top"] = url(f"{base}{n['slug']}-location.avif")
            n["image_bottom"] = url(f"{base}{n['slug']}-close-up.avif") if n.get("has_close_up") else ""
            if n.get("dish"):
                n["dish"]["image"] = next((DISH_DIR + s + ".avif" for s in n["dish"]["image_slugs"]
                                           if (DISH_DIR + s + ".avif").replace(UPLOADS, "", 1) in have), "")
    doc["maps"] = [m for m in doc["all_maps"] if url(m["url"])]
    doc["missing_images"] = missing
    return doc


def refresh_pictures():
    """Refresh Images run: re-link the pictures in the built files, live and PTS."""
    for rel in (OUT_NAME, os.path.join("pts", OUT_NAME)):
        path = os.path.join(REPO, "dist", rel)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8") as fh:
            doc = json.load(fh)
        _write(path, link_pictures(doc))
        print(f"[delberts-notes] pictures re-linked in dist/{rel}: {len(doc['missing_images'])} not on the server yet")


# ---------------------------------------------------------------- game data

def _all_locations(outdir, pts):
    tries = [os.path.join(outdir, "locations", "all_locations.json")]
    if pts:
        tries.append(os.path.join(REPO, "dist", "pts", "locations", "all_locations.json"))
    tries.append(os.path.join(REPO, "dist", "locations", "all_locations.json"))
    for p in tries:
        if os.path.exists(p):
            with open(p, encoding="utf-8") as fh:
                d = json.load(fh)
            return [{"name": l["name"], "region": r.get("region") or r.get("name") or "", "x": l.get("x"), "y": l.get("y")}
                    for r in d.get("regions", []) for l in r.get("locations", []) if not l.get("cut")]
    _warn("no all_locations.json: regions left blank")
    return []


def _placements(data_dir):
    out = {}
    for r in _rows(data_dir, "BOOK2_Export_*.tsv"):
        world, cell = (r.get("worldspace") or "").strip(), (r.get("cell") or "").strip()
        if TEST_CELLS.match(cell) or (world and world != APPALACHIA) or not r.get("ref_formid"):
            continue
        out.setdefault(r["item_formid"].strip().upper(), {})[r["ref_formid"].strip().upper()] = {
            "ref": r["ref_formid"].strip().upper(), "cell": cell, "interior": not world,
            "cell_name": (r.get("loc_name") or "").strip() if not world else "",
            "x": float(r["x"]), "y": float(r["y"]), "z": float(r["z"])}
    return {k: list(v.values()) for k, v in out.items()}


class Multipliers:
    """Carnivore / Herbivore / magazine multipliers per (dish, effect), from the perks."""

    def __init__(self, data_dir, alch):
        self.mgef_kw, mgef_perk = {}, {}
        for r in _rows(data_dir, "MGEFKW_Export_*.tsv"):
            self.mgef_kw[r["EDID"].strip()] = set(re.findall(r"(\w+)\s*\[", r.get("Keywords_Flat") or ""))
        for r in _rows(data_dir, "MGEF_Export_*.tsv", exclude="_Explosions"):
            mgef_perk[(r.get("EDID") or "").strip()] = food.first_edid(r.get("PerkToApply"))
        perkep = _rows(data_dir, "PERKEP_Export_*.tsv")
        item_kws = set().union(*(self.item_kw(a) for a in alch.values()))
        eff_kws = set().union(*self.mgef_kw.values())
        perks = {"carnivore": [], "herbivore": []}
        for r in _rows(data_dir, "SPEL_Export_*_EFFECTS.tsv"):
            key = {"Mutation_Carnivore": "carnivore", "Mutation_Herbivore": "herbivore"}.get((r.get("SPEL_EDID") or "").strip())
            p = mgef_perk.get((r.get("EFID_MGEF_EDID") or "").strip()) if key else None
            if p and p not in perks[key]:
                perks[key].append(p)
        self.diet = {k: [x for p in v for x in food.perk_rules(perkep, p, item_kws, eff_kws)] for k, v in perks.items()}
        self.mags = [(name, food.perk_rules(perkep, p, item_kws, eff_kws)) for p, name in MAGAZINES]
        for k, v in list(self.diet.items()) + self.mags:
            if not v:
                raise SystemExit(f"[delberts-notes] no perk rules found for {k}: check the PERKEP / MGEF exports")

    @staticmethod
    def item_kw(row):
        return set(re.findall(r"(\w+)\s*\[", row.get("Keywords_Flat") or ""))

    def for_effect(self, item_kw, mgef_edid):
        ek = self.mgef_kw.get(mgef_edid, set())
        diet = {k: [food.mult_for(r, item_kw, ek, "normal"), food.mult_for(r, item_kw, ek, "super")]
                for k, r in self.diet.items()}
        mags = [{"name": n, "x": x} for n, x in ((n, food.mult_for(r, item_kw, ek, "normal")) for n, r in self.mags) if x != 1]
        return diet, mags


def _effects(fid, name, data_dir, item_kw, mult, rows):
    """build_consumption's effects with real multipliers. rows = the dish's ALCH effect rows."""
    cons = used_for.build_consumption(fid, data_dir, name) or {}
    left = [(used_for._clean_effect_name(r.get("MGEF_FULL") or r.get("MGEF_EDID") or ""), (r.get("MGEF_EDID") or "").strip())
            for r in rows]
    out = []
    for e in cons.get("effects", []):
        edid = next((m for n, m in left if n == e["name"]), "")
        diet, mags = mult.for_effect(item_kw, edid)
        row = {"label": e["label"].lstrip("+"), "value": e["value"], "unit": e["unit"], "sign": bool(e["sign"]),
               "duration": e.get("duration"), "mgef": edid, "diet": diet, "magazines": mags}
        if edid == "RestoreActionPointsFood":       # per second in the files: show what you get in total
            sec = next((s for r, s in ((r, _seconds(r, data_dir)) for r in rows) if r["MGEF_EDID"].strip() == edid), None)
            row.update(label="Restores Action Points", value=round(e["value"] * (sec or 1), 2), sign=False)
        elif edid.startswith("SURV_AddThirst"):
            row.update(label="Increases Thirst", unit="seconds", sign=False)
        elif edid == "FortifyActionPointRegenFood":
            row["unit"] = "percent"
        out.append(row)
    return cons, out


def _join(items):
    return " and ".join([", ".join(items[:-1]), items[-1]] if len(items) > 1 else items)


BUFF_WORDS = {"Restores Health": "healing", "Satisfies Hunger": "hunger", "Quenches Thirst": "thirst",
              "Heal Rate": "heal rate", "Damage Resist": "damage resist"}


def buff_note(effects):
    """Which diet mutation buffs this dish (the page lists magazines in their own table), worked out from the perk rules (notes.json: "buff_note": true)."""
    out = []
    for key in ("carnivore", "herbivore"):
        up = [BUFF_WORDS.get(e["label"], e["label"]) for e in effects if e["diet"][key][0] > 1]
        if up:
            out.append(f"Buffed by {key.capitalize()} and Strange in Numbers: {_join(up)}.")
    return " ".join(out)


def _seconds(row, data_dir):
    globs = used_for._load_globs(data_dir)
    g = (row.get("DURG_GLOB_EDID") or "").strip()
    return globs.get(g) if g in globs else used_for._safe_num(row.get("EFIT_Duration"))


def _slug_old(name):
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def build(data_dir=None, outdir=None, pts=None):
    data_dir = data_dir or os.path.join(REPO, "tsv")
    if pts is None:
        pts = os.path.basename(os.path.normpath(data_dir)) == "pts"
    outdir = outdir or os.path.join(REPO, "dist", *(["pts"] if pts else []))
    with open(HAND, encoding="utf-8") as fh:
        hand = json.load(fh)

    ids = {n["form_id"] for g in hand["groups"] for n in g["notes"]}
    books = {r["FormID"].strip().upper(): r for r in _rows(data_dir, "BOOK_Export_*.tsv", exclude="_Locations")}
    # A new Delbert note in the files must not be missed.
    for fid, r in books.items():
        if "RSVP02_Keyword_DelbertRecipes" in "|".join(str(v) for v in r.values()) and fid not in ids:
            _warn(f"new Delbert note in the files, not on the page: {r.get('FULL')} [{fid}]")
    placed = _placements(data_dir)
    marks = _all_locations(outdir, pts)
    region_of = {m["name"]: m["region"] for m in marks}
    cobjs = _rows(data_dir, "COBJ_Export_*.tsv")
    by_book, by_edid = {}, {}
    for r in cobjs:
        by_edid[r["COBJ_EDID"].strip()] = r
        if (r.get("GNAM_FormID") or "").strip():
            by_book.setdefault(r["GNAM_FormID"].strip().upper(), r)
    alch = {r["ALCH_FormID"].strip().upper(): r for r in _rows(data_dir, "ALCH_Export_*.tsv", exclude="_Effects")}
    alch_name = {r["ALCH_EDID"].strip(): (r.get("FULL") or "").strip() for r in alch.values()}
    fx = {}
    for r in _rows(data_dir, "ALCH_Export_*_Effects.tsv"):
        fx.setdefault(r["ALCH_FormID"].strip().upper(), []).append(r)
    mult = Multipliers(data_dir, alch)
    curves = cobj.load_curve_tables(CURVES)
    listing = _listing()

    groups, n_spawn, regions, num = [], 0, set(), 0
    for g in hand["groups"]:
        notes = []
        for h in g["notes"]:
            num += 1
            fid = h["form_id"]
            book = books.get(fid)
            spots = placed.get(fid, [])
            if not book or not spots:
                _warn(f"{h['title']} [{fid}]: {'not in the files' if not book else 'no spawn in the game world'}")
            for s in spots:
                if s["interior"]:
                    near = s["cell_name"]
                else:
                    near = min((m for m in marks if m["x"] is not None),
                               key=lambda m: math.hypot(m["x"] - s["x"], m["y"] - s["y"]), default={"name": h["marker"]})["name"]
                if near != h["marker"]:
                    _warn(f"{h['title']}: files say {near}, page says {h['marker']}")
            region = region_of.get(h["marker"], "")
            n_spawn += len(spots)
            if region:
                regions.add(region)
            n = {"n": num, "id": fid, "slug": h["slug"], "title": h["title"], "fast_travel": h["marker"], "region": region,
                 "directions": h["directions"], "tips": h.get("tips", []), "buff_tips": h.get("buff_tips", []),
                 "recipe": not h.get("not_a_recipe"), "spawns": spots,
                 "has_close_up": f"{h['slug']}-close-up.avif" in CLOSE_UPS}
            tech = [{"t": "Note (BOOK)", "r": [["FormID", fid], ["EDID", (book or {}).get("EDID", "")], ["Name", (book or {}).get("FULL", "")]]}]
            for s in spots:
                tech.append({"t": "Spawn (REFR)", "r": [["FormID", s["ref"]], ["Cell", s["cell"]],
                                                        ["X, Y, Z", f"{s['x']:.0f}, {s['y']:.0f}, {s['z']:.0f}"]]})
            rec = by_book.get(fid)
            linked = rec is not None
            if rec is None and h.get("dish_recipe"):
                rec = by_edid.get(h["dish_recipe"])
            if rec is None and not h.get("not_a_recipe"):
                _warn(f"{h['title']}: no recipe found")
            if rec is not None:
                dish_id = rec["CNAM_FormID"].strip().upper()
                dish = alch.get(dish_id, {})
                name = (dish.get("FULL") or rec["CNAM_FULL"]).strip()
                kw = mult.item_kw(dish)
                cons, effects = _effects(dish_id, name, data_dir, kw, mult, fx.get(dish_id, []))
                n["dish"] = {"name": name, "weight": cons.get("weight"), "value": cons.get("value"),
                             "keywords": cons.get("keywords", []), "effects": effects,
                             "image_slugs": [_slug_old(h["title"]), _slug_old(name)]}
                n["ingredients"] = [{"name": INGREDIENT_NAMES.get(e) or alch_name.get(e) or e, "qty": q}
                                    for e, q in cobj.parse_fvpa(rec["FVPA"], curves).items()]
                for i in n["ingredients"]:
                    if "_" in i["name"]:
                        _warn(f"{h['title']}: no plain name for ingredient {i['name']}")
                bench = rec.get("BNAM_EDID", "").strip()
                n["workbench"] = WORKBENCH_PRETTY.get(bench) or rec.get("BNAM_FULL", "").strip() or "Cooking Station"
                if bench not in WORKBENCH_PRETTY:
                    _warn(f"{h['title']}: unknown workbench {bench or '(none)'} - check the Made at line")
                if h.get("buff_note"):
                    n["buff_tips"] = [t for t in [buff_note(effects)] if t] + n["buff_tips"]
                need = next((i for i in n["ingredients"] if i["name"] == h.get("always_needs")), None)
                if need:
                    n["ingredient_tips"] = [f"The {need['name']} is always needed ({need['qty']} each time)."]
                elif h.get("always_needs"):
                    _warn(f"{h['title']}: {h['always_needs']} is no longer an ingredient")
                tech.append({"t": "Recipe (COBJ)", "r": [["FormID", rec["COBJ_FormID"]], ["EDID", rec["COBJ_EDID"]],
                                                         ["Learnt from", f"{rec.get('GNAM_FULL', '')} [{rec.get('GNAM_FormID', '')}]"]]})
                tech.append({"t": "Dish (ALCH)", "r": [["FormID", dish_id], ["EDID", rec["CNAM_EDID"]]]})
                if not linked:
                    # Goes away by itself if Bethesda links the note to a recipe.
                    n["tips"] = n["tips"] + [f"In the game files, this note isn't linked to a recipe, so it may not teach you anything. "
                                             f"{name} is learned from the normal \"{rec.get('GNAM_FULL')}\" instead."]
                    _warn(f"{h['title']}: the files do not link this note to a recipe; {name} is learnt from {rec.get('GNAM_FULL')}")
            n["technical"] = tech
            notes.append(n)
        groups.append({"key": g["key"], "title": g["title"], "blurb": g.get("blurb", ""), "notes": notes})

    base = hand["image_dir"]
    doc = {"version": 1, "generated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
           "channel": "pts" if pts else "live", "title": hand["title"], "image_dir": base,
           "total_spawns": n_spawn, "total_regions": len(regions),
           "modifiers": {"sin_abbr": "SIN", "sin_label": "Strange in Numbers",
                         "magazines": [name for _, name in MAGAZINES],
                         "glowing_gut": used_for.build_modifiers(data_dir).get("glowing_gut", [])},
           "intro": hand["intro"], "groups": groups,
           "all_maps": _maps(base, groups)}
    link_pictures(doc, listing)
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, OUT_NAME)
    _write(path, doc)
    print(f"[delberts-notes] wrote {os.path.relpath(path, REPO)}: {num} notes, {n_spawn} spawns, {len(regions)} regions, "
          f"{len(doc['missing_images'])} pictures not on the server yet")
    return doc


def _maps(base, groups):
    """Every map src/render_delberts_cooking_notes_maps.py draws, in the Maps expand's order."""
    notes = [n for g in groups for n in g["notes"]]
    out = [{"name": "Full 4K spawn map", "desc": "Every note", "url": base + "delberts-cooking-notes-map.jpg"},
           {"name": "Numbered 4K map", "desc": "Matches the list", "url": base + "delberts-cooking-notes-map_numbered.jpg"}]
    for reg in sorted({n["region"] for n in notes if n["region"]}, key=lambda r: re.sub(r"^The ", "", r)):
        nums = [str(n["n"]) for n in notes if n["region"] == reg]
        out.append({"name": reg, "desc": ("Note " if len(nums) == 1 else "Notes ") + ", ".join(nums),
                    "url": f"{base}delberts-cooking-notes-{reg.lower().replace(' ', '-')}-map.jpg"})
    for n in notes:
        for s in n["spawns"]:
            if s["interior"]:
                out.append({"name": s["cell_name"], "desc": f"Note {n['n']} (inside)",
                            "url": f"{base}{_slug_old(n['region'])}-{_slug_old(s['cell_name'])}-cell-map.jpg"})
    return out


# Notes with a second, closer photo (06 Guide Images on Duchess's PC).
CLOSE_UPS = {s + "-close-up.avif" for s in (
    "delberts-bunless-cramburger", "delberts-corn-pone", "delberts-delicious-deerskins",
    "delberts-mountain-hocks", "delberts-mud-cookie", "delberts-sunshine-oil", "delberts-traditional-chitlins")}


def _write(path, doc):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def main():
    ap = argparse.ArgumentParser(description="Delbert's Cooking Notes page data")
    ap.add_argument("--pts", action="store_true", help="read tsv/pts, write dist/pts")
    ap.add_argument("--data-dir")
    ap.add_argument("--outdir")
    a = ap.parse_args()
    build(a.data_dir or os.path.join(REPO, "tsv", *(["pts"] if a.pts else [])), a.outdir, a.pts or None)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
