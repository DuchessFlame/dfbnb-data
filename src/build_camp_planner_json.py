#!/usr/bin/env python3
"""
build_camp_planner_json.py - data for the DF CAMP Build Planner page (Dec 2026).

Generative: every item comes from the game's own Build Menu (WORKSHOP_Export
json) and the patch-day exports, so new walls, floors, Atom Shop items and
wallpapers show up on their own after a patch. Nothing is typed.

Reads (newest of each, tsv/ or tsv/pts/):
  WORKSHOP_Export_*.json        the Build Menu: categories -> recipes
  COBJ / COBJ2 / LVLI / ENTM / BOOK / GLOB / CNDF ...   via build_build_menu_items_json.Data
                                (recipe -> variants, Atom Shop names, plans, scrap, build limits)
  STATNAMES_Export_*.tsv        per object: budget multiplier, bounds, model, snap template,
                                placement flags, attach slots (tools/export_from_esm.py)
  SNAPS_Export_*_Templates/_Nodes.tsv   snap templates + snap points
  OMOD_Export_*.tsv + _Properties   wallpapers (attach point ap_wallpaper)
  LCTN / CONT / GMST / KYWD     CAMP budget, build radius, build height, menu names

Writes dist/camp_planner/ (--pts: dist/pts/camp_planner/):
  settings.json   budget, radius, grid, height
  menu.json       categories -> sub-categories -> recipes (light: names + item ids)
  items_<category>.json   the objects each category's recipes place
  snaps.json      the snap templates the items use, and every snap point
  wallpapers.json the wallpapers and which walls take them

Where an item comes from (15 Dec 2026): items[].sources, one entry per way to get it,
worked out with the same rules as the CAMP item pages so the two never disagree:
  build_camp_items_json.resolve_obtain (ENTM EDID -> Atom Shop / Scoreboard season /
  Fallout 1st / Community) and gold_vendor.index (ENTM -> gold-vendor plan, vendor,
  rank, price). Before this every entitlement was called "Atom Shop", so scoreboard
  items were mislabelled and Gold Bullion items had no tag.

  python src/build_camp_planner_json.py [--pts]
"""
import argparse, collections, datetime, json, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_build_menu_items_json as B   # noqa: E402  Data(), leaves(), fid(), rows(), newest()
import build_camp_items_json as C         # noqa: E402  plan + scrap helpers
import gold_vendor                        # noqa: E402  ENTM -> gold-vendor plan (Gold Bullion route)

CAMP_WORKBENCH = "WorkshopWorkbenchCamp"
CAMP_LOCATION = "CampDefaultLocation"
GRID_PIECE = "workshop_WrhsFloorFoundation01"     # the standard concrete foundation
SKIP_CATS = {"History", "Favorites", "Quest", "Testing",   # empty or not real CAMP items
             "Wallpapers", "Locks"}                       # applied in Modify mode, not placed (wallpapers.json)
DEAD = B.DEAD


def _pages_cut(dist):
    """ENTM FormIDs the CAMP pages keep off the site (unfinished or cut items,
    e.g. the Knick Knack Table still on the Cat Tree's model, 20 Dec 2026)."""
    out = set()
    for name in ("pet-furniture", "pets", "collectrons", "fridges", "cryos"):
        try:
            rows = json.load(open(os.path.join(dist, name + ".json"), encoding="utf-8"))["items"]
        except (OSError, ValueError, KeyError):
            continue
        out |= {str(r.get("entmFormId") or "").upper() for r in rows if r.get("cutContent")}
    out.discard("")
    return out



def props(r):
    out = {}
    for i in range(1, 40):
        av = (r.get(f"Prop_{i}_AV") or "").strip()
        if not av:
            if f"Prop_{i}_AV" not in r:
                break
            continue
        out[av] = C.safe_float(r.get(f"Prop_{i}_Val") or "")
    return out


def nums(s):
    return [float(x) for x in (s or "").split()] if s else []


def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")


MINI_RE = re.compile(r"^SCORE_MiniSeason_(?:\d{4}_)?([A-Za-z]+)_ENTM_", re.I)
EVENT_RE = re.compile(r"^DE\d{4}_([A-Za-z]+)_ENTM_", re.I)


def _words(camel):
    """SunsetStranger -> Sunset Stranger (all-caps runs like MMMFE stay together)."""
    return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", camel).replace("Of", "of").strip()


def sources_for(ents, D, GV):
    """Every way to get an item, from its entitlements (ENTM). Same rules as the CAMP
    item pages: gold_vendor for Gold Bullion, resolve_obtain for the rest."""
    out, seen = [], set()
    for x in ents:
        edid = D.entm[x].get("EDID") or ""
        ob = C.resolve_obtain(edid, {})
        season = ob.get("seasonNumber")
        g = GV.details_for_entm(x) if GV else None
        if g:
            s = {"type": "gold", "plan": g.get("plan_name") or "", "vendor": g.get("vendor") or "",
                 "cost": C.safe_int(g.get("cost") or 0) or None}
            for k_out, k_in in (("rank", "rank"), ("faction", "faction")):
                if g.get(k_in):
                    s[k_out] = g[k_in]
            if g.get("minerva_cost"):
                s["minervaCost"] = C.safe_int(g["minerva_cost"])
            if season:
                s["season"] = season
        elif ob["method"] == "scoreboard":
            s = {"type": "scoreboard", "season": season}
            theme = C._SEASON_THEMES.get(season, "")
            if theme:
                s["theme"] = theme
        elif ob["method"] in ("atom", "f1", "community"):
            s = {"type": ob["method"]}
        elif MINI_RE.match(edid):                 # SCORE_MiniSeason_2025_SunsetStranger_ENTM_...
            s = {"type": "miniseason", "name": _words(MINI_RE.match(edid).group(1))}
        elif EVENT_RE.match(edid):                # DE2024_Halloween_ENTM_... (seasonal events)
            s = {"type": "event", "name": _words(EVENT_RE.match(edid).group(1))}
        elif edid.startswith("Babylon_"):         # Babylon = Nuclear Winter (removed mode)
            s = {"type": "nuclearwinter"}
        else:
            continue
        key = json.dumps(s, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(s)
    return out


def build(ch):
    D = B.Data(ch)
    try:
        GV = gold_vendor.index(ch)
    except Exception as ex:          # no gold data: the other sources still work
        print(f"[warn] gold vendor index: {ex}")
        GV = None
    nw = lambda pat, **kw: B.newest(pat, ch, **kw)
    pages_cut = _pages_cut(D.dist)
    stat = {B.fid(r["FormID"]): r for r in B.rows(nw("STATNAMES_Export_*.tsv"))}
    if not stat or "BudgetMultiplier" not in next(iter(stat.values())):
        sys.exit("STATNAMES export missing or old - run: python tools/export_from_esm.py STATNAMES SNAPS")
    kname = {}
    for r in B.rows(nw("KYWD_Export_*.tsv", exclude=["_Refs"])):
        if (r.get("EDID") or "").startswith("Workshop2_"):
            kname[r["EDID"]] = C.clean_str(r.get("FULL_Name") or r.get("FULL") or "")

    # ------------------------------------------------ settings
    loc = next((r for r in B.rows(nw("LCTN_Export_*_LCTN.tsv")) if r.get("LCTN_EDID") == CAMP_LOCATION), {})
    cont = next((r for r in B.rows(nw("CONT_Export_*.tsv", exclude=["Sally", "_Refs", "Placements"]))
                 if r.get("EDID") == CAMP_WORKBENCH), {})
    gm = {r.get("EDID"): r for r in B.rows(nw("GMST_Export_*.tsv"))}
    grid = stat.get(next((f for f, r in stat.items() if r["EDID"] == GRID_PIECE), ""), {})
    gmin, gmax = nums(grid.get("BoundsMin")), nums(grid.get("BoundsMax"))
    settings = {
        "budget": props(loc).get("WorkshopBudgetLocation"),
        "budgetFrom": f"{CAMP_LOCATION} WorkshopBudgetLocation",
        "budgetNote": "Item cost = multiplier (WorkshopBudgetObjectMultiplier) x base cost. "
                      "The base cost is worked out on Bethesda's server; 1 is used until confirmed.",
        "radius": props(cont).get("WorkshopBuildRadius"),
        "radiusFrom": f"{CAMP_WORKBENCH} WorkshopBuildRadius",
        "shape": "sphere",
        "buildHeight": C.safe_float((gm.get("fWorkshopBuildHeight") or {}).get("Value") or ""),
        "grid": (gmax[0] - gmin[0]) if gmin and gmax else None,
        "units": "game units (about 1.43 cm)",
    }

    # ------------------------------------------------ items + menu
    used_snaps, menu, by_cat = set(), [], collections.defaultdict(dict)
    for cat in D.menu:
        cedid = cat["CategoryKeyword"]["FormEditorID"]
        ckey = cedid.replace("Workshop2_MainCategory_", "")
        if ckey in SKIP_CATS:
            continue
        cname = kname.get(cedid) or ckey
        mc = {"key": slug(ckey), "name": cname, "subs": []}
        for sub in cat.get("SubCategories") or []:
            sedid = sub["CategoryKeyword"]["FormEditorID"]
            sc = {"key": slug(sedid.split("_SubCategory_")[-1]),
                  "name": kname.get(sedid) or sedid.split("_SubCategory_")[-1].replace("_", " "), "recipes": []}
            for rec in sub.get("Recipes") or []:
                recipe = "%08X" % int(rec["FormID"])
                cobj = D.cobj.get(recipe, {})
                if DEAD.search(cobj.get("COBJ_EDID") or ""):
                    continue
                cnam = B.fid(cobj.get("CNAM_FormID"))
                objs = B.leaves(D, cnam, set()) if cnam else []
                gnam = B.fid(cobj.get("GNAM_FormID"))
                book = C.parse_book_for_plan(D.book.get(gnam), D.glob_index)
                camp_lim = next((v for e, v in D.limits.get(recipe, []) if re.search(r"_camp$", e, re.I)), None)
                ids = []
                for of in objs:
                    s = stat.get(of)
                    o = D.obj.get(of, {})
                    edid = (s or {}).get("EDID") or o.get("edid") or ""
                    if DEAD.search(edid):
                        continue
                    ents = D.entry_entm.get(of) or (D.cobj_entm.get(recipe) if len(objs) == 1 else [])
                    ents = [x for x in ents if x in D.entm and not DEAD.search(D.entm[x].get("EDID") or "")]
                    e = D.entm.get(ents[0]) if ents else None
                    if ents and B.fid(ents[0]) in pages_cut:
                        continue        # a CAMP page calls it cut / unfinished
                    name = (C.clean_str((e or {}).get("FULL") or "") or C.clean_str((s or {}).get("FULL") or "")
                            or o.get("full") or C.clean_str(cobj.get("CNAM_FULL") or ""))
                    if not name:
                        continue
                    if of not in by_cat[mc["key"]]:
                        it = {"id": of, "name": name, "edid": edid, "type": (s or {}).get("Sig") or o.get("sig") or ""}
                        if s:
                            it["budget"] = C.safe_float(s.get("BudgetMultiplier") or "")
                            bmin, bmax = nums(s.get("BoundsMin")), nums(s.get("BoundsMax"))
                            if bmin and bmax:
                                it["bounds"] = [bmin, bmax]
                            if s.get("SnapTemplate"):
                                it["snap"] = s["SnapTemplate"]
                                used_snaps.add(s["SnapTemplate"])
                            if s.get("PlacementAVs"):
                                it["placement"] = {k: C.safe_float(v) for k, v in
                                                   (p.split("=", 1) for p in s["PlacementAVs"].split("; ") if "=" in p)}
                            if s.get("PlacementKeywords"):
                                it["keywords"] = s["PlacementKeywords"].split(" | ")
                            if "ap_wallpaper" in (s.get("AttachSlots") or ""):
                                it["wallpaper"] = True
                        else:
                            mult = (o.get("props") or {}).get("WorkshopBudgetObjectMultiplier")
                            it["budget"] = mult if mult is not None else 1.0
                        if e:
                            it["entm"] = B.fid(e.get("FormID"))
                            src = sources_for(ents, D, GV)
                            if src:
                                it["sources"] = src
                            if any(x["type"] in ("atom", "f1") for x in src):
                                it["atomShop"] = C.clean_str(e.get("FULL") or "") or True
                        by_cat[mc["key"]][of] = it
                    ids.append(of)
                if not ids:
                    continue
                r = {"id": recipe, "name": C.clean_str(cobj.get("CNAM_FULL") or "") or by_cat[mc["key"]][ids[0]]["name"],
                     "items": ids}
                if book.get("planName"):
                    r["plan"] = book["planName"]
                cost = C.fvpa_to_array(C.effective_fvpa(cobj)) if cobj else []
                if cost:
                    r["scrap"] = cost
                if camp_lim is not None:
                    r["limit"] = camp_lim
                sc["recipes"].append(r)
            if sc["recipes"]:
                mc["subs"].append(sc)
        if mc["subs"]:
            mc["file"] = f"items_{mc['key']}.json"
            menu.append(mc)

    # one spelling per mini-season / event name ("Lovehurts" and "LoveHurts" in the files)
    best = {}
    for its in by_cat.values():
        for it in its.values():
            for sr in it.get("sources", []):
                if "name" in sr:
                    k = sr["name"].replace(" ", "").lower()
                    if sr["name"].count(" ") > best.get(k, "").count(" ") or k not in best:
                        best[k] = sr["name"]
    for its in by_cat.values():
        for it in its.values():
            for sr in it.get("sources", []):
                if "name" in sr:
                    sr["name"] = best[sr["name"].replace(" ", "").lower()]

    # ------------------------------------------------ snaps
    # A template with a Parent (e.g. workshopSnap_WrhsMaster01) also has the parent's
    # snap points, EXCEPT those listed in its ParentOmit (the parent's Node IDs it leaves
    # out). 17 Dec 2026: the sloped roof keeps only the master's Roof01Bottom (its low
    # edge), an upper floor keeps the Floor01 edges and Floor01Sm_A quarter marks.
    # Never merge all parent points - tested 16 Dec, that makes wrong snaps.
    tmpl = collections.defaultdict(lambda: {"nodes": []})
    node_names = set()
    by_tmpl = collections.defaultdict(list)
    for r in B.rows(nw("SNAPS_Export_*_Templates.tsv")):
        by_tmpl[r["Template EDID"]].append(r)
    def point(r):
        node_names.add(r["Node EDID"])
        return {"node": r["Node EDID"],
                "pos": [C.safe_float(r[k]) for k in ("X", "Y", "Z")],
                "rot": [C.safe_float(r[k]) for k in ("RotX", "RotY", "RotZ")]}
    for t in sorted(used_snaps):
        for r in by_tmpl.get(t, []):
            tmpl[t]["bounds"] = nums(r.get("Bounds"))
            if r.get("GNAM"):   # offset added to every snap point (walls 0,-128,0)
                tmpl[t]["offset"] = nums(r["GNAM"])
            if r.get("Node EDID"):
                tmpl[t]["nodes"].append(point(r))
        rows = by_tmpl.get(t) or [{}]
        parent = rows[0].get("Parent")
        if parent and "ParentOmit" in rows[0]:   # an older export has no ParentOmit: skip
            omit = set((rows[0].get("ParentOmit") or "").split())
            for r in by_tmpl.get(parent, []):
                if r.get("Node EDID") and r.get("Node ID") not in omit:
                    tmpl[t]["nodes"].append(point(r))
    nodes = {}
    for r in B.rows(nw("SNAPS_Export_*_Nodes.tsv")):
        if r["EDID"] in node_names:
            # a point can join several points ("A, B"): one name stays a string, several
            # become a list (the planner JS reads both)
            j = [x.strip() for x in (r.get("JoinsTo") or "").split(",") if x.strip()]
            nodes[r["EDID"]] = {"joinsTo": (j[0] if len(j) == 1 else j) if j else None}

    # ------------------------------------------------ wallpapers
    swaps = collections.defaultdict(str)
    for r in B.rows(nw("OMOD_Export_*_Properties.tsv")):
        v = r.get("Value1") or ""
        if "[MSWP:" in v:
            swaps[B.fid(r.get("OMOD_FormID"))] = v.split()[0]
    wall = []
    for r in B.rows(nw("OMOD_Export_*.tsv", exclude=["_Properties"])):
        if r.get("AttachPoint_EDID") != "ap_wallpaper" or DEAD.search(r.get("OMOD_EDID") or ""):
            continue
        refs = " ".join(v or "" for k, v in r.items() if k and k.startswith("Ref_"))
        f = B.fid(r["OMOD_FormID"])
        wall.append({"id": f, "name": C.clean_str(r.get("FULL") or ""), "edid": r.get("OMOD_EDID"),
                     "atomShop": (r.get("OMOD_EDID") or "").upper().startswith("ATX"),
                     "materialSwap": swaps.get(f) or None, "inBuildMenu": "workshop_LL_Wallpapers" in refs})
    # each wallpaper's swatch: the picture the Wallpaper checklist already uses
    # (dist/wallpapers.json, one per entitlement, named after its store texture).
    # Linked exactly: wallpaper OMOD <- its recipe (COBJ CNAM) <- HasEntitlement(ENTM).
    site_wp = {}
    try:
        site = json.load(open(os.path.join(D.dist, "wallpapers.json"), encoding="utf-8"))
        site_wp = {w.get("formId"): w.get("imageUrl") for w in site.get("wallpapers", []) if w.get("imageUrl")}
    except (OSError, ValueError):
        print("[warn] dist/wallpapers.json missing - wallpapers have no swatches")
    by_cnam = collections.defaultdict(list)
    for rid, c in D.cobj.items():
        cn = B.fid(c.get("CNAM_FormID"))
        if cn:
            by_cnam[cn].append(rid)
    for w in wall:
        ents = set(D.entry_entm.get(w["id"]) or [])
        for rid in by_cnam.get(w["id"], []):
            ents |= set(D.cobj_entm.get(rid) or [])
        img = next((site_wp[e] for e in sorted(ents) if e in site_wp), None)
        if img:
            w["image"] = img
    wall.sort(key=lambda w: (w["name"] or "").lower())

    # ------------------------------------------------ write
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    out = os.path.join(D.dist, "camp_planner")
    os.makedirs(out, exist_ok=True)
    def save(name, obj):
        obj = {"generatedAt": now, **obj}
        with open(os.path.join(out, name), "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    save("settings.json", settings)
    save("menu.json", {"categories": menu})
    for mc in menu:
        save(mc["file"], {"category": mc["name"], "items": list(by_cat[mc["key"]].values())})
    save("snaps.json", {"templates": tmpl, "nodes": nodes})
    save("wallpapers.json", {"wallpapers": wall})
    n = sum(len(v) for v in by_cat.values())
    print(f"[OK] {os.path.relpath(out, REPO)}: {len(menu)} categories, {n} items, "
          f"{len(tmpl)} snap templates, {len(wall)} wallpapers; budget {settings['budget']}, "
          f"radius {settings['radius']}, grid {settings['grid']}")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    a = ap.parse_args()
    sys.exit(build("pts" if a.pts else "live"))
