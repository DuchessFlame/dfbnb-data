#!/usr/bin/env python3
"""
build_camp_reference_json.py - dist/camp_reference.json, for two DF CAMP pages:

  /df/camp/resources-by-type/          every junk component in the game, with
                                       the CAMP items that make it (or an ore /
                                       spoiled food you turn into it), then
                                       everything else CAMP items make
  /df/camp/lifetime-build-challenges/  the three "Build ... in Workshops and
                                       C.A.M.P.s" lifetime challenges and the
                                       Build Menu tabs that count for each

Nothing is typed by hand:
  junk list     CMPO export (every component record)
  ore -> scrap  COBJ export: a recipe that makes a component's scrap out of one
                non-component item (co_Chem_Smelting_Ore_Gold, spoiled fruit ->
                fertilizer ...). A new ore or recipe is picked up by itself.
  makers        dist/resource_producers.json, build_menu_items.json and
                collectrons.json, so RUN THIS AFTER THOSE BUILDERS. An item with
                no Build Menu spot, or cut / unreleased, is left out.
  extractors    read here from the Build Menu file (Resources > Collectors),
                because resource_producers.json has no Gold, Silver or Copper
                one and calls the rest by a skin's name (Garrahan). Only the
                base ones: a recipe that needs an entitlement is a skin.
  challenges    CHAL conditions, opened up through CNDF, matched against the
                game's own Build Menu file (WORKSHOP export). A category that is
                no longer a tab in that file is dropped.

  python src/build_camp_reference_json.py                 -> dist/
  python src/build_camp_reference_json.py --channel pts   -> dist/pts/
"""
import argparse
import csv
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))
CUT = re.compile(r"(?i)^(zzz|cut_|del_|delete_|deprecated_|post_)")
KYWD = re.compile(r'([A-Za-z0-9_]+)(?: "([^"]*)")? \[KYWD:([0-9A-Fa-f]{8})\]')
CNDF = re.compile(r"\[CNDF:([0-9A-Fa-f]{8})\]")

# Item page for each renderer page key (camp_build_menu.py), first match wins.
PAGE_URL = [("producers", "/df/camp/producers/"), ("water", "/df/camp/water/"),
            ("food", "/df/camp/food/"), ("mystery-machines", "/df/camp/mystery-machines/"),
            ("collectrons", "/df/camp/collectrons/"), ("services", "/df/camp/services/")]
# Tabs a player never picks a new object from.
MENU_SKIP = {"Workshop2_MainCategory_History", "Workshop2_MainCategory_Favorites",
             "Workshop2_MainCategory_Quest", "Workshop2_MainCategory_Testing"}


def rows(pattern, channel, exclude=None):
    kw = {"exclude": exclude} if exclude else {}
    try:
        path = tsv_source.newest(pattern, channel=channel, **kw)
    except Exception:
        if channel == "live":
            raise
        path = None
    if not path and channel != "live":
        path = tsv_source.newest(pattern, channel="live", **kw)   # PTS folder is partial
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def load_items(dist, name):
    with open(os.path.join(dist, name), encoding="utf-8") as f:
        return json.load(f)["items"]


# ------------------------------------------------------------------ junk
def components(channel):
    out = {}
    for r in rows("CMPO_Export_*.tsv", channel):
        if CUT.search(r["CMPO_EDID"] or "") or CUT.search(r["ScrapItem_EDID"] or ""):
            continue
        scrap = (r["ScrapItem_FormID"] or "").upper()
        if scrap and scrap not in out:      # Vault 94 / 96 Steel share one scrap
            out[scrap] = {"id": r["CMPO_FormID"].upper(), "name": r["FULL"].strip(),
                          "scrap": r["ScrapItem_FULL"].strip(), "edid": r["CMPO_EDID"]}
    return out


def refines(channel, comps):
    """{input item EDID: scrap FormID}: one non-component input makes this scrap."""
    out = {}
    for r in rows("COBJ_Export_*.tsv", channel):
        made = (r.get("CNAM_FormID") or "").upper()
        if made not in comps or CUT.search(r["COBJ_EDID"] or ""):
            continue
        parts = [p.split(":")[0].strip() for p in (r.get("FVPA") or "").split("|") if p.strip()]
        other = [p for p in parts if not p.startswith("c_")]
        if len(other) == 1:
            out[other[0]] = made
    return out


def extractors(channel):
    """Base extractors: Build Menu recipe -> container -> resource value ->
    RESO -> what it produces (rates from rng76)."""
    import rng76
    menu_path = menu_file(channel)
    with open(menu_path, encoding="utf-8") as f:
        recipes = {"%08X" % r["FormID"] for m in json.load(f) for sc in m.get("SubCategories") or []
                   if sc["CategoryKeyword"]["FormEditorID"] == "Workshop2_SubCategory_Resources_Collectors"
                   for r in sc.get("Recipes") or []}
    skins = {r["COBJ_FormID"].upper() for r in rows("COBJ2_Export_*.tsv", channel)
             if "HasEntitlement" in (r.get("Conditions") or "")}
    cont_av = {}
    for r in rows("CONT_Export_*.tsv", channel):
        cont_av[r["FormID"].upper()] = {v.split(" ")[0] for k, v in r.items()
                                        if k and re.fullmatch(r"Prop_\d+_AV", k) and v}
    reso = {}
    for r in rows("RESO_Export_*.tsv", channel):
        v = list(r.values())                       # FormID, EDID, AV, produce list ...
        lvli = re.search(r"\[LVLI:([0-9A-Fa-f]{8})\]", v[3] or "")
        if lvli:
            reso[(v[2] or "").split(" ")[0]] = (v[0].upper(), lvli.group(1).upper())
    root = os.path.dirname(tsv_source.newest("LVLI_Export_*_LVLI_Entries.tsv", channel=channel))
    data = rng76.Rng76Data.from_tsv_root(root)
    names = {r["FormID"].upper(): (r["EDID"], r["FULL"]) for r in rows("MISC_Export_*.tsv", channel)}
    out = []
    for r in rows("COBJ_Export_*.tsv", channel):
        fid = r["COBJ_FormID"].upper()
        if fid not in recipes or fid in skins or CUT.search(r["COBJ_EDID"] or ""):
            continue
        hit = next((reso[a] for a in cont_av.get((r["CNAM_FormID"] or "").upper(), ()) if a in reso), None)
        if not hit:
            continue
        drops = []
        for leaf in data.resolver.resolve_deep(hit[1]):
            lid = str(leaf["formid"]).upper()
            edid, full = names.get(lid, ("", ""))
            drops.append({"item": edid, "name": full, "formId": lid, "chance": round(float(leaf["dropRate"]) * 100, 5)})
        out.append({"formId": (r["CNAM_FormID"] or "").upper(), "resoFormId": hit[0], "displayName": r["CNAM_FULL"].strip(),
                    "buildMenu": [1], "contFormId": r["CNAM_FormID"], "production": {"drops": drops}})
    return out


def menu_file(channel):
    try:
        path = tsv_source.newest("WORKSHOP_Export_*.json", channel=channel)
    except Exception:
        path = None
    return path or tsv_source.newest("WORKSHOP_Export_*.json", channel="live")


def item_row(it, src):
    pages = it.get("pages") or ([] if src != "collectrons" else ["collectrons"])
    return {
        "id": it.get("formId") or "",
        "name": it["displayName"],
        "img": it.get("imageUrl") or "",
        "url": next((u for k, u in PAGE_URL if k in pages), ""),
        "kind": {"collectrons": "Collectron", "extractors": "Extractor"}.get(src, ""),
        "added": it.get("added") or "",
    }


def junk_and_rest(dist, channel):
    comps = components(channel)
    ore = refines(channel, comps)
    by = {k: {} for k in comps}
    ores_seen = {k: set() for k in comps}
    rest = {}
    order = []
    ext = extractors(channel)
    ext_reso = {e["resoFormId"] for e in ext}
    for src, fname in (("extractors", ""),
                       ("producers", "resource_producers.json"),
                       ("menu", "build_menu_items.json"),
                       ("collectrons", "collectrons.json")):
        if fname:
            with open(os.path.join(dist, fname), encoding="utf-8") as f:
                data = json.load(f)
        else:
            data = {"items": ext}
        order = order or data.get("bucketOrder") or []
        for it in data["items"]:
            if not it.get("buildMenu") or (it.get("status") or "live") != "live" or it.get("cutContent"):
                continue
            if src == "producers" and ((it.get("resoFormId") or "").upper() in ext_reso
                                       or not (it.get("contFormId") or it.get("entmFormId"))):
                continue        # an extractor (listed above) or a bare resource record, not an item
            prod = it.get("production") or {}
            modes = prod.get("modes") or [{"name": "", "drops": prod.get("drops") or []}]
            other = []
            for m in modes:
                for d in m.get("drops") or []:
                    if not (d.get("chance") or 0) > 0:
                        continue
                    fid = (d.get("formId") or "").upper()
                    target = fid if fid in comps else ore.get(d.get("item") or "")
                    if not target:
                        if d["name"] not in other:
                            other.append(d["name"])
                        continue
                    row = by[target].setdefault((src, it["displayName"]), {**item_row(it, src), "gives": []})
                    give = {"name": d["name"], "chance": d["chance"], "raw": fid not in comps}
                    if len(modes) > 1:
                        give["mode"] = m.get("name") or ""
                    if give not in row["gives"]:
                        row["gives"].append(give)
                    if fid not in comps:
                        ores_seen[target].add(d["name"])
            # Ammo machines and core rechargers have no drop list: say what they do.
            if not other and src == "menu" and not prod:
                charge = re.match(r"Recharges [A-Za-z ]+? Cores", it.get("outputInfo") or "")
                if charge:
                    rest.setdefault("Ammo", []).append({**item_row(it, src), "makes": [charge.group(0)]})
                elif "producers" in (it.get("pages") or []) and "Ammo Construction" in (it.get("edid") or "") + it["displayName"].replace("Ammunition", "Ammo"):
                    rest.setdefault("Ammo", []).append({**item_row(it, src), "makes": ["Ammo (you pick the type)"]})
            if other:
                key = "Collectrons" if src == "collectrons" else (it.get("bucket") or "Misc Junk")
                rest.setdefault(key, []).append({**item_row(it, src), "makes": sorted(other, key=str.lower)})

    alpha = lambda r: r["name"].lower()
    junk = []
    for scrap, c in comps.items():
        items = sorted(by[scrap].values(), key=alpha)
        for r in items:
            r["gives"].sort(key=lambda g: (g["raw"], -g["chance"], g["name"].lower()))
        junk.append({**c, "raws": sorted(ores_seen[scrap]), "items": items})
    junk.sort(key=alpha)
    names = [b for b in order if b in rest] + sorted(b for b in rest if b not in order)
    return junk, [{"name": n, "items": sorted(rest[n], key=alpha)} for n in names]


# ------------------------------------------------------------ challenges
def build_menu_tabs(channel):
    path = menu_file(channel)
    names = {r["EDID"]: (r.get("FULL_Name") or "").strip()
             for r in rows("KYWD_Export_*.tsv", channel, ["_Refs"]) if (r.get("EDID") or "").startswith("Workshop2_")}

    def nice(edid):
        return names.get(edid) or re.sub(r"(?<=[a-z])(?=[A-Z])", " ", edid.split("Category_", 1)[-1].split("_")[-1])
    tabs = []
    with open(path, encoding="utf-8") as f:
        for cat in json.load(f):
            ck = cat["CategoryKeyword"]
            main = nice(ck["FormEditorID"])
            subs = [{"id": "%08X" % s["CategoryKeyword"]["FormID"], "name": nice(s["CategoryKeyword"]["FormEditorID"]).replace("SubCategory", main)}
                    for s in cat.get("SubCategories") or [] if s.get("Recipes")]
            if ck["FormEditorID"] in MENU_SKIP or not subs:
                continue
            tabs.append({"id": "%08X" % ck["FormID"], "name": main, "subs": subs})
    return tabs


def challenges(channel):
    tabs = build_menu_tabs(channel)
    cndf = {r["FormID"].upper(): [v for k, v in r.items() if k and re.fullmatch(r"Cond\d+", k) and v]
            for r in rows("CNDF_Export_*.tsv", channel)}

    def leaves(conds, seen=()):
        for c in conds:
            if "IsTrueForConditionForm" in c:
                for fid in CNDF.findall(c):
                    if fid.upper() not in seen:
                        yield from leaves(cndf.get(fid.upper(), []), (*seen, fid.upper()))
            else:
                yield c

    groups = {}
    for r in rows("CHAL_Export_*.tsv", channel):
        m = re.fullmatch(r"(Challenge_Lifetime_WorkshopObjectsCrafted_[A-Za-z]+)_Tier(\d+)", r["EDID"] or "")
        if not m:
            continue
        lv = list(leaves([v for k, v in r.items() if k and re.fullmatch(r"Cond\d+", k) and v]))
        keys = {k[2].upper() for c in lv if "CHAL_IsTargetWorkshopRecipeInCategory" in c for k in KYWD.findall(c)}
        counts = []
        for t in tabs:
            subs = t["subs"] if t["id"] in keys else [s for s in t["subs"] if s["id"] in keys]
            if subs:
                counts.append({"tab": t["name"], "all": t["id"] in keys, "subs": [s["name"] for s in subs]})
        groups.setdefault(m.group(1), {"name": r["FULL"].strip(), "edid": m.group(1), "tiers": []})["tiers"].append({
            "tier": int(m.group(2)), "count": int(float(r["TNAM"])), "id": r["FormID"].upper(), "counts": counts})
    out = sorted(groups.values(), key=lambda g: g["name"].lower())
    used = set()
    for g in out:
        g["tiers"].sort(key=lambda t: t["tier"])
        g["counts"] = g["tiers"][0]["counts"]
        g["sameEveryTier"] = all(t["counts"] == g["counts"] for t in g["tiers"])
        for t in g["tiers"]:
            used |= {(c["tab"], s) for c in t["counts"] for s in c["subs"]}
            if g["sameEveryTier"]:
                del t["counts"]
    none = []
    for t in tabs:
        left = [s["name"] for s in t["subs"] if (t["name"], s["name"]) not in used]
        if left:
            none.append({"tab": t["name"], "all": len(left) == len(t["subs"]), "subs": left})
    return {"groups": out, "notCounted": none}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default="live", choices=["live", "pts"])
    ap.add_argument("--dist", default="")
    a = ap.parse_args()
    dist = a.dist or os.path.join(REPO, "dist", *(["pts"] if a.channel == "pts" else []))
    junk, rest = junk_and_rest(dist, a.channel)
    ch = challenges(a.channel)
    # Fail loudly instead of publishing a thin page.
    if len(junk) < 35 or sum(bool(j["items"]) for j in junk) < 20 or len(rest) < 5:
        sys.exit(f"camp_reference: too little data (junk {len(junk)}, other {len(rest)}) - not written")
    if len(ch["groups"]) < 3 or not all(g["counts"] for g in ch["groups"]):
        sys.exit("camp_reference: build challenges or their Build Menu tabs not found - not written")
    out = {"junk": junk, "other": rest, "buildChallenges": ch}
    path = os.path.join(dist, "camp_reference.json")
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(f"wrote {path}: {len(junk)} junk types ({sum(not j['items'] for j in junk)} with no CAMP item), "
          f"{len(rest)} other groups, {len(ch['groups'])} build challenges")


if __name__ == "__main__":
    main()
