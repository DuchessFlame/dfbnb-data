#!/usr/bin/env python3
"""Farming route pages (Thistle, 25 Dec 2026): one page per walking route, laid out like
the Brain in a Jar location pages.

  /bnb/farming/plants/<set>/<set>-route-<n>/   drawn by df-bnb-farming-routes.js

Reads  data/farming_routes/<set>.json              stops in walking order, photos, map lines
       dist/(pts/)farming_spawns/<doc>_spawns.json  the guide's own directions and photos
Writes dist/(pts/)farming_routes/<set>.json

build_plant_combo_guides.py calls build() after it writes the guide doc, and link_rows()
to put the route links on the guide page. No Mappalachia DB needed.

  python src/build_farming_routes.py [set ...] [--pts]
"""
import json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
SRC = os.path.join(REPO, "data", "farming_routes")


def sets():
    return sorted(f[:-5] for f in os.listdir(SRC) if f.endswith(".json") and "-" not in f[:-5]) \
        if os.path.isdir(SRC) else []


def load(key):
    path = os.path.join(SRC, key + ".json")
    return json.load(open(path, encoding="utf-8")) if os.path.exists(path) else None


def _slug(cfg, r):
    return f"{cfg['set']}-route-{r['n']}"


def _title(cfg, r):
    return f"{cfg['name']} Route {r['n']}: {r['region']}"


def _total(r):
    return sum(len(s["refs"]) for s in r["stops"])


def link_rows(key):
    """{region: [{title, url, count, stops, maps}]} for the guide page, or None.
    maps = the route's own map pictures, shown in the guide's Maps expand."""
    cfg = load(key)
    if not cfg:
        return None
    out = {}
    for r in cfg["routes"]:
        name, slug, base = f"{cfg['name']} Route {r['n']}", _slug(cfg, r), cfg["image_base"]
        maps = [{"name": name, "desc": f"{r['region']}, {_total(r)} {cfg['plural']}",
                 "url": f"{base}{slug}-map.jpg"}]
        if r.get("closeup"):
            maps.append({"name": name + " close-up", "desc": r["closeup"]["name"].replace("Close-up: ", ""),
                         "url": f"{base}{slug}-close-up-map.jpg"})
        out.setdefault(r["region"], []).append({
            "title": f"{cfg['name']} Route {r['n']}", "url": cfg["page_base"] + _slug(cfg, r) + "/",
            "count": _total(r), "stops": len(r["stops"]), "noun": cfg["plural"],
            "maps": maps})
    return out


def _guide_spawns(cfg, dist):
    for root in (dist, os.path.join(REPO, "dist")):
        p = os.path.join(root, "farming_spawns", cfg["doc"] + "_spawns.json")
        if os.path.exists(p):
            doc = json.load(open(p, encoding="utf-8"))
            return {ref: sp for reg in doc["regions"] for loc in reg["locations"]
                    for sp in loc["spawns"] for ref in (sp.get("refs") or [sp["ref"]])}
    return {}


def build(key, pts=False):
    cfg = load(key)
    dist = os.path.join(REPO, "dist", "pts") if pts else os.path.join(REPO, "dist")
    known = _guide_spawns(cfg, dist)
    base, seen, routes = cfg["image_base"], set(), []
    for r in cfg["routes"]:
        slug, stops = _slug(cfg, r), []
        here = base + r.get("folder", "")          # photos: a folder per route; maps stay in the main one
        for i, s in enumerate(r["stops"], 1):
            for ref in s["refs"]:
                if ref in seen:
                    raise SystemExit(f"[farming-routes] {key}: {ref} is on two stops")
                if known and ref not in known:
                    raise SystemExit(f"[farming-routes] {key}: {ref} is not a fixed spawn on the guide")
                seen.add(ref)
            sp = known.get(s["refs"][0]) or {}
            photos = [{k: here + v for k, v in p.items()} for p in s.get("photos") or []]
            if not photos and (sp.get("image_top") or sp.get("image_bottom")):
                photos = [{k: v for k, v in (("map", sp.get("image_top")),
                                             ("photo", sp.get("image_bottom"))) if v}]
            stop = {"n": i, "id": s["refs"][0], "place": s["place"], "count": len(s["refs"]),
                    "refs": s["refs"], "where": s.get("where") or "",
                    "directions": s.get("directions") or sp.get("directions") or "",
                    "photos": photos}
            if s.get("ft"):
                stop["ft"] = s["ft"]
            stops.append(stop)
        maps = [{"name": f"{cfg['name']} Route {r['n']} map", "url": f"{base}{slug}-map.jpg",
                 "file": f"{slug}-map.jpg"}]
        if r.get("closeup"):
            maps.append({"name": r["closeup"]["name"], "url": f"{base}{slug}-close-up-map.jpg",
                         "file": f"{slug}-close-up-map.jpg"})
        routes.append({"n": r["n"], "slug": slug, "url": cfg["page_base"] + slug + "/",
                       "title": _title(cfg, r), "region": r["region"], "start": r.get("start") or "",
                       "total": _total(r), "maps": maps, "stops": stops})
    left = sorted(set(known) - seen)
    out = {"_meta": {"source": f"data/farming_routes/{key}.json (src/build_farming_routes.py)"},
           "set": key, "name": cfg["name"], "plural": cfg["plural"], "guide_url": cfg["guide_url"],
           "routes": routes}
    os.makedirs(os.path.join(dist, "farming_routes"), exist_ok=True)
    with open(os.path.join(dist, "farming_routes", key + ".json"), "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)
    print(f"  [farming-routes] {key}: {len(routes)} routes, "
          + ", ".join(f"{r['total']} in {len(r['stops'])}" for r in routes)
          + (f"; not on a route: {' '.join(left)}" if left else ""))


def main():
    want = [a for a in sys.argv[1:] if not a.startswith("-")]
    for key in sets():
        if not want or key in want:
            build(key, "--pts" in sys.argv)


if __name__ == "__main__":
    main()
