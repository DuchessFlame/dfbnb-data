#!/usr/bin/env python3
r"""finish_chem_maps.py — put each chem page's interior maps into its Maps expand.

Reads `04 Interior Maps/interior_cells.csv` in the item's folder under
"Guides and Stuff\.Farming - Chems" (written by render_all_maps.py) and stamps
`interior_maps` on dist/farming_spawns/chems-*.json and the PTS copies. Run it after
rendering chem maps. The spawn builder (spawns_configs/farming.py) carries the list
forward, so CI, which has no Guides folder, never needs to run this.

    python src/finish_chem_maps.py            # GUIDES_ROOT if the folder isn't the usual one
"""
import csv, glob, json, os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import render_all_maps as A  # noqa: E402

FIXED = ("direct", "static")


def interior_maps(folder, map_base):
    path = os.path.join(folder, "04 Interior Maps", "interior_cells.csv")
    if not os.path.exists(path):
        return []
    out = []
    with open(path, encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("file") and os.path.exists(os.path.join(os.path.dirname(path), r["file"])):
                n = int(r.get("total_spawns") or 0)
                out.append({"name": f"{r['display_name']} ({r['region']})",
                            "url": map_base + r["file"],
                            "desc": f"{n} spawn{'' if n == 1 else 's'} inside"})
    out.sort(key=lambda m: (m["name"].lower(), m["url"].count("-2-cell-map"), m["url"]))
    seen = {}                      # two cells with one name -> "... - map 2"
    for m in out:
        seen[m["name"]] = seen.get(m["name"], 0) + 1
        if seen[m["name"]] > 1:
            m["name"] += f" - map {seen[m['name']]}"
    return out


def main():
    cat = os.path.join(A.GUIDES_ROOT, ".Farming - Chems")
    if not os.path.isdir(cat):
        print(f"[chem-maps] no Guides folder at {cat} — nothing to do")
        return
    for sub in ("", "pts"):
        n = 0
        for path in sorted(glob.glob(os.path.join(A.REPO, "dist", sub, "farming_spawns", "chems-*_spawns.json"))):
            doc = json.load(open(path, encoding="utf-8"))
            slug = os.path.basename(path)[:-len("_spawns.json")]
            has_fixed = any((l.get("sources") or {}).get(k) for r in doc.get("regions") or []
                            for l in r.get("locations") or [] for k in FIXED)
            maps = interior_maps(A.item_folder(cat, doc.get("name"), slug), doc.get("map_base") or "") \
                if has_fixed else []
            if maps != (doc.get("interior_maps") or []):
                if maps:
                    doc["interior_maps"] = maps
                else:
                    doc.pop("interior_maps", None)
                with open(path, "w", encoding="utf-8") as fh:
                    json.dump(doc, fh, ensure_ascii=False, indent=1)
                n += 1
        print(f"[chem-maps] {sub or 'live'}: {n} page(s) updated")


if __name__ == "__main__":
    main()
