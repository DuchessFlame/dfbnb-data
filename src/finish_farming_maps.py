#!/usr/bin/env python3
r"""finish_farming_maps.py — put the interior maps into the Maps expand of the pages that have
an entry in data/farming_guide_extras.json (Cream, Mirelurk Egg ...).

Same job as finish_chem_maps.py / finish_junk_maps.py: reads `04 Interior Maps/interior_cells.csv`
in the item's folder and stamps `interior_maps` on dist/farming_spawns/<slug>_spawns.json and
the PTS copy. Run it after render_spawn_maps.py. The spawn builder carries the list forward,
so CI never needs to run this.
"""
import json, os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import render_all_maps as A                     # noqa: E402
from finish_chem_maps import interior_maps      # noqa: E402
import split_fixed_100                          # noqa: E402


def main():
    with open(os.path.join(A.REPO, "data", "farming_guide_extras.json"), encoding="utf-8") as fh:
        slugs = [k for k in json.load(fh) if not k.startswith("_")]
    slugs += [s for s in split_fixed_100.PAGES if s not in slugs]
    for slug in slugs:
        cat = os.path.join(A.GUIDES_ROOT, ".Farming - Eggs" if slug in A.EGG_SLUGS else ".Farming - Non Perishable")
        if not os.path.isdir(cat):
            print(f"[farming-maps] no Guides folder at {cat} - skipped {slug}")
            continue
        for sub in ("", "pts"):
            path = os.path.join(A.REPO, "dist", sub, "farming_spawns", slug + "_spawns.json")
            if not os.path.exists(path):
                continue
            doc = json.load(open(path, encoding="utf-8"))
            doc["interior_maps"] = interior_maps(A.item_folder(cat, doc.get("name"), slug), doc.get("map_base") or "")
            split_fixed_100.off_map_pictures(doc)
            with open(path, "w", encoding="utf-8") as fh:
                json.dump(doc, fh, ensure_ascii=False, indent=1)
            print(f"[farming-maps] {sub or 'live'} {slug}: {len(doc['interior_maps'])} interior maps")


if __name__ == "__main__":
    main()
