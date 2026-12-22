#!/usr/bin/env python3
r"""finish_junk_maps.py — put each DF Farming - Junk page's interior maps into its Maps expand.

Same job as finish_chem_maps.py: reads `04 Interior Maps/interior_cells.csv` in the item's
folder under "Guides and Stuff\.Farming - Junk" and stamps `interior_maps` on
dist/farming_spawns/junk-*.json and the PTS copies. Run it after
    python src/render_all_maps.py --slug junk-<item> --skip-map-base
The spawn builder carries the list forward, so CI never needs to run this.
"""
import glob, json, os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import render_all_maps as A                     # noqa: E402
from finish_chem_maps import interior_maps      # noqa: E402


def main():
    cat = os.path.join(A.GUIDES_ROOT, ".Farming - Junk")
    if not os.path.isdir(cat):
        print(f"[junk-maps] no Guides folder at {cat} — nothing to do")
        return
    for sub in ("", "pts"):
        for path in sorted(glob.glob(os.path.join(A.REPO, "dist", sub, "farming_spawns", "junk-*_spawns.json"))):
            doc = json.load(open(path, encoding="utf-8"))
            slug = os.path.basename(path)[:-len("_spawns.json")]
            maps = interior_maps(A.item_folder(cat, doc.get("name"), slug), doc.get("map_base") or "")
            if maps != (doc.get("interior_maps") or []):
                doc["interior_maps"] = maps
                with open(path, "w", encoding="utf-8") as fh:
                    json.dump(doc, fh, ensure_ascii=False, indent=1)
            print(f"[junk-maps] {sub or 'live'} {slug}: {len(maps)} interior maps")


if __name__ == "__main__":
    main()
