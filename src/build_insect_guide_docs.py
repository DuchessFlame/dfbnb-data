#!/usr/bin/env python3
r"""
build_insect_guide_docs.py - guide docs for the Farming - Insects pages that use the
farming guide layout (spawns_configs/insects.GUIDE_PAGES; Rad Ant first, 22 Dec 2026).

  in : dist/insects/<slug>.json                      (build_spawns.py insects)
  out: dist/farming_spawns/insect-<slug>_spawns.json (+ the dist/pts/ copy)

Insects are the same creature docs as meat, so everything is built by
build_meat_guide_docs.build_one with ctx["family"] = "insects". Page settings,
directions and photos: data/insect_guide_extras.json. Maps: 01 / 03 / 04 in
Guides and Stuff\\.Farming - Insects\\<Creature>, server folder farming-insects/<slug>/.

  python src/build_insect_guide_docs.py [slug ...]
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_meat_guide_docs as M
from spawns_configs.insects import GUIDE_PAGES

EXTRAS = os.path.join(M.REPO, "data", "insect_guide_extras.json")


def main(argv=None, ctx=None):
    argv = sys.argv[1:] if argv is None else argv
    want = [a.lower() for a in argv if not a.startswith("-")]
    slugs = [s for s in GUIDE_PAGES if not want or s in want]
    if not slugs:
        return
    extras = {}
    if os.path.exists(EXTRAS):
        extras = {k: v for k, v in json.load(open(EXTRAS, encoding="utf-8")).items()
                  if not k.startswith("_")}
    ctx = dict(ctx or M.load_ctx(), family="insects", extras=extras, workshops={},
               # gallery / event pictures are listed per page in the extras file
               maps_live={s: e.get("map_regions") or [] for s, e in extras.items()})
    print(f"[insect-guides] {len(slugs)} page(s)")
    for s in slugs:
        M.build_one(os.path.join(M.DIST, "insects", s + ".json"), ctx)


if __name__ == "__main__":
    main()
