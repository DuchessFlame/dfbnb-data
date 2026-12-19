#!/usr/bin/env python3
r"""
render_infestation_maps.py - the spawn map on /df/infestations/infestation-locations/.

Reads dist/infestations/hto_locations.json (build_hto_locations_json.py, i.e. the
game's own infestation playlist) and draws one dot per location in its region
colour, in the house style (map_style background + legend, map_watermark logo).
Re-run after a patch changes the location list, then upload the map.

The file name is the one df-bnb-infestations.js loads; the region colours match
LOC_REGION_COLORS there.
Default --out: Guides and Stuff\.Infestations
Upload to /wp-content/uploads/guide-images/infestations/
"""
import argparse, json, os, sys
from PIL import Image, ImageDraw
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import map_style   # house map style (3 Dec 2026)
import map_watermark
import render_event_swap_maps as esw
import render_spawn_maps as rsm

DEFAULT_OUT = os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff", ".Infestations")
NAME = "Infestation Spawn Map - Theduchessflame com.png"
COLOURS = {"Ash Heap": "#e05555", "Burning Springs": "#d4883e", "Cranberry Bog": "#e88fbf",
           "Savage Divide": "#47b8e0", "Skyline Valley": "#5b8bd4", "The Forest": "#c4cc38",
           "The Mire": "#c17bdb", "Toxic Valley": "#4ec54e"}
DOT = 54
LEGEND_SCALE = 0.7   # top-left, small enough to clear every marker (Duchess 19 Dec 2026)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=DEFAULT_OUT)
    a = ap.parse_args()
    with open(os.path.join(REPO, "dist", "infestations", "hto_locations.json"), encoding="utf-8") as fh:
        locs = json.load(fh)["locations"]
    to_px = rsm.projector(rsm.load_spaces(rsm._db())[rsm.APPALACHIA_SPACE])
    marks = esw.channel_marker_icons("live")
    bg = esw._icon_background(map_style.BACKGROUND, to_px, marks=marks)
    img = Image.open(bg).convert("RGB")
    d = ImageDraw.Draw(img)
    pts = [(*to_px(l["x"], l["y"]), l["region"]) for l in locs]
    for x, y, region in pts:
        map_style.swatch(d, x, y, DOT, COLOURS[region], ow=5)
        map_style.swatch(d, x, y, DOT * 0.42, (255, 255, 255), outline=None, ow=0)
    count = {}
    for l in locs:
        count[l["region"]] = count.get(l["region"], 0) + 1
    box = map_style.legend(img, "Infestation Spawns", [(r, n, COLOURS[r]) for r, n in sorted(count.items())],
                           scale=LEGEND_SCALE)
    spots = [(*to_px(x, y), max(im.size) / 2) for x, y, _, im in marks] + [(x, y, DOT / 2) for x, y, _ in pts]
    under = [s for s in spots if box[0] - s[2] < s[0] < box[2] + s[2] and box[1] - s[2] < s[1] < box[3] + s[2]]
    print(f"legend box {box}, markers or pins under it: {len(under)}")
    os.makedirs(a.out, exist_ok=True)
    map_watermark.apply(img).save(os.path.join(a.out, NAME))
    print(f"{len(locs)} locations -> {os.path.join(a.out, NAME)}")


if __name__ == "__main__":
    main()
