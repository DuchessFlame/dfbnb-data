#!/usr/bin/env python3
r"""
render_hideout_lore_map.py - one map per Hideout of its notes, holotapes and
terminals (29 Dec 2026). Reads data/hideouts/lore_<channel>.json, so nothing is typed
per Hideout. Same look as the button maps: number + floor on every mark.
Numbered by data/hideouts/lore_order_<channel>.tsv (Duchess's route); a Hideout that isn't in
it is numbered from where you load in, up the map. Also a close-up of each, and
data/hideouts/lore_places_<channel>.tsv (the floor of each, read by build_hideouts_json.py).

Usage (from dfbnb-data; needs MAPPALACHIA_DIR and GUIDES_ROOT like the other map scripts):
  python src\render_hideout_lore_map.py [--live] [--only forever-farm] [--out <folder>]
Out: Guides and Stuff\.Hideouts\<Hideout>\01 Full Maps (4096)\<slug>-lore-locations-map.jpg
     and 03 Region Tiles\<slug>-lore-<n>-map.jpg
"""
import argparse, csv, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import hideout_cell_map as hm

LOOK = {"Note": (hm.AMBER, "circle"), "Holotape": (hm.BLUE, "square"), "Terminal": (hm.WHITE, "diamond")}
APART = 128        # two marks nearer than this (map pixels) are moved apart so both can be read


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--out", default=os.path.join(os.environ.get("GUIDES_ROOT", os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff")), ".Hideouts"))
    a = ap.parse_args()
    ch = "live" if a.live else "pts"
    d = os.path.join(REPO, "data", "hideouts")
    lore = json.load(open(os.path.join(d, f"lore_{ch}.json"), encoding="utf-8"))
    cells = {r["slug"]: (int(r["cell"], 16), r["hideout"]) for r in csv.DictReader(open(os.path.join(d, f"caches_{ch}.tsv"), encoding="utf-8"), delimiter="\t")}
    op = os.path.join(d, f"lore_order_{ch}.tsv")
    order = {r["ref"]: int(r["lore"]) for r in csv.DictReader(open(op, encoding="utf-8"), delimiter="\t")} if os.path.exists(op) else {}
    places = []
    for slug, items in lore.items():
        if slug not in cells or not items or (a.only and slug not in a.only.split(",")):
            continue
        cell, name = cells[slug]
        m = hm.CellMap(cell)
        pt = lambda i: m.px(i["pos"])
        items = sorted(items, key=lambda i: -pt(i)[1])            # bottom of the map (START) first
        at = {i["ref"]: list(pt(i)) for i in items}
        for n, i in enumerate(items):                             # bottom first, so 'gap' is how far up j is
            for j in items[n + 1:]:
                p, q = at[i["ref"]], at[j["ref"]]
                gap = p[1] - q[1]
                if abs(p[0] - q[0]) < APART and 0 <= gap < APART:
                    p[1] += (APART - gap) / 2; q[1] -= (APART - gap) / 2
        k = m.S / m.rng * (-1 if m.spun else 1)
        items = sorted(items, key=lambda i: order.get(i["ref"], 999))
        marks, legend = [], []
        for n, i in enumerate(items, 1):
            x, y = at[i["ref"]]; x0, y0 = pt(i)
            p = (i["pos"][0] + (x - x0) / k, i["pos"][1] - (y - y0) / k, i["pos"][2])
            col, shape = LOOK[i["kind"]]
            marks.append(m.mark(p, col, shape, str(n)))
            legend.append((f"{n} = {i['name'].replace(name + ' ', '')} ({i['kind'].lower()})" if i["kind"] != "Terminal" else f"{n} = {i['name'].replace(name + ' ', '')}", None, col, shape))
            print(n, i["kind"], i["name"], marks[-1]["label"], "moved %.0f px" % abs(y - y0))
            places.append([slug, i["ref"], n, hm.floor_no(cell, i["pos"][2]) or "", i["name"]])
        big, tiles = hm.folders(a.out, name)
        m.full(f"{name} - Notes, Holotapes and Terminals", legend, marks, os.path.join(big, f"{slug}-lore-locations-map.jpg"))
        for n, i in enumerate(items, 1):
            m.close(f"{name} - {n}. {i['name'].replace(name + ' ', '')}", [(i["kind"], None) + LOOK[i["kind"]]], i["pos"],
                    [m.mark(i["pos"], *LOOK[i["kind"]], str(n))], os.path.join(tiles, f"{slug}-lore-{n}-map.jpg"))
    pp = os.path.join(d, f"lore_places_{ch}.tsv")                 # --only keeps the other Hideouts' rows
    done, head = {r[0] for r in places}, ["slug", "ref", "n", "floor", "name"]
    if os.path.exists(pp):
        places += [[r[k] for k in head] for r in csv.DictReader(open(pp, encoding="utf-8"), delimiter="\t") if r["slug"] not in done]
    with open(pp, "w", encoding="utf-8", newline="\n") as fh:
        w = csv.writer(fh, delimiter="\t", lineterminator="\n")
        w.writerow(head); w.writerows(places)
    return 0


if __name__ == "__main__":
    sys.exit(main())
