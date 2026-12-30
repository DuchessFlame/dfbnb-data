#!/usr/bin/env python3
r"""
render_hideout_cache_maps.py - numbered Hideout Cache maps (19 Nov 2026).

Since 27 Dec 2026 drawn on Mappalachia's own pictures of each Hideout
(hideout_cell_map.py); before that the floor plan was drawn from object bounds
because Mappalachia didn't have the Hideouts yet.

Cache spots = every placed ref of HIDE_BonusContainer_Easy (the Challenging /
Lethal / Marked copies sit on the same spots), found with esm_refs. Caches are
numbered 1-4 per Hideout: her walking order in data/hideouts/cache_order_pts.tsv,
or lowest first, then west to east. Caches within 200 units
of height count as the same floor (level / levels in the TSV). Cells with an
all-caps placeholder name are skipped. Nothing is typed per Hideout.

Usage (on the PC, from dfbnb-data; Mappalachia must be up to date):
  python src\render_hideout_cache_maps.py            (PTS install, default)
  python src\render_hideout_cache_maps.py --live
  --data <Data folder>   --out <folder>
Default --out: Guides and Stuff\.Hideouts , one folder per Hideout:
  <Hideout>\01 Full Maps (4096)\<hideout>-cache-locations-map.jpg
  <Hideout>\03 Region Tiles\<hideout>-cache-<n>-map.jpg
Upload both to /wp-content/uploads/guide-images/hideouts/<hideout>/

Also written: data/hideouts/caches_<channel>.tsv, one row per cache, read by
build_hideouts_json.py, render_hideout_point_maps.py and read_hideout_enemies_lore.py.
"""
import argparse, csv, os, struct, sys
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE); sys.path.insert(0, os.path.join(REPO, "tools"))
import esm_reader as R
import esm_refs
import hideout_cell_map as hm

DATA = {"pts": r"D:\steamlibrary\steamapps\common\Fallout 76 Playtest\Data",
        "live": r"D:\steamlibrary\steamapps\common\Fallout76\Data"}
DEFAULT_OUT = os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff", ".Hideouts")
CACHE_EDID = "HIDE_BonusContainer_Easy"
# Duchess's walking order where she has set one (30 Dec 2026): slug, cache ref, number
ORDER = {}
_op = os.path.join(REPO, "data", "hideouts", "cache_order_pts.tsv")
if os.path.exists(_op):
    with open(_op, encoding="utf-8") as _fh:
        ORDER = {r["ref"].upper(): int(r["n"]) for r in csv.DictReader(_fh, delimiter="\t")}
BASE_SIGS = ["STAT", "SCOL", "MSTT", "FURN", "CONT", "DOOR", "ACTI", "TACT"]


def slug(t):
    import re
    return re.sub(r"[^a-z0-9]+", "-", t.lower()).strip("-")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--data", default=None)
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--only", default="", help="slugs to draw, comma separated (the TSV always has them all)")
    a = ap.parse_args()
    esm = R.Esm(a.data or DATA["live" if a.live else "pts"], BASE_SIGS)
    cache_base = next((f for f in esm.index if esm.edid_of(f) == CACHE_EDID), None)
    if cache_base is None:
        print(f"[cache-maps] no {CACHE_EDID} in this ESM - nothing to draw."); return 0
    refs, _ = esm_refs.referenced_by(esm, {cache_base}, referrers={"REFR"})
    spots = {}
    esm.prefetch_world(refs.get(cache_base, []))
    for f in refs.get(cache_base, []):
        sig, rec, cell, _w = esm.world_record(f)
        if cell is None:
            continue
        x, y, z = struct.unpack_from("<3f", rec.first("DATA"), 0)
        spots.setdefault(cell, []).append((x, y, z, "%08X" % f))
    # Hideout name = the cell's FULL. The quest's pack-in storage cell and test
    # cells (all-caps placeholder names) are skipped.
    cells = {}
    for c, pts in spots.items():
        crec = esm.world_record(c)[1]
        name = esm.lstring(crec.first("FULL")) if crec.first("FULL") else ""
        if not name or name.isupper() or len(pts) < 2:
            continue
        cells[c] = (name, pts)
    os.makedirs(a.out, exist_ok=True)
    listing = []
    for c, (name, pts) in sorted(cells.items(), key=lambda kv: kv[1][0]):
        cs = sorted(pts, key=lambda p: (ORDER.get(p[3], 99), p[2], p[0]))
        floors = []
        for i, p in enumerate(cs, 1):
            for fl in floors:
                if abs(fl["z"] - p[2]) < 200:
                    fl["c"].append((i, p)); break
            else:
                floors.append({"z": p[2], "c": [(i, p)]})
        top = hm.LAYOUT.get(c, {}).get("floors") or max((hm.floor_no(c, p[2]) or 0) for p in cs)
        for fi, fl in enumerate(floors, 1):
            for i, q in fl["c"]:
                n = hm.floor_no(c, q[2])            # real floors where they are known
                if n is not None:
                    listing.append([name, slug(name), i, n, top, q[3], "%08X" % c] + ["%.1f" % v for v in q[:3]])
                    continue
                listing.append([name, slug(name), i, fi, len(floors), q[3], "%08X" % c] + ["%.1f" % v for v in q[:3]])
        if a.only and slug(name) not in a.only.split(","):
            continue
        m, sl = hm.CellMap(c), slug(name)
        big, tiles = hm.folders(a.out, name)
        marks = [m.mark(p[:3], hm.AMBER, text=str(i)) for i, p in enumerate(cs, 1)]
        m.full(f"{name} - Hideout Caches", [("Hideout Cache", len(cs))], marks, os.path.join(big, f"{sl}-cache-locations-map.jpg"))
        for i, p in enumerate(cs, 1):
            m.close(f"{name} - Cache {i}", [("Hideout Cache", None)], p, marks, os.path.join(tiles, f"{sl}-cache-{i}-map.jpg"))
    tsv = os.path.join(REPO, "data", "hideouts", "caches_%s.tsv" % ("live" if a.live else "pts"))
    with open(tsv, "w", encoding="utf-8", newline="\n") as fh:
        w = csv.writer(fh, delimiter="\t", lineterminator="\n")
        w.writerow(["hideout", "slug", "n", "level", "levels", "ref", "cell", "X", "Y", "Z"])
        w.writerows(sorted(listing, key=lambda r: (r[0], r[2])))
    print(f"[cache-maps] {tsv}  {len(listing)} caches")
    return 0


if __name__ == "__main__":
    sys.exit(main())
