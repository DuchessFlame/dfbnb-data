#!/usr/bin/env python3
r"""
export_workshop_ratings_from_esm.py - every workshop's resource ratings, read
straight from SeventySix.esm (17 Dec 2026).

WHY
The Food / Water / Aluminum ... numbers shown for each public workshop (and
the CAMP's own Water 1 / Food 1) are not in any xEdit export: they sit on the
placed workbench (REFR) as XWRC subrecords, one per resource:
    XWRC = RESO FormID (uint32) + rating (float32)
The REFR is found from the RESO export (every RESO lists the workbenches that
reference it), and its place name from the LCTN whose LCSR list holds it.

OUTPUT (one row per workbench + resource)
    tsv/WorkshopRatings_Export_<Month>_<Year>.tsv            (live)
    tsv/pts/WorkshopRatings_Export_PTS_<yyyy-mm-dd_hhmm>.tsv (--pts)
Columns: Workbench_FormID, Workbench_EDID, Base_FormID, Base_EDID,
Location_FormID, Location_EDID, Location_FULL, RESO_FormID, RESO_EDID, Rating

HOW TO RUN (from dfbnb-data, game folder on D:)
    python tools\export_workshop_ratings_from_esm.py
    python tools\export_workshop_ratings_from_esm.py --pts
    options: --data <Fallout76\Data>  --out <file>
Read-only on the game folder. About a minute (one world-header walk).
"""
import argparse
import csv
import datetime
import glob
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(REPO, "src"))
import esm_reader as E          # noqa: E402

csv.field_size_limit(10 ** 9)


def newest_reso(pts):
    sys.path.insert(0, os.path.join(REPO, "src"))
    try:
        import tsv_source
        p = tsv_source.newest("RESO_Export_*.tsv", channel="pts" if pts else "live", required=False)
        if p:
            return p
    except Exception:
        pass
    sys.exit("No RESO export found - run the RESO export first.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--data", default=None)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()

    data = a.data or (E.PTS_DATA if a.pts else E.LIVE_DATA)
    if not os.path.isdir(data):
        alt = os.path.expanduser("~/mnt/Fallout 76 Playtest/Data" if a.pts else "~/mnt/Fallout76/Data")
        data = alt if os.path.isdir(alt) else data
    reso_path = newest_reso(a.pts)
    print(f"[workshop ratings] ESM: {data}\n  RESO export: {reso_path}", flush=True)

    # every REFR any RESO lists = every workbench with a resource rating
    workbenches = set()
    with open(reso_path, encoding="utf-8", errors="replace", newline="") as f:
        for row in csv.reader(f, delimiter="\t"):
            for cell in row[1:]:
                bits = cell.split(":")
                if len(bits) == 3 and bits[2] == "REFR":
                    try:
                        workbenches.add(int(bits[0], 16))
                    except ValueError:
                        pass
    print(f"  {len(workbenches)} workbenches", flush=True)

    esm = E.Esm(data, ["RESO", "LCTN", "CONT"], want_index=True)

    # LCTN whose LCSR (location-specific refs) holds the workbench = its place
    loc_of = {}
    for fid, v in esm.index.items():
        if v[0] != "LCTN":
            continue
        r = esm.get(fid)
        if not r:
            continue
        for k, d in r.subs:
            if k != "LCSR":
                continue
            for i in range(0, len(d) - 3, 4):
                x = struct.unpack_from("<I", d, i)[0]
                if x in workbenches and x not in loc_of:
                    loc_of[x] = fid

    out_rows = []
    for wb in sorted(workbenches):
        hit = esm.world_record(wb)
        if not hit:
            continue
        _sig, r, _cell, _w = hit
        name = r.first("NAME")
        base = struct.unpack("<I", name[:4])[0] if name else 0
        loc = loc_of.get(wb, 0)
        for k, d in r.subs:
            if k != "XWRC" or len(d) < 8:
                continue
            reso, rating = struct.unpack_from("<If", d, 0)
            out_rows.append([
                "%08X" % wb, r.edid or "", "%08X" % base, esm.edid_of(base) or "",
                "%08X" % loc if loc else "", esm.edid_of(loc) if loc else "",
                E.clean_cell(esm.full_of(loc) or "") if loc else "",
                "%08X" % reso, esm.edid_of(reso) or "", ("%.6f" % rating),
            ])

    head = ["Workbench_FormID", "Workbench_EDID", "Base_FormID", "Base_EDID",
            "Location_FormID", "Location_EDID", "Location_FULL",
            "RESO_FormID", "RESO_EDID", "Rating"]
    if a.out:
        out = a.out
    elif a.pts:
        stamp = datetime.datetime.now().strftime("%Y-%m-%d_%H%M")
        out = os.path.join(REPO, "tsv", "pts", f"WorkshopRatings_Export_PTS_{stamp}.tsv")
    else:
        now = datetime.date.today()
        out = os.path.join(REPO, "tsv", f"WorkshopRatings_Export_{now.strftime('%B')}_{now.year}.tsv")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="") as f:
        f.write("\t".join(head) + "\n")
        for row in out_rows:
            f.write("\t".join(row) + "\n")
    print(f"  wrote {len(out_rows)} rows -> {out}")


if __name__ == "__main__":
    main()
