#!/usr/bin/env python3
"""Squash the Legacy ESM Archive (GitHub\\Legacy ESM Archive, Steam builds
2020-04 .. 2025-10) into data/camp/first_seen_legacy.tsv for camp_first_seen.py.

One row per ENTM / COBJ FormID (and COBJ CNAM FormID, prefixed "CNAM:"):
the build month it first appears in. The GitHub builds can't see the archive,
so this small table is what they read. Re-run only if a build is added to the
archive.   Usage: python3 tools/build_first_seen_legacy.py [archive_dir]
"""
import csv, glob, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
ARCH = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(REPO), "Legacy ESM Archive")
OUT = os.path.join(REPO, "data", "camp", "first_seen_legacy.tsv")

builds = {}
with open(os.path.join(ARCH, "builds.tsv"), encoding="utf-8") as f:
    for r in csv.DictReader(f, delimiter="\t"):
        if r["files"].endswith("SeventySix.esm"):
            builds[r["folder"]] = r["build_date_utc"][:7]          # YYYY-MM

first = {}
for folder in sorted(builds, key=lambda k: builds[k]):
    month = builds[folder]
    for typ in ("ENTM", "COBJ"):
        for p in glob.glob(os.path.join(ARCH, folder, "tsv", f"{typ}_Export_*.tsv")):
            if "refs" in p.lower():
                continue
            with open(p, encoding="utf-8", errors="replace") as f:
                head = f.readline().split("\t")
                cn = head.index("CNAM_FormID") if "CNAM_FormID" in head else None
                for line in f:
                    c = line.split("\t", (cn or 0) + 1)
                    fid = c[0].strip().strip('"').upper()
                    if fid:
                        first.setdefault(fid, month)
                    if cn is not None and len(c) > cn and c[cn].strip():
                        first.setdefault("CNAM:" + c[cn].strip().strip('"').upper(), month)
    print(folder, month, len(first))

with open(OUT, "w", encoding="utf-8", newline="") as f:
    f.write("# FormID\tfirst_build (YYYY-MM)  - built by tools/build_first_seen_legacy.py from the Legacy ESM Archive\n")
    f.write(f"# oldest\t{min(builds.values())}\n")
    for k in sorted(first):
        f.write(f"{k}\t{first[k]}\n")
print("wrote", OUT, len(first))
