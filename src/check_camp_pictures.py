#!/usr/bin/env python3
"""Tell Kat when a CAMP page has pictures that are not on the server.

The CAMP pages (pets, pet apparel / furniture, fridges, collectrons, producers,
water, buff stations ...) point at a picture path as soon as an item exists,
whether or not the file was ever uploaded. Nothing said so out loud, and on
20 Dec 2026 168 pictures were found missing by hand. The season pages already
had a check like this (check-season-pages.yml).

Compares every main picture (and each pet's house photo) on the built pages
with data/server_listing.tsv and writes dist/reports/camp_pictures_check.json.
Each missing picture is listed with the Guides and Stuff folder it comes from
and the FileZilla folder it goes to.

Exit 1 (GitHub then emails Kat) when a LIVE page is missing a picture that was
not missing in the last report. Known ones stay listed without failing again.
PTS pages are listed as early warning and never fail. Items in
data/camp/no_picture.json are skipped. It reads the server LIST, not the site,
so refresh the list after uploading (tools/list_server_images.py).

    python src/check_camp_pictures.py            # report + exit code
    python src/check_camp_pictures.py --dry-run  # print only, always exit 0
"""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UP = "/wp-content/uploads/"
CAMP = "guide-images/camp-items/"
REPORT = "reports/camp_pictures_check.json"
PAGES = ("pets", "pet-furniture", "pet-apparel", "fridges", "cryos", "collectrons",
         "allies", "weather_stations", "repair-bots", "resource_producers",
         "dispensers", "buff-stations", "build_menu_items")

# FileZilla folder under guide-images/camp-items/ -> Guides and Stuff folder.
LOCAL = {
    "buff-stations": r".CAMP Items\Buff Stations",
    "camp-allies": r".CAMP Items\CAMP Allies",
    "camp-pets/camp-pet-apparel": r".Pets\CAMP Pets\Pet Apparel",
    "camp-pets/camp-pet-furniture": r".Pets\CAMP Pets\Pet Furniture",
    "camp-pets/pets": r".Pets\CAMP Pets\Pets",
    "collectrons": r".CAMP Items\Collectrons",
    "dispensers": r".CAMP Items\Dispensers",
    "food": r".CAMP Items\Food",
    "fridges-and-cryos": r".CAMP Items\Fridges and Cryos",
    "mystery-machines": r".CAMP Items\Mystery Machines",
    "repair-bots": r".CAMP Items\Repair Bots",
    "resource-generators": r".CAMP Items\Resource Generator",
    "utility-services": r".CAMP Items\Services",
    "weather-stations": r".CAMP Items\Weather Stations",
}


def server_files():
    with open(ROOT / "data" / "server_listing.tsv", encoding="utf-8", errors="replace") as fh:
        return {ln.split("\t", 1)[0].strip() for ln in fh if not ln.startswith(("#", "path\t"))}


def local_folder(rel):
    folder = rel.rsplit("/", 1)[0]
    if folder.startswith("guide-images/pets/world-pets/"):     # cats, dogs, radhogs, deathclaws
        return r".Pets\CAMP Pets\Pets" + "\\" + folder.rsplit("/", 1)[1].title()
    if rel.startswith(CAMP):
        # Two pages share one server folder; on the PC each page has its own.
        name = rel.rsplit("/", 1)[-1]
        if folder == CAMP + "buff-stations" and "instrument" in name:
            return r".CAMP Items\utility instruments"
        return LOCAL.get(folder[len(CAMP):], "")
    if folder.startswith("season_images/"):
        return r".Season Images\(that season)"
    return ""


def scan(dist, server, skip):
    out = {}
    for page in PAGES:
        f = dist / f"{page}.json"
        if not f.exists():
            continue
        for it in json.loads(f.read_text(encoding="utf-8")).get("items", []):
            name = it.get("displayName") or it.get("name") or ""
            if it.get("cutContent") or it.get("status") == "cut" or name in skip:
                continue
            if page == "resource_producers" and it.get("pages") == []:
                continue                      # not shown on any page
            urls = [it.get("imageUrl") or ""] + ([it["homeImageUrl"]] if it.get("homeImageUrl") else [])
            for url in urls:
                rel = url.split(UP, 1)[-1]
                if rel and rel in server:
                    continue
                key = rel or f"(no picture set) {page}: {name}"
                row = out.setdefault(key, {
                    "file": rel.rsplit("/", 1)[-1], "items": [], "pages": [],
                    "from": local_folder(rel) if rel else "",
                    "to": UP + rel.rsplit("/", 1)[0] + "/" if rel else ""})
                if name not in row["items"]:
                    row["items"].append(name)
                if page not in row["pages"]:
                    row["pages"].append(page)
    return dict(sorted(out.items()))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dist", default=str(ROOT / "dist"))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    dist = Path(a.dist)
    skip = set(json.loads((ROOT / "data/camp/no_picture.json").read_text(encoding="utf-8"))["items"])
    server = server_files()
    if len(server) < 1000:
        sys.exit("server_listing.tsv looks empty or broken, refresh it first")
    live = scan(dist, server, skip)
    pts = {k: v for k, v in scan(dist / "pts", server, skip).items() if k not in live}
    path = dist / REPORT
    try:
        before = set(json.loads(path.read_text(encoding="utf-8"))["live"])
    except (OSError, ValueError, KeyError):
        before = set()
    new = [k for k in live if k not in before]

    def show(title, rows):
        print(f"\n{title}: {len(rows)}")
        groups = {}
        for k, r in rows.items():
            groups.setdefault((r["from"], r["to"]), []).append((r, k in new))
        for (src, dst), rs in sorted(groups.items()):
            print(f"  FROM Guides and Stuff\\{src or '?'}  TO {dst or '?'}")
            for r, is_new in rs:
                print(f"    {'NEW ' if is_new else ''}{r['file'] or '(no picture set)'}  <- {', '.join(r['items'])}")

    show("Missing on the live CAMP pages", live)
    show("Missing on the PTS pages only", pts)
    if a.dry_run:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"live": live, "pts": pts}, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    if new:
        print(f"\n::error::{len(new)} CAMP picture(s) newly missing from the server. The list above says where each one goes.")
        return 1
    print("\nOK - nothing newly missing.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
