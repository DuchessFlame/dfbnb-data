#!/usr/bin/env python3
"""Tell Kat when ANY page on the site points at a picture that is not on the server.

Started as the CAMP pages check (20 Dec 2026: 168 CAMP pictures were found
missing by hand). Widened 21 Dec 2026 to the whole site, live AND PTS, after
Nerditbabe found pictures missing on the PTS toggle (Fortune Teller Machine on
Player Buffs, three letter sets on Letters & Numbers) that this check had listed
quietly but never raised. Kat asked for one check, not three, so this file is
the one picture check; the season-page render check (tools/check_season_pages.cjs)
runs in the same workflow (.github/workflows/check-camp-pictures.yml).

What it reads
  data/server_listing.tsv   what is really on the server (tools/list_server_images.py)
  dist/**.json              every built page (live)
  dist/pts/**.json          the same pages for the PTS toggle

What it checks
  1. CAMP pages, item by item (unchanged): each item's main picture and each
     pet's house photo, plus CAMP items with NO picture set at all. Items in
     data/camp/no_picture.json are skipped. Each row says which Guides and
     Stuff folder it comes from and which FileZilla folder it goes to.
  2. Every other page: every /wp-content/uploads/ picture any page JSON points at.
  3. PTS: every picture the PTS pages point at that is not on the server and is
     not already missing on live. Split in two:
       pts_wrong - the item is on the live page too, so PTS should have a
                   picture (the build picked a wrong path). This one can fail.
       pts_new   - the item is only on PTS (new content, no art uploaded yet).
                   Listed as early warning, never fails.

Writes dist/reports/camp_pictures_check.json. Exit 1 (GitHub then emails Kat)
when a live picture or a pts_wrong picture is missing that was not missing in
the last report. Known ones stay listed without failing again, so a check that
is red every day doesn't get ignored. The first run of the whole-site version
only records what is missing today.

It reads the server LIST, not the site, so refresh the list after uploading
(tools/list_server_images.py).

    python src/check_camp_pictures.py            # report + exit code
    python src/check_camp_pictures.py --dry-run  # print only, always exit 0
"""
import argparse
import json
import os
import re
import sys
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UP = "/wp-content/uploads/"
CAMP = "guide-images/camp-items/"
REPORT = "reports/camp_pictures_check.json"
PAGES = ("pets", "pet-furniture", "pet-apparel", "fridges", "cryos", "collectrons",
         "allies", "weather_stations", "repair-bots", "resource_producers",
         "dispensers", "buff-stations", "build_menu_items", "camp_displays")


# FileZilla folder under guide-images/camp-items/ -> Guides and Stuff folder.
LOCAL = {
    "buff-stations": r".CAMP Items\Buff Stations",
    "camp-allies": r".CAMP Items\CAMP Allies",
    "camp-pets/camp-pet-apparel": r".Pets\CAMP Pets\Pet Apparel",
    "camp-pets/camp-pet-furniture": r".Pets\CAMP Pets\Pet Furniture",
    "camp-pets/pets": r".Pets\CAMP Pets\Pets",
    "collectrons": r".CAMP Items\Collectrons",
    "dispensers": r".CAMP Items\Dispensers",
    "displays": r".CAMP Items\Displays",
    "food": r".CAMP Items\Food",
    "generators": r".CAMP Items\Generators",
    "fridges-and-cryos": r".CAMP Items\Fridges and Cryos",
    "mystery-machines": r".CAMP Items\Mystery Machines",
    "repair-bots": r".CAMP Items\Repair Bots",
    "resource-generators": r".CAMP Items\Resource Generator",
    "utility-services": r".CAMP Items\Services",
    "water": r".CAMP Items\Water",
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



# ---------------------------------------------------------------- whole site
IMG_RE = re.compile(r"\.(avif|webp|png|jpe?g|gif|svg)$", re.I)
# Not pages: build reports, upload to-do lists, the image index itself, lists
# OF missing pictures, and OneDrive clash copies.
SKIP_DIRS = ("reports", "season_images")
SKIP_FILES = {"image_index.json", "title_art_missing.json"}
SKIP_FILE_RE = re.compile(r"-(Sally|WorkHorse)\b|^_pts_changelog", re.I)
SKIP_KEYS = {"missing_images", "expected"}
NAME_KEYS = ("displayName", "display_name", "name", "title", "label")
# Fields that hold an item's own picture. An EMPTY one on PTS where live has a
# working picture means PTS lost it (Letters & Numbers, 21 Dec 2026).
PIC_KEYS = {"imageUrl", "images", "image", "img", "image_url", "imageCarousel", "homeImageUrl", "pics"}


def _norm(rel):
    return urllib.parse.unquote(rel).strip().lstrip("/").lower()


def page_files(root, skip_pts):
    for dp, dn, fn in os.walk(root):
        rel_dir = os.path.relpath(dp, root).replace("\\", "/")
        top = rel_dir.split("/", 1)[0]
        if top in SKIP_DIRS or (skip_pts and top == "pts"):
            dn[:] = []
            continue
        for f in fn:
            if f.endswith(".json") and f not in SKIP_FILES and not SKIP_FILE_RE.search(f):
                yield os.path.join(dp, f), os.path.relpath(os.path.join(dp, f), root).replace("\\", "/")


def pictures_in(path, empties=None):
    """(uploads path, item name, field) for every picture a page JSON points at.
    If ``empties`` is a set, (item name, field) is added for every empty picture field."""
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return []
    out = []

    def walk(o, name, key):
        if isinstance(o, dict):
            here = next((o[k] for k in NAME_KEYS if isinstance(o.get(k), str) and o[k].strip()), name)
            for k, v in o.items():
                if k in SKIP_KEYS:
                    continue
                if empties is not None and k in PIC_KEYS and v in ("", [], None) and here:
                    empties.add((here, k))
                walk(v, here, k)
        elif isinstance(o, list):
            for v in o:
                walk(v, name, key)
        elif isinstance(o, str) and UP in o:
            rel = o.split(UP, 1)[1].split("?", 1)[0].split("#", 1)[0]
            if IMG_RE.search(rel):
                out.append((rel, name or "", key))

    walk(data, "", "")
    return out



def item_names(path):
    """Every item name on a page JSON, with or without a picture."""
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return set()
    out = set()

    def walk(o):
        if isinstance(o, dict):
            n = next((o[k] for k in NAME_KEYS if isinstance(o.get(k), str) and o[k].strip()), None)
            if n:
                out.add(n)
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(data)
    return out


def scan_site(root, server_norm, skip_pts):
    """{uploads path: {file, items, pages, from, to}} for pictures not on the server,
    plus {page file: set of item names} for every page (used for the PTS split)."""
    out, names, pictured, empty = {}, {}, {}, {}
    for path, rel_file in page_files(root, skip_pts):
        seen = names.setdefault(rel_file, set())
        ok = pictured.setdefault(rel_file, set())
        seen.update(item_names(path))
        for rel, name, key in pictures_in(path, empty.setdefault(rel_file, set())):
            if name:
                seen.add(name)
                ok.add((name, key, _norm(rel) in server_norm))
            if _norm(rel) in server_norm:
                continue
            row = out.setdefault(rel, {
                "file": rel.rsplit("/", 1)[-1], "items": [], "pages": [],
                "from": local_folder(rel), "to": UP + rel.rsplit("/", 1)[0] + "/"})
            if name and name not in row["items"] and len(row["items"]) < 10:
                row["items"].append(name)
            if rel_file not in row["pages"]:
                row["pages"].append(rel_file)
    return dict(sorted(out.items())), names, pictured, empty



def merge(camp, site):
    out = dict(site)
    for k, v in camp.items():
        if k in out:
            row = out[k]
            for n in v["items"]:
                if n not in row["items"]:
                    row["items"].append(n)
            row["from"] = row["from"] or v["from"]
        else:
            out[k] = v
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
    server_norm = {_norm(x) for x in server}

    # live: CAMP item check (as before) + every other page
    camp_live = scan(dist, server, skip)
    site_live, live_names, live_pictured, _ = scan_site(dist, server_norm, skip_pts=True)
    live = merge(camp_live, site_live)

    # PTS: same, minus anything already missing on live
    camp_pts = scan(dist / "pts", server, skip)
    site_pts, _, pts_pictured, pts_empty = scan_site(dist / "pts", server_norm, skip_pts=False)
    pts_all = {k: v for k, v in merge(camp_pts, site_pts).items() if k not in live}
    pts_wrong, not_uploaded, pts_new = {}, {}, {}
    for k, v in pts_all.items():
        pages = [pg if pg.endswith(".json") else pg + ".json" for pg in v["pages"]]
        on_live = any(n in live_names.get(pg, ()) for pg in pages for n in v["items"])
        live_ok = any((n, kk, True) in live_pictured.get(pg, ()) for pg in pages for n in v["items"]
                      for kk in PIC_KEYS)
        if not on_live:
            pts_new[k] = v            # new on PTS, no art uploaded yet
        elif live_ok:
            pts_wrong[k] = v          # live shows a working picture, PTS points elsewhere
        else:
            not_uploaded[k] = v       # never uploaded: live hides it, PTS shows it broken
    # An item whose picture field is EMPTY on PTS while the same field has a
    # working picture on live (e.g. the three letter sets, 21 Dec 2026).
    for pg, slots in pts_empty.items():
        live_ok = {(n, k) for n, k, ok in live_pictured.get(pg, ()) if ok}
        pts_any = {(n, k) for n, k, _ in pts_pictured.get(pg, ())}
        for n, k in sorted((slots & live_ok) - pts_any):
            pts_wrong.setdefault(f"(no picture on PTS) {pg}: {n}", {
                "file": "", "items": [n], "pages": [pg], "from": "", "to": ""})

    path = dist / REPORT
    try:
        last = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        last = {}
    first_run = "pts_wrong" not in last          # first whole-site run: record, don't fail
    new_live = [k for k in live if k not in set(last.get("live", {}))]
    new_pts = [k for k in pts_wrong if k not in set(last.get("pts_wrong", {}))]
    if first_run:
        new_live, new_pts = [k for k in camp_live if k not in set(last.get("live", {}))], []

    def show(title, rows, new, full):
        print(f"\n{title}: {len(rows)}")
        groups = {}
        for k, r in rows.items():
            groups.setdefault(r["to"] or "(no picture set)", []).append((k, r))
        for dst, rs in sorted(groups.items(), key=lambda g: -len(g[1])):
            fresh = [(k, r) for k, r in rs if k in new]
            src = next((r["from"] for _, r in rs if r["from"]), "")
            print(f"  {len(rs):5}  TO {dst}" + (f"  FROM Guides and Stuff\\{src}" if src else "")
                  + (f"  ({len(fresh)} NEW)" if fresh else ""))
            for k, r in (rs if full else fresh):
                print(f"         {'NEW ' if k in new else ''}{r['file'] or '(no picture set)'}"
                      f"  <- {', '.join(r['items'][:3]) or '?'}  [{', '.join(r['pages'][:2])}]")

    show("Missing on LIVE pages", live, set(new_live), full=False)
    show("Missing on PTS only - live shows a working picture, PTS points at a wrong one", pts_wrong, set(new_pts), full=True)
    show("Never uploaded - live leaves the picture out, PTS shows it broken", not_uploaded, set(), full=False)
    show("Missing on PTS only - new PTS items with no picture uploaded yet", pts_new, set(), full=False)
    if a.dry_run:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"live": live, "pts_wrong": pts_wrong,
                               "not_uploaded": not_uploaded, "pts_new": pts_new}, indent=1,
                               ensure_ascii=False) + "\n", encoding="utf-8")
    if first_run:
        print("\nFirst whole-site run: today's missing pictures are recorded; from the next run only NEW ones fail.")
    bad = []
    if new_live:
        bad.append(f"{len(new_live)} live picture(s)")
    if new_pts:
        bad.append(f"{len(new_pts)} PTS picture(s) the live page has")
    if bad:
        print(f"\n::error::Newly missing from the server: {' and '.join(bad)}. The list above says where each one goes.")
        return 1
    print("\nOK - nothing newly missing.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
