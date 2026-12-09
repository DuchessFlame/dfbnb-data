#!/usr/bin/env python3
r"""
build_renamed_plans_json.py — Plan Checklists > Renamed Plans
(/df/plan-checklists/renamed-plans/)            Duchess, 7 Dec 2026

Every plan and recipe whose OWN name Bethesda changed, from the first Steam
build (April 2020) to today. Only plan / recipe names — not the sources that
give them (Duchess: "just these please").

HOW A RENAME IS FOUND
---------------------
The same BOOK record (same FormID) carries a different FULL name in one build
than in the build before it, and one of the two names starts "Plan:" or
"Recipe:". Nothing is hand-written; every row comes from the game files.

  * Old builds (Apr 2020 – Oct 2025): Duchess's Legacy ESM Archive
    (OneDrive\GitHub\Legacy ESM Archive, one Steam build about every six months).
    GitHub can't see that folder, so those renames are saved once into
    data/plan_renames_legacy.json:

        python src/build_renamed_plans_json.py --legacy-dir "<Legacy ESM Archive>"

    The archive builds are ~6 months apart, so an old rename gives the window it
    happened in and the updates released inside it ("one of these updates").

  * Live builds (Dec 2025 on): every tsv/BOOK_Export_<Month>_<Year>.tsv in this
    repo, compared in date order. New exports add their renames by themselves.
    Live exports are about one per patch, so most live renames name the update.

Names going to a dev marker ("old Plan: …", "DEPRECATED …") are retirements,
not renames, and are left out.

OUTPUT: dist/renamed_plans.json
    renames[]  one per rename, newest first:
        key       "<FormID>|<old>|<new>" — never changes, so Brewmaster can keep a
                  record of what he has posted (#renamed-plans-live-servers is a
                  history and is never deleted)
        form_id, edid, old, new
        from / to {label, date}   the two builds compared
        exact     true when the window holds a single update
        updates   [{number, name, date}] released inside the window
        year      year of the newer build (the page groups by it)
    plans{}    FormID -> every name it has had, oldest first (for a plan renamed
               more than once)

Run in CI from build_new_plans_json.py (so no workflow change is needed).
"""
import argparse
import csv
import datetime
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
TSV = os.path.join(ROOT, "tsv")
LEGACY_JSON = os.path.join(ROOT, "data", "plan_renames_legacy.json")
OUT = os.path.join(ROOT, "dist", "renamed_plans.json")
PATCHES = os.path.join(TSV, "fallout76_patches.tsv")

csv.field_size_limit(1 << 30)

PLAN_RX = re.compile(r"^\s*(plan|recipe)\s*:", re.I)
RETIRED_RX = re.compile(r"^\s*(old\s|deprecated|do not use|unused)|\bDEPRECATED\b", re.I)
MONTHS = {m.lower(): i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}
MONTH_NAMES = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def load_book(path):
    """FormID -> (EDID, FULL) for one BOOK export."""
    out = {}
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter="\t")
        head = next(rd, [])
        try:
            i_f, i_e, i_n = head.index("FormID"), head.index("EDID"), head.index("FULL")
        except ValueError:
            return out
        for row in rd:
            if len(row) > max(i_f, i_e, i_n):
                fid = row[i_f].strip().upper()
                if re.fullmatch(r"[0-9A-F]{8}", fid):
                    out[fid] = (row[i_e].strip(), row[i_n].strip())
    return out


def is_plan(name):
    return bool(PLAN_RX.match(name or ""))


def renames_between(a, b, a_build, b_build):
    """Every plan/recipe rename going from build a to build b."""
    out = []
    for fid, (edid, new) in b.items():
        if fid not in a:
            continue
        _old_edid, old = a[fid]
        if not old or not new or old == new:
            continue
        if not (is_plan(old) or is_plan(new)):
            continue
        if RETIRED_RX.search(old) or RETIRED_RX.search(new):
            continue
        out.append({"form_id": fid, "edid": edid, "old": old, "new": new,
                    "from": a_build, "to": b_build})
    return out


def live_month(path):
    """tsv/BOOK_Export_Dec_2025.tsv -> (2025, 12); None if not a monthly export."""
    m = re.match(r"BOOK_Export_([A-Za-z]+)_(\d{4})\.tsv$", os.path.basename(path))
    if not m:
        return None
    mon = MONTHS.get(m.group(1)[:3].lower())
    return (int(m.group(2)), mon) if mon else None


def live_builds(tsv_dir):
    rows = []
    for p in glob.glob(os.path.join(tsv_dir, "BOOK_Export_*.tsv")):
        ym = live_month(p)
        if ym:
            rows.append((ym, p))
    rows.sort()
    return [{"label": f"{MONTH_NAMES[m]} {y}", "date": f"{y:04d}-{m:02d}", "path": p}
            for (y, m), p in rows]


def load_patches(path=PATCHES):
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            d = (r.get("release_date") or "").strip()
            if re.fullmatch(r"\d{4}-\d\d-\d\d", d):
                out.append({"number": (r.get("patch_number") or "").strip(),
                            "name": (r.get("name") or "").strip(),
                            "type": (r.get("type") or "").strip(),
                            "date": d})
    return out


def _month_end(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    nxt = datetime.date(y + (m == 12), m % 12 + 1, 1)
    return (nxt - datetime.timedelta(days=1)).isoformat()


def window_updates(ev, patches):
    """Updates released between the two builds. A live build is a month label
    (YYYY-MM): it counts from the month after the older build to the end of the
    newer build's month."""
    lo, hi = ev["from"]["date"], ev["to"]["date"]
    if len(lo) == 7:
        lo = _month_end(lo)
    if len(hi) == 7:
        hi = _month_end(hi)
    inside = [p for p in patches if lo < p["date"] <= hi]
    ups = [p for p in inside if p["type"].lower() == "update"] or inside
    seen, out = set(), []
    for p in sorted(ups, key=lambda p: p["date"]):
        k = (p["number"], p["name"], p["date"])
        if k not in seen:
            seen.add(k)
            out.append({"number": p["number"], "name": p["name"], "date": p["date"]})
    return out


# ── the one-off legacy dig ──────────────────────────────────────────────────

def build_legacy(legacy_dir, tsv_dir, out_path):
    dates = {}
    bt = os.path.join(legacy_dir, "builds.tsv")
    if os.path.exists(bt):
        with open(bt, encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                dates.setdefault(r["folder"], r["build_date_utc"])
    folders = sorted(d for d in os.listdir(legacy_dir)
                     if re.fullmatch(r"\d{4}-\d\d", d)
                     and os.path.exists(os.path.join(legacy_dir, d, "tsv")))
    builds = []
    for d in folders:
        books = [p for p in glob.glob(os.path.join(legacy_dir, d, "tsv", "BOOK_Export_*.tsv"))
                 if not p.endswith("_Locations.tsv")]
        if not books:
            continue
        date = dates.get(d, d + "-01")
        y, m = int(date[:4]), int(date[5:7])
        builds.append(({"label": f"{MONTH_NAMES[m]} {y}", "date": date,
                        "build": d}, load_book(books[0])))
    # the archive's last build -> the first live export closes the gap
    live = live_builds(tsv_dir)
    if live:
        first = live[0]
        builds.append(({"label": first["label"], "date": first["date"],
                        "build": os.path.basename(first["path"])}, load_book(first["path"])))
    events = []
    for (a_b, a), (b_b, b) in zip(builds, builds[1:]):
        events += renames_between(a, b, a_b, b_b)
    doc = {
        "_readme": "Plan / recipe renames found in Duchess's Legacy ESM Archive (one Steam "
                   "build about every six months, Apr 2020 - Oct 2025) up to the first live "
                   "export. Frozen: GitHub can't see the archive. Remade with "
                   "`python src/build_renamed_plans_json.py --legacy-dir <archive>`. "
                   "Read by src/build_renamed_plans_json.py.",
        "made": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "builds": [b for b, _ in builds],
        "renames": events,
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"[renamed-plans] legacy: {len(events)} renames across {len(builds)} builds -> {out_path}")
    return doc


# ── the normal build ────────────────────────────────────────────────────────

def build(tsv_dir=TSV, legacy_path=LEGACY_JSON, out_path=OUT):
    legacy = {}
    if os.path.exists(legacy_path):
        with open(legacy_path, encoding="utf-8") as f:
            legacy = json.load(f)
    events = list(legacy.get("renames") or [])

    live = live_builds(tsv_dir)
    prev = None
    for b in live:
        cur = load_book(b["path"])
        if prev is not None:
            pb, pd = prev
            events += renames_between(pd, cur,
                                      {"label": pb["label"], "date": pb["date"],
                                       "build": os.path.basename(pb["path"])},
                                      {"label": b["label"], "date": b["date"],
                                       "build": os.path.basename(b["path"])})
        prev = (b, cur)

    patches = load_patches(os.path.join(tsv_dir, "fallout76_patches.tsv"))
    seen, rows = set(), []
    for ev in events:
        key = f"{ev['form_id']}|{ev['old']}|{ev['new']}"
        if key in seen:
            continue
        seen.add(key)
        ups = window_updates(ev, patches)
        rows.append(dict(ev, key=key, updates=ups, exact=len(ups) == 1,
                         year=int(str(ev["to"]["date"])[:4])))
    rows.sort(key=lambda r: (str(r["to"]["date"]), r["new"].lower()), reverse=True)

    names = {}
    for r in sorted(rows, key=lambda r: str(r["to"]["date"])):
        h = names.setdefault(r["form_id"], [r["old"]])
        if h[-1] != r["old"]:
            h.append(r["old"])
        h.append(r["new"])
    plans = {fid: h for fid, h in names.items() if len(h) > 2}

    doc = {
        "version": 1,
        "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "title": "Renamed Plans",
        "first_build": ((legacy.get("builds") or [{}])[0]).get("label", ""),
        "latest_build": live[-1]["label"] if live else "",
        "count": len(rows),
        "renames": rows,
        "plans": plans,
    }
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"[renamed-plans] {len(rows)} renames "
          f"({sum(1 for r in rows if r['exact'])} to a single update) -> {out_path}")
    return doc


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--tsv-dir", default=TSV)
    ap.add_argument("--legacy-dir", default="",
                    help="Legacy ESM Archive folder: remake data/plan_renames_legacy.json first")
    ap.add_argument("--legacy-json", default=LEGACY_JSON)
    ap.add_argument("--out", default=OUT)
    a = ap.parse_args(argv)
    if a.legacy_dir:
        build_legacy(a.legacy_dir, a.tsv_dir, a.legacy_json)
    build(a.tsv_dir, a.legacy_json, a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
