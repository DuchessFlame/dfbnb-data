#!/usr/bin/env python3
"""The year each reward first joined its seasonal event -> data/seasonal_reward_years.json

Reads the leveled lists of every archived Steam build (GitHub/Legacy ESM Archive,
2020-04 .. 2025-10) and the monthly live exports in tsv/, and finds the first build
in which the reward sits in one of that event's own lists. That window (absent in
build A, present in build B) gives the year. "zzz" / test lists never count.

Why: data/seasonal_events_release_years.json only started tracking in 2025, so most
events were stamped 2025 / 2026 however old the reward was (Holiday Scorched showed
29 trophies and gorillas from 2019-2020 as NEW).

The GitHub builds can't see the archive, so this small table is what
src/build_unique_checklists_json.py reads. A reward that is not in the table (a newer
export) falls back to the tracker, which stamps the year it first appeared. Re-run on
the PC after a patch adds rewards:   python tools/build_seasonal_reward_years.py
"""
import collections, csv, glob, json, os, re, sys

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(REPO, "src"))
import tsv_source  # noqa: E402
ARCH = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(REPO), "Legacy ESM Archive")
OUT = os.path.join(REPO, "data", "seasonal_reward_years.json")
TRACKER = os.path.join(REPO, "data", "seasonal_events_release_years.json")

# The event's own lists, by EditorID (old and current names).
EVENT_LISTS = {
    "fasnacht-day-parade-all-rewards": r"fasnacht",
    "grahms-meat-cook-all-rewards": r"E02A_MeatWeek",
    "halloween-scorched-all-rewards": r"spooky|treatbag",
    "holiday-scorched-all-rewards": r"festive|holiday",
    "invaders-from-beyond-all-rewards": r"E07B_Invaders",
    "mischief-night-all-rewards": r"^MN\d?_|mischief",
    "mothman-equinox-all-rewards": r"E07A_|MothmanEq",
    "the-big-bloom-all-rewards": r"^SSE_",
    "treasure-hunter-all-rewards": r"TreasureHunt",
}
NOT_EVENT = re.compile(r"collectron|vendor", re.I)
DEV = re.compile(r"(?i)^(zz|cut_|del_|debug|test)")

# Year for "first seen in this build". Live exports (2025-12 on) use their own year.
BUILD_YEAR = {"2020-04": 2019, "2020-07": 2020, "2021-01": 2020, "2021-07": 2021, "2022-01": 2021,
              "2022-07": 2022, "2023-01": 2022, "2023-07": 2023, "2024-01": 2023, "2024-07": 2024,
              "2025-01": 2024, "2025-07": 2025, "2025-10": 2025}
# Rewards that were patched in before the event next ran.
EVENT_YEAR = {
    # Fasnacht runs in February / March: December and January builds are for the next run.
    "fasnacht-day-parade-all-rewards": {"2022-01": 2022, "2024-01": 2024, "2025-01": 2025, "2025-12": 2026},
    # No Equinox between June 2024 and January 2025; the next one was April 2025.
    "mothman-equinox-all-rewards": {"2025-01": 2025},
    # Golf Carts was patched in on 15 Dec 2023 for the January 2024 hunt.
    "treasure-hunter-all-rewards": {"2024-01": 2024},
    # The rebuilt Mischief Night was pulled in 2024 and first ran in October 2025.
    "mischief-night-all-rewards": {"2024-07": 2025, "2025-01": 2025},
}
# Years on these pages were set by hand from the reward checklists: kept unless the
# files prove the reward was already in the event earlier than that.
HAND_KEPT = {"fasnacht-day-parade-all-rewards", "grahms-meat-cook-all-rewards", "treasure-hunter-all-rewards"}

MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}


def builds():
    out = []
    folders = sorted(glob.glob(os.path.join(ARCH, "20*")))      # named YYYY-MM, so name order is date order
    for d in folders:
        g = glob.glob(os.path.join(d, "tsv", "LVLI_Export_*_LVLI_Entries.tsv"))
        if g:
            out.append((os.path.basename(d), max(g, key=tsv_source.export_key)))
    live = []
    for p in glob.glob(os.path.join(REPO, "tsv", "LVLI_Export_*.tsv")):
        n = os.path.basename(p)
        m = re.search(r"_([A-Z][a-z]+)_(20\d\d)(_LVLI_Entries)?\.tsv$", n)
        if m and m.group(1)[:3].lower() in MONTHS:
            live.append(("{}-{:02d}".format(m.group(2), MONTHS[m.group(1)[:3].lower()]), p))
    return out + sorted(live)


def load(path):
    parents, edid = collections.defaultdict(set), {}
    with open(path, encoding="utf-8", errors="replace") as f:
        h = f.readline().rstrip("\n").split("\t")
        i, e, r = h.index("LVLI_FormID"), h.index("LVLI_EDID"), h.index("LVLO_Reference")
        for line in f:
            c = line.rstrip("\n").split("\t")
            if len(c) <= r or DEV.match(c[e]):
                continue
            parents[c[r][:8].upper()].add(c[i].upper())
            edid[c[i].upper()] = c[e]
    return parents, edid


def in_event(parents, edid, fid, rx):
    seen, todo = set(), [fid]
    while todo:
        for p in parents.get(todo.pop(), ()):
            if p not in seen:
                seen.add(p)
                todo.append(p)
                n = edid.get(p, "")
                if rx.search(n) and not NOT_EVENT.search(n):
                    return True
    return False


def main():
    wanted = {}
    for slug in EVENT_LISTS:
        with open(os.path.join(REPO, "dist", "unique_checklists", slug + ".json"), encoding="utf-8") as f:
            # Uniques on a shared base weapon (customModName) can't be dated by the base FormID.
            wanted[slug] = [r["formid"] for r in json.load(f)["rows"] if not r.get("customModName")]
    with open(TRACKER, encoding="utf-8") as f:
        tracker = json.load(f)
    first = {s: {} for s in wanted}
    names = []
    for b, path in builds():
        try:
            parents, edid = load(path)
        except ValueError:
            print("skipped (old layout):", path)
            continue
        names.append(b)
        for slug, fids in wanted.items():
            rx = re.compile(EVENT_LISTS[slug], re.I)
            for fid in fids:
                if fid not in first[slug] and in_event(parents, edid, fid, rx):
                    first[slug][fid] = b
    out = {}
    for slug, got in first.items():
        out[slug] = {}
        for fid, b in sorted(got.items()):
            year = EVENT_YEAR.get(slug, {}).get(b) or BUILD_YEAR.get(b) or int(b[:4])
            if slug in HAND_KEPT and fid in tracker:
                # The first archived build is April 2020, so 2019 and 2020 both fit it.
                latest = 2020 if b == "2020-04" else year
                year = tracker[fid] if tracker[fid] <= latest else year
            out[slug][fid] = year
        c = collections.Counter(out[slug].values())
        print("{:36s} {:3d}/{:3d}  {}".format(slug, len(out[slug]), len(wanted[slug]), dict(sorted(c.items()))))
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump({"schema": 1, "builds": names, "years": out}, f, indent=1)
        f.write("\n")
    print("wrote", OUT)


if __name__ == "__main__":
    main()
