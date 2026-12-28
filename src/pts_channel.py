#!/usr/bin/env python3
"""
pts_channel.py - keeps the PTS side of the site on PTS data. (Kat, 28 Dec 2026)

Why: PTS pages kept showing live data. The PTS build swaps the PTS exports into tsv/ and
then runs the normal builders, but live data still got in four ways:
  1. builders that read data/curvetables/json directly (always the LIVE curve numbers)
  2. a newer LIVE export (a later month) outranking the PTS one in tsv/
  3. the relocate step copying a restored LIVE file over the PTS file a --pts builder had just made
  4. a slow PTS build overwriting files that were pushed while it was running
and new pages were added to the live build only, so the PTS switch quietly showed live.

Commands (all used by .github/workflows/dfbnb-pts-build.yml):
  prepare      after normalize_pts_tsv.py. Puts the PTS curves over the live ones and removes
               live exports that would outrank a PTS one. ONLY for the throwaway checkout on GitHub.
  verify       after the curve points step. Stops the build if PTS data is not what the builders will read.
  relocate     moves dist/ into dist/pts/. A file already written to dist/pts/ in this run is never replaced.
  unstage-newer <base>   before the commit: leaves out files somebody else pushed since <base>.
  coverage     lists builders that have a live step but no PTS step. Exits 1 if any are not on the list below.
  run -- <command>       runs one command with the PTS curves in place, then puts the live ones back.
                         For the small per-page workflows and for running a --pts builder on the PC.
"""
from __future__ import annotations

import csv
import glob
import json
import os
import re
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import normalize_pts_tsv as npt  # noqa: E402
import tsv_source as ts  # noqa: E402

LIVE_CURVES = os.path.join(REPO, "data", "curvetables", "json")
PTS_CURVES = os.path.join(REPO, "data", "curvetables", "pts_json")
MONTH_NAME = re.compile(r"^(?P<base>.+?)_(?P<month>[A-Za-z]{3,9})_(?P<year>\d{4})(?P<suffix>.*)\.tsv$")

# Builders with a live step and no PTS step ON PURPOSE. Give a reason. Anything else without a PTS step
# turns the PTS build red, so a new page can't be forgotten.
NO_PTS = {
    "src/apply_legacy_additions.py": "edits tsv/season_rewards.tsv (hand data, same on both)",
    "src/apply_player_icon_images.py": "edits tsv/season_rewards.tsv (hand data, same on both)",
    "src/build_image_index.py": "pictures on the server, same on both",
    "src/apply_image_index.py": "run by Refresh Images, which does live and PTS itself",
    "src/add_plan_images.py": "run by Refresh Images; the PTS plan build adds its own pictures",
    "src/build_update_diffs.py": "Datamined Changes compares live patches",
    "src/check_guide_links.py": "check only",
    "src/check_uwa_sources.py": "check only",
    "src/plan_changes.py": "New Plans change notes compare live patches",
    "src/plan_changes_baseline.py": "New Plans change notes compare live patches",
    "src/build_about_json.py": "hand written page",
    "src/build_camp_planner_json.py": "Build Planner is live only (Duchess, 17 Dec 2026)",
    "src/build_data_miner_patch_notes_json.py": "hand written patch notes",
    "src/build_patches_json.py": "patch list, same on both",
    "src/build_season_rewards.py": "season reward sheets, same on both",
    "src/build_season_image_manifests.py": "pictures, same on both",
    "src/build_title_art_index.py": "check only",
    "src/check_camp_pictures.py": "check only",
    "src/build_make_plan_checklist_json.py": "made from live plan_master for members' own lists",
    "src/build_plan_states.py": "members' plan states, live only",
    "src/plan_learn_routes.py": "run inside the PTS plan build",
    "src/build_item_finder_json.py": "Item Finder is live only",
    "src/build_item_finder_rewards_json.py": "Item Finder is live only",
    "src/build_fish_journal_json.py": "writes its own PTS file from the live build",
    "src/build_axolotl_page_json.py": "live build runs it with --pts",
    "src/build_axolotl_guide_json.py": "its own workflow runs it with --pts",
    "src/build_seasonal_local_legends_json.py": "live build runs it with --pts",
    "src/verify_seasonal_local_legends_json.py": "check only",
    "src/build_camera_mods_json.py": "its own workflow runs it with --pts",
    "src/build_scoreboard_art_json.py": "its own workflow runs it with --pts",
    "tools/build_guide_index.py": "page list, same on both",
    "tools/scrape_ltb_steam.py": "Steam scrape, same on both",
    "tools/scrape_request_items.py": "scrape, same on both",
}


def rel(p):
    return os.path.relpath(p, REPO).replace("\\", "/")


def curve_pairs():
    """[(pts file, live path it replaces)]. Paths match whatever their capital letters."""
    have = {rel(p).lower(): p for p in glob.glob(os.path.join(LIVE_CURVES, "**", "*.json"), recursive=True)}
    out = []
    for p in sorted(glob.glob(os.path.join(PTS_CURVES, "**", "*.json"), recursive=True)):
        want = os.path.join(LIVE_CURVES, os.path.relpath(p, PTS_CURVES))
        out.append((p, have.get(rel(want).lower(), want)))
    return out


def overlay():
    pairs = curve_pairs()
    for src, dst in pairs:
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copyfile(src, dst)
    return pairs


def pts_families():
    fam = {}
    for f in glob.glob(os.path.join(REPO, "tsv", "pts", "*.tsv")):
        got = npt.parse_pts_name(os.path.basename(f))
        if got:
            base, suffix, key, month, year = got
            fam[(base, suffix)] = max(fam.get((base, suffix), ("",)), (key, month, year))
    return fam


def live_only(fam):
    """Live export types with nothing on the PTS side, newest file of each, from the last 4 months."""
    out = {}
    newest_pts = max((v[0][:7] for v in fam.values()), default="")
    for f in glob.glob(os.path.join(REPO, "tsv", "*.tsv")):
        m = MONTH_NAME.match(os.path.basename(f))
        if not m or m["month"].lower() not in ts.MONTHS or (m["base"], m["suffix"]) in fam:
            continue
        ym = (int(m["year"]), ts.MONTHS[m["month"].lower()])
        if newest_pts and (int(newest_pts[:4]) * 12 + int(newest_pts[5:7])) - (ym[0] * 12 + ym[1]) > 4:
            continue        # an old file name nobody exports any more
        k = (m["base"], m["suffix"])
        out[k] = max(out.get(k, ((0, 0), "")), (ym, os.path.basename(f)))
    return sorted(v[1] for v in out.values())


def prepare():
    fam = pts_families()
    pairs = overlay()
    print(f"[pts] {len(pairs)} PTS curve file(s) put over the live ones")
    gone = []
    for f in glob.glob(os.path.join(REPO, "tsv", "*.tsv")):
        m = MONTH_NAME.match(os.path.basename(f))
        if not m or m["month"].lower() not in ts.MONTHS:
            continue
        p = fam.get((m["base"], m["suffix"]))
        if p and (int(m["year"]), ts.MONTHS[m["month"].lower()]) > (int(p[2]), ts.MONTHS[p[1].lower()]):
            os.remove(f)
            gone.append(os.path.basename(f))
    if gone:
        print(f"::warning::{len(gone)} live export(s) are newer than the PTS ones, so they were left out of the PTS "
              f"build. Run the PTS exports again when the PTS updates: {', '.join(sorted(gone)[:8])}")
    miss = live_only(fam)
    if miss:
        print(f"::warning::No PTS export for: {', '.join(miss)}. PTS pages that need them use the live one. "
              "Run the PTS exports.")
    return 0


def points(path):
    out = {}
    with open(path, encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            v = list(r.values())
            out.setdefault((v[4] if len(v) > 4 else "").replace("\\", "/").lower(), []).append((float(v[2]), float(v[3])))
    return out


def curve_json(path):
    d = json.load(open(path, encoding="utf-8"))
    d = d.get("curve", d) if isinstance(d, dict) else d
    return sorted((float(p["x"]), float(p["y"])) for p in d)


def verify():
    bad = []
    for src, dst in curve_pairs():
        if open(src, "rb").read() != open(dst, "rb").read():
            bad.append(f"curve file is still live: {rel(dst)}")
    for (base, suffix), (key, month, year) in sorted(pts_families().items()):
        want = f"{base}_{month}_{year}{suffix}.tsv"
        got = [p for p in ts.all_matching(f"{base}_*{suffix}.tsv")
               if (m := MONTH_NAME.match(os.path.basename(p))) and (m["base"], m["suffix"]) == (base, suffix)]
        if not got or os.path.basename(got[-1]) != want:
            bad.append(f"builders would read {os.path.basename(got[-1]) if got else 'nothing'} instead of {want}")
    pts = points(ts.newest("CURV_Export_*_POINTS.tsv"))
    seen = 0
    for src, _dst in curve_pairs():
        k = os.path.relpath(src, PTS_CURVES).replace("\\", "/").lower()
        hit = pts.get(k)
        if hit is None:
            continue            # the curve isn't used by a record in this export
        seen += 1
        if sorted(hit) != curve_json(src):
            bad.append(f"curve points are still live: {k}")
    if bad:
        print(f"::error::Live data would get into the PTS build: {'; '.join(bad[:6])}")
        for b in bad:
            print("  -", b)
        return 1
    print(f"[pts] OK: every export the builders read is the PTS one, and {seen} PTS curve(s) are in the points file")
    return 0


def relocate():
    dist, out = os.path.join(REPO, "dist"), os.path.join(REPO, "dist", "pts")
    os.makedirs(out, exist_ok=True)
    moved, kept, empty = 0, [], []
    for root, _dirs, files in os.walk(dist):
        if os.path.abspath(root).startswith(os.path.abspath(out)):
            continue
        for n in files:
            src = os.path.join(root, n)
            dst = os.path.join(out, os.path.relpath(src, dist))
            if os.path.getsize(src) == 0:    # an empty file would break the page instead of falling back to live
                os.remove(src)
                empty.append(n)
                continue
            if os.path.exists(dst):          # a --pts builder made this one in this run: it wins
                kept.append(os.path.relpath(dst, out).replace("\\", "/"))
                continue
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.move(src, dst)
            moved += 1
    for n in os.listdir(dist):
        p = os.path.join(dist, n)
        if n != "pts":
            shutil.rmtree(p) if os.path.isdir(p) else os.remove(p)
    print(f"[pts] moved {moved} file(s) into dist/pts/")
    if empty:
        print(f"::warning::{len(empty)} empty file(s) left out: {', '.join(sorted(empty)[:10])}")
    if kept:
        print(f"[pts] kept the PTS version of {len(kept)}: {', '.join(sorted(kept)[:20])}")
    return 0


def unstage_newer(base, upstream="origin/main"):
    def git(*a):
        return subprocess.run(["git", *a], cwd=REPO, capture_output=True, text=True, check=True).stdout
    pushed = set(git("diff", "--name-only", base, upstream, "--", "dist/pts").split("\n")) - {""}
    mine = set(git("diff", "--cached", "--name-only", "--", "dist/pts").split("\n")) - {""}
    both = sorted(pushed & mine)
    for i in range(0, len(both), 200):
        git("reset", "-q", "HEAD", "--", *both[i:i + 200])
    if both:
        print(f"::notice::{len(both)} PTS file(s) were pushed while this build ran, so it left them alone. "
              f"The next PTS build does them: {', '.join(both[:8])}")
    return 0


SCRIPT = re.compile(r"(?:python3?|node)\s+(?:-\S+\s+)?((?:src|tools)/[\w./-]+\.(?:py|mjs|js))")


def coverage():
    def scripts(path):
        text = "\n".join(l for l in open(path, encoding="utf-8").read().split("\n") if not l.lstrip().startswith("#"))
        return set(SCRIPT.findall(text))
    wf = os.path.join(REPO, ".github", "workflows")
    pts = scripts(os.path.join(wf, "dfbnb-pts-build.yml"))
    found = {}
    for f in sorted(glob.glob(os.path.join(wf, "*.yml"))):
        if os.path.basename(f) != "dfbnb-pts-build.yml":
            for s in scripts(f):
                found.setdefault(s, os.path.basename(f))
    miss = {s: f for s, f in found.items() if s not in pts and s not in NO_PTS and os.path.exists(os.path.join(REPO, s))}
    if not miss:
        print(f"[pts] OK: all {len(found)} live build scripts have a PTS step or a reason not to")
        return 0
    print(f"::error::{len(miss)} page builder(s) have no PTS step, so the PTS switch shows live data on those pages. "
          "Add a step to dfbnb-pts-build.yml, or a reason to NO_PTS in src/pts_channel.py.")
    for s, f in sorted(miss.items()):
        print(f"  - {s}  (live step in {f})")
    return 1


def run(cmd):
    saved = [(dst, open(dst, "rb").read() if os.path.exists(dst) else None) for _s, dst in curve_pairs()]
    try:
        overlay()
        return subprocess.call(cmd, cwd=os.getcwd())
    finally:
        for dst, old in saved:
            if old is None:
                if os.path.exists(dst):
                    os.remove(dst)
            else:
                with open(dst, "wb") as f:
                    f.write(old)


def main(argv):
    if not argv:
        print(__doc__)
        return 2
    c, a = argv[0], argv[1:]
    if c == "run":
        return run(a[1:] if a[:1] == ["--"] else a)
    if c == "unstage-newer":
        return unstage_newer(*a)
    return {"prepare": prepare, "verify": verify, "relocate": relocate, "coverage": coverage}[c]()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
