#!/usr/bin/env python3
r"""
plan_changes_baseline.py — keep the New Plans "before" copy in step, by itself.

WHY (Duchess, 6 Dec 2026)
------------------------
The New Plans page shows plans that CHANGED (new source, lost source, renamed,
cut, tradeable ...) next to the brand-new ones. plan_changes.py works those out
by comparing today's plans with a saved "before" copy, data/plan_snapshot.json.

That copy was only ever re-taken by hand. It sat at 22 Sep 2026 for months, the
automatic builds never ran the comparison at all, and the only "changed" rows
the page had were 7 hand-made pins (data/new_plans_pins.tsv). When those ran out
on 30 Nov the changed list went to nothing and nobody was told.

WHAT THIS DOES
--------------
Run it BEFORE the plan build, in every build that rebuilds plan_master.json:

    python3 src/plan_changes_baseline.py --data-dir tsv

The "before" copy belongs to one BOOK export: the newest one, the same export
the page's "new plans" are worked out from. When the newest BOOK export is not
the one the saved copy was made for (a new patch export has landed), the copy
is rebuilt:

  1. plan_master is built from the PREVIOUS export set — every tsv/ file except
     the newest export month — with TODAY'S code. Same code on both sides, so a
     difference can only come from the game files, never from our build.
  2. That build is snapshotted into data/plan_snapshot.json, stamped with the
     BOOK export it is the "before" for.

Nothing happens when the copy already matches (the normal case), so the extra
plan build only runs once per patch export (about 6 minutes).

    --check    only say whether a rebuild is due (exit 0), change nothing
    --force    rebuild even if the copy matches
    --warn     after New Plans is built: put a warning on the build when the
               changed list has gone empty although the BOOK export did not
               change, or when a hand-made pin runs out within 7 days
"""
import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import plan_changes as pc  # noqa: E402

SNAPSHOT = os.path.join(ROOT, "data", "plan_snapshot.json")


def newest_book(tsv_dir):
    return pc.export_fingerprint(tsv_dir).get("BOOK") or ""


def book_month(name):
    """(year, month) of a BOOK export name — the patch it belongs to."""
    y, m, _d = pc._stamp(name)
    return (y, m)


def previous_export_dir(tsv_dir, month, out_dir):
    """A folder of links to every tsv/ file NOT stamped with `month` or later.
    Files with no date in the name (hand-kept TSVs) are always kept."""
    os.makedirs(out_dir, exist_ok=True)
    kept = 0
    for path in glob.glob(os.path.join(tsv_dir, "*")):
        if os.path.isdir(path):
            continue
        y, m, _d = pc._stamp(path)
        if (y, m) != (0, 0) and (y, m) >= month:
            continue                       # this patch's exports: leave out
        dst = os.path.join(out_dir, os.path.basename(path))
        try:
            os.symlink(os.path.abspath(path), dst)
        except OSError:
            shutil.copy2(path, dst)
        kept += 1
    return kept


def _gh_warning(msg):
    # "::warning::" shows as a yellow note on the GitHub Actions run.
    print(f"::warning title=New Plans::{msg}")


def warn(new_plans_path, pins_path):
    """Loud, never fatal: the build still finishes."""
    import datetime
    try:
        with open(new_plans_path, encoding="utf-8") as f:
            now = json.load(f)
    except (OSError, ValueError):
        return 0
    try:
        old_txt = subprocess.run(["git", "show", "HEAD:dist/new_plans.json"],
                                 capture_output=True, text=True, cwd=ROOT).stdout
        was = json.loads(old_txt) if old_txt.strip() else {}
    except (OSError, ValueError):
        was = {}
    same_book = ((now.get("baseline") or {}).get("newest")
                 == (was.get("baseline") or {}).get("newest"))
    if same_book and (was.get("count_changed") or 0) > 0 and not now.get("count_changed"):
        _gh_warning(f"the changed-plans list went from {was.get('count_changed')} to 0 "
                    "but the BOOK export did not change - check data/plan_snapshot.json "
                    "and that plan_changes.py ran before build_new_plans_json.py")
    print(f"[baseline] New Plans: {now.get('count_new', 0)} new, "
          f"{now.get('count_changed', 0)} changed")
    today = datetime.datetime.now(datetime.timezone.utc).date()
    if os.path.exists(pins_path):
        with open(pins_path, encoding="utf-8") as f:
            for line in f:
                if line.startswith("#") or line.startswith("PlanId") or not line.strip():
                    continue
                cols = line.rstrip("\n").split("\t")
                if len(cols) < 6:
                    continue
                try:
                    d, m, y = (int(x) for x in cols[5].split("/"))
                    end = datetime.date(y, m, d)
                except ValueError:
                    continue
                left = (end - today).days
                if 0 <= left <= 7:
                    _gh_warning(f"pin for {cols[0]} ({cols[2] or cols[1]}) ends {cols[5]} "
                                f"- it drops off the page after that")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--data-dir", default=os.path.join(ROOT, "tsv"))
    ap.add_argument("--snapshot", default=SNAPSHOT)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--warn", action="store_true")
    ap.add_argument("--new-plans", default=os.path.join(ROOT, "dist", "new_plans.json"))
    args = ap.parse_args(argv)
    if args.warn:
        return warn(args.new_plans, os.path.join(ROOT, "data", "new_plans_pins.tsv"))

    book = newest_book(args.data_dir)
    if not book:
        print("[baseline] no BOOK export in", args.data_dir, "- nothing to do")
        return 0
    snap = pc.read_snapshot(args.snapshot) or {}
    have = snap.get("for_book") or ""
    if have == book and not args.force:
        print(f"[baseline] before-copy already made for {book} - nothing to do")
        return 0
    print(f"[baseline] before-copy is for {have or 'an unknown export'}, "
          f"newest BOOK is {book} - rebuilding it")
    if args.check:
        return 0

    month = book_month(book)
    work = tempfile.mkdtemp(prefix="plan-baseline-")
    prev_tsv = os.path.join(work, "tsv")
    n = previous_export_dir(args.data_dir, month, prev_tsv)
    prev_book = newest_book(prev_tsv)
    if not prev_book:
        print("[baseline] WARNING: no earlier BOOK export to build the "
              "before-copy from - left as it was")
        return 0
    print(f"[baseline] building plan_master from the previous exports "
          f"({prev_book}, {n} files)")
    out = os.path.join(work, "plan_master_before.json")
    env = dict(os.environ, DFBNB_FAST_RATES=os.environ.get("DFBNB_FAST_RATES", "1"))
    subprocess.run([sys.executable, os.path.join(HERE, "build_plan_obtain_json.py"),
                    "--data-dir", prev_tsv, "--out", out],
                   check=True, env=env, cwd=ROOT)
    with open(out, encoding="utf-8") as f:
        rows = json.load(f).get("items") or []
    new_snap = pc.snapshot(rows, prev_tsv)
    new_snap["for_book"] = book
    new_snap["from_book"] = prev_book
    pc.write_snapshot(new_snap, args.snapshot)
    shutil.rmtree(work, ignore_errors=True)
    print(f"[baseline] saved: {len(new_snap['plans'])} plans as they were in "
          f"{prev_book} - the before-copy for {book}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
