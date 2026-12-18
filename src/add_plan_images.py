#!/usr/bin/env python3
r"""
add_plan_images.py — resolve art for the plan checklist rows and write it into
the dist JSONs.

Same shape as add_obtain_ledger.py: build_plan_obtain_json.py does this itself
on a full build, and this script does it to an already-built file so a change
to the art — a newly staged .avif, a page that just got its own pictures — is
live without an 80-minute rng76 rebuild. Nothing here resolves a route or a
rate; it only decides which picture each row points at.

    # after dropping new .avif files into the staging folders
    python3 src/add_plan_images.py --avif-dir "<...>/.Plan Checklist" \
        dist/plan_master.json dist/underarmour.json dist/new_plans.json

--avif-dir scans the staging root and rewrites data/plan_images.json, which is
committed so CI resolves the same stems. Without it the committed list is used.

underarmour.json is passed --folder underarmour: its rows are copied out of
plan_master and still carry the apparel/armour bucket, but the page has its own
folder on the server.
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import plan_images


def walk_items(blob):
    """Every plan row in a dist JSON, flat list or grouped."""
    if isinstance(blob, dict):
        for it in blob.get("items") or []:
            yield it
        for g in blob.get("groups") or []:
            for it in (g.get("items") or []):
                yield it
    elif isinstance(blob, list):
        for it in blob:
            yield it


def audit_overrides(rows, idx, staged, overrides, folder_override, path):
    """Which overrides have stopped earning their keep.

    An override is a stopgap for a window where the export set cannot link a
    plan to the record its picture is named after — typically a content drop
    that is in BOOK but not yet in COBJ. When the missing export lands the
    resolver finds the same file unaided and the entry becomes dead weight that
    will quietly outlive the reason for it, so there has to be something that
    says so. REDUNDANT is safe to delete. DEAD points at art that is no longer
    staged and the row is showing an empty slot.
    """
    hits = {"REDUNDANT": [], "DEAD": [], "LIVE": []}
    for item in rows:
        keys = [k for k in plan_images.override_keys(item) if k in overrides]
        if not keys:
            continue
        value = overrides[keys[0]]
        folder = folder_override or plan_images.page_folder(item)
        name = item.get("name") or item.get("id")
        if value and not plan_images.apply_override(item, value, staged, folder):
            hits["DEAD"].append(f"{name}  ->  {value}")
            continue
        # What the resolver would do if this entry were not here.
        probe = dict(item)
        auto, _src = idx.lookup(probe)
        if not auto:
            stems = plan_images.candidate_stems(probe)
            pool = staged.get(folder) or set()
            other = plan_images._elsewhere(staged, folder)
            auto = next((s for s in stems if s in pool or other.get(s)), "")
        hits["REDUNDANT" if auto else "LIVE"].append(f"{name}  ->  {value}")

    print(f"[overrides] {path}")
    for label in ("DEAD", "REDUNDANT", "LIVE"):
        rowset = hits[label]
        print(f"  {label:10s} {len(rowset)}")
        for line in sorted(rowset):
            print(f"    {line}")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("paths", nargs="+", help="dist JSON files to patch in place")
    ap.add_argument("--avif-dir", default="",
                    help="staging root mirroring the server folders; scans it "
                         "and rewrites data/plan_images.json")
    ap.add_argument("--dist-dir", default="dist")
    ap.add_argument("--tsv-dir", default="tsv")
    ap.add_argument("--config", default=plan_images.CONFIG)
    ap.add_argument("--folder", default="",
                    help="force every row onto one page folder (underarmour)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--audit-overrides", action="store_true",
                    help="report which overrides the resolver would now find "
                         "on its own, and which point at art that is gone")
    args = ap.parse_args(argv)

    if args.avif_dir:
        plan_images.scan_staging(args.avif_dir, args.config)

    idx, staged = plan_images.load(args.dist_dir, args.tsv_dir, args.config)
    overrides = plan_images.read_overrides(args.config)

    for path in args.paths:
        if not os.path.exists(path):
            print(f"[images] skip (missing): {path}")
            continue
        with open(path, encoding="utf-8") as f:
            blob = json.load(f)

        rows = [it for it in walk_items(blob)
                if isinstance(it, dict) and "plan_item" in it]
        folder = args.folder
        if not folder and os.path.basename(path).startswith("underarmour"):
            folder = "underarmour"
        if args.audit_overrides:
            audit_overrides(rows, idx, staged, overrides, folder, path)
            continue

        stats = plan_images.attach(rows, idx, staged, folder_override=folder,
                                   overrides=overrides)
        if folder == "apparel-without-plans":
            # Apparel Without Plans has two pictures a row (folded thumb +
            # full-body Item Image) and reuses pictures other pages host;
            # the builder's own pass does both, so an upload shows here too.
            import build_no_plan_apparel_json as npa
            npa.attach_apparel_pictures(rows, None)
        if os.path.basename(path).startswith(("new_plans", "plan_master", "underarmour")):
            # New Plans' own touch-ups (blue plan / recipe paper for mods and
            # recipes, Scoreboard art by texture) — re-applied here, or the
            # Refresh Images run puts the yellow mod box back (2 Dec 2026).
            # The checklist pages (plan_master / underarmour) get the same
            # rules since 12 Dec 2026.
            import new_plans_rows
            print(f"[images] new plans tidy: {new_plans_rows.tidy(rows)}")

        print(f"[images] {path}: {len(rows)} rows")
        plan_images.report(stats, stream=sys.stdout)
        if args.dry_run:
            continue
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(blob, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)

    # Delbert's Cooking Notes links its photos and maps once they are on the server
    # list (18 Dec 2026). Runs with the plan_master pass, so Refresh Images picks them up.
    if not args.dry_run and not args.audit_overrides and any(
            os.path.basename(p).startswith("plan_master") for p in args.paths):
        try:
            import build_delberts_cooking_notes_json
            build_delberts_cooking_notes_json.refresh_pictures()
        except (Exception, SystemExit) as e:  # noqa: BLE001
            print(f"[delberts-notes] WARNING: pictures not re-linked: {e}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
