#!/usr/bin/env python3
"""
build_help_menu_json.py
========================
Generates dist/help_menu.json from the xEdit MESG TSV export.

Input file (in tsv/ folder or pass via --data-dir):
  MESG_Help_Export*.tsv

Output:
  dist/help_menu.json — alphabetised help menu entries for buffsnbrew.com

The script is fully generative — any new Help MESG records added to the
TSV are automatically picked up without code changes. The newest export is
picked by its date (tsv_source), never by file name order: "September" sorts
after "December", which kept this page on September's text until 23 Dec 2026.

Platform comes from the game's own two Help menu lists (HelpManualPC and
HelpManualXBox), carried in the export's HelpManual column. "inMenu": false =
the topic is in the files but neither menu shows it.

Usage:
  python build_help_menu_json.py
  python build_help_menu_json.py --data-dir tsv --out dist/help_menu.json
"""

import csv
import json
import os
import re
import sys
import argparse

import tsv_source


# ─────────────────────────────────────────────────────────────────────────────
#  PLATFORM HANDLING
# ─────────────────────────────────────────────────────────────────────────────
#
# Some Help entries have _Console and _PC variants with the same FULL name.
# We merge these into a single entry and tag the platform.

def _detect_platform(edid):
    """Return ('Console', edid) or ('PC', edid) or (None, edid)."""
    if edid.endswith(("Console", "_Xbox", "_XBox")):
        return "Console", edid
    if edid.endswith("PC"):
        return "PC", edid
    return None, edid


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN BUILD
# ─────────────────────────────────────────────────────────────────────────────

def build_help_menu(tsv_path):
    """Read the MESG Help TSV and return the structured JSON data."""

    items = []
    raw_count = 0

    with open(tsv_path, encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        has_lists = "HelpManual" in (reader.fieldnames or [])
        for row in reader:
            form_id = row.get("MESG_FormID", "").strip().strip('"')
            edid    = row.get("MESG_EDID", "").strip().strip('"')
            name    = row.get("FULL_Name", "").strip().strip('"')
            desc    = row.get("DESC_Description", "").strip().strip('"')

            if not form_id or not edid:
                continue

            # Help topics only: named Help*, or listed in the game's Help menu
            shown = [p for p in (row.get("HelpManual") or "").split(",") if p]
            if not edid.startswith("Help") and not shown:
                continue

            raw_count += 1

            # Normalise empties to None
            if not name:
                name = None
            if not desc:
                desc = None

            # Skip entries with no name and no description
            if not name and not desc:
                continue

            if has_lists and shown:
                # in both lists = everyone sees it
                platform = shown[0] if len(shown) == 1 else None
            else:
                # older export without the lists, or a topic in neither menu
                platform, _ = _detect_platform(edid)

            item = {
                "formId": form_id,
                "edid":   edid,
                "name":   name or _name_from_edid(edid),
                "desc":   desc,
            }
            if platform:
                item["platform"] = platform
            if has_lists and not shown:
                item["inMenu"] = False

            items.append(item)

    # Sort alphabetically by name, then platform (Console before PC before universal)
    def sort_key(x):
        plat = x.get("platform", "")
        plat_order = {"Console": 0, "PC": 1}.get(plat, 2)
        return ((x["name"] or "").lower(), plat_order)

    items.sort(key=sort_key)

    return {
        "generated":  __import__("datetime").date.today().isoformat(),
        "totalCount": len(items),
        "rawCount":   raw_count,
        "items":      items,
    }


def _name_from_edid(edid):
    """
    Fallback: derive a display name from the EDID.
    Strips 'Help' prefix and CamelCase-splits.
    """
    e = edid
    if e.startswith("Help"):
        e = e[4:]
    # CamelCase split
    e = re.sub(r'(?<=[a-z])(?=[A-Z])', ' ', e)
    e = e.replace("_", " ")
    e = re.sub(r'\s+', ' ', e).strip()
    return e


# ─────────────────────────────────────────────────────────────────────────────
#  CLI
# ─────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Generate help_menu.json from MESG Help TSV export"
    )
    parser.add_argument(
        "--data-dir", default="tsv",
        help="Folder containing TSV files (default: tsv)"
    )
    parser.add_argument(
        "--out", default="dist/help_menu.json",
        help="Output JSON path (default: dist/help_menu.json)"
    )
    parser.add_argument(
        "--tsv", default=None,
        help="Override MESG TSV path directly"
    )
    args = parser.parse_args()

    # Newest export by the date in its name
    tsv_path = args.tsv or tsv_source.newest(
        os.path.join(args.data_dir, "MESG_Help_Export_*.tsv"))
    print(f"MESG Help TSV: {tsv_path}")

    print("Building help menu data…")
    data = build_help_menu(tsv_path)
    print(f"  {data['totalCount']} merged entries from {data['rawCount']} raw records")

    # Write output
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, separators=(",", ":"), ensure_ascii=False)

    size_kb = os.path.getsize(args.out) / 1024
    print(f"\nSaved → {args.out}  ({size_kb:.1f} KB)")

    # The Settings Menu page is built in the same step (live and PTS workflows)
    import build_settings_menu_json
    build_settings_menu_json.run(
        args.data_dir, os.path.join(os.path.dirname(args.out) or ".", "settings_menu.json"))


if __name__ == "__main__":
    main()
