#!/usr/bin/env python3
r"""
build_hud_colour_json.py
/df/calculators/hud-colour-calculator/  ->  dist/calculators/hud_colour.json
                                  (--pts  ->  dist/pts/calculators/hud_colour.json)
Kat 29 Nov 2026.

Every number comes from the game files, through tsv/HUDCOL_Export_*.tsv
(tools/export_hud_colour_from_game.py, run on the PC on patch / PTS days):
  - the slider range and step (mainmenu.swf Option_Scrollbar: 0 -> 1, 0.05 a press)
  - each slider's name as the Display menu shows it (translate_en.txt)
  - the ini setting behind each slider and the game's default (Fallout76.exe)

How the sliders work (mainmenu.swf):
  Every colour slider runs 0 to 1. Arrow keys / d-pad / the slider's end arrows move
  it 0.05 a press, and it stops at 0 and 1. Dragging with the mouse can land anywhere.
  HUD colour is saved as a whole number 0-255; Pip-Boy and Quick-Boy colour as 0.0-1.0.
"""
from __future__ import annotations

import argparse
import csv
import datetime
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

GROUPS = [
    # id, page name, ini file note
    ("hud", "HUD"),
    ("pipboy", "Pip-Boy"),
    ("quickboy", "Quick-Boy"),
    ("notetext", "Note View Text"),
    ("notebg", "Note View Background"),
]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    a = ap.parse_args(argv)
    ch = "pts" if a.pts else "live"
    src = tsv_source.newest("HUDCOL_Export_*.tsv", channel=ch)
    with open(src, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))

    slider, labels, by = None, {}, {}
    for r in rows:
        s = r["Setting"].strip()
        if s == "_slider":
            lo, hi, step = (float(x) for x in r["Default"].split("|"))
            slider = {"min": lo, "max": hi, "step": step, "presses": int(round((hi - lo) / step))}
        elif s == "_label":
            labels[r["LabelKey"].strip()] = r["Label"].strip()
        else:
            by.setdefault(r["Group"].strip(), []).append(r)
    if not slider or not by.get("hud"):
        raise SystemExit("HUDCOL export has no slider range or HUD rows - not writing an empty calculator")

    groups = []
    for gid, gname in GROUPS:
        rs = by.get(gid) or []
        if len(rs) != 3:
            print(f"[hud_colour] WARN {gid}: {len(rs)} sliders (want 3) - left out", file=sys.stderr)
            continue
        sl = []
        for r in sorted(rs, key=lambda r: "RGB".index(r["Channel"].strip())):
            d = r["Default"].strip()
            sl.append({
                "ch": r["Channel"].strip(),
                "label": r["Label"].strip(),
                "ini": r["IniName"].strip(),
                "section": r["IniSection"].strip(),
                "scale": int(r["Scale"]),
                "default": (int(d) if r["Scale"].strip() == "255" else round(float(d), 4)) if d else None,
            })
        groups.append({"id": gid, "name": gname, "sliders": sl})

    out = {
        "_meta": {
            "page": "/df/calculators/hud-colour-calculator/",
            "channel": ch,
            "built": datetime.date.today().isoformat(),
            "sources": [os.path.basename(src)],
        },
        "slider": slider,
        "pipboyTooltip": labels.get("$PipboyColorSettingTooltip", ""),
        "groups": groups,
    }
    od = os.path.join(ROOT, "dist", "pts" if a.pts else "", "calculators")
    os.makedirs(od, exist_ok=True)
    p = os.path.join(od, "hud_colour.json")
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"[hud_colour] {len(groups)} colour settings, {slider['presses']} presses end to end -> {p}")


if __name__ == "__main__":
    main()
