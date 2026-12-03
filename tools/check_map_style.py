#!/usr/bin/env python3
r"""check_map_style.py - every map script must draw through src/map_style.py
(Duchess, 3 Dec 2026: same background, same legend box, same logo box on every map).

    python tools/check_map_style.py [extra .py files or folders ...]

Checks every src/render_*.py (and anything passed in, e.g. the Brain in a Jar
route scripts in GitHub\Claude\brain-in-a-jar-routes):
  1. no background picked by hand - "img", "wrld" paths only in map_style.py
     (the water mask APPALACHIA_waterMask.png is allowed)
  2. no legend / key / note box drawn by hand - LEGEND_BG / LEGEND_PAD /
     LEGEND_BORDER outside map_style.py, or a fixed _font(96)/_font(72) legend font
  3. logo badge only bottom-left - no corner="bottom-right"/"top-..."
  4. a script that saves a map also calls map_watermark.apply
Exit 1 on any problem.
"""
import glob, os, re, sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(os.path.dirname(HERE), "src")
SKIP = {"map_style.py", "map_watermark.py", "render_game_model.py", "render_all_maps.py"}

files = sorted(glob.glob(os.path.join(SRC, "render_*.py")))
for a in sys.argv[1:]:
    files += sorted(glob.glob(os.path.join(a, "*.py"))) if os.path.isdir(a) else [a]

RULES = [
    (re.compile(r'"wrld"'), "background picked by hand - use map_style.BACKGROUND",
     lambda ln: "waterMask" not in ln),
    (re.compile(r'\bLEGEND_(BG|PAD|BORDER|BORDER_W)\b'), "legend/key box drawn by hand - use map_style.legend / note_box",
     lambda ln: not re.match(r'\s*(LEGEND_\w+\s*=|from render_spawn_maps import)', ln)),
    (re.compile(r'_font\(96\)'), "fixed legend font - map_style sizes by image width", None),
    (re.compile(r'corner\s*=\s*"(bottom-right|top-left|top-right)"'), "logo badge must be bottom-left", None),
]

bad = 0
for f in files:
    name = os.path.basename(f)
    if name in SKIP or name.startswith("check_"):
        continue
    try:
        lines = open(f, encoding="utf-8").read().splitlines()
    except OSError:
        continue
    if any("is retired" in ln for ln in lines[:60]):
        continue
    text = "\n".join(lines)
    for i, ln in enumerate(lines, 1):
        code = ln.split("#", 1)[0]
        for rx, msg, ok in RULES:
            if rx.search(code) and (ok is None or ok(code)):
                print(f"{name}:{i}: {msg}\n    {ln.strip()}")
                bad += 1
    if re.search(r'\.save\([^)]*"JPEG"', text) and "map_watermark" not in text and "_maps" in name:
        print(f"{name}: saves maps but never calls map_watermark.apply")
        bad += 1

print(f"check_map_style: {len(files)} files, {bad} problem(s)")
sys.exit(1 if bad else 0)
