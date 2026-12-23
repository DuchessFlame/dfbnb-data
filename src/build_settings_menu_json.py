#!/usr/bin/env python3
"""
build_settings_menu_json.py - dist/settings_menu.json (Data Mining > Settings Menu)

Run by build_help_menu_json.py, so the live and PTS builds need no extra step.

From the game (tsv/SETTINGS_Export_*, made by tools/export_from_esm.py SETTINGS):
  names, in-game descriptions, options, order, tabs, defaults, volume sliders.
From data/settings_menu.json: what each setting does, its tab, PC only, when added.

A setting Bethesda adds shows up by itself: its options and description are read
from the game, it goes on the same tab as the setting before it, and it gets the
NEW pill from the month of the first export that has it. The log lists it as
"needs an explanation" until it is written up in data/settings_menu.json.
"""
import argparse
import csv
import datetime
import json
import os
import re

import tsv_source

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG = os.path.join(HERE, "..", "data", "settings_menu.json")
PATTERN = "SETTINGS_Export_*.tsv"
DESC_RE = re.compile(r"(_?Desc(ription)?|Tooltip)$", re.I)
TAB_NAMES = {"$PIPBOY": "Pip-Boy"}


def _read(path):
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))


def _aslist(v):
    return [] if v is None else [v] if isinstance(v, str) else list(v)


def _num(v):
    return "%g" % round(float(v), 2)


def _family(options):
    """The shared start of a setting's option keys ('$WorldPets_MarkerDisplay_')."""
    p = os.path.commonprefix(options) if len(options) > 1 else ""
    return p if len(p) >= 8 else ""


def _slider(cfg, ini):
    """(range text, default text) of a slider"""
    fmt = cfg.get("fmt")
    d = [ini.get(k, "") for k in _aslist(cfg.get("ini"))]
    lo, hi = ini.get(cfg.get("min"), ""), ini.get(cfg.get("max"), "")
    unit = {"degrees": "°", "rows": " rows", "seconds": " seconds"}.get(fmt, "")
    rng = "%s to %s%s" % (_num(lo), _num(hi), unit) if lo and hi else ""
    if not d or "" in d:
        return rng, ""
    if fmt == "rgb":
        return rng, " / ".join("%d%%" % round(float(x) * 100) for x in d) + " (red / green / blue)"
    if fmt == "percent":
        return rng, "%d%%" % round(float(d[0]) * 100)
    if fmt == "pct100":
        return rng, "%s%%" % _num(d[0])
    return rng, _num(d[0]) + unit


def build(tsv_path, older=()):
    with open(CONFIG, encoding="utf-8") as f:
        cfg = json.load(f)
    rows = _read(tsv_path)
    text = {r["Key"]: r["Text"] for r in rows if r["Text"]}
    ini = {r["Key"]: r["Value"] for r in rows if r["Kind"] == "INI"}
    menu = list(dict.fromkeys(r["Key"] for r in rows if r["Kind"] == "MENU"))
    audio = [r["Key"] for r in rows if r["Kind"] == "AUDIO"]
    known = {c["key"]: c for c in cfg["settings"]}

    # tabs: the block starts with the tab names, $GAME ... $ACCESSIBILITYFIRSTTIME
    end = menu.index("$ACCESSIBILITYFIRSTTIME")
    tab_cfg = {t["key"]: t for t in cfg["tabs"]}
    tabs = []
    for k in menu[:end]:
        t = tab_cfg.get(k, {})
        tab = {"key": k, "name": t.get("name") or TAB_NAMES.get(k) or text.get(k, k).title()}
        if t.get("note"):
            tab["note"] = t["note"]
        tabs.append(tab)
    tab_of = {t["key"]: t["name"] for t in tabs}
    body = menu[end + 1:]

    # keys that belong to a known setting, so are not settings themselves
    owned = {k for c in known.values() for f in ("options", "merge", "messages", "descs") for k in c.get(f, [])}
    families = {_family(c["options"]): c for c in known.values() if _family(c.get("options", []))}

    # month each key was first exported (only used for settings with no "added")
    history = [({r["Key"] for r in _read(p)}, tsv_source.export_date(p)) for p in older]
    history.append(({r["Key"] for r in rows}, tsv_source.export_date(tsv_path)))

    def first_seen(key):
        for i, (keys, when) in enumerate(history):
            if key in keys:
                return "" if i == 0 and key in known else when.strftime("%b %Y")
        return ""

    out, unexplained, prev_tab, cur = [], [], tabs[0]["name"], None

    def add(key):
        nonlocal prev_tab, cur
        c = known.get(key, {})
        tab = tab_of.get(c.get("laterTab")) or c.get("tab") or prev_tab
        prev_tab = tab
        cur = {"key": key, "label": c.get("label") or text.get(key, key.lstrip("$")), "tabs": [tab] + c.get("also", [])}
        cur["type"] = c.get("type", "toggle" if not c else "choice")
        if c.get("does"):
            cur["does"] = c["does"]
        else:
            unexplained.append(cur["label"])
        if c.get("platform"):
            cur["platform"] = c["platform"]
        if c.get("inMenu") is False:
            cur["inMenu"] = False
        cur["_opt"] = [k for k in c.get("options", []) if text.get(k)]
        fam = _family(c.get("options", []))
        if fam:                                       # whatever choices this version has
            cur["_opt"] = [k for k in menu if k.startswith(fam) and k != key and text.get(k) and not DESC_RE.search(k)]
        cur["_desc"] = list(c.get("descs", []))
        added = c.get("added") or first_seen(key)
        if added:
            cur["added"] = added
        out.append(cur)

    for k in body:
        if k in known:
            add(k)
        elif DESC_RE.search(k):
            if cur is not None and k not in owned and k not in cur["_desc"]:
                cur["_desc"].append(k)
        elif k in owned or any(k.startswith(f) for f in families) or not text.get(k):
            continue
        elif cur is not None and cur["key"] not in known and os.path.commonprefix(
                [k, re.sub(r"_?Setting$", "", cur["key"])]) == re.sub(r"_?Setting$", "", cur["key"]):
            cur["_opt"].append(k)                     # a new setting's own choices
            cur["type"] = "choice"
        else:
            add(k)
    # the volume sliders sit under Master on the Audio tab
    for a in sorted(audio, key=lambda a: list(known).index(a) if a in known else 999):
        prev_tab = "Audio"
        if any(s["label"] == text.get(a) and s["key"] in audio for s in out):
            continue                                  # PTS has two "Pets Effects" sliders
        add(a)
        cur["type"] = "slider"

    for s in out:
        c = known.get(s["key"], {})
        opts, descs = s.pop("_opt"), s.pop("_desc")
        game = [text[d] for d in descs if text.get(d) and not text[d].endswith(":")]
        if game:
            s["game"] = " ".join(game)
        if opts:
            s["options"] = [text[o] for o in opts]
        elif s["type"] == "toggle":
            s["options"] = ["On", "Off"]
        names = _aslist(c.get("ini"))
        if s["type"] == "slider":
            rng, dflt = _slider(c, ini)
            if rng:
                s["range"] = rng
            if dflt:
                s["default"] = dflt
        elif names and ini.get(names[0], "") != "":
            v = int(float(ini[names[0]]))
            if s["type"] == "toggle":
                s["default"] = "On" if v else "Off"
            elif 0 <= v < len(opts):
                s["default"] = s["options"][v]
        if names and not c.get("skipini"):
            s["ini"] = names

    order = {t["name"]: i for i, t in enumerate(tabs)}
    out.sort(key=lambda s: order.get(s["tabs"][0], 99))  # stable: keeps the game's order inside a tab
    missing = [k for k in known if k not in {s["key"] for s in out}]
    return {"generated": datetime.date.today().isoformat(), "source": os.path.basename(tsv_path),
            "tabs": tabs, "settings": out}, unexplained, missing


def run(data_dir="tsv", out="dist/settings_menu.json"):
    pat = os.path.join(data_dir, PATTERN)
    path = tsv_source.newest(pat, required=False)
    if not path:
        print("Settings menu: no SETTINGS export in %s yet - skipped" % data_dir)
        return False
    older = [p for p in tsv_source.all_matching(pat) if os.path.abspath(p) != os.path.abspath(path)]
    data, unexplained, missing = build(path, older)
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, separators=(",", ":"), ensure_ascii=False)
    print("Settings menu: %d settings from %s -> %s" % (len(data["settings"]), os.path.basename(path), out))
    if unexplained:
        print("  needs an explanation in data/settings_menu.json: " + ", ".join(unexplained))
    if missing:
        print("  in data/settings_menu.json but gone from the game: " + ", ".join(missing))
    return True


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="tsv")
    ap.add_argument("--out", default="dist/settings_menu.json")
    a = ap.parse_args()
    run(a.data_dir, a.out)
