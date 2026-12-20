#!/usr/bin/env python3
r"""
plan_materials.py — what each plan's recipe costs to craft.

Fills `materials` on every plan row: [{"name": "Wood", "qty": 2}, ...], read
from the row's COBJ FVPA. The plan checklist pages show it in the Crafting
Requirements sub-expand (Duchess, 21 Dec 2026), drawn like the CAMP allies page.

HOW A COUNT IS READ
-------------------
FVPA entries are EDID:base:curve, e.g.
    c_Wood:2:CT_COBJ_Cooking_Food_5_Wood | BloodbugMeat:2:CT_COBJ_Cooking_Food_1_Steak
The real count is the CURV point at x=base (straight-line between points, like
the engine) — the same rule build_crafting_materials_calculator_json.py uses.
No curve, or a curve missing from the export: the base number is the count.

EMPTY FVPA
----------
Grouped workshop recipes keep their components on a shared COBJ whose CNAM is
a leveled list; the per-item row only names the plan. Same borrow as
build_camp_items_json.effective_fvpa(): COBJ -> ReferencedBy LVLI -> the COBJ
whose CNAM is that LVLI.

NAMES
-----
EditorID -> in-game name from CMPO, MISC, ALCH, FLST entries, KYWD refs and
WEAP. Anything left falls back to a tidied EditorID.
"""

import bisect, csv, os, re
from collections import defaultdict

import tsv_source

csv.field_size_limit(2**31 - 1)


def _rows(path):
    if not path or not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def _g(row, *keys):
    for k in keys:
        v = row.get(k)
        if v is not None and str(v).strip():
            return str(v).strip()
    return ""


def _pick(tsv_dir, pat, exclude=None):
    return tsv_source.newest(os.path.join(tsv_dir, pat), exclude=exclude, required=False)


def _pretty(edid):
    # Leveled-list ingredients ("any spice", "any squirrel meat"): last part of
    # the EditorID plus "(any)" — LL_CookingFlavor_Spices -> "Spices (any)".
    if re.match(r"^LL_", edid or "", re.I):
        tail = (edid.split("_")[-1] or edid)
        return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", tail).strip() + " (any)"
    e = re.sub(r"^(?:c_|(?:ap|ma)_(?:gun_|melee_|armor_|PowerArmor_)?)", "", edid or "")
    e = re.sub(r"_scrap$", "", e).replace("_", " ")
    e = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", e)
    return re.sub(r"\s+", " ", e).strip() or edid


class _Curves:
    def __init__(self, rows):
        pts = defaultdict(dict)
        for r in rows:
            e = _g(r, "EDID")
            try:
                x, y = float(_g(r, "X")), float(_g(r, "Y"))
            except ValueError:
                continue
            if e:
                pts[e][x] = y
        self.pts = {k: sorted(v.items()) for k, v in pts.items()}
        self.missing = set()

    def resolve(self, base, curve):
        if not curve:
            return base
        p = self.pts.get(curve)
        if not p:
            self.missing.add(curve)
            return base
        xs = [a for a, _ in p]
        x = float(base)
        i = bisect.bisect_left(xs, x)
        if i < len(xs) and xs[i] == x:
            y = p[i][1]
        elif i == 0:
            y = p[0][1]
        elif i >= len(xs):
            y = p[-1][1]
        else:
            (x0, y0), (x1, y1) = p[i - 1], p[i]
            y = y0 + (y1 - y0) * (x - x0) / (x1 - x0)
        return int(y + 0.5)


def _refby_lvli(row):
    out = []
    blobs = [row.get("ReferencedBy_Flat", "")]
    blobs += [row.get(f"Ref_{i}", "") for i in range(1, 60) if f"Ref_{i}" in row]
    for blob in blobs:
        for piece in (blob or "").split("|"):
            bits = piece.split(":")
            if len(bits) >= 3 and bits[2].strip() == "LVLI" and bits[0].strip():
                out.append(bits[0].strip().upper())
    return out


def attach(items, tsv_dir="tsv", stats=None):
    """Set `materials` on every row whose COBJ lists components. Idempotent."""
    stats = stats if stats is not None else {}
    cobj_path = _pick(tsv_dir, "COBJ_Export_*.tsv")
    stats["cobj_export"] = os.path.basename(cobj_path) if cobj_path else "(none)"
    if not cobj_path:
        return stats

    cobj_rows = _rows(cobj_path)
    by_fid, fvpa_by_cnam = {}, {}
    for r in cobj_rows:
        fid = _g(r, "COBJ_FormID").upper()
        if fid:
            by_fid[fid] = r
        cnam = _g(r, "CNAM_FormID").upper()
        fv = _g(r, "FVPA")
        if cnam and cnam != "00000000" and fv:
            fvpa_by_cnam.setdefault(cnam, fv)

    curves = _Curves(_rows(_pick(tsv_dir, "CURV_Export_*_POINTS.tsv")))

    names = {}
    def note(edid, name, force=False):
        if edid and name and (force or edid not in names):
            names[edid] = name
    for r in _rows(_pick(tsv_dir, "CMPO_Export_*.tsv")):
        note(_g(r, "CMPO_EDID"), _g(r, "FULL"), force=True)
    for r in _rows(_pick(tsv_dir, "MISC_Export_*.tsv")):
        note(_g(r, "EDID"), _g(r, "FULL"))
    for r in _rows(_pick(tsv_dir, "ALCH_Export_*.tsv", exclude="Effects")):
        note(_g(r, "ALCH_EDID", "EDID"), _g(r, "FULL"))
    for r in _rows(_pick(tsv_dir, "WEAP_Export_*_Base.tsv")):
        note(_g(r, "WEAP_EDID"), _g(r, "WEAP_FULL"))
    for r in _rows(_pick(tsv_dir, "FLST_Export_*_Entries.tsv")):
        note(_g(r, "Entry_EDID"), _g(r, "Entry_FULL"))
    for r in _rows(_pick(tsv_dir, "KYWD_Export_*_Refs.tsv")):
        note(_g(r, "RefEDID"), _g(r, "RefName"))

    def fvpa_for(row):
        fv = _g(row, "FVPA")
        if fv:
            return fv, False
        for lid in _refby_lvli(row):
            if lid in fvpa_by_cnam:
                return fvpa_by_cnam[lid], True
        return "", False

    filled = borrowed = no_cobj = empty = 0
    unnamed = set()
    for it in items:
        co = (it.get("cobj") or {}).get("formid") or ""
        row = by_fid.get(co.strip().upper()) if co else None
        if not row:
            no_cobj += 1
            it.pop("materials", None)
            continue
        fv, was_borrowed = fvpa_for(row)
        mats, order = {}, []
        for part in fv.split("|"):
            bits = part.strip().split(":")
            if len(bits) < 2 or not bits[0].strip():
                continue
            try:
                base = int(float(bits[1]))
            except ValueError:
                continue
            qty = curves.resolve(base, bits[2].strip() if len(bits) > 2 else "")
            if qty <= 0:
                continue
            e = bits[0].strip()
            if e not in mats:
                order.append(e)
                mats[e] = 0
            mats[e] += qty
        if not order:
            empty += 1
            it.pop("materials", None)
            continue
        out = []
        for e in order:
            nm = names.get(e)
            if not nm:
                unnamed.add(e)
                nm = _pretty(e)
            out.append({"name": nm, "qty": mats[e]})
        it["materials"] = out
        filled += 1
        borrowed += was_borrowed

    stats.update(filled=filled, borrowed=borrowed, no_cobj=no_cobj, empty=empty,
                 unnamed=sorted(unnamed), missing_curves=sorted(curves.missing))
    return stats


def report(stats, stream=None):
    import sys as _sys
    stream = stream or _sys.stdout
    print(f"  [materials] from {stats.get('cobj_export','?')}", file=stream)
    print(f"    rows with components     {stats.get('filled',0)}"
          f" (borrowed from a shared recipe: {stats.get('borrowed',0)})", file=stream)
    print(f"    recipe lists none        {stats.get('empty',0)}", file=stream)
    print(f"    no COBJ on the row       {stats.get('no_cobj',0)}", file=stream)
    un = stats.get("unnamed") or []
    if un:
        print(f"    no in-game name (tidied EditorID used) {len(un)}: "
              + ", ".join(un[:15]) + (" ..." if len(un) > 15 else ""), file=stream)
    mc = stats.get("missing_curves") or []
    if mc:
        print(f"    curves not in export (base count used) {len(mc)}", file=stream)
