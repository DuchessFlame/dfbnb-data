"""camp_budget.py - CAMP budget cost ("Flamingo Units") of a build-menu object,
read from the game files (Duchess, 17 Dec 2026: "work out budget cost ...
including the pack in ones").

  cost of one object  = fWorkshopBudgetBaseCost (exe, dist/exe_settings.tsv)
                        x WorkshopBudgetObjectMultiplier (the object's PRPS;
                          not set = the AV's default, AVIF NAM0 = 1)
  cost of a pack-in   = the sum of its placed pieces (tsv/PKIN_Export_*.tsv),
                        editor markers (model under Markers\\) left out, a
                        pack-in inside a pack-in summed the same way.

Bethesda sets 0 on the dressing pieces of a pack-in (Daphne's Toy Box: the
backpack and plushie are 0, the toy box itself 1), which is why the sum is the
right reading. Multipliers come from STATNAMES_Export (every placeable type);
the PKIN export carries each piece's own multiplier too, used when a base is
missing from STATNAMES.
"""
from __future__ import annotations

import csv
import os

import tsv_source

csv.field_size_limit(10 ** 9)
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)


def _rows(path):
    # One row at a time, never a list: PKIN is hundreds of columns wide and
    # holding it all took over 1 GB.
    if not path:
        return
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        yield from csv.DictReader(f, delimiter="\t")


def _f(v, d=None):
    try:
        return float(str(v).strip())
    except (TypeError, ValueError):
        return d


def fmt(v):
    if v is None:
        return "—"
    v = round(v, 2)
    return str(int(v)) if v == int(v) else f"{v:g}"


class Budget:
    def __init__(self, channel="live"):
        nw = lambda p, **kw: tsv_source.newest(p, channel=channel, required=False, **kw)
        self.mult = {}
        for r in _rows(nw("STATNAMES_Export_*.tsv")):
            m = _f(r.get("BudgetMultiplier"))
            if m is not None:
                self.mult[(r.get("FormID") or "").upper()] = m
        self.pkin = {}
        # The PTS exports carry no pack-ins, so PTS reads the live ones.
        for r in _rows(nw("PKIN_Export_*.tsv")
                       or tsv_source.newest("PKIN_Export_*.tsv", required=False)):
            pieces = []
            for k, v in r.items():
                if k and k.startswith("Piece_") and v:
                    p = v.split("|")
                    if len(p) >= 7:
                        pieces.append({"sig": p[1], "base": p[2].upper(), "edid": p[3],
                                       "mult": _f(p[4], 1.0), "model": p[6]})
            self.pkin[(r.get("PKIN_FormID") or "").upper()] = {
                "edid": r.get("PKIN_EDID") or "", "pieces": pieces}
        self.base_cost = 1.0
        ex = os.path.join(REPO, "dist", "exe_settings.tsv")
        for r in _rows(ex if os.path.exists(ex) else None):
            if r.get("name") == "fWorkshopBudgetBaseCost":
                self.base_cost = _f(r.get("esm_value"), None) or _f(r.get("exe_default"), 1.0)

    def is_pkin(self, fid):
        return (fid or "").upper() in self.pkin

    def pieces(self, fid, _seen=None):
        """[(edid, sig, cost)] for every budget-counted piece of a pack-in."""
        fid = (fid or "").upper()
        seen = _seen or set()
        if fid in seen or fid not in self.pkin:
            return []
        seen.add(fid)
        out = []
        for p in self.pkin[fid]["pieces"]:
            if p["model"].lower().replace("/", "\\").startswith("markers\\"):
                continue
            if p["sig"] == "PKIN":
                out += self.pieces(p["base"], seen)
                continue
            m = self.mult.get(p["base"], p["mult"])
            out.append((p["edid"], p["sig"], self.base_cost * m))
        return out

    def cost(self, fid, props=None):
        """Flamingo Units for one build-menu object (a pack-in sums its pieces).
        props: the object's own PRPS dict, used when it is not in STATNAMES."""
        fid = (fid or "").upper()
        if fid in self.pkin:
            return sum(c for _e, _s, c in self.pieces(fid))
        if fid in self.mult:
            return self.base_cost * self.mult[fid]
        m = (props or {}).get("WorkshopBudgetObjectMultiplier")
        return self.base_cost * (m if m is not None else 1.0)
