#!/usr/bin/env python3
r"""
plan_fixed_regions.py — a plan lying in the world only turns up at the spots
that are inside the region its regional list asks for.

WHY (Duchess, 12 Dec 2026: "errors in sources")
----------------------------------------------
Regional plans placed in the world sit behind a region test. The disease cure
spots (LPI_Recipes_SURV_DiseaseCures) roll LLI_Recipes_DiseaseCure_All_COND_Regions,
which picks the cure for the region the spot stands in
(GetInCurrentLocation(RegionBogLocation) == 1 ...). The page still listed every
spot on every regional copy: "Recipe: Disease Cure (Cranberry Bog)" showed
"Plans lying in the world 100%" with Flatwoods, Charleston, Helvetia ... and
"Only in Cranberry Bog" — and not one of those spots is in the Bog. 703 of the
872 region-locked "lying in the world" rows had the same mix.

WHAT IT DOES (every build, nothing per-plan or per-place is hardcoded)
---------------------------------------------------------------------
For each "fixed" route (a placed LPI_ list) on a plan:
  1. Every placement of the route's lists comes from REFRLVLI_Placements (the
     same export that names the places).
  2. Each placement's location chain is judged exactly like a vendor's
     (plan_vendor_regions.VendorRegions._place: Location PNAM chain, then the
     exterior grid, then Mappalachia's outline for exteriors only).
  3. The location rule from the placed list down to this plan
     (plan_vendor_regions._path_rule) must pass that chain.
  4. Places that fail come off the row; the region line in Drop Conditions is
     cut to the regions a kept spot is really in. If no spot passes, the route
     is retired ("not placed in that region") — it can never happen in game.

A placement the judge cannot place (holding cell, no region) is KEPT: when in
doubt the source stays, the same rule the vendor pass uses.

Pure join, no rate touched (rng76 untouched). Runs in the build after the vendor
and activity region passes, and on a finished plan_master.json:

    python src/plan_fixed_regions.py dist/plan_master.json --data-dir tsv --write
"""
import argparse
import collections
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import tsv_source            # noqa: E402
import plan_conditions       # noqa: E402
import plan_sources          # noqa: E402
import plan_vendor_regions as PVR   # noqa: E402

DROP_REASON = "not placed in that region"
_RX_ONLY_IN = re.compile(r"^Only in (?P<names>.+)$")


def _split_names(s):
    """'A, B or C' -> ['A', 'B', 'C']"""
    parts = re.split(r",\s*|\s+or\s+", s)
    return [p.strip() for p in parts if p.strip()]


def _join_names(names):
    if len(names) == 1:
        return names[0]
    return ", ".join(names[:-1]) + " or " + names[-1]


class _Judge:
    """Just the parts of VendorRegions that _place() reads."""

    def __init__(self, tsv_dir):
        self.loc = PVR.Locations(tsv_dir)
        self.map = PVR.Mappalachia()
        self._cell_door = {}
        self.warnings = []
        self.loc_by_edid = {e.upper(): f for f, e in self.loc.edid.items() if e}


class FixedRegions:
    def __init__(self, tsv_dir, place_name=None):
        self.tsv_dir = tsv_dir
        self.j = _Judge(tsv_dir)
        self.idx = plan_conditions.ConditionIndex(tsv_dir, lambda pat, root: PVR._newest(pat, root))
        self.place_name = place_name          # callable(row) -> display name
        self.rows = collections.defaultdict(list)
        files = glob.glob(os.path.join(tsv_dir, "REFRLVLI_Placements_*.tsv"))
        if files:
            newest = max(tsv_source.export_key(f) for f in files)
            for f in sorted(x for x in files if tsv_source.export_key(x) == newest):
                for r in PVR._rows(f):
                    b = PVR._u(r.get("BaseFormID"))
                    if b:
                        self.rows[b].append(r)
        self._judged = {}

    def _verdict(self, r):
        """(status, chain, region) for one placement row (cached by ref)."""
        key = PVR._u(r.get("RefFormID")) or id(r)
        if key in self._judged:
            return self._judged[key]
        p = {
            "NPC_EDID": r.get("BaseEDID") or "",
            "Ref_EDID": r.get("RefEDID") or "",
            "Ref_FormID": r.get("RefFormID") or "",
            "Cell_EDID": r.get("CellEDID") or "",
            "Cell_FormID": r.get("CellFormID") or "",
            "Worldspace_EDID": r.get("WorldspaceEDID") or "",
            "X": r.get("X"), "Y": r.get("Y"),
            "Location_FormID": self.j.loc_by_edid.get((r.get("LocationEDID") or "").upper(), ""),
        }
        st, chain, reg, _via, _d = PVR.VendorRegions._place(self.j, p)
        out = (st, chain, reg)
        self._judged[key] = out
        return out

    def apply(self, it):
        book = PVR._u((it.get("plan_item") or {}).get("formid"))
        target = book or PVR._u((it.get("cnam") or {}).get("formid"))
        if not target:
            return []
        changes, keep, gone = [], [], []
        for r in it.get("obtain_routes") or []:
            if r.get("source_type") != "fixed" or not r.get("lvli"):
                keep.append(r)
                continue
            kept_places, met_regions, judged, any_kept = [], set(), False, False
            for lid in r["lvli"]:
                rules = [PVR._path_rule(self.idx, path)
                         for path in self.idx._paths(PVR._u(lid), target, 0, frozenset())]
                open_rule = (not rules) or any(not ru for ru in rules)
                for row in self.rows.get(PVR._u(lid), ()):
                    st, chain, reg = self._verdict(row)
                    if open_rule:
                        ok = True
                    else:
                        judged = True
                        if st in (PVR.UNKNOWN, PVR.OPEN):
                            ok = True                       # can't tell: keep
                        elif st == PVR.PLACED:
                            ok = any(PVR._passes(ru, chain) for ru in rules)
                        else:
                            ok = False                      # test / deleted spot
                    if ok:
                        any_kept = True
                        if reg:
                            met_regions.add(self.j.loc.name(reg))
                        nm = self.place_name(row) if self.place_name else ""
                        if nm and nm not in kept_places:
                            kept_places.append(nm)
            if not judged:
                keep.append(r)
                continue
            if not any_kept and self.rows and any(self.rows.get(PVR._u(l)) for l in r["lvli"]):
                gone.append(dict(r, retired_because=[DROP_REASON]))
                changes.append({"plan": it.get("name"), "route": r["route"], "after": None})
                continue
            new = dict(r)
            if "places" in r:
                total = sorted(kept_places, key=str.lower)
                shown = int(r.get("_places_shown") or 40)
                new["places"] = total[:shown]
                new.pop("places_total", None)
                if len(total) > shown:
                    new["places_total"] = len(total)
            new["conditions"] = self._trim_region_line(r.get("conditions") or [], met_regions)
            if new != r:
                changes.append({"plan": it.get("name"), "route": r["route"],
                                "after": f"{len(r.get('places') or [])} -> {len(new.get('places') or [])} places"})
            keep.append(new)
        if changes:
            it["obtain_routes"] = keep
            if gone:
                it["retired_routes"] = (it.get("retired_routes") or []) + gone
            it["obtain_ledger"] = plan_sources.obtain_ledger(it)
        return changes

    @staticmethod
    def _trim_region_line(conds, met):
        """Cut 'Only in A, B or C' to the regions a kept spot is in. Left as is
        when no region name matches (a sub-location line, say)."""
        if not met:
            return list(conds)
        met_k = {PVR._region_key(m) for m in met}
        out = []
        for c in conds:
            m = _RX_ONLY_IN.match(c)
            if not m:
                out.append(c)
                continue
            names = _split_names(m.group("names"))
            if not all(PVR._region_key(n) in PVR_region_keys() for n in names):
                out.append(c)
                continue
            left = [n for n in names if PVR._region_key(n) in met_k]
            out.append("Only in " + _join_names(left) if left else c)
        return out


_REGION_KEYS = None


def PVR_region_keys():
    """Region names as keys, from every Region*Location the judge knows."""
    return _REGION_KEYS or set()


def attach(items, tsv_dir, place_name=None):
    global _REGION_KEYS
    fr = FixedRegions(tsv_dir, place_name)
    _REGION_KEYS = set(fr.j.loc.region_by_key)
    stats = collections.Counter()
    log = []
    for it in items:
        ch = fr.apply(it)
        if ch:
            stats["plans"] += 1
            stats["routes_retired"] += sum(1 for c in ch if c["after"] is None)
            stats["routes_trimmed"] += sum(1 for c in ch if c["after"] is not None)
            log.extend(ch)
    stats["_log"] = log
    if not fr.rows:
        stats["_warn"] = "no REFRLVLI_Placements export — fixed spots not judged"
    return stats


def report(stats, stream=None):
    stream = stream or sys.stdout
    log = stats.pop("_log", [])
    w = stats.pop("_warn", None)
    print(f"  fixed-spot regions: {stats.get('routes_retired', 0)} route(s) retired, "
          f"{stats.get('routes_trimmed', 0)} trimmed, on {stats.get('plans', 0)} plan(s)", file=stream)
    if w:
        print(f"    WARNING: {w}", file=stream)
    for c in log[:6]:
        print(f"    e.g. {c['plan']}: {c['route']} -> {c['after'] or '(retired)'}", file=stream)


def place_namer(tsv_dir=None):
    """Place naming for one placement row — the same steps as the build's
    _load_lpi_places(), so the kept names match the published ones."""
    geo = None
    try:
        from spawns_engine.geo import Geo
        geo = Geo()
    except Exception:                                 # noqa: BLE001
        pass

    def name(r):
        wrld = (r.get("WorldspaceFormID") or "").strip()
        cell_name = (r.get("CellName") or "").strip()
        loc_name = (r.get("LocationName") or "").strip()
        place = ""
        if not wrld and cell_name:
            place = cell_name
        elif geo is not None and wrld:
            try:
                _reg, place, _how = geo.resolve(int(wrld, 16), float(r.get("X") or 0), float(r.get("Y") or 0))
            except Exception:                         # noqa: BLE001
                place = ""
        place = place or loc_name or cell_name
        return place if place and plan_sources.usable_quest_name(place) else ""
    return name


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("plan_master")
    ap.add_argument("--data-dir", default=os.path.join(REPO, "tsv"))
    ap.add_argument("--write", action="store_true")
    a = ap.parse_args(argv)
    with open(a.plan_master, encoding="utf-8") as fh:
        doc = json.load(fh)
    report(attach(doc["items"], a.data_dir, place_namer(a.data_dir)))
    if a.write:
        with open(a.plan_master, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
