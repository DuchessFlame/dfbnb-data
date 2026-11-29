r"""
plan_container_places.py - say WHERE a same-name container with its own rate is.

Spot check, 29 Nov 2026 (Apparel Without Plans). Containers are listed by
their in-game name, and different container records share one name with
different loot lists, so a How to Obtain could print

    Footlocker   16.6667%
    Footlocker    1.6667%

with nothing to tell them apart. The 1.6667% one is the ordinary footlocker
(747 placed across Appalachia). The 16.6667% one is a single footlocker record
placed 10 times: 7 in the retired old Vault 94 cells, 2 in a test cell and 1 at
Middle Mountain Pitstop. A reader took 16.6667% to be every footlocker.

The data is CONT_Placements_<Month>_<Year>.tsv (tools/export_from_esm.py
CONTPL): per container record, how many copies stand in each cell, with the
cell's Location. resolve_routes hands each container row the CONT FormIDs
behind it (`_bases`, from bfu.container_types(with_bases=True)).

For each container name that has more than one row in one item's routes:
  * places in test, debug, QA, cut and retired (OLD) cells don't count -
    players can't reach them. Holding cells do count (a random encounter's
    crate waits in 76HoldingCellRE until the encounter places it)
  * a row whose every placed copy is in such a cell is dropped (it is not
    somewhere a player can search) - shared name or not. A row with NO placements at all is kept
    as it was: the container may be spawned some other way (packins, tents)
  * the row with the most reachable copies keeps the plain name
  * every other row is named by where it stands:
        Footlocker (Middle Mountain Pitstop)
        Steamer Trunk (Charleston Trainyard and The Neapolitan Casino)
        Suitcase (some only, e.g. Highway Town, The Rust Kingdom)
    - up to 3 places are listed; more than that reads "some only, e.g." + the
      two places with the most copies.
Nothing is written by hand: places come from the ESM, the junk-cell test from
the cell EditorIDs.
"""
import collections
import csv
import re

# Cells a player never stands in (EditorID test). "Testing Site" places are
# real locations (Hornwright Testing Site #02), so "Test" must not be followed
# by "ing".
_RX_JUNK_CELL = re.compile(
    r"^z|test(?!ing)|debug|unused|old$|qa|smoke", re.I)
_RX_JUNK_NAME = re.compile(r"\btest cell\b|\bOLD$|\bQA\b|^Debug", re.I)
# Holding cells are NOT junk: a random encounter's crate waits in
# 76HoldingCellRE until the encounter moves it into the world (W05 "Wooden
# Box"), and other holding cells feed scripts. They count as reachable; the RE
# one is named "random encounters", the others name no place.
_RX_HOLDING = re.compile(r"holding", re.I)
_RX_RE_HOLDING = re.compile(r"holdingcellre\b|holdingcellre$", re.I)


class Places:
    def __init__(self, newest, read_rows):
        self.by_base = collections.defaultdict(collections.Counter)   # fid -> {place: n}
        self.junk = collections.Counter()                              # fid -> n in junk cells
        self.ok = False
        p = newest("CONT_Placements_*.tsv")
        if not p:
            return
        self.ok = True
        for r in read_rows(p):
            fid = (r.get("BaseFormID") or "").strip().upper()
            try:
                n = int(r.get("Count") or 0)
            except ValueError:
                n = 0
            ce = (r.get("CellEDID") or "").strip()
            cn = (r.get("CellName") or "").strip()
            ln = (r.get("LocationName") or "").strip()
            # Holding cells first: 76HoldingCellRE's own name is "Quick Test
            # Cell", which would read as a test cell.
            if _RX_HOLDING.search(ce) or _RX_HOLDING.search(cn):
                place = "random encounters" if _RX_RE_HOLDING.search(ce) else ""
            elif (ce and _RX_JUNK_CELL.search(ce)) or _RX_JUNK_NAME.search(cn) or _RX_JUNK_NAME.search(ln):
                self.junk[fid] += n
                continue
            else:
                place = ln or cn or ""
            self.by_base[fid][place] += n

    def summary(self, bases):
        """(reachable copies, junk copies, Counter of named places)."""
        named = collections.Counter()
        total = junk = 0
        for b in bases or ():
            b = (b or "").upper()
            junk += self.junk.get(b, 0)
            for place, n in self.by_base.get(b, {}).items():
                total += n
                if place:
                    named[place] += n
        return total, junk, named


def _join(names):
    if len(names) == 1:
        return names[0]
    return ", ".join(names[:-1]) + " and " + names[-1]


def label_rows(routes, places):
    """Rename / drop same-name container rows in one item's routes (in place
    order kept). Rows that are not containers, or whose name is unique, are
    untouched."""
    if places is None or not places.ok:
        return routes
    groups = collections.defaultdict(list)
    for r in routes:
        if r.get("source_type") == "container" and r.get("_bases") is not None:
            groups[r["route"]].append(r)
    drop = set()
    for name, rows in groups.items():
        info = {id(r): places.summary(r.get("_bases")) for r in rows}
        # every copy in a test / retired cell -> not a real source, even when
        # the name is not shared
        for r in rows:
            total, junk, _named = info[id(r)]
            if total == 0 and junk > 0:
                drop.add(id(r))
        if len(rows) < 2:
            continue
        live = [r for r in rows if id(r) not in drop]
        if len(live) < 2:
            continue
        main = max(live, key=lambda r: (info[id(r)][0], -(r.get("rate") or 0)))
        for r in live:
            if r is main:
                continue
            total, _junk, named = info[id(r)]
            if not named:
                continue
            top = [p for p, _n in sorted(named.items(), key=lambda t: (-t[1], t[0]))]
            if len(top) <= 3:
                where = _join(top)
            else:
                where = "some only, e.g. " + ", ".join(top[:2])
            r["route"] = f"{name} ({where})"
    if drop:
        routes = [r for r in routes if id(r) not in drop]
    return routes
