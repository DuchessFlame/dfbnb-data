#!/usr/bin/env python3
r"""
spawns_engine.instances — one place, one count: instanced "Dungeon" copies.

Some interiors exist twice in the game data: the normal cell and an instanced
copy of it, e.g.

    MorgantownHighSchool01       "Morgantown High School"
    MorgantownHighSchoolDungeon  "Morgantown High School"   (instanceable)

They are the SAME place to a player, just a different instance, so a spawn
that sits in both is ONE spawn, not two (Duchess, 11 Oct 2026). Mappalachia
lists both cells, which used to double every spawn inside them.

The copies are not always exact (Oct 2026 DB): Morgantown's dungeon copy
matches 5,208 of its 5,561 points to the main cell, and adds 353 of its own;
Glassed Cavern's copy is shifted, so none of its coordinates match, but it holds
the same objects. So the rule counts PER OBJECT, not per coordinate:

    inside a twin copy, a placement of object X only counts beyond the number
    of X placements in the main cell.

A twin is a space whose editorID ends "Dungeon" and which shares its display
name with a space whose editorID doesn't — derived from the Space table (or the
committed geo snapshot when the DB is absent), never typed. Pairs that merely
share a name but are different places (Vault 79 Main / Entrance, Watoga
Municipal Center 01 / 02) don't match the "Dungeon" rule and are left alone.

One copy has its own display name: WatogaCivicCenterDungeon is "Watoga Raider
Arena", the Daily Ops copy of WatogaCivicCenter01. A Daily Ops dungeon is the same
thing as any other instanced copy (Duchess, 25 Dec 2026), so a "Dungeon" space with
no name match falls back to its editorID: <stem>Dungeon pairs with <stem> or
<stem>01, <stem>02 ...
"""
import re
from collections import defaultdict


def space_names(geo):
    """{spaceFormID: (editorID, displayName)} for twin_map().

    The builds on GitHub have no Mappalachia DB and most drivers pass geo=None there,
    so the names have to come from the committed snapshot. Without this no twin was
    ever found on GitHub and every automatic build put Watoga Raider Arena (and the
    other copies) back on the pages (27 Dec 2026)."""
    spaces = getattr(geo, "spaces", None)
    if spaces:
        return spaces
    from crossref_mappalachia_markers import geo_snapshot_spaces
    spaces = geo_snapshot_spaces()
    if not spaces:
        print("[instances] WARNING: no place names (no DB, no data/mappalachia_geo.json) — "
              "instanced Dungeon copies will be counted twice")
    return spaces


def copy_names(spaces):
    """{copy's own name: main building's name}, only where the two differ
    ("Watoga Raider Arena" -> "Watoga Civic Center"). For pages that list place names."""
    return {spaces[t][1]: spaces[m][1] for t, m in twin_map(spaces).items()
            if spaces[t][1] and spaces[m][1] and spaces[t][1] != spaces[m][1]}


def twin_map(spaces):
    """{twin spaceFormID: main spaceFormID} from {spaceFormID: (editorID, displayName)}."""
    by_name = defaultdict(list)
    for sid, (eid, name) in (spaces or {}).items():
        if name:
            by_name[name.strip().lower()].append((int(sid), eid or ""))
    by_stem = {}
    for sid, (eid, _name) in sorted((spaces or {}).items(), key=lambda kv: str(kv[1][0])):
        if eid and not eid.lower().endswith("dungeon"):
            by_stem.setdefault(re.sub(r"\d+$", "", eid).lower(), int(sid))
            by_stem.setdefault(eid.lower(), int(sid))
    out = {}
    for group in by_name.values():
        mains = [s for s, e in group if not e.lower().endswith("dungeon")]
        if not mains:
            for s, e in group:                 # own name (Watoga Raider Arena): match by editorID
                stem = e.lower()[:-len("dungeon")] if e.lower().endswith("dungeon") else ""
                if stem and stem in by_stem:
                    out[s] = by_stem[stem]
            continue
        for s, e in group:
            if e.lower().endswith("dungeon"):
                out[s] = mains[0]
    return out


def duplicate_instances(rows, twins):
    """rows: iterable of (inst, space, key). `key` is what makes two placements the
    same object (the placed base FormID, or a stand-in such as the source type).
    Returns the set of instanceFormIDs in twin copies that duplicate a main-cell
    placement and must not be counted."""
    if not twins:
        return set()
    main_n = defaultdict(int)          # (main space, key) -> count
    twin_rows = defaultdict(list)      # (twin space, key) -> [inst]
    for inst, space, key in rows:
        try:
            sp = int(space)
        except (TypeError, ValueError):
            continue
        if sp in twins:
            twin_rows[(sp, key)].append(inst)
        else:
            main_n[(sp, key)] += 1
    drop = set()
    for (sp, key), insts in twin_rows.items():
        n = main_n.get((twins[sp], key), 0)
        drop.update(sorted(insts)[:n])
    return drop
