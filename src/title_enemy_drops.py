#!/usr/bin/env python3
"""
title_enemy_drops.py - titles dropped by a named enemy, read from the game files.

Added 27 Dec 2026: the ten Hideout wildcard titles (Voltaic, Kernel, Sinister...)
showed "Complete the Event/Activity: (unknown)" because no event reward hands them
out. They sit on the enemy's own death list.

  title recipe (COBJ *Title*_co_CondProxy_*) -> the BOOK that teaches it (GNAM)
  -> the leveled list holding that BOOK -> the enemy whose death list (NPC INAM) it is

Only the enemy's death list counts, never a list it is equipped from. Used by
build_titles_json.py only where nothing else answered.
"""
import csv, os, re, sys
HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import rng76                                            # noqa: E402
from title_event_routes import DEAD, _fid, _newest, _q   # noqa: E402

csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))


def _stream(path):
    if not path:
        return
    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
        yield from csv.DictReader(fh, delimiter="\t")


def load(tsv_root):
    """{title recipe FormID: "Drops from enemies: <name>"}"""
    book_of = {}
    for r in _stream(_newest(tsv_root, "COBJ_Export_*.tsv", ["COBJ2"])):
        ed = _q(r.get("COBJ_EDID")).lower()
        if "condproxy" in ed and "title" in ed:
            c, b = _fid(r.get("COBJ_FormID")), _fid(r.get("GNAM_FormID"))
            if c and b:
                book_of[c] = b
    books, lists = set(book_of.values()), {}
    for r in _stream(_newest(tsv_root, "LVLI_Export_*_Entries.tsv")):
        b = _fid(r.get("LVLO_Reference"))
        if b in books:
            lists.setdefault(_fid(r.get("LVLI_FormID")), set()).add(b)
    names = {}
    for r in _stream(_newest(tsv_root, "NPC_Export_*.tsv", ["_PRPS", "_Refs"])):
        ed, full = _q(r.get("EDID")), _q(r.get("FULL"))
        if full and not DEAD.search(ed):
            for b in lists.get(_fid(r.get("INAM_FormID")), ()):
                n = full + (" (wildcard enemy in Hideouts)" if re.match(r"^HIDE_\w*Wildcard", ed) else "")
                if n not in names.setdefault(b, []):
                    names[b].append(n)
    return {c: "Drops from enemies: " + ", ".join(names[b]) for c, b in book_of.items() if b in names}


if __name__ == "__main__":
    for k, v in load(sys.argv[1]).items():
        print(k, v)
