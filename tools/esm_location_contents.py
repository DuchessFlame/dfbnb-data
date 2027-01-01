#!/usr/bin/env python3
r"""
esm_location_contents.py - what is physically placed where, for the All Locations page's
"What's There" container (src/location_contents.py reads the three files this makes).

    python tools/export_from_esm.py LOCITEMS          # live
    python tools/export_from_esm.py LOCITEMS --pts    # PTS

    LOCITEMS_Export_<...>_Placements.tsv  one row per cell + base record: how many are placed
    LOCITEMS_Export_<...>_Doors.tsv       every load door: which cell it is in, which cell it opens
    LOCITEMS_Export_<...>_Cells.tsv       which exterior cells each Location (LCTN) owns
    LOCITEMS_Export_<...>_Others.tsv      named things you can use or pick up that are placed in the
                                          world but NOT kept above: one row per record. Only for
                                          src/whats_there_new_kinds.py, which flags new ones.

One pass over the CELL and WRLD groups of SeventySix.esm (~15 s). Kept: food / drink / chems,
apparel, armour, weapons, books, harvestable plants and ore, leveled lists, workbenches, power armour frames,
stash / scrap / ammo / aid storage boxes, ammo box / first aid loot containers, nests and
egg clutches.
Not kept: anything switched off when the world loads (the reference's own Initially Disabled
flag, or an enable parent that is off) - those only appear during a quest or event.
Count = placed objects, times the stack count (XCNT) of an item placed as itself. A leveled
list counts as one spot.
"""
from __future__ import annotations

import math
import os
import re
import struct
import zlib
from collections import defaultdict

CELL = 4096.0
DISABLED, COMPRESSED = 0x800, 0x40000
# storage boxes + power armour + benches: read off the record's own keywords
KEEP_KW = re.compile(r"^(Workbench_General|FurnitureTypePowerArmor|StashBoxKeyword|LimitedTypeStorageKeyword_)")
LOOT_BOX = re.compile(r"medkit|firstaid|ammobox", re.I)
NEST = re.compile(r"nest|egg", re.I)            # location_contents.py keeps the ones that give an egg


def _keywords(esm, rec):
    raw = rec.first("KWDA") or b""
    return [esm.edid_of(k) for (k,) in struct.iter_unpack("<I", raw[:len(raw) // 4 * 4])]


def wanted_bases(esm):
    out = {}
    named = defaultdict(lambda: [0, 0])
    conts = []
    for sig in ("ALCH", "ARMO", "BOOK", "FLOR", "LVLI", "WEAP"):
        for r in esm.records[sig]:
            if not (sig == "LVLI" and r.edid.startswith("RNG_")):      # RNG_ = random scenery
                out[r.fid] = sig
    for r in esm.records["FURN"]:
        if any(KEEP_KW.match(k) for k in _keywords(esm, r)):
            out[r.fid] = "FURN"
    for r in esm.records["CONT"]:
        name = esm.lstring(r.full)
        kws = _keywords(esm, r)
        conts.append((r, name, any(KEEP_KW.match(k) for k in kws)))
        named[name][0] += conts[-1][2]
        named[name][1] += 1
    for r, name, kept in conts:
        # a few boxes (the Burning Springs car boots) carry the name but not the keyword
        if kept or (name and named[name][0] * 2 > named[name][1]) or LOOT_BOX.search(r.edid) or NEST.search(r.edid):
            out[r.fid] = "CONT"
    # Mirelurk eggs are activators whose script hands over the egg
    eggs = [struct.pack("<I", r.fid) for r in esm.records["ALCH"] if "IngredientTypeEgg" in _keywords(esm, r)]
    for r in esm.records["ACTI"]:
        vmad = r.first("VMAD") or b""
        if any(e in vmad for e in eggs):
            out[r.fid] = "ACTI"
    return out


WATCH = ("ACTI", "CONT", "FURN", "TERM", "MISC", "KEYM", "NOTE", "AMMO")


def watched_bases(esm, kept):
    return {r.fid: sig for sig in WATCH for r in esm.records[sig]
            if r.fid not in kept and esm.lstring(r.full)}


def _subs(d):
    p, n = 0, len(d)
    while p + 6 <= n:
        k, z = d[p:p + 4], struct.unpack_from("<H", d, p + 4)[0]
        p += 6
        if k == b"XXXX":
            z = struct.unpack_from("<I", d, p)[0]
            p += 4
            k = d[p:p + 4]
            p += 6
        yield k, d[p:p + z]
        p += z


def scan(esm_path, bases, doors):
    up = struct.unpack_from
    refs, cells, switch, door_at, door_to = [], {}, {}, {}, []

    def walk(b, o, end, world, cell):
        while o < end:
            sig, ds = b[o:o + 4], up("<I", b, o + 4)[0]
            if sig == b"GRUP":
                lab, gt = up("<Ii", b, o + 8)
                walk(b, o + 24, o + ds, lab if gt == 1 else world,
                     lab if gt in (6, 8, 9, 10) else cell)
                o += ds
                continue
            if sig in (b"REFR", b"CELL", b"ACHR"):
                flags, fid = up("<II", b, o + 8)
                d = b[o + 24:o + 24 + ds]
                if flags & COMPRESSED:
                    d = zlib.decompress(d[4:])
                if sig == b"CELL":
                    r = {k: v for k, v in _subs(d) if k in (b"EDID", b"FULL", b"XLCN")}
                    cells[fid] = (world, r.get(b"EDID", b"").rstrip(b"\0").decode("latin-1"),
                                  r.get(b"FULL"), up("<I", r[b"XLCN"])[0] if b"XLCN" in r else 0)
                else:
                    if flags & DISABLED or b"XESP" in d:
                        par = next((v for k, v in _subs(d) if k == b"XESP"), None)
                        switch[fid] = (bool(flags & DISABLED),) + (
                            (up("<I", par)[0], par[4] & 1) if par and len(par) >= 5 else (0, 0))
                    i = d.find(b"NAME\x04\x00")
                    base = up("<I", d, i + 6)[0] if i >= 0 else 0
                    if sig == b"REFR" and (base in bases or base in doors):
                        r = {}
                        for k, v in _subs(d):
                            r.setdefault(k, v)
                        base = up("<I", r[b"NAME"])[0]
                        x, y = up("<2f", r[b"DATA"]) if len(r.get(b"DATA", b"")) >= 8 else (0.0, 0.0)
                        if base in doors:
                            door_at[fid] = (cell, world, x, y)
                            if len(r.get(b"XTEL", b"")) >= 4:
                                door_to.append((fid, up("<I", r[b"XTEL"])[0]))
                        elif base in bases:
                            n = up("<i", r[b"XCNT"])[0] if len(r.get(b"XCNT", b"")) >= 4 and bases[base] != "LVLI" else 1
                            refs.append((fid, base, world, cell, x, y, max(1, n)))
            o += 24 + ds

    with open(esm_path, "rb") as f:
        size = os.path.getsize(esm_path)
        while f.tell() < size:
            h = f.read(24)
            ds = up("<I", h, 4)[0]
            if h[:4] != b"GRUP":
                f.seek(ds, 1)
            elif h[8:12] in (b"CELL", b"WRLD"):
                buf = f.read(ds - 24)
                walk(buf, 0, len(buf), None, None)
                del buf
            else:
                f.seek(ds - 24, 1)

    def on(fid, depth=0):
        s = switch.get(fid)
        if s is None or depth > 20:
            return True
        off, parent, opposite = s
        return not off and (not parent or on(parent, depth + 1) != bool(opposite))

    return [r for r in refs if on(r[0])], cells, door_at, door_to, len(refs)


def export(esm):
    """{file suffix: lines} for export_from_esm.py."""
    clean = lambda s: re.sub(r"[\t\r\n]+", " ", s or "").strip()
    bases = wanted_bases(esm)
    watch = watched_bases(esm, bases)
    doors = {r.fid for r in esm.records["DOOR"]}
    refs, cells, door_at, door_to, seen = scan(esm.esm_path, {**watch, **bases}, doors)
    others, refs = [r for r in refs if r[1] in watch], [r for r in refs if r[1] not in watch]
    seen -= len(others)
    print("  LOCITEMS: %d placed, %d left out (switched off when the world loads)"
          % (seen, seen - len(refs)))

    agg = defaultdict(lambda: [0, 0.0, 0.0, 0])
    for _fid, base, world, cell, x, y, n in refs:
        # a world's persistent references all hang off one cell, so go by position
        key = ((world, math.floor(x / CELL), math.floor(y / CELL), 0) if world else (0, "", "", cell)) + (base,)
        a = agg[key]
        a[0] += n
        a[1] += x
        a[2] += y
        a[3] += 1
    place = ["World\tGridX\tGridY\tCellFormID\tCellEDID\tCellName\tCellLocation\tBaseFormID\tSig\tBaseEDID\tCount\tX\tY"]
    for (world, gx, gy, cell, base), (n, sx, sy, m) in sorted(
            agg.items(), key=lambda t: tuple(-10**9 if v == "" else v for v in t[0])):
        _w, ced, cfull, cloc = cells.get(cell, (0, "", None, 0)) if cell else (0, "", None, 0)
        place.append("\t".join([
            "%08X" % world if world else "", str(gx), str(gy), "%08X" % cell if cell else "", clean(ced),
            clean(esm.lstring(cfull)) if cfull else "", "%08X" % cloc if cloc else "", "%08X" % base,
            bases[base], clean(esm.edid_of(base)), str(n),
            "%.0f" % (sx / m) if world else "", "%.0f" % (sy / m) if world else ""]))

    links = ["FromWorld\tFromCell\tX\tY\tToCell"]
    rows = set()
    for a, b in door_to:
        src, dst = door_at.get(a), door_at.get(b)
        if src and dst and not dst[1] and dst[0] and src[0] != dst[0]:      # it opens an interior
            rows.add("\t".join(["%08X" % src[1] if src[1] else "", "%08X" % (src[0] or 0) if not src[1] else "",
                                "%.0f" % src[2] if src[1] else "", "%.0f" % src[3] if src[1] else "",
                                "%08X" % dst[0]]))
    links += sorted(rows)

    owned = ["LCTN_FormID\tWorld\tGridX\tGridY"]
    for r in esm.records["LCTN"]:
        got = set()
        for raw in r.all("LCEC") + r.all("ACEC"):
            w = struct.unpack_from("<I", raw)[0]
            got |= {(w, x, y) for y, x in struct.iter_unpack("<hh", raw[4:4 + (len(raw) - 4) // 4 * 4])}
        owned += ["%08X\t%08X\t%d\t%d" % ((r.fid,) + g) for g in sorted(got)]
    names = {r.fid: r.full for sig in WATCH for r in esm.records[sig] if r.fid in watch}
    count, where = defaultdict(int), {}
    for _fid, base, world, cell, _x, _y, _n in others:
        count[base] += 1
        name = cells.get(cell, (0, "", None, 0))
        where.setdefault(base, clean(esm.lstring(name[2])) if name[2] else name[1])
    rest = ["BaseFormID\tSig\tBaseEDID\tName\tCount\tFirstCell"]
    for b in sorted(count):
        rest.append("\t".join(["%08X" % b, watch[b], clean(esm.edid_of(b)), clean(esm.lstring(names[b])),
                               str(count[b]), clean(where[b])]))
    return {"_Placements": place, "_Doors": links, "_Cells": owned, "_Others": rest}
