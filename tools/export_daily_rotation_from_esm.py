#!/usr/bin/env python3
r"""
export_daily_rotation_from_esm.py - Pip-Boy daily quest rotation, straight from SeventySix.esm.

Feeds the DF "When Will I Get This Daily?" calculator (/df/quests/when-will-i-get-this-daily/).
Kat 13 Dec 2026.

How the game picks a region's daily (all in the ESM):
  * SQ_Master (sq_masterscript, Regions[] struct) gives every region a master list
    (FLST DailyQuestMasterList<Region>, "order must match global ID variables") and an ID
    (GLOB DailyQuestCurrentID<Region>).
  * Story Manager quest nodes (SMQN, under DailyQuestsRegionBranch) start a region's daily
    when GetGlobalValue DailyQuestCurrentID<Region> == its slot in the master list, plus any
    other conditions on that node (done it once before, reputation, a quest finished ...).
  * Moving the ID on each day is done by Bethesda's servers (not in any file on the PC).
Also exported:
  * per-player daily-timer dailies (SMQN with IsDailyCooldownExpired), e.g. Pioneer Scouts
  * how long a started daily stays in the Pip-Boy (QUST QETL -> GLOB seconds)
  * Biv's Tipsy / Wasted pick (U01A_Brewing MasterScript defaults in the client .pex,
    DailyChance + NumConsecutiveTipsyAllowed; the build checks the ESM doesn't override them)

    tsv/DAILYROT_Export_<Month>_<Year>.tsv              (LIVE)
    tsv/pts/DAILYROT_Export_PTS_<yyyy-mm-dd_hhnn>.tsv   (--pts)

Columns: Kind Group Global_EDID Slot Slots QUST_FormID QUST_EDID QUST_FULL Node_EDID
         Conditions ExpireSeconds Expire_GLOB Value
  Kind = ROT (one row per master-list slot), CD (daily-timer daily), BIV (Biv setting)
  Conditions = " ; "-joined "<op> <Function> <record> <value> <runOn>" (rotation ID test left out)

Run on the PC with the game installed:
    python tools/export_daily_rotation_from_esm.py          (LIVE)
    python tools/export_daily_rotation_from_esm.py --pts    (PTS)
"""
from __future__ import annotations

import argparse
import os
import re
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import esm_reader  # noqa: E402
import esm_conditions as ec  # noqa: E402
from esm_reader import out_name, write_tsv, append_ledger, clean_cell, LIVE_DATA, PTS_DATA  # noqa: E402

HEAD = ["Kind", "Group", "Global_EDID", "Slot", "Slots", "QUST_FormID", "QUST_EDID", "QUST_FULL",
        "Node_EDID", "Conditions", "ExpireSeconds", "Expire_GLOB", "Value"]
MASTER = "DailyQuestMasterList"
GLOBAL = "DailyQuestCurrentID"


def u32(b):
    return struct.unpack("<I", b[:4])[0]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", help="Fallout76 Data folder (default: LIVE install, or Playtest with --pts)")
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--outdir")
    a = ap.parse_args(argv)
    data = a.data or (PTS_DATA if a.pts else LIVE_DATA)
    esm = esm_reader.Esm(data, ["SMQN", "FLST", "GLOB", "QUST"], want_index=True)

    glob_by_edid, glob_val = {}, {}
    for r in esm.records["GLOB"]:
        glob_by_edid[r.edid] = r.fid
        v = r.first("FLTV")
        glob_val[r.fid] = struct.unpack("<f", v[:4])[0] if v and len(v) >= 4 else 0.0
    qust = {r.fid: r for r in esm.records["QUST"]}

    def qname(fid):
        f = esm.full_of(fid) or ""
        return f

    def expire(fid):
        r = qust.get(fid)
        q = r.first("QETL") if r else None
        if not q:
            return "", ""
        g = u32(q)
        if not g:
            return "", ""
        return "%d" % round(glob_val.get(g, 0)), esm.edid_of(g)

    def parsed(node):
        """[(op, func, link_edid, comp, run_on, raw)] for every condition on an SMQN."""
        out = []
        for c, c1, c2 in ec.conditions(node, stop_at=()):
            s = ec.pas_cond(ec.Ctx(esm, node), c, c1, c2)
            parts = s.split("|")
            op = ec.op_from_type(parts[0])
            comp, func = parts[1], parts[2]
            link = ""
            for p in parts[3:-2]:
                m = re.search(r'^(\S+)(?: "(.*)")? \[[A-Z]{4}:[0-9A-F]{8}\]$', p.strip())
                if m:
                    link = m.group(1) + ('="%s"' % m.group(2) if m.group(2) else "")
                    break
                if p.startswith(("GetIsID:", "GetValue:")):
                    link = p
            m = re.match(r"^(\S+) \[GLOB:", comp)
            if m:
                comp = m.group(1)
            else:
                try:
                    comp = "%g" % float(comp)
                except ValueError:
                    pass
            out.append((op, func, link, comp, parts[-2], s))
        return out

    nodes = [(n, parsed(n), [u32(v) for v in n.all("NNAM")]) for n in esm.records["SMQN"]]

    lines = ["\t".join(HEAD)]
    groups = []
    for fl in esm.records["FLST"]:
        if not fl.edid.startswith(MASTER):
            continue
        suffix = fl.edid[len(MASTER):]
        gedid = GLOBAL + suffix
        if gedid not in glob_by_edid:
            print(f"[DailyRot] WARN {fl.edid} has no {gedid}")
            continue
        entries = [u32(v) for v in fl.all("LNAM")]
        groups.append((suffix, gedid, entries))
    groups.sort(key=lambda g: g[0])

    for suffix, gedid, entries in groups:
        if not entries:
            print(f"[DailyRot] {suffix}: master list is empty - left out")
            continue
        for slot, qfid in enumerate(entries):
            hits = []
            for n, conds, qs in nodes:
                if qfid not in qs:
                    continue
                if any(c[1] == "GetGlobalValue" and c[2] == gedid and c[0] == "=" and c[3] == str(slot) for c in conds):
                    hits.append((n, conds))
            exp_s, exp_g = expire(qfid)
            if not hits:
                lines.append("\t".join(clean_cell(x) for x in [
                    "ROT", suffix, gedid, str(slot), str(len(entries)), "%08X" % qfid, esm.edid_of(qfid),
                    qname(qfid), "", "", exp_s, exp_g, ""]))
                print(f"[DailyRot] {suffix} slot {slot} ({esm.edid_of(qfid)}): no quest node - nothing starts that day")
                continue
            for n, conds in hits:
                rest = [" ".join(x for x in (c[0], c[1], c[2], c[3], c[4]) if x)
                        for c in conds if not (c[1] == "GetGlobalValue" and c[2] == gedid)]
                lines.append("\t".join(clean_cell(x) for x in [
                    "ROT", suffix, gedid, str(slot), str(len(entries)), "%08X" % qfid, esm.edid_of(qfid),
                    qname(qfid), n.edid, " ; ".join(rest), exp_s, exp_g, ""]))
        # a node that tests this region's ID for a slot the master list doesn't have
        for n, conds, qs in nodes:
            for c in conds:
                if c[1] == "GetGlobalValue" and c[2] == gedid:
                    try:
                        s = int(float(c[3]))
                    except ValueError:
                        continue
                    if s >= len(entries):
                        print(f"[DailyRot] WARN {n.edid} tests {gedid} = {s}, past the end of the master list")

    # per-player daily-timer dailies
    seen = set()
    for n, conds, qs in nodes:
        if not any(c[1] == "IsDailyCooldownExpired" for c in conds):
            continue
        for q in qs:
            if q in seen:
                continue
            seen.add(q)
            exp_s, exp_g = expire(q)
            rest = [" ".join(x for x in (c[0], c[1], c[2], c[3], c[4]) if x) for c in conds]
            lines.append("\t".join(clean_cell(x) for x in [
                "CD", "", "", "", "", "%08X" % q, esm.edid_of(q), qname(q), n.edid,
                " ; ".join(rest), exp_s, exp_g, ""]))

    # Biv (Tipsy Taste-Test / Wasted On): the two quests + client script defaults
    for r in esm.records["QUST"]:
        if r.edid in ("D01A_Tipsy", "D01A_Wasted"):
            exp_s, exp_g = expire(r.fid)
            lines.append("\t".join(clean_cell(x) for x in ["BIV", "Biv", "", "", "", "%08X" % r.fid, r.edid,
                                                          qname(r.fid), "", "quest", exp_s, exp_g, ""]))
    try:
        import pex_reader
        ba = pex_reader.Ba2(os.path.join(data, pex_reader.ARCHIVE))
        names = ba.pex(r"u01a_brewing/masterscript\.pex$")
        txt = pex_reader.disassemble(ba.read(names[0])) if names else ""
        for var in ("DailyChance", "NumConsecutiveTipsyAllowed"):
            m = re.search(r"VAR \S+ ::%s_var = (\S+)" % var, txt)
            if m:
                lines.append("\t".join(["BIV", "Biv", "", "", "", "", "Quests:U01A_Brewing:MasterScript", "",
                                        "", var, "", "", m.group(1)]))
            else:
                print(f"[DailyRot] WARN Biv {var} not found in the brewing script")
    except Exception as e:  # noqa: BLE001
        print(f"[DailyRot] WARN couldn't read Biv's script: {e}")

    channel = "PTS" if a.pts else "LIVE"
    outdir = a.outdir or (os.path.join(REPO, "tsv", "pts") if a.pts else os.path.join(REPO, "tsv"))
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, out_name("DAILYROT_Export", channel))
    write_tsv(path, lines)
    if not a.outdir:
        append_ledger(channel, path)
    print(f"[DailyRot] {len(lines) - 1} rows -> {path}")


if __name__ == "__main__":
    main()
