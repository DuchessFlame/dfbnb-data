#!/usr/bin/env python3
r"""
esm_brahmin_milking_extract.py - how brahmin milking works, straight out of SeventySix.esm.

Writes tsv/MILKING_Export_<Month>_<Year>.tsv (or tsv/pts/MILKING_Export_PTS_<date>.tsv
with --pts). build_meat_guide_docs.py reads the newest one for the Brahmin page.

Why: brahmin are not containers and milk is on no death list. The race ability
abBrahminRaceEffect [MGEF:003F2B91] runs Creatures:BrahminRaceMilkingScript, and the
script's properties on that record hold everything: how much milk a small / large
milking gives, which curve tables hold the chance (read by the milker's Charisma) and
how long before the brahmin can be milked again (seconds). The script body itself is
server-side, so only these values can be read, not how the server rolls them.
BrahminMilkingPerk [PERK:003F2B93] decides which brahmin show the Milk prompt: alive,
BrahminRace, and without the BrahminMilkingDisabled keyword.

Columns: Property  Type  Value  Ref_FormID  Ref_EDID

Usage (after a patch):
  python tools\esm_brahmin_milking_extract.py [--pts] [--data <game Data folder>]
"""
import argparse, os, struct, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import esm_reader as R  # noqa: E402

EFFECT = "abBrahminRaceEffect"
SCRIPT = "Creatures:BrahminRaceMilkingScript"


def script_props(vmad, script):
    """[(name, type, value)] of one script in a VMAD (object / int / float / bool only)."""
    p = 0

    def u16():
        nonlocal p
        v = struct.unpack_from("<H", vmad, p)[0]
        p += 2
        return v

    def s():
        nonlocal p
        n = u16()
        v = vmad[p:p + n].decode("latin1")
        p += n
        return v

    _ver, fmt = u16(), u16()
    for _ in range(u16()):
        name = s()
        p += 1                      # script flags
        props = []
        for _ in range(u16()):
            pn = s()
            t = vmad[p]
            p += 2                  # type + status
            if t == 1:
                props.append((pn, "obj", struct.unpack_from("<I", vmad, p + (4 if fmt == 2 else 0))[0]))
                p += 8
            elif t == 3:
                props.append((pn, "int", struct.unpack_from("<i", vmad, p)[0]))
                p += 4
            elif t == 4:
                props.append((pn, "float", struct.unpack_from("<f", vmad, p)[0]))
                p += 4
            elif t == 5:
                props.append((pn, "bool", vmad[p]))
                p += 1
            else:
                raise SystemExit("unhandled property type %d on %s.%s" % (t, name, pn))
        if name == script:
            return props
    return []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--data")
    a = ap.parse_args()
    data = a.data or (R.PTS_DATA if a.pts else R.LIVE_DATA)
    esm = R.Esm(data, {"MGEF"}, want_index=True)
    fid = next((f for f, v in esm.index.items() if v[0] == "MGEF" and v[1] == EFFECT), None)
    if fid is None:
        raise SystemExit("%s not found - milking has changed, check the ESM" % EFFECT)
    props = script_props(esm.get(fid).first("VMAD"), SCRIPT)
    if not props:
        raise SystemExit("%s is no longer on %s" % (SCRIPT, EFFECT))
    rows = ["Property\tType\tValue\tRef_FormID\tRef_EDID"]
    for name, typ, val in sorted(props):
        if typ == "obj":
            rows.append("%s\tobj\t\t%08X\t%s" % (name, val, (esm.index.get(val) or ("", ""))[1]))
        else:
            rows.append("%s\t%s\t%g\t\t" % (name, typ, val))
    ch = "PTS" if a.pts else "LIVE"
    out = os.path.join(R.REPO, "tsv", *(["pts"] if a.pts else []), R.out_name("MILKING_Export", ch))
    R.write_tsv(out, rows)
    R.append_ledger(ch, out)
    print("[milking] %d properties -> %s" % (len(props), os.path.relpath(out, R.REPO)))


if __name__ == "__main__":
    main()
