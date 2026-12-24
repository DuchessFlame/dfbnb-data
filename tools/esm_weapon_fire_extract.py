#!/usr/bin/env python3
"""
esm_weapon_fire_extract.py - how fast each weapon really fires, plus launcher explosions,
for the Build Damage Calculator (Kat 25 Dec 2026).

The WEAP export leaves the flags and projectile count blank, and the time a bolt / lever /
pump takes is only in the animation files. This reads both straight from the game folder.

Writes tsv/WEAPX_Export_<Month>_<Year>.tsv (or tsv/pts/WEAPX_Export_PTS_<date>.tsv with --pts).
Columns: Signature FormID EDID Field Value
  WEAP  Speed / AnimSeconds   DNAM floats
        Automatic / Manual    DNAM flags 0x8000 / 0x400000 (bolt, lever, pump, revolver)
        Projectiles           RGW3, last byte
        ManualSeconds         fire + bolt-charge animation length (MANUAL_ANIMS below)
        Explosion             AMMO > PROJ > EXPL: damage type EDID : curve EDID, " | "-joined
  RACE  PowerAttack           ATKD damage multiplier of the power attacks

Usage:
  python tools/esm_weapon_fire_extract.py            (live game folder)
  python tools/esm_weapon_fire_extract.py --pts      (Playtest game folder -> tsv/pts/)
  python tools/esm_weapon_fire_extract.py --data "<...\\Data>"
"""
import argparse, collections, datetime, os, re, struct, sys, zlib

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import esm_reader as R  # noqa: E402

AUTO, MANUAL = 0x8000, 0x400000
_B = "meshes/actors/character/_1stperson/animations/"
# weapon -> its first-person animation folder. A manual weapon missing here is listed at the end of the run.
MANUAL_ANIMS = {"44": _B + "44pistol", "DLC04_Revolver": _B + "handmaderevolver",
                "SingleActionRevolver": _B + "singleactionrevolver", "HuntingRifle": _B + "huntingrifle",
                "PumpActionShotgun": _B + "pumpshotgun", "Crossbow": _B + "crossbow",
                "DLC03_LeverGun": "meshes/actors/dlc03/character/_1stperson/animations/leveraction"}
PARTS = ("wpnfiresinglesighted", "wpnboltchargesighted")


def ba2_index(path):
    with open(path, "rb") as f:
        _m, _v, _t, n, nto = struct.unpack("<4sI4sIQ", f.read(24))
        rec = [struct.unpack("<I4sIIQIII", f.read(36)) for _ in range(n)]
        f.seek(nto); b = f.read()
    out, p = {}, 0
    for r in rec:
        ln = struct.unpack_from("<H", b, p)[0]
        out[b[p + 2:p + 2 + ln].decode("utf8", "replace").replace("\\", "/").lower()] = (r[4], r[5], r[6]); p += 2 + ln
    return out


def hkx_seconds(b):
    """length of a Havok animation: type, duration, transform tracks, float tracks"""
    i = b.find(b"DATA") + 4
    for p in range(i, len(b) - 16, 4):
        t, d, nt, nf = struct.unpack_from("<IfII", b, p)
        if 1 <= t <= 5 and 0.05 < d < 20 and 10 < nt < 400 and nf < 200:
            return round(d, 4)
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--data", default=None)
    a = ap.parse_args()
    data = a.data or (R.PTS_DATA if a.pts else R.LIVE_DATA)
    if not os.path.isdir(data):  # Claude's Linux shell on Sally sees the game under ~/mnt
        alt = os.path.expanduser("~/mnt/" + ("Fallout 76 Playtest" if a.pts else "Fallout76") + "/Data")
        if os.path.isdir(alt): data = alt
    esm = R.Esm(data, ["WEAP", "AMMO", "PROJ", "EXPL"], want_index=True)
    u = lambda b, i: struct.unpack_from("<I", b, i)[0]
    recs = {s: {r.fid: r for r in esm.records[s]} for s in ("AMMO", "PROJ", "EXPL")}

    def links(b, sig):
        return [u(b, i) for i in range(len(b or b"") - 3) if u(b, i) in recs[sig]]

    def explosion(dnam):
        am = recs["AMMO"].get(u(dnam, 0))
        if not am: return ""
        for pj in links(am.first("DNAM"), "PROJ") + links(am.first("DATA"), "PROJ"):
            p = recs["PROJ"][pj]
            for ex in links(p.first("DATA"), "EXPL") + links(p.first("DNAM"), "EXPL"):
                x = recs["EXPL"][ex]; dm = x.first("DAMA"); d = x.first("DATA") or b""
                if dm and len(dm) % 12 == 0:
                    out = [(esm.edid_of(u(dm, i)), esm.edid_of(u(dm, i + 8))) for i in range(0, len(dm), 12)]
                else:
                    cv = [u(d, i) for i in range(len(d) - 3) if esm.sig_of(u(d, i)) == "CURV"]
                    out = [("Physical", esm.edid_of(cv[0]))] if cv else []
                out = [q for q in out if q[1]]
                if out: return " | ".join("%s:%s" % q for q in out)
        return ""

    anim_path = os.path.join(data, "SeventySix - Animations.ba2")
    anims = ba2_index(anim_path); fh = open(anim_path, "rb")

    def seconds(folder):
        t = []
        for part in PARTS:
            hit = anims.get(folder + "/" + part + ".hkx")
            if not hit: return None
            o, packed, size = hit; fh.seek(o); b = fh.read(packed or size)
            s = hkx_seconds(zlib.decompress(b) if packed else b)
            if s is None: return None
            t.append(s)
        return round(sum(t), 4)

    rows, unmapped = [], []
    for w in esm.records["WEAP"]:
        d = w.first("DNAM")
        if not d or len(d) < 124: continue
        add = lambda f, v: rows.append(["WEAP", "%08X" % w.fid, w.edid, f, v])
        fl = u(d, 60)
        add("Speed", "%.4f" % struct.unpack_from("<f", d, 4)[0])
        add("AnimSeconds", "%.4f" % struct.unpack_from("<f", d, 120)[0])
        if fl & AUTO: add("Automatic", 1)
        if fl & MANUAL: add("Manual", 1)
        np = w.first("RGW3")
        if np: add("Projectiles", np[-1])
        if w.edid in MANUAL_ANIMS:
            s = seconds(MANUAL_ANIMS[w.edid])
            if s: add("ManualSeconds", "%.4f" % s)
            else: unmapped.append(w.edid + " (animation not found)")
        ex = explosion(d)
        if ex: add("Explosion", ex)
    for fid, (sig, ed, *_r) in list(esm.index.items()):
        if sig != "RACE" or ed not in ("HumanRace", "PowerArmorRace"): continue
        r, mult = esm.get(fid), []
        cur = None
        for k, v in r.subs:
            if k == "ATKD": cur = struct.unpack_from("<f", v, 0)[0]
            elif k == "ATKE" and cur is not None and b"power" in v.lower(): mult.append(round(cur, 3))
        if mult: rows.append(["RACE", "%08X" % fid, ed, "PowerAttack", collections.Counter(mult).most_common(1)[0][0]])

    now = datetime.datetime.now()
    out = os.path.join(REPO, "tsv", "pts", "WEAPX_Export_PTS_%s.tsv" % now.strftime("%Y-%m-%d_%H%M")) if a.pts else \
        os.path.join(REPO, "tsv", "WEAPX_Export_%s_%d.tsv" % (now.strftime("%B"), now.year))
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        f.write("Signature\tFormID\tEDID\tField\tValue\n")
        for r in rows: f.write("\t".join(str(x) for x in r) + "\n")
    print("wrote %s: %d rows, %d weapons" % (os.path.relpath(out, REPO), len(rows), len(esm.records["WEAP"])))
    if unmapped: print("NEEDS A LOOK:", ", ".join(unmapped))


if __name__ == "__main__":
    main()
