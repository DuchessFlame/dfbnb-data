#!/usr/bin/env python3
r"""
export_hud_colour_from_game.py - HUD / Pip-Boy colour settings, straight from the game files.

Feeds the DF HUD Colour Calculator (/df/calculators/hud-colour-calculator/).
Kat 29 Nov 2026.

What the game files hold (checked 29 Nov 2026, live 1.7.28.9 + PTS):
  Fallout76.exe           the settings behind the Display menu sliders and their defaults
                          iHUDColorR/G/B:Interface          whole numbers 0-255 (default 18, 255, 21)
                          fPipboyEffectColorR/G/B:Pipboy    0.0-1.0            (default 0.10, 1.00, 0.50)
                          fQuickBoyEffectColorR/G/B:Pipboy  0.0-1.0            (default 0.97, 0.95, 0.72)
                          (+ iHUDColorH/S/V/C, the hue / saturation / brightness / contrast
                          shift the HUD actually gets - worked out from R/G/B in code the exe
                          keeps protected, so only the RGB settings are exported)
  Interface.ba2           interface/mainmenu.swf  Option_Scrollbar: every settings slider runs
                          fMinValue 0 -> fMaxValue 1 and moves fStepSize 0.05 per arrow key /
                          d-pad press (mouse drag is free). MainMenu.RequestOptions lists which
                          sliders are on the Display page.
  Localization.ba2        interface/translate_en.txt  the slider names + the Pip-Boy tooltip.

Writes one row per slider (+ two meta rows for the slider range / step):
    tsv/HUDCOL_Export_<Month>_<Year>.tsv            (LIVE)
    tsv/pts/HUDCOL_Export_PTS_<yyyy-mm-dd_hhnn>.tsv (--pts)

Columns: Setting  Group  Channel  Label  LabelKey  IniName  IniSection  Scale  Default

Run on the PC with the game installed (plain Python, nothing to pip install):
    python tools/export_hud_colour_from_game.py          (LIVE)
    python tools/export_hud_colour_from_game.py --pts    (PTS)
"""
from __future__ import annotations

import argparse
import mmap
import os
import struct
import sys
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
from esm_reader import out_name, write_tsv, append_ledger, clean_cell  # noqa: E402

LIVE_GAME = r"D:\steamlibrary\steamapps\common\Fallout76"
PTS_GAME = r"D:\steamlibrary\steamapps\common\Fallout 76 Playtest"

# (group, channel, label key in translate_en.txt, ini setting as the exe names it, scale)
SLIDERS = [
    ("hud", "R", "$HUDColorR", "iHUDColorR:Interface", 255),
    ("hud", "G", "$HUDColorG", "iHUDColorG:Interface", 255),
    ("hud", "B", "$HUDColorB", "iHUDColorB:Interface", 255),
    ("pipboy", "R", "$PipboyColorR", "fPipboyEffectColorR:Pipboy", 1),
    ("pipboy", "G", "$PipboyColorG", "fPipboyEffectColorG:Pipboy", 1),
    ("pipboy", "B", "$PipboyColorB", "fPipboyEffectColorB:Pipboy", 1),
    ("quickboy", "R", "$QuickboyColorR", "fQuickBoyEffectColorR:Pipboy", 1),
    ("quickboy", "G", "$QuickboyColorG", "fQuickBoyEffectColorG:Pipboy", 1),
    ("quickboy", "B", "$QuickboyColorB", "fQuickBoyEffectColorB:Pipboy", 1),
    # Alternative Note View: the exe doesn't expose its settings by name, so no ini / default
    ("notetext", "R", "$EasyReadTextColorR", "", 1),
    ("notetext", "G", "$EasyReadTextColorG", "", 1),
    ("notetext", "B", "$EasyReadTextColorB", "", 1),
    ("notebg", "R", "$EasyReadBGColorR", "", 1),
    ("notebg", "G", "$EasyReadBGColorG", "", 1),
    ("notebg", "B", "$EasyReadBGColorB", "", 1),
]
EXTRA_LABELS = ["$PipboyColorSettingTooltip", "$HUD Opacity", "$UseLargeEasyReadText"]


# ── BA2 (GNRL) ─────────────────────────────────────────────────────────────
def ba2_file(path, want):
    with open(path, "rb") as f:
        magic, ver, typ, n, nto = struct.unpack("<4sI4sIQ", f.read(24))
        if ver in (2, 3):
            f.read(8 if ver == 2 else 12)
        recs = [struct.unpack("<I4sIIQIII", f.read(36)) for _ in range(n)]
        f.seek(nto)
        for r in recs:
            ln = struct.unpack("<H", f.read(2))[0]
            name = f.read(ln).decode("utf-8", "replace").replace("\\", "/").lower()
            if name == want:
                f.seek(r[4])
                return zlib.decompress(f.read(r[5])) if r[5] else f.read(r[6])
    raise SystemExit(f"{want} not found in {path}")


# ── exe: ini setting defaults ──────────────────────────────────────────────
class Exe:
    def __init__(self, path):
        self.f = open(path, "rb")
        self.m = mmap.mmap(self.f.fileno(), 0, access=mmap.ACCESS_READ)
        m = self.m
        pe = struct.unpack_from("<I", m, 0x3C)[0]
        nsec = struct.unpack_from("<H", m, pe + 6)[0]
        opt = struct.unpack_from("<H", m, pe + 20)[0]
        self.base = struct.unpack_from("<Q", m, pe + 24 + 24)[0]
        self.secs = []
        for i in range(nsec):
            name, vs, va, rs, ra = struct.unpack_from("<8sIIII", m, pe + 24 + opt + 40 * i)
            self.secs.append((name.rstrip(b"\0"), va, vs, ra, rs))

    def off2va(self, x):
        for _, va, vs, ra, rs in self.secs:
            if ra <= x < ra + rs:
                return self.base + va + (x - ra)
        return None

    def setting(self, name):
        """Raw 4 bytes of an ini setting's default. Setting objects are
        {vtable, value, name*}: find the name string, then the pointer to it."""
        m, b = self.m, name.encode() + b"\0"
        i = m.find(b)
        while i != -1 and m[i - 1] != 0:
            i = m.find(b, i + 1)
        if i < 0:
            return None
        ptr = struct.pack("<Q", self.off2va(i))
        for n, va, vs, ra, rs in self.secs:
            if n not in (b".data", b".rdata"):
                continue
            j = m.find(ptr, ra, ra + rs)
            if j != -1:
                return m[j - 16:j - 12]
        return None


# ── mainmenu.swf: Option_Scrollbar slot defaults ───────────────────────────
def _u30(b, i):
    r = s = 0
    while True:
        x = b[i]; i += 1; r |= (x & 0x7F) << s; s += 7
        if not x & 0x80 or s >= 35:
            return r, i


def slider_range(swf):
    if swf[:3] == b"CWS":
        swf = swf[:8] + zlib.decompress(swf[8:])
    nb = swf[8] >> 3
    p = 8 + ((5 + 4 * nb + 7) // 8) + 4
    abc = None
    while p < len(swf):
        tc = struct.unpack_from("<H", swf, p)[0]; p += 2
        t, ln = tc >> 6, tc & 63
        if ln == 63:
            ln = struct.unpack_from("<I", swf, p)[0]; p += 4
        if t == 82:
            abc = swf[p:p + ln]; break
        p += ln
    b, i = abc, 4
    while b[i]:
        i += 1
    i += 1 + 4
    u = lambda: _u30(b, i)
    n, i = _u30(b, i); ints = [0]
    for _ in range(max(n - 1, 0)):
        v, i = _u30(b, i); ints.append(v)
    n, i = _u30(b, i)
    for _ in range(max(n - 1, 0)):
        _, i = _u30(b, i)
    n, i = _u30(b, i); dbl = [0.0]
    for _ in range(max(n - 1, 0)):
        dbl.append(struct.unpack_from("<d", b, i)[0]); i += 8
    n, i = _u30(b, i); strs = [""]
    for _ in range(max(n - 1, 0)):
        ln, i = _u30(b, i); strs.append(b[i:i + ln].decode("utf-8", "replace")); i += ln
    n, i = _u30(b, i)
    for _ in range(max(n - 1, 0)):
        i += 1; _, i = _u30(b, i)
    n, i = _u30(b, i)
    for _ in range(max(n - 1, 0)):
        c, i = _u30(b, i)
        for _ in range(c):
            _, i = _u30(b, i)
    n, i = _u30(b, i); mn = ["*"]
    for _ in range(max(n - 1, 0)):
        k = b[i]; i += 1
        if k in (7, 0xD):
            _, i = _u30(b, i); s, i = _u30(b, i); mn.append(strs[s])
        elif k in (0xF, 0x10):
            s, i = _u30(b, i); mn.append(strs[s])
        elif k in (0x11, 0x12):
            mn.append("")
        elif k in (9, 0xE):
            s, i = _u30(b, i); _, i = _u30(b, i); mn.append(strs[s])
        elif k in (0x1B, 0x1C):
            _, i = _u30(b, i); mn.append("")
        elif k == 0x1D:
            _, i = _u30(b, i); c, i = _u30(b, i)
            for _ in range(c):
                _, i = _u30(b, i)
            mn.append("")
        else:
            raise SystemExit("mainmenu.swf: unknown multiname kind %x" % k)
    n, i = _u30(b, i)
    for _ in range(n):
        pc, i = _u30(b, i); _, i = _u30(b, i)
        for _ in range(pc):
            _, i = _u30(b, i)
        _, i = _u30(b, i); fl = b[i]; i += 1
        if fl & 8:
            c, i = _u30(b, i)
            for _ in range(c):
                _, i = _u30(b, i); i += 1
        if fl & 0x80:
            for _ in range(pc):
                _, i = _u30(b, i)
    n, i = _u30(b, i)
    for _ in range(n):
        _, i = _u30(b, i); c, i = _u30(b, i)
        for _ in range(c):
            _, i = _u30(b, i); _, i = _u30(b, i)
    slots = {}

    def traits(owner, i):
        c, i = _u30(b, i)
        for _ in range(c):
            nm, i = _u30(b, i); k = b[i]; i += 1; kind = k & 0xF
            if kind in (0, 6):
                _, i = _u30(b, i); _, i = _u30(b, i); vi, i = _u30(b, i)
                if vi:
                    vk = b[i]; i += 1
                    if vk == 6:
                        slots[(owner, mn[nm])] = dbl[vi]
                    elif vk == 3:
                        slots[(owner, mn[nm])] = ints[vi]
            elif kind in (1, 2, 3, 4, 5):
                _, i = _u30(b, i); _, i = _u30(b, i)
            if k & 0x40:
                mc, i = _u30(b, i)
                for _ in range(mc):
                    _, i = _u30(b, i)
        return i
    n, i = _u30(b, i)
    for _ in range(n):
        nm, i = _u30(b, i); _, i = _u30(b, i); fl = b[i]; i += 1
        if fl & 8:
            _, i = _u30(b, i)
        c, i = _u30(b, i)
        for _ in range(c):
            _, i = _u30(b, i)
        _, i = _u30(b, i)
        i = traits(mn[nm], i)
    sl = {k[1]: v for k, v in slots.items() if k[0] == "Option_Scrollbar"}
    return sl.get("fMinValue"), sl.get("fMaxValue"), sl.get("fStepSize"), \
        [s for s in strs if s in {x[2] for x in SLIDERS}]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--game", help="game folder (default: the live / PTS Steam folder)")
    ap.add_argument("--outdir")
    a = ap.parse_args()
    game = a.game or (PTS_GAME if a.pts else LIVE_GAME)
    data = os.path.join(game, "Data")

    exe = Exe(os.path.join(game, "Fallout76.exe"))
    swf = ba2_file(os.path.join(data, "SeventySix - Interface.ba2"), "interface/mainmenu.swf")
    lo, hi, step, menu_keys = slider_range(swf)
    if lo is None or hi is None or not step:
        raise SystemExit("mainmenu.swf: couldn't read the slider range / step - not writing")
    tr_raw = ba2_file(os.path.join(data, "SeventySix - Localization.ba2"), "interface/translate_en.txt")
    tr_txt = tr_raw.decode("utf-16") if tr_raw[:2] in (b"\xff\xfe", b"\xfe\xff") else tr_raw.decode("utf-8", "replace")
    tr = {}
    for line in tr_txt.splitlines():
        if "\t" in line:
            k, v = line.split("\t", 1)
            tr[k.strip()] = v.strip()

    lines = ["\t".join(["Setting", "Group", "Channel", "Label", "LabelKey", "IniName", "IniSection",
                        "Scale", "Default", "InMainMenu"])]
    lines.append("\t".join(["_slider", "", "", "", "", "", "", "", "%g|%g|%g" % (lo, hi, step), ""]))
    for k in EXTRA_LABELS:
        lines.append("\t".join(clean_cell(c) for c in ["_label", "", "", tr.get(k, ""), k, "", "", "", "", ""]))
    for grp, ch, key, ini, scale in SLIDERS:
        label = tr.get(key, "")
        if not label:
            print(f"[HUDCol] WARN {key} has no English text")
        dflt = ""
        if ini:
            raw = exe.setting(ini)
            if raw is None:
                print(f"[HUDCol] WARN {ini} not found in the exe")
            elif ini.startswith("i"):
                dflt = "%d" % struct.unpack("<i", raw)[0]
            else:
                dflt = "%.4f" % struct.unpack("<f", raw)[0]
        name, sec = (ini.split(":") + [""])[:2] if ini else ("", "")
        lines.append("\t".join(clean_cell(c) for c in [
            grp + ch, grp, ch, label, key, name, sec, str(scale), dflt,
            "1" if key in menu_keys else "0"]))

    channel = "PTS" if a.pts else "LIVE"
    outdir = a.outdir or (os.path.join(REPO, "tsv", "pts") if a.pts else os.path.join(REPO, "tsv"))
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, out_name("HUDCOL_Export", channel))
    write_tsv(path, lines)
    if not a.outdir:
        append_ledger(channel, path)
    print(f"[HUDCol] {len(SLIDERS)} sliders, range {lo:g}-{hi:g} step {step:g} -> {path}")


if __name__ == "__main__":
    main()
