#!/usr/bin/env python3
"""The team cards from the game's "Become a Public Team Leader" menu, straight from the game files.

Pictures for Data Mining > Public Teams: <slug>-card.avif (Kat, 27 Dec 2026).

  interface/overlay.swf                   PublicTeamsModalEntry: the card, one scene and one
                                          Vault Boy per team (frame labels Casual, DailyOps ...)
  interface/publicteamsassetlibrary.swf   the icon in the corner (IconPT_<label>)
  interface/translate_en.txt              $PT<label> name, $PTBonus<label> benefit
  interface/fonts_en.swf                  $MAIN_Font / $MAIN_Font_Bold (Roboto Condensed)

Teams Bethesda has cut still have their card in the file. A new team: add its label below.
Run on the PC (needs pycairo, Pillow):
  python src/render_public_team_cards.py --data "<Fallout 76 Playtest>/Data" --out "<06 Guide Images>"
"""
import argparse, os, struct, sys, zlib
import cairo
from PIL import Image

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "tools")]
import pex_reader as P          # noqa: E402
import render_swf_icon as R     # noqa: E402

LABELS = {"casual": "Casual", "daily-ops": "DailyOps", "events": "Event", "expeditions": "Expeditions",
          "exploration": "Exploration", "raids": "Raids", "hideouts": "Hideouts", "hideouts-marked": "HideoutsMarked",
          "building": "Workshop", "hunting": "Hunters", "roleplay": "Roleplay"}
SCALE = 2


class Card(R.SWF):
    """Draws the menu entry with its scene and Vault Boy on one team's frame."""
    def __init__(s, data):
        super().__init__(data)
        s.labels, s.pick, s.icon, s.icon_box, s.rects = {}, None, None, None, {}
        for code, p, ln in R.tags(s.b, s.start, len(s.b)):
            if code in (2, 22, 32, 83):
                b = R.Bits(s.b, p); sid = b.u16(); k = b.u(5)
                x0, x1, y0, y1 = [b.s_(k) for _ in range(4)]; s.rects[sid] = x0, y0, x1, y1
            if code == 39:
                fr, out = 1, {}
                for c, q, _ in R.tags(s.b, p + 4, p + ln):
                    if c == 1: fr += 1
                    elif c == 43: out[s.b[q:s.b.index(b"\0", q)].decode()] = fr
                s.labels[struct.unpack_from("<H", s.b, p)[0]] = out

    def _item(s, cr, it, n, cx, mask=False):
        name = it.get("name")
        if name in ("PTEntryBGArt_mc", "PTEntryVB_mc"):
            fr = s.labels[it["cid"]].get(s.pick)
            if fr is None: raise SystemExit("%s has no %s frame" % (name, s.pick))
            cr.save(); cr.transform(it["m"]); s.draw(cr, s.sprites[it["cid"]], fr, cx); cr.restore()
        elif name == "Icon_mc":                 # a stand-in: the game swaps in IconPT_<label>
            sid = next(iter(s.display(s.sprites[it["cid"]], 1).values()))["cid"]
            (x0, y0, x1, y1), m = s.rects[sid], it["m"]
            s.icon_box = m.x0 + m.xx * x0, m.y0 + m.yy * y0, m.xx * (x1 - x0), m.yy * (y1 - y0)
            lib, cid = s.icon
            r2 = cairo.RecordingSurface(cairo.CONTENT_COLOR_ALPHA, None)
            one = dict(cid=cid, m=cairo.Matrix(), cx=None, clip=0)
            lib._item(cairo.Context(r2), one, 1, [])
            (x, y, w, h), (bx, by, bw, bh) = r2.ink_extents(), s.icon_box
            k = min(bw / w, bh / h)
            cr.save(); cr.translate(bx + bw / 2, by + bh / 2); cr.scale(k, k); cr.translate(-(x + w / 2), -(y + h / 2))
            lib._item(cr, one, 1, []); cr.restore()
        elif it["cid"] in s.shapes or it["cid"] in s.sprites:
            super()._item(cr, it, 1, cx, mask)


class Font:
    """DefineFont3 outlines and widths."""
    def __init__(s, b, p):
        fl, nl = b[p + 2], b[p + 4]
        s.bold, s.name = bool(fl & 1), b[p + 5:p + 5 + nl].rstrip(b"\0").decode("latin1")
        q = p + 5 + nl; n = struct.unpack_from("<H", b, q)[0]; q += 2
        f = "<I" if fl & 8 else "<H"; z = struct.calcsize(f)
        off = [struct.unpack_from(f, b, q + z * i)[0] for i in range(n + 1)]
        codes = struct.unpack_from("<%dH" % n, b, q + off[n]); t = q + off[n] + 2 * n
        s.ascent, s.descent, s.lead = struct.unpack_from("<hhh", b, t) if fl & 0x80 else (19000, 4800, 0)
        adv = struct.unpack_from("<%dh" % n, b, t + 6) if fl & 0x80 else [10000] * n
        s.g = {chr(c): (q + off[i], adv[i]) for i, c in enumerate(codes)}; s.b = b

    def outline(s, cr, ch):
        r = R.Bits(s.b, s.g[ch][0]); nf, nl = r.u(4), r.u(4); x = y = 0
        while True:
            if r.u(1) == 0:
                f = r.u(5)
                if not f: break
                if f & 1: k = r.u(5); x, y = r.s_(k), r.s_(k); cr.move_to(x, y)
                if f & 2: r.u(nf)
                if f & 4: r.u(nf)
                if f & 8: r.u(nl)
            elif r.u(1):
                k = r.u(4) + 2
                if r.u(1): dx, dy = r.s_(k), r.s_(k)
                elif r.u(1): dx, dy = 0, r.s_(k)
                else: dx, dy = r.s_(k), 0
                x, y = x + dx, y + dy; cr.line_to(x, y)
            else:
                k = r.u(4) + 2; a = x + r.s_(k), y + r.s_(k); b = a[0] + r.s_(k), a[1] + r.s_(k)
                cr.curve_to(x + 2/3*(a[0]-x), y + 2/3*(a[1]-y), b[0] + 2/3*(a[0]-b[0]), b[1] + 2/3*(a[1]-b[1]), *b); x, y = b

    def width(s, t, size, gap=0): return sum(s.g[c][1] * size / 20480 + gap for c in t)

    def text(s, cr, t, x, y, size, col, gap=0, shadow=False):
        for dx, c in (((1.5, (0, 0, 0)), (0, col)) if shadow else ((0, col),)):
            px = x + dx
            for ch in t:
                cr.save(); cr.translate(px, y + dx); cr.scale(size / 20480, size / 20480); cr.new_path()
                s.outline(cr, ch); cr.set_source_rgb(*c); cr.fill(); cr.restore()
                px += s.g[ch][1] * size / 20480 + gap


def inflate(d): return b"FWS" + d[3:8] + (zlib.decompress(d[8:]) if d[:3] == b"CWS" else d[8:])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True); ap.add_argument("--out", required=True); ap.add_argument("only", nargs="*")
    a = ap.parse_args()
    ba = {n: P.Ba2(os.path.join(a.data, "SeventySix - %s.ba2" % n)) for n in ("Interface", "Interface_en", "Localization")}
    ov = Card(inflate(ba["Interface"].read("interface/overlay.swf")))
    lib = R.SWF(inflate(ba["Interface"].read("interface/publicteamsassetlibrary.swf")))
    fs = R.SWF(inflate(ba["Interface_en"].read("interface/fonts_en.swf")))
    fonts = [Font(fs.b, p) for c, p, _ in R.tags(fs.b, fs.start, len(fs.b)) if c == 75]
    reg = next(f for f in fonts if f.name == "Roboto Condensed" and not f.bold)
    bold = next(f for f in fonts if f.name.startswith("Roboto Condensed") and f.bold)
    words = {}
    for z in ba.values():
        if "interface/translate_en.txt" in z.files:
            for ln in z.read("interface/translate_en.txt").decode("utf-16").splitlines():
                k, tab, v = ln.partition("\t")
                if tab: words[k] = v.strip()
    entry = ov.sprites[ov.names["Overlay.PublicTeams.PublicTeamsModalEntry"]]
    icon_of = {v: k for k, v in LABELS.items()}
    for slug, label in LABELS.items():
        if a.only and slug not in a.only: continue
        ic = lib.names.get("IconPT_" + label) or (lib.names.get("IconPT_Hideouts") if label == "HideoutsMarked" else None)
        if ic is None: raise SystemExit("no icon for %s (have %s)" % (label, sorted(lib.names)))
        ov.pick, ov.icon = label, (lib, ic)
        W, H = 330, 340                                    # px, with room round the card
        im = cairo.ImageSurface(cairo.FORMAT_ARGB32, W * SCALE, H * SCALE); cr = cairo.Context(im)
        cr.scale(SCALE, SCALE); cr.translate(12, 12); cr.set_antialias(cairo.ANTIALIAS_BEST)
        cr.save(); cr.scale(.05, .05); ov.draw(cr, entry, 1, []); cr.restore()
        up = lambda f, z: f.ascent * z / 20480             # noqa: E731
        bold.text(cr, words["$PT" + label].upper(), 7.55, 4.85 + up(bold, 22), 22, (1, 1, 1), .5, shadow=True)
        t = words["$PTBenefit"]
        reg.text(cr, t, 151.3 - reg.width(t, 16) / 2, 224.4 + up(reg, 16), 16, (.8, .8, .8))
        lines = [""]
        for w in words["$PTBonus" + label].upper().split():
            n = (lines[-1] + " " + w).strip()
            if bold.width(n, 20) > 246 and lines[-1]: lines.append(w)
            else: lines[-1] = n
        for i, t in enumerate(lines):
            bold.text(cr, t, 151 - bold.width(t, 20) / 2, 244.3 + up(bold, 20) + i * (bold.ascent + bold.descent) * 20 / 20480, 20, (1, 1, 1))
        im.flush()
        pic = Image.frombuffer("RGBA", im.get_width() and (im.get_width(), im.get_height()), bytes(im.get_data()), "raw", "BGRa", im.get_stride(), 1).convert("RGBA")
        pic = pic.crop(pic.getbbox()); fn = os.path.join(a.out, slug + "-card.avif")
        pic.save(fn, quality=70); print(slug, pic.size, os.path.getsize(fn))


if __name__ == "__main__":
    main()
