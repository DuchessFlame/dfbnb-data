#!/usr/bin/env python3
r"""
map_style.py - THE house style for every DF/BnB map (Duchess, 3 Dec 2026).

Every map script draws its background, legend box, line-key box and logo badge
through this file, so every map looks the same whatever its size:

  * Background: Mappalachia's illustrated menu map (Appalachia_menu.jpg) - never the
    satellite APPALACHIA.jpg or the military map.
  * Sizes scale with the image WIDTH (U = width / 1000), so a 2600 px close-up and a
    4096 px full map carry the same-looking legend and logo, just bigger or smaller.
    "In between" sizes (Duchess 3 Dec 2026): legend title 30U, rows 22.5U; logo badge
    0.9 x the old 4096 badge, scaled by width.
  * Legend box top-left (moves top-right only if told to avoid points under it).
    Line keys (Walk / Fast travel, then run ...) go INSIDE the same box, under the rows.
  * Logo badge bottom-left (map_watermark.apply), same margin as the legend.

Do not hard-code font sizes, box sizes, margins or the background in a map script.
Change them here, once, for every map.
"""
from __future__ import annotations

import math
import os

from PIL import Image, ImageDraw, ImageFont

MAPPALACHIA = os.environ.get("MAPPALACHIA_DIR", r"D:\Mappalachia")
BACKGROUND = os.path.join(MAPPALACHIA, "img", "wrld", "Appalachia_menu.jpg")
FONT_PATH = os.path.join(MAPPALACHIA, "font", "futura_condensed_bold.otf")
FONT_FALLBACKS = [FONT_PATH, r"C:\Windows\Fonts\arialbd.ttf",
                  os.path.expanduser("~/mnt/Windows/Fonts/arialbd.ttf"),
                  "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"]

BOX_BG = (24, 24, 24)
BOX_BORDER = (255, 255, 255)
TEXT = (255, 255, 255)
TEXT_ROW = (230, 230, 230)
TEXT_SUB = (190, 190, 190)
OUTLINE = (20, 20, 20)

# ---- sizes, in U (1 U = image width / 1000) --------------------------------
MARGIN_U = 15          # legend and badge distance from the map edge
BORDER_U = 1.2         # box border
PAD_U = 12             # inside the box
TITLE_U = 30           # legend title font
ROW_U = 22.5           # legend row font
SUB_U = 16             # second line under a row
ROW_H_U = 30           # row height
SUB_H_U = 19           # extra height for a row with a second line
SWATCH_U = 14          # dot / square in the legend
KEY_LEN_U = 36         # line sample in the key
KEY_W_U = 2.2          # line sample width (dark outline is 2.2x this)
BADGE_FACTOR = 0.9     # logo badge = 0.9 x the old 4096 badge, scaled by width


def unit(img_or_w) -> float:
    w = img_or_w if isinstance(img_or_w, (int, float)) else img_or_w.width
    return w / 1000.0


def font(px):
    px = max(10, int(round(px)))
    for p in FONT_FALLBACKS:
        try:
            return ImageFont.truetype(p, px)
        except Exception:
            continue
    return ImageFont.load_default()


def margin(img_or_w) -> int:
    return int(round(MARGIN_U * unit(img_or_w)))


def badge_scale(w, h=None) -> float:
    """map_watermark's badge scale: width-based, same for every map."""
    return BADGE_FACTOR * w / 4096.0


def background(size=4096) -> Image.Image:
    """The house background at size x size (RGB)."""
    bg = Image.open(BACKGROUND).convert("RGB")
    if bg.size != (size, size):
        bg = bg.resize((size, size), Image.LANCZOS)
    return bg


def church_cross(d, cx, cy, r, fill, outline=OUTLINE, ow=2):
    """An upright church cross, r = half its height."""
    t, arm, bar = r * 0.2, r * 0.66, cy - r * 0.34
    d.polygon([(cx - t, cy - r), (cx + t, cy - r), (cx + t, bar - t), (cx + arm, bar - t), (cx + arm, bar + t),
               (cx + t, bar + t), (cx + t, cy + r), (cx - t, cy + r), (cx - t, bar + t), (cx - arm, bar + t),
               (cx - arm, bar - t), (cx - t, bar - t)], fill=fill, outline=outline, width=max(1, int(ow)))


def swatch(d, cx, cy, size, fill, shape="circle", outline=OUTLINE, ow=2):
    r = size / 2.0
    if shape == "square":
        r *= 0.9
        d.rectangle([cx - r, cy - r, cx + r, cy + r], fill=fill, outline=outline, width=ow)
        return
    if shape == "cross":
        church_cross(d, cx, cy, size * 0.62, fill, outline, ow); return
    if shape in ("triangle", "diamond", "star"):
        if shape == "triangle":
            r *= 1.2
            pts = [(cx, cy - r), (cx + r * 0.95, cy + r * 0.7), (cx - r * 0.95, cy + r * 0.7)]
        elif shape == "diamond":
            r *= 1.25
            pts = [(cx, cy - r), (cx + r * 0.8, cy), (cx, cy + r), (cx - r * 0.8, cy)]
        else:
            r *= 1.5
            pts = [(cx + (r if i % 2 == 0 else r * 0.45) * math.cos(-math.pi / 2 + i * math.pi / 5),
                    cy + (r if i % 2 == 0 else r * 0.45) * math.sin(-math.pi / 2 + i * math.pi / 5))
                   for i in range(10)]
        d.polygon(pts, fill=fill, outline=outline)
        d.line(pts + [pts[0]], fill=outline, width=ow, joint="curve")
        return
    d.ellipse([cx - r, cy - r, cx + r, cy + r], fill=fill, outline=outline, width=ow)


def _norm_rows(rows):
    out = []
    for r in rows or []:
        if isinstance(r, dict):
            out.append(dict(r))
            continue
        r = list(r)
        lbl = r[0]
        cnt = r[1] if len(r) > 1 else None
        col = r[2] if len(r) > 2 else (255, 191, 0)
        shp = r[3] if len(r) > 3 else "circle"
        out.append({"label": lbl, "count": cnt, "colour": col, "shape": shp})
    for r in out:
        c = r.get("count")
        r["text"] = r.get("text") or (f"{r['label']}  ({c:,})" if isinstance(c, int)
                                      else (f"{r['label']}  ({c})" if c not in (None, "") else r["label"]))
    return out


def legend(img, title, rows=(), keys=(), corner="top-left", avoid=(), scale=1.0):
    """Draw THE legend box on img (in place) and return (x0, y0, x1, y1).

    rows: [(label, count[, colour[, shape]])] or dicts {label, count, colour, shape,
          sub (second line), text (overrides label+count), swatch (callable d,cx,cy,size)}
    keys: [(label, "solid"|"dashed", colour)] - line samples, drawn in the same box.
    avoid: [(x, y)] points; the box moves to top-right if any would sit under it.
    scale: shrink the whole box on a map where the house size would cover markers
          (Duchess 19 Dec 2026, infestation map). Leave at 1.0 otherwise.
    """
    U = unit(img) * scale
    d = ImageDraw.Draw(img)
    f_t, f_r, f_s = font(TITLE_U * U), font(ROW_U * U), font(SUB_U * U)
    rows = _norm_rows(rows)
    pad, sw = PAD_U * U, SWATCH_U * U
    txt_x = pad + max(sw, KEY_LEN_U * U if keys else 0) + 10 * U
    widths = [d.textlength(title, font=f_t) + 2 * pad]
    for r in rows:
        widths.append(txt_x + d.textlength(r["text"], font=f_r) + pad)
        if r.get("sub"):
            widths.append(txt_x + d.textlength(r["sub"], font=f_s) + pad)
    for k in keys:
        widths.append(txt_x + d.textlength(k[0], font=f_r) + pad)
    bw = int(max(widths))
    title_h = TITLE_U * U * 1.15
    bh = pad + title_h + 6 * U
    for r in rows:
        bh += (ROW_H_U + (SUB_H_U if r.get("sub") else 0)) * U
    bh += len(keys) * ROW_H_U * U + pad * 0.7
    bh = int(bh)
    m = margin(img)
    x0 = m if corner == "top-left" else img.width - m - bw
    if corner == "top-left" and avoid and any(x0 - sw <= x <= x0 + bw + sw and y <= m + bh + sw for x, y in avoid):
        x0 = img.width - m - bw
    y0 = m
    d.rectangle([x0, y0, x0 + bw, y0 + bh], fill=BOX_BG, outline=BOX_BORDER,
                width=max(2, int(round(BORDER_U * U))))
    d.text((x0 + pad, y0 + pad * 0.55), title, font=f_t, fill=TEXT)
    y = y0 + pad + title_h + 6 * U
    rh = ROW_H_U * U
    for r in rows:
        cy = y + rh / 2
        cx = x0 + pad + max(sw, KEY_LEN_U * U if keys else 0) / 2
        if callable(r.get("swatch")):
            r["swatch"](d, cx, cy, sw)
        else:
            swatch(d, cx, cy, sw, r.get("colour", (255, 191, 0)), r.get("shape", "circle"),
                   ow=max(1, int(round(0.25 * U))))
        tb = d.textbbox((0, 0), r["text"], font=f_r)
        d.text((x0 + txt_x, cy - (tb[1] + tb[3]) / 2), r["text"], font=f_r, fill=TEXT_ROW)
        y += rh
        if r.get("sub"):
            d.text((x0 + txt_x, y - 2 * U), r["sub"], font=f_s, fill=TEXT_SUB)
            y += SUB_H_U * U
    for lbl, style, colour in keys:
        cy = y + rh / 2
        a, b = x0 + pad, x0 + pad + KEY_LEN_U * U
        key_line(d, (a, cy), (b, cy), colour, style, U)
        tb = d.textbbox((0, 0), lbl, font=f_r)
        d.text((x0 + txt_x, cy - (tb[1] + tb[3]) / 2), lbl, font=f_r, fill=TEXT_ROW)
        y += rh
    return (x0, y0, x0 + bw, y0 + bh)


def key_line(d, a, b, colour, style, U):
    w = max(2, int(round(KEY_W_U * U)))
    ow = max(4, int(round(KEY_W_U * 2.2 * U)))
    if style == "dashed":
        L = b[0] - a[0]
        dash, gap = L / 3.6, L / 3.6 * 0.3
        x = a[0]
        while x < b[0]:
            e = min(x + dash, b[0])
            d.line([(x, a[1]), (e, a[1])], fill=OUTLINE, width=ow)
            d.line([(x, a[1]), (e, a[1])], fill=colour, width=w)
            x = e + gap
    else:
        d.line([a, b], fill=OUTLINE, width=ow)
        d.line([a, b], fill=colour, width=w)


def legend_size(width, title, rows=(), keys=()):
    """(box_w, box_h) the legend would take on an image this wide - for scripts
    that leave a band above the map for it."""
    tmp = Image.new("RGB", (int(width), 4000))
    x0, y0, x1, y1 = legend(tmp, title, rows, keys)
    return x1 - x0, y1 - y0


def note_box(img, text, y0=None):
    """One line of text in a legend-style box, top-left (or at y0, e.g. under the
    legend). Returns the box."""
    U = unit(img)
    d = ImageDraw.Draw(img)
    f = font(ROW_U * U)
    pad = PAD_U * U
    m = margin(img)
    y0 = m if y0 is None else int(y0)
    bw = int(d.textlength(text, font=f) + 2 * pad)
    bh = int(ROW_H_U * U + pad * 1.2)
    d.rectangle([m, y0, m + bw, y0 + bh], fill=BOX_BG, outline=BOX_BORDER,
                width=max(2, int(round(BORDER_U * U))))
    tb = d.textbbox((0, 0), text, font=f)
    d.text((m + pad, y0 + bh / 2 - (tb[1] + tb[3]) / 2), text, font=f, fill=TEXT_ROW)
    return (m, y0, m + bw, y0 + bh)


def gap(img) -> int:
    """Space between two stacked boxes."""
    return int(round(6 * unit(img)))
