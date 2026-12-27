#!/usr/bin/env python3
"""
hideout_cell_map.py - Hideout maps on Mappalachia's own top-down pictures
(img/cell/<cell>.jpg, there since its 1 Dec 2026 update). Used by
render_hideout_cache_maps.py and render_hideout_point_maps.py.

Same placing as render_spawn_maps' interior maps:
  px = (x - centerX) / maxRange * S + S/2 ,  py = S/2 - (y - centerY) / maxRange * S
Centre and range come from Mappalachia.db (Space). House style: render_spawn_maps
dots / labels / legend + map_watermark.
"""
import os, sqlite3
from PIL import Image, ImageDraw
import map_style
import map_watermark
import render_spawn_maps as rsm

Image.MAX_IMAGE_PIXELS = None
AMBER, BLUE, RED, CYAN, PURPLE = rsm.DOT_FILL, (120, 200, 255), (230, 80, 70), (90, 235, 255), (200, 130, 255)
CLOSE_W, CLOSE_H, CLOSE_OUT = 1040, 650, 1600      # close-up: source pixels, output width


def _main_run(v, gap=6):
    runs = [[v[0]]]
    for x in v[1:]:
        runs[-1].append(x) if x - runs[-1][-1] <= gap else runs.append([x])
    return max(runs, key=len)


class CellMap:
    def __init__(self, cell_formid):
        db = os.path.join(rsm.MAPPALACHIA, "data", "Mappalachia.db")
        q = sqlite3.connect(f"file:{db}?mode=ro&immutable=1", uri=True)
        r = q.execute("select spaceEditorID, centerX, centerY, maxRange from Space where spaceFormID=?", (cell_formid,)).fetchone()
        q.close()
        if not r:
            raise SystemExit(f"[hideout-map] {cell_formid:08X} is not in Mappalachia.db - update Mappalachia first.")
        self.edid, self.cx, self.cy, self.rng = r
        self.img = Image.open(os.path.join(rsm.MAPPALACHIA, "img", "cell", self.edid + ".jpg")).convert("RGB")
        self.S = self.img.width
        g = self.img.convert("L").point(lambda v: 255 if v > 24 else 0)
        # ignore stray specks: a row / column counts once 1% of it is filled
        small = g.resize((512, 512), Image.BOX); px = small.load()
        cols = [x for x in range(512) if sum(px[x, y] > 60 for y in range(512)) > 5]
        rows_ = [y for y in range(512) if sum(px[x, y] > 60 for x in range(512)) > 5]
        # ... and only the main block counts, not a stray tile floating away from it
        cols, rows_ = _main_run(cols), _main_run(rows_)
        k = self.S / 512
        self.box = [cols[0] * k, rows_[0] * k, (cols[-1] + 1) * k, (rows_[-1] + 1) * k]

    def px(self, p):
        return ((p[0] - self.cx) / self.rng * self.S + self.S / 2, self.S / 2 - (p[1] - self.cy) / self.rng * self.S)

    def _finish(self, im, title, legend, marks, dot, path):
        """marks: [{px, py, label, colour, shape}] in im's own pixels."""
        band = map_style.legend_size(im.width, title, legend)[1] + 2 * map_style.margin(im.width)
        out = Image.new("RGB", (im.width, im.height + band), (0, 0, 0)); out.paste(im, (0, band))
        d = ImageDraw.Draw(out)
        was, rsm.DOT_D = rsm.DOT_D, dot
        f = rsm._font(int(dot * 1.25))
        for m in marks:
            m["py"] += band; m["n"] = m["label"]
            rsm.draw_dot(d, m["px"], m["py"], fill=m["colour"], shape=m.get("shape", "circle"))
        rsm.place_labels(d, marks, f, gap=dot * 0.6 + 8)
        for m in marks:
            if m["label"]:
                x, y = m["label_xy"]; w = d.textlength(m["label"], font=f)
                if x + w > out.width - 12:
                    x = m["px"] - dot * 0.6 - 8 - w
                rsm.draw_outlined_text(d, (x, y), m["label"], f, w=5)
        rsm.draw_legend(out, title, legend)
        rsm.DOT_D = was
        out = map_watermark.apply(out, corner="bottom-left")
        out.convert("RGB").save(path, "JPEG", quality=88, optimize=True)
        print(f"[hideout-map] {os.path.basename(path)}  {out.size}")

    def full(self, title, legend, marks, path):
        """The whole Hideout. marks: [{p, label, colour, shape}]"""
        pts = [self.px(m["p"]) for m in marks]
        pad = 60
        x0 = max(0, min([self.box[0]] + [p[0] for p in pts]) - pad); y0 = max(0, min([self.box[1]] + [p[1] for p in pts]) - pad)
        x1 = min(self.S, max([self.box[2]] + [p[0] for p in pts]) + pad); y1 = min(self.S, max([self.box[3]] + [p[1] for p in pts]) + pad)
        im = self.img.crop(tuple(int(v) for v in (x0, y0, x1, y1)))
        self._finish(im, title, legend, [dict(m, px=p[0] - int(x0), py=p[1] - int(y0)) for m, p in zip(marks, pts)], 92, path)

    def close(self, title, legend, at, marks, path):
        """Close-up around one spot (about 55 m across); marks outside it are left off."""
        cx, cy = self.px(at)
        x0 = int(min(max(cx - CLOSE_W / 2, 0), self.S - CLOSE_W)); y0 = int(min(max(cy - CLOSE_H / 2, 0), self.S - CLOSE_H))
        k = CLOSE_OUT / CLOSE_W
        im = self.img.crop((x0, y0, x0 + CLOSE_W, y0 + CLOSE_H)).resize((CLOSE_OUT, int(CLOSE_H * k)), Image.LANCZOS)
        inn = []
        for m in marks:
            p = self.px(m["p"]); x, y = (p[0] - x0) * k, (p[1] - y0) * k
            if 10 < x < im.width - 10 and 10 < y < im.height - 10:
                inn.append(dict(m, px=x, py=y))
        self._finish(im, title, legend, inn, 50, path)


def folders(root, name):
    """Guides and Stuff layout for one Hideout: (full maps, close-ups)."""
    a, b = os.path.join(root, name, "01 Full Maps (4096)"), os.path.join(root, name, "03 Region Tiles")
    os.makedirs(a, exist_ok=True); os.makedirs(b, exist_ok=True)
    return a, b
