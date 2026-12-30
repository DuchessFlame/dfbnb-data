#!/usr/bin/env python3
"""
hideout_cell_map.py - Hideout maps on Mappalachia's own top-down pictures
(img/cell/<cell>.jpg, there since its 1 Dec 2026 update). Used by
render_hideout_cache_maps.py and render_hideout_point_maps.py.

Same placing as render_spawn_maps' interior maps:
  px = (x - centerX) / maxRange * S + S/2 ,  py = S/2 - (y - centerY) / maxRange * S
(then turned to match LAYOUT, below).
Centre and range come from Mappalachia.db (Space). House style: render_spawn_maps
dots / labels / legend + map_watermark.
"""
import csv, os, sqlite3
from PIL import Image, ImageDraw
import map_style
import map_watermark
import render_spawn_maps as rsm

Image.MAX_IMAGE_PIXELS = None
# How each Hideout is walked (Duchess, 29 Dec 2026), by cell. Read from the game files:
#   start  where you load in (the load elevator)
#   turn   the picture is turned so START is at the bottom and you run up the map
#   look   a landmark for anyone who gets lost: (place, label, key line, shape)
#   base   height of Floor 1; every floor is FLOOR_H higher. Steps or a landing part-way
#          up count as the floor below. Vault 63's Floor 1 is the sunken garden with the
#          church (Duchess, 30 Dec 2026), so you load in on Floor 2.
# A Hideout that isn't listed is drawn the old way: north up, no floors, no START.
LAYOUT = {
    0x008AF3FE: {"start": (1792.0, -2688.0, 2304.0), "turn": 180, "base": 1536,
                 "look": ((128.0, -6912.0, 1792.0), "Church", "Church ({floor}): look for it if you get lost", "cross")},    # Vault 63 Immortality Sector
    0x0079B89D: {"start": (-2688.0, 14208.0, 3840.0), "turn": 180, "base": 2816},   # Forever Farm
}
FLOOR_H, FLOOR_SLACK = 512, 40
# What each floor is called where the lowest isn't Floor 1 (Duchess, 30 Dec 2026: Forever
# Farm is Basement, Floor 1, 2, 3). build_hideouts_json.py reads the same file, so maps and pages agree.
with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "hideouts", "floor_names.tsv"), encoding="utf-8") as _fh:
    FLOOR_NAMES = {(int(r["cell"], 16), int(r["floor"])): r["name"] for r in csv.DictReader(_fh, delimiter="\t")}
LIME, WHITE = (166, 226, 46), (255, 255, 255)
AMBER, BLUE, RED, CYAN, PURPLE = rsm.DOT_FILL, (120, 200, 255), (230, 80, 70), (90, 235, 255), (200, 130, 255)
CLOSE_W, CLOSE_H, CLOSE_OUT = 1040, 650, 1600      # close-up: source pixels, output width


def _main_run(v, gap=6):
    runs = [[v[0]]]
    for x in v[1:]:
        runs[-1].append(x) if x - runs[-1][-1] <= gap else runs.append([x])
    return max(runs, key=len)


def floor_no(cell, z):
    """1, 2, 3 ... ; 0 = below Floor 1 ; None = this Hideout's floors aren't known."""
    lay = LAYOUT.get(cell)
    return None if not lay else max(0, int((z + FLOOR_SLACK - lay["base"]) // FLOOR_H) + 1)


def floor_name(cell, z):
    n = floor_no(cell, z)
    return "" if n is None else FLOOR_NAMES.get((cell, n)) or (f"Floor {n}" if n else "Below Floor 1")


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
        self.cell, self.lay = cell_formid, LAYOUT.get(cell_formid)
        self.spun = bool(self.lay and self.lay["turn"] == 180)
        if self.spun:
            self.img = self.img.transpose(Image.ROTATE_180)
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
        x, y = (p[0] - self.cx) / self.rng * self.S + self.S / 2, self.S / 2 - (p[1] - self.cy) / self.rng * self.S
        return (self.S - x, self.S - y) if self.spun else (x, y)

    def inside(self, p):
        x, y = self.px(p)
        return self.box[0] - 60 <= x <= self.box[2] + 60 and self.box[1] - 60 <= y <= self.box[3] + 60

    def mark(self, p, colour, shape="circle", text=""):
        """A mark with its floor: "3 - Floor 2", or just "Floor 2" / "3"."""
        return {"p": p, "colour": colour, "shape": shape, "label": " - ".join(t for t in (text, floor_name(self.cell, p[2])) if t)}

    def _always(self, at=None):
        """[(mark, key line)] every map of this Hideout has: where you load in and its
        landmark. On a close-up (at) only the ones inside the picture."""
        if not self.lay:
            return []
        s, out = self.lay["start"], []
        out.append(({"p": s, "label": "START", "colour": LIME, "shape": "triangle"},
                (f"You load in here ({floor_name(self.cell, s[2])})", None, LIME, "triangle")))
        if self.lay.get("look"):
            p, label, key, shape = self.lay["look"]
            fl = floor_name(self.cell, p[2]); key = key.replace("{floor}", fl[:1].lower() + fl[1:] if fl.startswith("Below") else fl)
            out.append(({"p": p, "label": label, "colour": LIME, "shape": shape}, (key, None, LIME, shape)))
        if at is not None:
            x0, y0 = self._corner(at)
            out = [o for o in out for q in [self.px(o[0]["p"])] if x0 + 40 < q[0] < x0 + CLOSE_W - 40 and y0 + 40 < q[1] < y0 + CLOSE_H - 40]
        return out

    def _corner(self, at):
        cx, cy = self.px(at)
        return int(min(max(cx - CLOSE_W / 2, 0), self.S - CLOSE_W)), int(min(max(cy - CLOSE_H / 2, 0), self.S - CLOSE_H))

    def _finish(self, im, title, legend, marks, dot, path, tint=False):
        """A mark's "num" is written inside it. tint = each label in its mark's colour, for
        crowded maps (Boss Spots)."""
        """marks: [{px, py, label, colour, shape}] in im's own pixels."""
        band = map_style.legend_size(im.width, title, legend)[1] + 2 * map_style.margin(im.width)
        out = Image.new("RGB", (im.width, im.height + band), (0, 0, 0)); out.paste(im, (0, band))
        d = ImageDraw.Draw(out)
        was, rsm.DOT_D = rsm.DOT_D, dot
        f = rsm._font(int(dot * (1.05 if tint else 1.25)))
        if tint:                                            # overlapping marks: just enough apart to see both
            for _ in range(30):
                for i, a in enumerate(marks):
                    for b in marks[i + 1:]:
                        dx, dy = b["px"] - a["px"], b["py"] - a["py"]; gap = (dx * dx + dy * dy) ** 0.5 or 1.0
                        if gap < dot * 1.15:
                            k = (dot * 1.15 - gap) / 2 / gap
                            a["px"] -= dx * k; a["py"] -= dy * k; b["px"] += dx * k; b["py"] += dy * k
            marks = sorted(marks, key=lambda m: bool(m.get("num")))       # numbered ones on top
        for m in marks:
            m["py"] += band; m["n"] = m["label"]
            rsm.draw_dot(d, m["px"], m["py"], fill=m["colour"], shape=m.get("shape", "circle"))
            if m.get("num"):
                d.text((m["px"], m["py"]), str(m["num"]), font=rsm._font(int(dot * 0.85)), fill=(15, 15, 15), anchor="mm")
        rsm.place_labels(d, marks, f, gap=dot * 0.6 + 8)
        for m in marks:
            if m["label"]:
                x, y = m["label_xy"]; w = d.textlength(m["label"], font=f)
                if x + w > out.width - 12:
                    x = m["px"] - dot * 0.6 - 8 - w
                rsm.draw_outlined_text(d, (x, y), m["label"], f, w=5, **({"fill": m["colour"]} if tint else {}))
        rsm.draw_legend(out, title, legend)
        rsm.DOT_D = was
        out = map_watermark.apply(out, corner="bottom-left")
        out.convert("RGB").save(path, "JPEG", quality=88, optimize=True)
        print(f"[hideout-map] {os.path.basename(path)}  {out.size}")

    def full(self, title, legend, marks, path, crowded=False):
        """The whole Hideout. marks: [{p, label, colour, shape}]"""
        st = self._always()
        marks, legend = list(marks) + [o[0] for o in st], list(legend) + [o[1] for o in st]
        pts = [self.px(m["p"]) for m in marks]
        pad = 60
        x0 = max(0, min([self.box[0]] + [p[0] for p in pts]) - pad); y0 = max(0, min([self.box[1]] + [p[1] for p in pts]) - pad)
        x1 = min(self.S, max([self.box[2]] + [p[0] for p in pts]) + pad); y1 = min(self.S, max([self.box[3]] + [p[1] for p in pts]) + pad)
        im = self.img.crop(tuple(int(v) for v in (x0, y0, x1, y1)))
        self._finish(im, title, legend, [dict(m, px=p[0] - int(x0), py=p[1] - int(y0)) for m, p in zip(marks, pts)],
                     max(66, int(im.width * 0.0205)) if crowded else 92, path, tint=crowded)

    def close(self, title, legend, at, marks, path):
        """Close-up around one spot (about 55 m across); marks outside it are left off."""
        st = self._always(at)
        marks, legend = list(marks) + [o[0] for o in st], list(legend) + [o[1] for o in st]
        x0, y0 = self._corner(at)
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
