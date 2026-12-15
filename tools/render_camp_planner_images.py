#!/usr/bin/env python3
r"""
render_camp_planner_images.py - the pictures for the DF CAMP Build Planner, made straight
from the Fallout 76 game files (15 Dec 2026).

For every object a Build Menu recipe places (dist/camp_planner/items_*.json) it loads the
item's game model once and saves six small AVIF pictures:

  <key>_tile.avif      menu tile: the item at an angle (fitted, up to 160 px)
  <key>_top.avif       floor plan: straight down, 2 game units per pixel, north up
  <key>_iso45 / _iso135 / _iso225 / _iso315.avif
                       isometric view (Sims style), 30 degrees down, 2 units per pixel,
                       one per camera turn - made now so the isometric view needs no second run

<key> is the model + material swap, so the 100 Wooden Foundation looks that share a mesh
but not a swap get their own pictures, while items that look the same share one set.
manifest.json says which key each FormID uses and where each picture sits:
  top: rect = [min x, min y, max x, max y] in game units around the object's origin
  iso: anchor = the pixel where the object's origin lands, so pictures line up on the grid

It picks up where it left off: pictures already made for the same key are skipped, so a
patch only renders new or changed items. Bump VERSION to redo everything.

Read-only on the game folder. Uses src/render_game_model.py (NIF / BGSM / BA2 / renderer).

Usage (Workhorse; needs numpy, pillow, numba):
  python tools\render_camp_planner_images.py --out "D:\GitHub\dfbnb-build-planner-images"
  options: --data <Fallout76\Data>  --limit 20  --only 00011A54,004941E6  --minutes 60
           --redo keys.json   re-draw these picture keys even though they exist (a JSON list;
                              the file is rewritten with what is left, so it can run in chunks)
"""
import argparse, datetime, hashlib, io, json, math, os, struct, sys, time, urllib.request, zlib
import numpy as np
from PIL import Image

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(REPO, "src"))
sys.path.insert(0, HERE)
import render_game_model as G   # noqa: E402
from esm_reader import Esm      # noqa: E402

VERSION = 1
LIVE_DATA = r"D:\steamlibrary\steamapps\common\Fallout76\Data"
DIST_URL = "https://raw.githubusercontent.com/DuchessFlame/dfbnb-data/main/dist/camp_planner/"
OBJ_SIGS = ["STAT", "MSTT", "ACTI", "FURN", "CONT", "DOOR", "TERM", "FLOR", "SCOL", "LIGH", "MISC"]
UPP = 2.0                     # game units per pixel for the floor plan + isometric pictures
TOP = (0.0, 90.0)             # yaw, pitch: straight down, north up
ISO_PITCH = 30.0
ISO_YAWS = (45, 135, 225, 315)
TILE = (30.0, 25.0, 160)      # yaw, pitch, size
MAX_PX = 1024                 # biggest side of a floor plan / iso picture (huge shelters get coarser)
TEX_MAX = 512                 # textures are shrunk to this before use: the pictures are small
QUALITY = 60


# ------------------------------------------------------------------ inputs
def planner_items():
    """FormIDs of every object the planner lists (local dist, else GitHub)."""
    local = os.path.join(REPO, "dist", "camp_planner")

    def get(name):
        p = os.path.join(local, name)
        if os.path.exists(p):
            return json.load(open(p, encoding="utf-8"))
        with urllib.request.urlopen(DIST_URL + name, timeout=60) as r:
            return json.load(r)
    menu = get("menu.json")
    ids = {}
    for c in menu["categories"]:
        for it in get(c["file"])["items"]:
            ids[it["id"]] = it.get("name") or ""
    return ids


# ------------------------------------------------------------------ pack-ins (15 Dec 2026)
# A PKIN (Collectron stations, ally camp objects, gates, defensive walls, shelter
# entrances, crop plants) is not one model: its CNAM names a hidden interior CELL that
# holds several placed objects. Its picture is every object in that cell, each at its
# own place, turn and size. A FLST recipe (Corn, Tato, Radio...) is drawn as its first
# entry. PACKINS[fid] = [(model, swaps, 4x4 matrix), ...]; the model key is "PKIN:<fid>".
PACKINS = {}
SKIP_IN_PACKIN = ("marker", "editor", "collision", "trigger", "navcut")


def _ref_matrix(pos, rot, scale):
    """Placed reference -> 4x4. Angles are radians, clockwise seen down each axis
    (Bethesda), applied X then Y then Z."""
    rx, ry, rz = (-a for a in rot)
    cx, sx, cy, sy, cz, sz = math.cos(rx), math.sin(rx), math.cos(ry), math.sin(ry), math.cos(rz), math.sin(rz)
    Rx = np.array([[1, 0, 0], [0, cx, -sx], [0, sx, cx]])
    Ry = np.array([[cy, 0, sy], [0, 1, 0], [-sy, 0, cy]])
    Rz = np.array([[cz, -sz, 0], [sz, cz, 0], [0, 0, 1]])
    M = np.eye(4); M[:3, :3] = (Rz @ Ry @ Rx) * scale; M[:3, 3] = pos
    return M


def cell_refs(esm_path, cells):
    """{cell fid: [(base fid, pos, rot, scale, swap fid)]} for the wanted interior cells,
    read straight from the ESM (only those cells' groups are opened)."""
    out = {c: [] for c in cells}
    with open(esm_path, "rb") as f:
        size = os.path.getsize(esm_path)

        def refs(end, cell):
            while f.tell() < end:
                hdr = f.read(24)
                ds = struct.unpack("<I", hdr[4:8])[0]
                if hdr[:4] == b"GRUP":
                    refs(f.tell() + ds - 24, cell)
                    continue
                flags = struct.unpack("<I", hdr[8:12])[0]
                data = f.read(ds)
                if hdr[:4] != b"REFR" or flags & 0x800:        # initially disabled
                    continue
                if flags & 0x40000:
                    data = zlib.decompress(data[4:])
                base, pos, rot, sc, sw, p = None, (0, 0, 0), (0, 0, 0), 1.0, 0, 0
                while p + 6 <= len(data):
                    k = data[p:p + 4]; ln = struct.unpack_from("<H", data, p + 4)[0]; v = data[p + 6:p + 6 + ln]
                    if k == b"NAME":
                        base = struct.unpack("<I", v[:4])[0]
                    elif k == b"DATA" and ln >= 24:
                        vals = struct.unpack("<6f", v[:24]); pos, rot = vals[:3], vals[3:]
                    elif k == b"XSCL":
                        sc = struct.unpack("<f", v[:4])[0]
                    elif k == b"XMSP":
                        sw = struct.unpack("<I", v[:4])[0]
                    p += 6 + ln
                if base:
                    out[cell].append((base, pos, rot, sc, sw))

        def walk(end, in_cell_top):
            while f.tell() < end:
                hdr = f.read(24)
                ds = struct.unpack("<I", hdr[4:8])[0]
                if hdr[:4] != b"GRUP":
                    f.seek(ds, 1)
                    continue
                label, gtype = hdr[8:12], struct.unpack("<i", hdr[12:16])[0]
                if gtype == 0:
                    if label == b"CELL":
                        walk(f.tell() + ds - 24, True)
                    else:
                        f.seek(ds - 24, 1)
                elif gtype == 6:
                    cf = struct.unpack("<I", label)[0]
                    if cf in out:
                        refs(f.tell() + ds - 24, cf)
                    else:
                        f.seek(ds - 24, 1)
                elif in_cell_top and gtype in (2, 3):
                    walk(f.tell() + ds - 24, True)
                else:
                    f.seek(ds - 24, 1)

        f.seek(24 + struct.unpack("<I", f.read(8)[4:8])[0])   # skip the TES4 header
        walk(size, False)
    return out


def esm_models(data, fids):
    """FormID -> (model path, material swap {original: replacement}) from one ESM pass.
    Pack-ins get the key "PKIN:<fid>" and their pieces go in PACKINS."""
    e = Esm(data, OBJ_SIGS + ["MSWP", "PKIN", "FLST", "NPC_", "ARMO", "ARMA"], want_index=False)
    swaps = {}
    for r in e.records["MSWP"]:
        out, cur = {}, None
        for k, v in r.subs:
            if k == "BNAM":
                cur = v.rstrip(b"\0").decode("latin1")
            elif k == "SNAM" and cur is not None:
                out[G._matkey(cur)] = v.rstrip(b"\0").decode("latin1")
                cur = None
        swaps[r.fid] = out
    want = {int(f, 16) for f in fids}
    found = {}
    for sig in OBJ_SIGS:
        for r in e.records[sig]:
            if r.fid not in want:
                continue
            modl = r.first("MODL")
            mods = r.first("MODS")
            if not modl:
                continue
            mf = int.from_bytes(mods[:4], "little") if mods and len(mods) >= 4 else 0
            found["%08X" % r.fid] = (modl.rstrip(b"\0").decode("latin1"), mf, swaps.get(mf, {}))

    # pack-ins, and form lists whose first entry is a pack-in or a model
    obj = {}
    for sig in OBJ_SIGS:
        for r in e.records[sig]:
            modl, mods = r.first("MODL"), r.first("MODS")
            if modl:
                mf = int.from_bytes(mods[:4], "little") if mods and len(mods) >= 4 else 0
                obj[r.fid] = (modl.rstrip(b"\0").decode("latin1"), mf, (r.edid or "").lower())
    pkin = {r.fid: r for r in e.records["PKIN"]}
    flst = {r.fid: [int.from_bytes(v[:4], "little") for k, v in r.subs if k == "LNAM"] for r in e.records["FLST"]}
    target = {}
    for f in fids:
        fid = int(f, 16)
        if f in found:
            continue
        if fid in flst and flst[fid]:
            first = flst[fid][0]
            if first in obj:
                m, mf, _ = obj[first]
                found[f] = (m, mf, swaps.get(mf, {}))
                continue
            fid = first
        if fid in pkin:
            cnam = pkin[fid].first("CNAM")
            if cnam:
                target[f] = (fid, int.from_bytes(cnam[:4], "little"))
    # turrets and spotlights are actors (NPC_): their look is the skin armour (WNAM ->
    # ARMO -> ARMA male model) for their race. "Dummy" FX skins are left out.
    npc = {r.fid: r for r in e.records["NPC_"]}
    armo = {r.fid: r for r in e.records["ARMO"]}
    arma = {r.fid: r for r in e.records["ARMA"]}
    u32 = lambda v: int.from_bytes(v[:4], "little")
    for f in fids:
        n = npc.get(int(f, 16))
        if f in found or not n:
            continue
        race = n.first("RNAM"); race = u32(race) if race else 0
        wnam = n.first("WNAM")
        a = armo.get(u32(wnam)) if wnam else None
        if not a:
            continue
        addons = [arma[u32(v)] for k, v in a.subs if k == "MODL" and u32(v) in arma]
        mine = [x for x in addons if x.first("RNAM") and u32(x.first("RNAM")) == race] or addons
        pieces = []
        for x in mine:
            m = x.first("MOD2")
            m = m.rstrip(b"\0").decode("latin1") if m else ""
            if m and "dummy" not in m.lower():
                pieces.append((m, {}, np.eye(4)))
        if pieces:
            PACKINS[int(f, 16)] = pieces
            found[f] = ("PKIN:" + f, 0, {})          # drawn like a pack-in: all its pieces

    if target:
        refs = cell_refs(os.path.join(data, "SeventySix.esm"), {c for _, c in target.values()})
        for f, (pfid, cell) in target.items():
            pieces = []
            for base, pos, rot, sc, sw in refs.get(cell, []):
                if base not in obj:
                    continue                                   # actors (Collectron robots), lights with no mesh
                m, mf, ed = obj[base]
                if any(w in ed or w in m.lower() for w in SKIP_IN_PACKIN):
                    continue
                sws = dict(swaps.get(mf, {})); sws.update(swaps.get(sw, {}))
                pieces.append((m, sws, _ref_matrix(pos, rot, sc)))
            if pieces:
                key = "PKIN:%08X" % pfid
                PACKINS[pfid] = pieces
                found[f] = (key, 0, {})
    return found


# ------------------------------------------------------------------ textures (shrunk + cached)
_tex = {}


def texture(ba2, path):
    if path in _tex:
        return _tex[path]
    arr = None
    d = ba2.read(path) if path else None
    if d:
        try:
            im = Image.open(io.BytesIO(d))
            im.load()
            im = im.convert("RGBA")
            im.thumbnail((TEX_MAX, TEX_MAX))
            arr = np.asarray(im, dtype=np.float32) / 255.0
        except Exception as ex:
            print(f"  [texture] could not decode {path}: {ex}")
    if len(_tex) > 400:
        _tex.clear()
    _tex[path] = arr
    return arr


def load_parts(ba2, model, swaps):
    if model.startswith("PKIN:"):                     # every piece of a pack-in, placed
        parts, tex = [], {}
        for m, sws, M in PACKINS.get(int(model[5:], 16), []):
            pp, tt = load_parts(ba2, m, sws)
            if not pp:
                continue
            for q in pp:
                q = dict(q)
                q["wpos"] = q["wpos"] @ M[:3, :3].T + M[:3, 3]
                n = q["wnrm"] @ M[:3, :3].T
                q["wnrm"] = n / np.maximum(np.linalg.norm(n, axis=1, keepdims=True), 1e-6)
                parts.append(q)
            tex.update(tt)
        return (parts or None), tex
    raw = ba2.read(model)
    if not raw:
        return None, None
    nif = G.Nif(raw)
    parts = G.collect(nif)
    tex = {}
    for q in parts:
        mat, kind, texset = nif.material(q["shader"])
        if mat and G._matkey(mat) in swaps:
            sw = swaps[G._matkey(mat)]
            mat = sw if sw.lower().startswith("materials") else "Materials\\" + sw
            kind = "effect" if mat.lower().endswith(".bgem") else kind
        q["kind"], q["material"] = kind or "lit", mat
        diffuse, minfo = G.material_textures(ba2, mat)
        q["cut"] = minfo.get("cut", 0.5)
        q["texture"] = diffuse or texset
        if q["texture"] and q["texture"] not in tex:
            tex[q["texture"]] = texture(ba2, q["texture"])
    tex = {k: v for k, v in tex.items() if v is not None}
    return parts, tex


# ------------------------------------------------------------------ fixed-scale render
def render_fixed(parts, textures, yaw, pitch, upp=UPP, ss=2, effects=True):
    """Like render_game_model.render, but at a set scale (game units per pixel) instead of
    fitted, and it says where the model's origin lands, so pictures line up on the grid."""
    cy, sy_ = math.cos(math.radians(yaw)), math.sin(math.radians(yaw))
    cp, sp = math.cos(math.radians(pitch)), math.sin(math.radians(pitch))
    Rz = np.array([[cy, -sy_, 0], [sy_, cy, 0], [0, 0, 1]])
    Rx = np.array([[1, 0, 0], [0, cp, -sp], [0, sp, cp]])
    V = Rx @ Rz
    solid = [q for q in parts if q["kind"] != "effect"] or parts
    allp = np.vstack([q["wpos"] for q in solid]) @ V.T
    lo, hi = allp.min(0), allp.max(0)
    span = max(hi[0] - lo[0], hi[2] - lo[2], 1.0)
    upp = max(upp, span / MAX_PX)
    k = ss / upp
    W = int(math.ceil((hi[0] - lo[0]) * k)) + 2 * ss
    H = int(math.ceil((hi[2] - lo[2]) * k)) + 2 * ss
    W += (-W) % ss
    H += (-H) % ss
    ox, oy = lo[0] * k - ss, hi[2] * k + ss
    light = np.array([-0.45, -0.6, 0.65]); light /= np.linalg.norm(light)
    zbuf = np.full((H, W), np.inf, np.float32)
    color = np.zeros((H, W, 4), np.float32)
    white = np.ones((4, 4, 4), np.float32)
    order = [q for q in parts if q["kind"] != "effect"] + ([q for q in parts if q["kind"] == "effect"] if effects else [])
    for q in order:
        p = q["wpos"] @ V.T
        sx = (p[:, 0] * k - ox).astype(np.float32)
        sy = (oy - p[:, 2] * k).astype(np.float32)
        sz = p[:, 1].astype(np.float32)
        n = q["wnrm"] @ V.T
        shade = (0.42 + 0.58 * np.clip(np.abs(n @ (V @ light)), 0, 1)).astype(np.float32)
        tex = textures.get(q.get("texture")) if q.get("texture") else None
        if tex is None:
            tex = white * np.array([0.7, 0.7, 0.7, 1], np.float32)
        mode = 1 if q["kind"] == "effect" else 0
        m = (q.get("material") or "").lower()
        op = 0.10 if "glass" in m else (0.18 if ("liquid" in m or "water" in m or "mixture" in m) else 0.30)
        if mode == 0:
            op = q.get("cut", 0.5)                      # the material's own alpha cut-off
        G._raster(sx, sy, sz, q["uv"].astype(np.float32), shade, q["tris"], tex.astype(np.float32),
                  zbuf, color, mode, np.float32(op), np.array([1, 1, 1], np.float32))
    img = Image.fromarray((np.clip(color, 0, 1) * 255).astype(np.uint8), "RGBA")
    img = img.resize((W // ss, H // ss), Image.LANCZOS)
    info = {"w": img.width, "h": img.height, "upp": round(upp, 4),
            "anchor": [round(-ox / ss, 2), round(oy / ss, 2)]}
    return img, info, (lo, hi)


# ------------------------------------------------------------------ main
def save(img, path):
    img.save(path, "AVIF", quality=QUALITY)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="the dfbnb-build-planner-images folder")
    ap.add_argument("--data", default=LIVE_DATA)
    ap.add_argument("--limit", type=int, default=0, help="stop after this many new picture sets")
    ap.add_argument("--only", default="", help="FormIDs, comma separated (testing)")
    ap.add_argument("--minutes", type=float, default=0, help="stop after this long (it picks up next run)")
    ap.add_argument("--redo", default="", help="JSON list of picture keys to re-draw (rewritten as it goes)")
    a = ap.parse_args()
    redo = set(json.load(open(a.redo, encoding="utf-8"))) if a.redo else set()
    os.makedirs(a.out, exist_ok=True)
    man_path = os.path.join(a.out, "manifest.json")
    man = {"version": VERSION, "items": {}, "images": {}}
    if os.path.exists(man_path):
        old = json.load(open(man_path, encoding="utf-8"))
        if old.get("version") == VERSION:
            man = old

    t0 = time.time()
    items = planner_items()
    if a.only:
        keep = {f.strip().upper() for f in a.only.split(",") if f.strip()}
        items = {k: v for k, v in items.items() if k in keep}
    print(f"[planner images] {len(items)} objects; reading the ESM ...", flush=True)
    models = esm_models(a.data, items)
    print(f"  {len(models)} have a model ({len(items) - len(models)} have none: groups, NPCs)", flush=True)
    ba2 = G.BA2Index(a.data)

    groups = {}
    for fid, (model, mswp, swaps) in models.items():
        key = hashlib.sha1(f"{VERSION}|{model.lower()}|{mswp:08X}".encode()).hexdigest()[:12]
        groups.setdefault(key, (model, swaps, []))[2].append(fid)
        man["items"][fid] = key
    names = ["tile", "top"] + [f"iso{y}" for y in ISO_YAWS]
    todo = [k for k in groups if k in redo or not (k in man["images"] and
            all(os.path.exists(os.path.join(a.out, f"{k}_{n}.avif")) for n in names))]
    if redo:
        todo.sort(key=lambda k: k not in redo)   # the re-draws first
    print(f"  {len(groups)} picture sets ({len(groups) - len(todo)} already made, {len(todo)} to make)", flush=True)

    done = fails = 0
    for i, key in enumerate(todo):
        if a.limit and done >= a.limit:
            break
        if a.minutes and time.time() - t0 > a.minutes * 60:
            print("  time's up - run again to carry on")
            break
        model, swaps, fids = groups[key]
        t = time.time()
        try:
            parts, tex = load_parts(ba2, model, swaps)
            if not parts:
                print(f"  [skip] {model}: not in the archives or no mesh")
                fails += 1
                continue
            tile = G.render(parts, tex, TILE[2] * 2, TILE[0], TILE[1], True, ss=2)
            tile = tile.crop(tile.getbbox() or (0, 0, tile.width, tile.height))
            tile.thumbnail((TILE[2], TILE[2]), Image.LANCZOS)
            save(tile, os.path.join(a.out, f"{key}_tile.avif"))
            entry = {"model": model, "tile": [tile.width, tile.height], "iso": {}}
            img, info, (lo, hi) = render_fixed(parts, tex, *TOP)
            save(img, os.path.join(a.out, f"{key}_top.avif"))
            # straight down: screen x = world x, screen up = world y
            entry["top"] = dict(info, rect=[round(float(lo[0]), 1), round(float(lo[2]), 1),
                                            round(float(hi[0]), 1), round(float(hi[2]), 1)])
            for yaw in ISO_YAWS:
                img, info, _ = render_fixed(parts, tex, yaw, ISO_PITCH)
                save(img, os.path.join(a.out, f"{key}_iso{yaw}.avif"))
                entry["iso"][str(yaw)] = info
            man["images"][key] = entry
            done += 1
            if key in redo:
                redo.discard(key)
                json.dump(sorted(redo), open(a.redo, "w", encoding="utf-8"))
        except Exception as ex:
            print(f"  [error] {model}: {ex}")
            fails += 1
            continue
        if done % 25 == 0 or i == len(todo) - 1:
            man["generatedAt"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
            json.dump(man, open(man_path, "w", encoding="utf-8"), separators=(",", ":"))
        left = len(todo) - i - 1
        print(f"  {done:5d} made  {left:5d} left  {time.time() - t:4.1f}s  {model}", flush=True)

    man["generatedAt"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    json.dump(man, open(man_path, "w", encoding="utf-8"), separators=(",", ":"))
    print(f"[planner images] made {done}, problems {fails}, {round((time.time() - t0) / 60, 1)} min -> {a.out}")


if __name__ == "__main__":
    main()
