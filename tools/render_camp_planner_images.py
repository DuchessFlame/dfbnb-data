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
"""
import argparse, datetime, hashlib, io, json, math, os, sys, time, urllib.request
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


def esm_models(data, fids):
    """FormID -> (model path, material swap {original: replacement}) from one ESM pass."""
    e = Esm(data, OBJ_SIGS + ["MSWP"], want_index=False)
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
        diffuse, _ = G.material_textures(ba2, mat)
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
    a = ap.parse_args()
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
    todo = [k for k in groups if not (k in man["images"] and
            all(os.path.exists(os.path.join(a.out, f"{k}_{n}.avif")) for n in names))]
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
