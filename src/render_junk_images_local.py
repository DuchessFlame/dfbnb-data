#!/usr/bin/env python3
r"""
render_junk_images_local.py - one AVIF for every piece of junk in the game (23 Dec 2026).

The junk pool is a shared set of pictures any page can use, the same idea as
season_images/utility for S.C.O.R.E. and Legendary Modules:
    pictures   Guides and Stuff\.Junk_Images\<name>.avif  -> /wp-content/uploads/junk_images/
    which file belongs to which item   data/junk_images.json  {base, forms: {FormID: file}}

What counts as junk: every named MISC record that scraps into components, minus loose
weapon / armour mods, legendary mod boxes and developer leftovers. That covers junk,
scrap, bulk scrap, valuables, plushies and bones. Items with the same name but a
different look get <name>-2.avif, -3 ... (the one placed most in the world is <name>.avif).

Runs on Duchess's PC only (it reads the game's Data folder, nothing is written there).
Run it again after a patch that adds junk: only pictures that don't exist yet are made.

    pip install numpy pillow numba pillow-avif-plugin
    python src/render_junk_images_local.py --data "D:\steamlibrary\steamapps\common\Fallout76\Data" ^
           --out "C:\Users\Duche\OneDrive\Guides and Stuff\.Junk_Images"
    --only silver-locket,teddy-bear   redo just these      --all   redo everything
    --armo 0029997A=skiing-outfit-hat-clean   an outfit / hat as it lies on the ground

Uses render_game_model.py for the archives, meshes and textures. The drawing here adds the
game's second colour texture (_r, reflectance): metal keeps its colour there, so without it
gold, silver and steel come out black. Colour-encoded (sRGB) _r textures are converted first.
"""
import argparse, collections, csv, datetime, glob, json, math, mmap, os, re, struct, sys, zlib

import numpy as np
from PIL import Image
import pillow_avif  # noqa: F401
from numba import njit

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import render_game_model as G   # noqa: E402

REPO = os.path.dirname(HERE)
MAP = os.path.join(REPO, "data", "junk_images.json")
BASE = "/wp-content/uploads/junk_images/"
SRGB = (72, 75, 78, 99, 29, 91, 93)
DEV = re.compile(r"^(zzz|CUT|POST|DEL|DEPRECATED|test|debug|QA|Babylon|COMP_|PTS|OLD)|NONPLAYABLE|_Debug|DUPLICATE|TEST", re.I)
csv.field_size_limit(2 ** 31 - 1)
# The game's models don't share a front: most face one way, these don't. Picked by eye from
# all sides (Duchess, 23 Dec 2026: "why is the gnome backwards?"). {turn in degrees: files}.
# After a patch adds junk, LOOK at the new pictures and add any that show their back.
TURN = {n: y for y, names in {
    5: """bulk-acid waste-acid""",
    8: """bulk-oil waste-oil""",
    55: """royal-jelly""",
    65: """vtu-coffee-cup""",
    75: """sticky-tar unrefined-gunpowder""",
    78: """bulk-antiseptic waste-antiseptic""",
    80: """industrial-size-shortening""",
    85: """bulk-adhesive excess-adhesive""",
    88: """bulk-fertilizer raw-fertilizer""",
    100: """case-file detective-case-file charleston-herald sealed-charleston-herald late-edition-newspaper rolled-charleston-herald cigar-box""",
    118: """blasting-caps-box""",
    145: """preserved-cigarette-pack""",
    150: """eyebot-model pawn""",
    160: """bishop protectron-model robot-parts-model biometric-scanner""",
    195: """nuka-cola-bottle cystalline-scorched-head jarred-scorched-head mutated-scorched-head doll broken-doll broken-doll-2 broken-doll-3 heeheehee one-eared-souvenir-bear one-eyed-souvenir-bear knight king queen mr-gutsy-model
        mr-handy-model robot-parts-model-3""",
    208: """sealed-wonderglue wonderglue rook sentry-bot-model robot-parts-model-2 acetone-canister clean-globe globe
        blue-garden-gnome broken-garden-gnome red-garden-gnome mischievous-kobold clown smiling-clown bulk-nuclear-waste bulk-ultracite nuclear-waste capless-skull skull plastic-skull upper-skull skull-faceplate human-jaw
        doll-head clean-coffee-cup coffee-cup memor-eaze-coffee-cup souvenir-coffee-cup untarnished-coffee-pot
        jangles-the-moon-monkey lucys-toy toy-alien magnet-cow souvenir-magnet-cow nuka-cola-cup-and-straw nuka-cola-cup-pack nuka-cola-cup rat-poison rat-poison-empty trifold-american-flag undamaged-american-flag""",
    235: """new-river-red-ale-bottle souvenir-sloth-toy""",
    262: """oak-holler-lager-bottle""",
    270: """blackwater-brew-bottle old-possum-bottle pickaxe-pilsner-bottle""",
    280: """captured-frog autopsy-board-game blast-radius-board-game catch-the-commie-board-game rad-poker-board-game
        unstoppables-board-game""",
    295: """clean-coffee-tin""",
    320: """blue-paint red-paint pink-paint""",
    357: """coffee-tin""",
}.items() for n in names.split()}
# Records left in the files with no model: not in the game (Duchess, 23 Dec 2026).
# Bloatfly Eggs, Bloodbug Wings, Radroach Carapace, Stingwing Venom, Tick Leg
NOT_IN_GAME = {"003FC873", "003FC874", "003FC875", "003FC876", "003FC877"}
# Junk whose picture is another item's. The junk Royal Jelly isn't in the game and looks
# the same as the aid one, so both FormIDs share the aid item's model.
SAME_AS = {"royal-jelly": ("00329C9E", ["00329C9E", "0032F76D"])}

# Some records spell paths "Data\Materials\..."
_find, _key = G.BA2Index.find, G._matkey
_nodata = lambda p: re.sub(r"^data[\\/]+", "", p or "", flags=re.I)
G.BA2Index.find = lambda self, p: _find(self, _nodata(p))
G._matkey = lambda p: _key(_nodata(p))


def slug(n):
    return re.sub(r"[^a-z0-9]+", "-", n.lower().replace("\u00f6", "o").replace("'", "").replace("\u2019", "")).strip("-")


def scan(esm, armo=()):
    """{FormID: (model, swap FormID)} for MISC (and the asked ARMO), {swap FormID: {material: material}}."""
    f = open(esm, "rb"); b = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
    models, swaps = {}, {}
    o = 24 + struct.unpack_from("<I", b, 4)[0]
    while o < len(b):
        t, s = b[o:o + 4], struct.unpack_from("<I", b, o + 4)[0]
        if t == b"GRUP":
            top = struct.unpack_from("<I", b, o + 12)[0] == 0
            o += s if top and b[o + 8:o + 12] not in (b"MISC", b"MSWP", b"ARMO", b"ALCH") else 24
            continue
        fid = "%08X" % struct.unpack_from("<I", b, o + 12)[0]
        if t in (b"MISC", b"MSWP") or fid in armo:
            d = b[o + 24:o + 24 + s]
            if struct.unpack_from("<I", b, o + 8)[0] & 0x40000:
                d = zlib.decompress(d[4:])
            model, swap, cur = "", 0, None
            for k, v in G._subs(d):
                txt = lambda: v.rstrip(b"\0").decode("latin1")
                if t == b"MSWP":
                    if k == b"BNAM": cur = txt()
                    elif k == b"SNAM" and cur is not None:
                        if cur and txt().strip(): swaps.setdefault(fid, {})[G._matkey(cur)] = txt()
                        cur = None
                elif k == (b"MOD2" if t == b"ARMO" else b"MODL") and not model: model = txt()
                elif k == (b"MO2S" if t == b"ARMO" else b"MODS") and not swap and len(v) >= 4: swap = struct.unpack_from("<I", v)[0]
            if t != b"MSWP":
                models[fid] = (model, "%08X" % swap)
        o += 24 + s
    return models, swaps


def jobs_for(models, swaps):
    tsv = max((p for p in glob.glob(os.path.join(REPO, "tsv", "MISC_Export_*.tsv"))), key=os.path.getmtime)
    print("junk list from", os.path.basename(tsv))
    names = collections.OrderedDict()
    for r in csv.DictReader(open(tsv, encoding="utf-8-sig"), delimiter="\t"):
        e, n, kw = r["EDID"], r["FULL"].strip(), r["Keywords"]
        if (not n or DEV.search(e) or r["FormID"] in NOT_IN_GAME or e.startswith("DO_NOT_USE") or "ObjectTypeLooseMod" in kw or re.match("miscmod", e, re.I)
                or "LegendaryShardKeyword" in kw or not r["MCQP"].strip() or r["FormID"] not in models):
            continue
        m, sw = models[r["FormID"]]
        names.setdefault(slug(n), {}).setdefault((m.lower(), sw), []).append((int(r["ReferencedByCount"] or 0), r["FormID"], n))
    out = []
    for s, looks in names.items():
        order = sorted(looks.items(), key=lambda kv: -sum(x[0] for x in kv[1]))
        main_job = None
        for i, ((m, sw), v) in enumerate(order):
            if i and not sum(x[0] for x in v):      # same name, never placed anywhere: use the main picture
                main_job["forms"] += [x[1] for x in v]
                continue
            out.append({"file": s + ("" if i == 0 else f"-{i + 1}"), "name": v[0][2], "model": m,
                        "swap": swaps.get(sw, {}), "forms": [x[1] for x in v]})
            main_job = main_job or out[-1]
    return out


@njit(cache=True, fastmath=True)
def _raster(sx, sy, sz, uv, sh, env, fr, tris, D, R, zb, C, glass, cut):
    H, W = zb.shape
    th, tw, rh, rw = D.shape[0], D.shape[1], R.shape[0], R.shape[1]
    for t in range(tris.shape[0]):
        a, b, c = tris[t, 0], tris[t, 1], tris[t, 2]
        x0, y0, x1, y1, x2, y2 = sx[a], sy[a], sx[b], sy[b], sx[c], sy[c]
        ar = (x1 - x0) * (y2 - y0) - (x2 - x0) * (y1 - y0)
        if abs(ar) < 1e-9:
            continue
        for py in range(max(int(min(y0, y1, y2)), 0), min(int(max(y0, y1, y2)) + 1, H - 1) + 1):
            for px in range(max(int(min(x0, x1, x2)), 0), min(int(max(x0, x1, x2)) + 1, W - 1) + 1):
                fx = px + .5; fy = py + .5
                w0 = ((x1 - fx) * (y2 - fy) - (x2 - fx) * (y1 - fy)) / ar
                w1 = ((x2 - fx) * (y0 - fy) - (x0 - fx) * (y2 - fy)) / ar
                w2 = 1 - w0 - w1
                if w0 < 0 or w1 < 0 or w2 < 0:
                    continue
                z = w0 * sz[a] + w1 * sz[b] + w2 * sz[c]
                if z >= zb[py, px]:
                    continue
                u = w0 * uv[a, 0] + w1 * uv[b, 0] + w2 * uv[c, 0]; v = w0 * uv[a, 1] + w1 * uv[b, 1] + w2 * uv[c, 1]
                u -= math.floor(u); v -= math.floor(v)
                tx = int(u * tw) % tw; ty = int(v * th) % th; rx = int(u * rw) % rw; ry = int(v * rh) % rh
                s = w0 * sh[a] + w1 * sh[b] + w2 * sh[c]; al = D[ty, tx, 3]
                if not glass:
                    if al < cut:
                        continue
                    e = w0 * env[a] + w1 * env[b] + w2 * env[c]
                    zb[py, px] = z
                    for k in range(3):                 # base colour + what the metal reflects, in linear light
                        m = max(0.0, R[ry, rx, k] - .045)
                        C[py, px, k] = min(1.0, ((D[ty, tx, k] * s) ** 2.2 + m * e * 1.55) ** .4545)
                    C[py, px, 3] = 1
                else:                                  # glass: clearer in the middle, stronger at the edges
                    q = min(.9, .6 * (.35 + .65 * al) * (.35 + 1.3 * (w0 * fr[a] + w1 * fr[b] + w2 * fr[c])))
                    for k in range(3):
                        C[py, px, k] = C[py, px, k] * (1 - q) + min(1.0, (D[ty, tx, k] * .75 + .2) * s) * q
                    C[py, px, 3] = C[py, px, 3] + (1 - C[py, px, 3]) * q


_GREY = np.ones((2, 2, 4), np.float32) * np.array([.6, .62, .64, 1], np.float32)
_NONE = np.zeros((2, 2, 4), np.float32)


def render(parts, tex, size, yaw, pitch):
    S, r, f32 = size * 2, math.radians, np.float32
    V = (np.array([[1, 0, 0], [0, math.cos(r(pitch)), -math.sin(r(pitch))], [0, math.sin(r(pitch)), math.cos(r(pitch))]])
         @ np.array([[math.cos(r(yaw)), -math.sin(r(yaw)), 0], [math.sin(r(yaw)), math.cos(r(yaw)), 0], [0, 0, 1]]))
    A = np.vstack([q["wpos"] for q in parts]) @ V.T
    lo, hi = A.min(0), A.max(0)
    k = S * .94 / (max(hi[0] - lo[0], hi[2] - lo[2]) or 1)
    zb, C = np.full((S, S), np.inf, f32), np.zeros((S, S, 4), f32)
    L = np.array([-.45, -.65, .61])
    for q in sorted(parts, key=lambda q: q["kind"] == "effect"):
        p, n = q["wpos"] @ V.T, q["wnrm"] @ V.T
        n = np.where(n[:, 1:2] > 0, -n, n)
        rf = n * (2 * (-n[:, 1:2])); rf[:, 1] += 1
        env = .38 + .42 * np.clip(rf[:, 2] * .5 + .5, 0, 1) + .75 * np.clip(rf @ L, 0, 1) ** 10
        D, R = tex.get(q["texture"]), tex.get(q["rtex"])
        D = _GREY if D is None else D
        if q["tint"] is not None:
            D = (D * np.array(q["tint"] + (1,), f32)).astype(f32)
        _raster(((p[:, 0] - (lo[0] + hi[0]) / 2) * k + S / 2).astype(f32), (S / 2 - (p[:, 2] - (lo[2] + hi[2]) / 2) * k).astype(f32),
                p[:, 1].astype(f32), q["uv"].astype(f32), (.6 + .48 * np.clip(n @ L, 0, 1)).astype(f32), env.astype(f32),
                ((1 - np.abs(n[:, 1])) ** 1.6).astype(f32), q["tris"], D, _NONE if R is None else R, zb, C, q["kind"] == "effect", f32(q["cut"]))
    return Image.fromarray((np.clip(C, 0, 1) * 255).astype(np.uint8), "RGBA").resize((size, size), Image.LANCZOS)


def view(parts):
    """Look at the item's biggest side: flat things (cutlery, money, plates) from above."""
    x, y, z = np.ptp(np.vstack([q["wpos"] for q in parts]), axis=0)
    top, front, side = x * y, x * z, y * z
    if top > 1.7 * max(front, side):
        return ((35 if x >= y else 125) if max(x, y) > 1.6 * min(x, y) else 25), 64
    return (118, 18) if side > 1.6 * front else (28, 18)


def draw(ba2, model, swap, size=640, yaw=None):
    raw = ba2.read(model) if model else None
    if not raw:
        return None, "no model in the game files"
    nif = G.Nif(raw); parts = G.collect(nif); tex = {}
    mats = {nif.material(p["shader"])[0] for p in parts}
    for q in parts:
        mat, kind, ts = nif.material(q["shader"])
        key = G._matkey(mat) if mat else None
        if key and key not in swap and len(swap) == 1 and len(mats) == 1:
            key = next(iter(swap))
        if key in swap:
            mat = swap[key] if swap[key].lower().startswith("materials") else "Materials\\" + swap[key]
            kind = "effect" if mat.lower().endswith(".bgem") else kind
        q["kind"], q["material"] = kind or "lit", mat
        d, info = G.material_textures(ba2, mat)
        body = (ba2.read(mat) if mat else None) or b""
        rt = re.search(rb"([ -~]{4,200}?_r\.dds)", body, re.I)
        q["cut"], q["texture"], q["rtex"] = info.get("cut", .5), d or ts, rt.group(1).decode() if rt and q["kind"] != "effect" else None
        # greyscale bug skin, coloured in game by an effect layer named after its colour
        nm = " ".join((p["name"] or "") for p in parts)
        q["tint"] = None if b"_Lgrad_d" not in body else (.9, .3, .22) if "Red" in nm else (.55, .85, .3) if "Green" in nm else None
        for tn in (q["texture"], q["rtex"]):
            if tn and tn not in tex:
                t = G.load_texture(ba2, tn)
                if t is not None:
                    while max(t.shape[:2]) > 1024: t = t[::2, ::2]
                    t = np.ascontiguousarray(t)
                    if tn == q["rtex"] and ba2.files[ba2.find(tn)][5] in SRGB: t = t ** 2.2
                tex[tn] = t
    parts = [q for q in parts if q["material"] or q["kind"] != "effect"]
    if not parts:
        return None, "nothing to draw"
    a, b = view(parts)
    im = render(parts, tex, size, a if yaw is None else yaw, b)
    bb = im.getchannel("A").getbbox()
    return (im.crop(bb), "ok") if bb else (None, "came out blank")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--only"); ap.add_argument("--all", action="store_true")
    ap.add_argument("--armo", help="FormID=file[,FormID=file]"); ap.add_argument("--yaw", type=float)
    a = ap.parse_args()
    armo = dict(x.split("=") for x in a.armo.split(",")) if a.armo else {}
    models, swaps = scan(os.path.join(a.data, "SeventySix.esm"), set(armo) | {f for f, _ in SAME_AS.values()})
    ba2 = G.BA2Index(a.data)
    os.makedirs(a.out, exist_ok=True)
    todo = ([{"file": n, "model": models[f][0], "swap": swaps.get(models[f][1], {}), "forms": []} for f, n in armo.items()]
            if armo else jobs_for(models, swaps)
            + [{"file": n, "model": models[f][0], "swap": swaps.get(models[f][1], {}), "forms": ids} for n, (f, ids) in SAME_AS.items()])
    only, forms, made, bad = set((a.only or "").split(",")) - {""}, {}, 0, []
    for j in todo:
        path = os.path.join(a.out, j["file"] + ".avif")
        if j["file"] in only or a.all or armo or (not only and not os.path.exists(path)):
            im, msg = draw(ba2, j["model"], j["swap"], yaw=a.yaw if a.yaw is not None else TURN.get(j["file"]))
            if im is None:
                bad.append(f"{j['file']} ({msg})")
            else:
                im.save(path, quality=72, speed=5); made += 1
        if os.path.exists(path):
            forms.update({f: j["file"] + ".avif" for f in j["forms"]})
    print(f"{made} pictures made, {len(bad)} without one" + (": " + ", ".join(bad) if bad else ""))
    if not armo:
        with open(MAP, "w", encoding="utf-8", newline="\n") as fh:
            json.dump({"_about": "FormID -> file in the shared junk picture pool. Written by src/render_junk_images_local.py.",
                       "generated": datetime.date.today().isoformat(), "base": BASE, "count": len(set(forms.values())),
                       "forms": dict(sorted(forms.items()))}, fh, indent=0)
        print(f"{MAP}: {len(forms)} items -> {len(set(forms.values()))} pictures")


if __name__ == "__main__":
    main()
