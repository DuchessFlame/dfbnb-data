#!/usr/bin/env python3
r"""
render_spawn_maps.py - render Mappalachia-style spawn location maps for DF/BNB farming pages.

Replaces the lost, ad-hoc render_cream_maps.py. Unlike that script this one takes the
coordinate transform straight from the Mappalachia DB `Space` table instead of estimated
constants, so dots land where they should (the old constants were ~175px out at 4096).

Backgrounds (never the Satellite map):
  exterior : <MAPPALACHIA>/img/wrld/Appalachia_menu.jpg   (illustrated "Tricentennial")
  interior : <MAPPALACHIA>/img/cell/<spaceEditorID>.jpg

Transform (identical for worldspace and interior cells, S = 4096):
  px = (x - centerX) / maxRange * S + S/2
  py = S/2 - (y - centerY) / maxRange * S
northAngle is deliberately NOT applied - it only orients the compass rose.

Outputs, per item, mirroring the existing Cream layout:
  01 Full Maps (4096)/<slug>.jpg
  02 Numbered Maps (4096)/<slug>_numbered.jpg
  03 Region Tiles/<region-slug>-spawn-map.jpg  +  <RegionSlug>_coords.csv
  04 Interior Maps/<spaceEditorID>_<slug>.jpg  +  interior_cells.csv
  05 Chance Maps/<slug>_chance.jpg, <slug>_chance_numbered.jpg,
                 <region-slug>-chance-map.jpg  +  <RegionSlug>_coords.csv
  <slug>_exterior_coords.csv

01-04 are the GUARANTEED fixed spawns. 05 is the Chance to Spawn Locations expand's
shared-loot-pool points (spawn-guide 9k) - the place is real but the item is a roll,
so they get their own maps and never contaminate the fixed-spawn tiles. Those tiles
are named exactly as the site expects, so uploading is a straight drag into
/wp-content/uploads/guide-images/<category>/<item>/ (converted to .avif).

The 03 Region Tiles folder holds ONE tile per region, named
`<region-slug>-spawn-map.jpg` — the name the website expects — so the
"View {Region} spawn map →" link in Fixed Spawn Locations resolves once the file is
converted to .avif and dropped into guide-images/<category>/<item>/. It used to write a
second `<Region>_<slug>.jpg` archive copy of every tile; that was a byte-identical
duplicate of the file beside it and was dropped Sept 2026.

Sources (--source): the family whose doc + geo cache to read.
  farming   dist/farming_spawns/<slug>_spawns.json    regions[]
  nuka      dist/farming_spawns/nuka-<slug>_spawns.json  regions[]
  chainsaw  dist/chainsaws/<slug>.json                regions[]
  meat      dist/meat/<slug>.json                     fixed_spawns.regions[]
  plants    dist/plants/<slug>.json                   fixed_spawns.regions[]
  insects   dist/insects/<slug>.json                  fixed_spawns.regions[]
`doc_regions()` reads both shapes, so everything downstream is shape-agnostic.

Usage:
  python render_spawn_maps.py --set deathclaw-egg --out "<...>/.Farming - Eggs/Deathclaw Eggs"
  python render_spawn_maps.py --set angler --source meat --out "<...>/.Farming - Meat/Angler"
  python render_spawn_maps.py --manifest jobs.json

To render EVERY farming page in one go, use the driver instead:
  python src/render_all_maps.py
"""

import argparse, csv, json, math, os, re, sqlite3, sys
from collections import defaultdict, OrderedDict

from PIL import Image, ImageDraw, ImageFont

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import map_style   # house map style (3 Dec 2026)
import map_watermark          # standing rule: every map we save is watermarked

Image.MAX_IMAGE_PIXELS = None

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAPPALACHIA = os.environ.get("MAPPALACHIA_DIR", r"D:\Mappalachia")
MAPPALACHIA_DB = os.environ.get("MAPPALACHIA_DB", os.path.join(MAPPALACHIA, "data", "mappalachia.db"))

S = 4096                       # native canvas size, matches Mappalachia's own exports
APPALACHIA_SPACE = 2480661

DOT_D = 36                     # dot diameter in px at S=4096 — same as the slasher masks map;
                               # at 20 the dots were too small to find on the dark regions
DOT_FILL = (255, 193, 7)       # #FFC107 amber, as used on the slasher masks map
DOT_OUTLINE = (18, 18, 18)
DOT_OUTLINE_W = 3

# ── what actually goes on a spawn map ───────────────────────────────────────
# A map answers "where do I walk to get this?", so it plots only the source types
# you can physically go and take. Vendor stock, chance container loot and quest
# hand-ins are real sources but they are NOT places to farm, and putting them on
# the map inflates the dot count and misleads the reader — exactly the failure
# that had the Mirelurk Egg map showing unharvestable clutches. They stay in the
# JSON (Vendors / Containers / Events & Activities expands) and off the picture.
EXCLUDE_TYPES = {"vendor", "container", "loot-list", "quest-reward",
                 "collectron", "resource-generator", "dispenser"}

# Friendly legend labels + a distinct dot colour per source type, so a Deathclaw
# nest never reads as a loose egg. Anything unlisted falls back to amber.
TYPE_LABELS = {
    "direct": "Loose spawn",
    "static": "Fixed spawn",
    "static-raw": "Raw egg (fixed)",
    "static-cracked": "Cracked egg (fixed)",
    "nest": "Nest",
    "harvestable": "Harvestable",
    "flora": "Flora",
    "enlightened-flora": "Enlightened flora",
    "npc": "Creature",
    # Weapon pages (spawns_engine.classify.weapon_classify): a wall rack / gun rack
    # is a fixed world point that hands you the weapon, so it IS a place to walk to
    # and belongs on the map — unlike a vendor or a chance container.
    "machine": "Weapon rack",
    # Shared-loot-pool points (spawn-guide 9k). The place is real, the item is a roll,
    # so they get their OWN maps — never mixed into the fixed-spawn tiles.
    "chance": "Chance spawn",
    # Creature pages (meat / insects / cryptids). Without these the legend fell back
    # to a capitalised source_type and read "Placement (53)" on the Radstag map.
    "placement": "Fixed spawn",
    "spawn": "Spawn point",
    "ambush": "Ambush",
    # A quest-created spawn at fixed markers (Blue Devil storm encounter).
    "quest": "Scripted spawn",
    "queen": "Queen spawn",
    "corpse": "Corpse",
    # DF Score Challenges - Level N Terminal Locations (build_terminal_locations.py)
    "terminal": "Terminal",
    # Numbered-stop pages: a spawn inside a building, drawn at its door.
    "inside": "Inside (dot is the entrance)",
    # Salt, Pepper, Sugar & Spices: what the spot gives (loc["spot_kinds"]).
    "kind-any": "Any (Salt, Pepper, Sugar or Spices)",
    "kind-salt": "Salt", "kind-pepper": "Pepper", "kind-sugar": "Sugar", "kind-spices": "Spices",
}
TYPE_COLOURS = {
    "direct": (255, 193, 7),            # amber
    "static": (255, 193, 7),
    "static-raw": (255, 193, 7),
    "static-cracked": (255, 138, 30),   # orange
    # White, not violet: violet was hard to see on the map and poor for colour-blind
    # readers (Duchess, 31 Oct 2026). Nests also get their own shape (TYPE_SHAPES).
    "nest": (255, 255, 255),            # white
    "harvestable": (255, 193, 7),
    "flora": (76, 217, 100),            # green
    "enlightened-flora": (0, 209, 255), # cyan
    # NO RED on any map: red dots vanish on the dark Mire / Cranberry Bog ground and on
    # the red Toxic Valley paint (Duchess, Sept 2026). Creatures use amber like every
    # other fixed spawn — the slasher-masks colour, the easiest to see on this map.
    "npc": (255, 193, 7),               # amber
    "machine": (0, 209, 255),           # cyan
    "chance": (120, 160, 255),          # pale blue — reads as "maybe", not "go here"
    "placement": (255, 193, 7),         # amber, same as npc — it IS a creature
    "spawn": (255, 138, 30),            # orange — a spawn point, not the creature itself
    # Orange, not violet: violet is the nest colour, and on the Scorchbeast map
    # (Oct 2026) ambush spots and nests came out the same colour.
    "ambush": (255, 138, 30),           # orange
    "quest": (255, 193, 7),             # amber — only this creature can appear there
    "queen": (255, 235, 59),            # bright yellow, star shape
    # Placed creature corpses you loot (Scorchbeast, 31 Oct 2026). Cyan diamond:
    # no other type on a creature map uses cyan, and the shape carries it anyway.
    "corpse": (0, 209, 255),            # cyan, diamond shape
    "terminal": (255, 193, 7),          # amber, the fixed-spawn colour
    "inside": (0, 209, 255),            # cyan, diamond shape
    # Duchess's own colours (Burning Springs draft): Any fluro blue, Salt yellow,
    # Pepper pink, Sugar green, Spices dark blue.
    "kind-any": (0, 229, 255), "kind-salt": (255, 214, 0), "kind-pepper": (255, 120, 190),
    "kind-sugar": (76, 217, 100), "kind-spices": (48, 92, 255),
}
KIND_ORDER = ["kind-any", "kind-salt", "kind-pepper", "kind-sugar", "kind-spices"]

# Shape per source type, so the key never leans on colour alone (colour-blind
# readers, Duchess 31 Oct 2026). Anything unlisted is a circle.
PAGE_TYPE_SHAPES = {"cranberries": {"direct": "diamond"}, "honeycomb": {"npc": "diamond"}, "honey": {"npc": "diamond", "hive": "square"},
                    "perfectly-preserved-pie": {"static": "diamond"}}
PAGE_TYPE_COLOURS = {"cranberries": {"direct": (0, 209, 255)},   # cyan
                     "honeycomb": {"npc": (0, 209, 255)}, "honey": {"npc": (0, 209, 255), "direct": (255, 120, 190)},
                     "perfectly-preserved-pie": {"machine": (255, 193, 7), "static": (0, 209, 255)}}
TYPE_SHAPES = {
    "nest": "square",
    "ambush": "triangle",
    "queen": "star",
    "corpse": "diamond",
    "inside": "diamond",
    "kind-any": "star", "kind-pepper": "triangle", "kind-sugar": "diamond", "kind-spices": "square",
}

# Per-page legend names, where the general label reads wrong for that creature.
# Keyed by the render slug. Scorchbeast "ambush" points are AmbushSpawn_Special
# ScorchBeastFissure* furniture (EN07 large / small fissure ref types): the hole a
# Scorchbeast climbs out of when SQ_ScorchbeastSpawn fires, not a creature waiting.
PAGE_TYPE_LABELS = {
    "scorchbeast": {"ambush": "Fissure Site",
                    "queen": "Scorchbeast Queen (Fissure Site Prime)",
                    "corpse": "Scorchbeast Corpse"},
    "nuka-cola-machines": {"machine": "Nuka-Cola Machine"},
    "sugar-bombs": {"direct": "Fixed Spawns"},
    "honeycomb": {"direct": "Honeycomb", "npc": "Honey Beasts"},
    "honey": {"direct": "Honey", "npc": "Honey Beasts", "hive": "Beehives"},
    "brahmin": {"placement": "Live Brahmin", "corpse": "Dead Brahmin"},
    "rad-ant": {"placement": "Live Rad Ant", "corpse": "Dead Rad Ant"},
    "fossilised-scorched": {"static": "Petrified Corpse"},
    "cranberries": {"static": "Cranberry plant", "direct": "Loose Cranberries (50% chance)"},
    "perfectly-preserved-pie": {"machine": "Port-A-Diner",
                                "static": "Pie to pick up"},
}
_PAGE = {"slug": ""}   # set by render_set so the legend can use PAGE_TYPE_LABELS


def type_label(stype):
    page = PAGE_TYPE_LABELS.get(_PAGE["slug"], {})
    if stype in page:
        return page[stype]
    if _PAGE.get("split") and stype in ("direct", "static"):
        return "Fixed spawn"           # 100% / chance pages: the key says which is which
    return TYPE_LABELS.get(stype, (stype or "Spawn").replace("-", " ").capitalize())


def type_colour(stype):
    page = PAGE_TYPE_COLOURS.get(_PAGE["slug"], {})
    if stype == "chance" and _PAGE.get("split"):
        # Own maps, so amber like the rest; cyan diamonds in a room that has both kinds.
        return (0, 209, 255) if _PAGE.get("mixed") else DOT_FILL
    return page.get(stype) or TYPE_COLOURS.get(stype, DOT_FILL)


def type_page_title(slug):
    return _PAGE.get("title") or slug.replace("-", " ").title()


def type_shape(stype):
    page = PAGE_TYPE_SHAPES.get(_PAGE["slug"], {})
    if stype == "chance" and _PAGE.get("split") and _PAGE.get("mixed"):
        return "diamond"
    return page.get(stype) or TYPE_SHAPES.get(stype, "circle")

LEGEND_PAD = 40
LEGEND_BG = (24, 24, 24)
LEGEND_BORDER = (255, 255, 255)
LEGEND_BORDER_W = 3

TILE_WIDTH = 2600              # region tiles are normalised to this width

# Interior cell maps are saved down from the 4096 working canvas. There are ~1,600 of
# them across all sets; at full 4096 that is ~5 GB into OneDrive, at 2048 it is ~1 GB
# and a single room still reads fine. Raise INTERIOR_SIZE if you want them full-fat.
INTERIOR_SIZE = 2048
INTERIOR_QUALITY = 84

FONT_PATH = os.path.join(MAPPALACHIA, "font", "futura_condensed_bold.otf")
FONT_FALLBACK = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"


# ---------------------------------------------------------------- fonts

def _font(size):
    for p in (FONT_PATH, FONT_FALLBACK):
        try:
            return ImageFont.truetype(p, size)
        except Exception:
            continue
    return ImageFont.load_default()


# ---------------------------------------------------------------- db

def _db():
    return sqlite3.connect(f"file:{MAPPALACHIA_DB}?mode=ro&immutable=1", uri=True)


# Cells whose Mappalachia display name is not the name the guides use. Keyed by
# spaceEditorID so it survives a DB rebuild. This titles the legend box on the
# interior map and the display_name column of interior_cells.csv, so it must stay in
# step with `marker_renames` in farming_spawns_config.py, which renames the marker on
# the page. Change one, change the other.
CELL_DISPLAY_OVERRIDES = {
    # The cavern under the Abandoned Waste Dump in The Mire, reached from the dump
    # itself. Mappalachia calls it "Cavern".
    "SamBlackwellsDeathclawCave": "Abandoned Waste Dump (Cavern)",
    # Reached from Transmission Station 1AT-U03 in the Forest. Mappalachia calls
    # it "Enclave Research Facility".
    "EnclaveResearchFacility01": "Transmission Station 1AT-U03 (Enclave Research Facility)",
    # Inside Vault 63, reached from Dark Hollow Manor in Skyline Valley.
    # Mappalachia calls it "Atrium Upper Level".
    "StormVault63AtriumUpper": "Dark Hollow Manor (Vault 63 > Atrium Upper Level)",
}


def load_spaces(conn):
    """spaceFormID -> dict(edid, name, centerX, centerY, maxRange, isWorldspace)"""
    out = {}
    for fid, edid, name, isw, cx, cy, rng in conn.execute(
        "SELECT spaceFormID, spaceEditorID, spaceDisplayName, isWorldspace, "
        "centerX, centerY, maxRange FROM Space"
    ):
        out[int(fid)] = {
            "edid": edid,
            "name": CELL_DISPLAY_OVERRIDES.get(edid) or name or edid,
            "is_world": bool(isw),
            "cx": cx, "cy": cy, "range": rng,
        }
    return out


# Region editor-ID family -> the display name the spawn docs use.
#
# TWO naming schemes exist and BOTH are matched, because which one a Mappalachia DB
# carries depends on the build: the older `LocRegion<Family>` tilings, and the
# current `<Family>SubRegion##` ones. Matching only LocRegion* silently produced an
# EMPTY box table, and every region tile then fell back to a padded box around the
# item's own dots — a 3-dot region cropped to a few hundred px of dirt instead of the
# region. If a whole run's tiles look zoomed in, check this table first.
#
# Ash Heap is `MountainRemoval` (the strip mines) and Skyline Valley is `Storm`;
# neither is guessable from the display name, so never "simplify" this map.
REGION_FAMILIES = {
    # LocRegion<Family>
    "Forest": "Forest", "Mountains": "Savage Divide", "Swamp": "The Mire",
    "Cranberry": "Cranberry Bog", "Toxic": "Toxic Valley", "Ash": "Ash Heap",
    # <Family>SubRegion##
    "Mountain": "Savage Divide", "MountainRemoval": "Ash Heap",
    "ToxicValley": "Toxic Valley", "BurningSprings": "Burning Springs",
    "Storm": "Skyline Valley",
}
# Regions with no tiling in the DB at all (instanced worldspaces). These fall back to
# a padded bounding box around their own spawn points, which is the right answer for
# a space that has no Appalachian extent.
NO_POLYGON_REGIONS = {"Atlantic City", "The Pitt"}

_REGION_EDID_RE = re.compile(r"^(?:LocRegion([A-Za-z]+)|([A-Za-z]+)SubRegion\d)")


def region_bboxes(conn):
    """Region display name -> (minx, miny, maxx, maxy) from the region tilings."""
    fam_ids = defaultdict(list)
    for fid, eid in conn.execute("SELECT regionFormID, regionEditorID FROM Region"):
        m = _REGION_EDID_RE.match(eid or "")
        if not m:
            continue
        fam = m.group(1) or m.group(2)
        if fam in REGION_FAMILIES:
            fam_ids[REGION_FAMILIES[fam]].append(int(fid))
    boxes = {}
    for name, ids in fam_ids.items():
        q = ("SELECT MIN(x), MIN(y), MAX(x), MAX(y) FROM RegionPoints WHERE regionFormID IN (%s)"
             % ",".join("?" * len(ids)))
        row = conn.execute(q, ids).fetchone()
        if row and row[0] is not None:
            boxes[name] = tuple(row)
    return boxes


# ---------------------------------------------------------------- geometry

def projector(space):
    cx, cy, rng = space["cx"], space["cy"], space["range"]
    def to_px(x, y):
        return ((x - cx) / rng * S + S / 2.0,
                S / 2.0 - (y - cy) / rng * S)
    return to_px


# ---------------------------------------------------------------- drawing

def draw_dot(d, px, py, fill=DOT_FILL, shape="circle"):
    r = DOT_D / 2.0
    if shape == "square":
        r *= 0.9
        d.rectangle([px - r, py - r, px + r, py + r],
                    fill=fill, outline=DOT_OUTLINE, width=DOT_OUTLINE_W)
    elif shape == "triangle":
        r *= 1.2
        pts = [(px, py - r), (px + r * 0.95, py + r * 0.7), (px - r * 0.95, py + r * 0.7)]
        d.polygon(pts, fill=fill, outline=DOT_OUTLINE)
        d.line(pts + [pts[0]], fill=DOT_OUTLINE, width=DOT_OUTLINE_W, joint="curve")
    elif shape == "diamond":
        r *= 1.25
        pts = [(px, py - r), (px + r * 0.8, py), (px, py + r), (px - r * 0.8, py)]
        d.polygon(pts, fill=fill, outline=DOT_OUTLINE)
        d.line(pts + [pts[0]], fill=DOT_OUTLINE, width=DOT_OUTLINE_W, joint="curve")
    elif shape == "cross":                  # church cross (Vault 63 Hideout, 29 Dec 2026)
        map_style.church_cross(d, px, py, r * 1.55, fill, DOT_OUTLINE, DOT_OUTLINE_W)
    elif shape == "star":
        r *= 1.5
        pts = []
        for i in range(10):
            a = -math.pi / 2 + i * math.pi / 5
            rr = r if i % 2 == 0 else r * 0.45
            pts.append((px + rr * math.cos(a), py + rr * math.sin(a)))
        d.polygon(pts, fill=fill, outline=DOT_OUTLINE)
        d.line(pts + [pts[0]], fill=DOT_OUTLINE, width=DOT_OUTLINE_W, joint="curve")
    else:
        d.ellipse([px - r, py - r, px + r, py + r],
                  fill=fill, outline=DOT_OUTLINE, width=DOT_OUTLINE_W)


def draw_kinds(d, px, py, kinds):
    """One dot for a place with several kinds: an equal slice of colour per kind."""
    ks = [k for k in KIND_ORDER if kinds.get(k)]
    r = DOT_D / 2.0 * 1.25
    box = [px - r, py - r, px + r, py + r]
    step = 360.0 / len(ks)
    for i, k in enumerate(ks):
        if len(ks) == 1:
            d.ellipse(box, fill=type_colour(k))
        else:
            d.pieslice(box, -90 + i * step, -90 + (i + 1) * step, fill=type_colour(k),
                       outline=DOT_OUTLINE, width=2)
    d.ellipse(box, outline=DOT_OUTLINE, width=DOT_OUTLINE_W)


def kinds_strip(img, title, rows):
    """The colour key for sliced dots, as a strip ABOVE the map: five kinds in a box
    hid the spots in the top-left corner. rows = [{"kinds": {kind: n}}]."""
    w, h = img.size
    u = w / 4096.0 if w >= 3000 else w / 3200.0
    sh = int(230 * u)
    out = Image.new("RGB", (w, h + sh), LEGEND_BG)
    out.paste(img, (0, sh))
    d = ImageDraw.Draw(out)
    d.text((int(50 * u), int(22 * u)), title + " (external spawns)", font=_font(int(84 * u)), fill=(255, 255, 255))
    f, x, r, cy = _font(int(62 * u)), 50 * u, 27 * u, 168 * u
    for k in KIND_ORDER:
        n = sum((q.get("kinds") or {}).get(k, 0) for q in rows)
        if not n:
            continue
        d.ellipse([x, cy - r, x + 2 * r, cy + r], fill=type_colour(k), outline=(255, 255, 255),
                  width=max(2, int(4 * u)))
        x += 2 * r + 20 * u
        text = f"{type_label(k)} ({n})"
        d.text((x, cy), text, font=f, fill=(255, 255, 255), anchor="lm")
        x += d.textlength(text, font=f) + 70 * u
    return out


def draw_outlined_text(d, xy, text, font, fill=(255, 255, 255), outline=(0, 0, 0), w=3):
    x, y = xy
    for dx in range(-w, w + 1):
        for dy in range(-w, w + 1):
            if dx or dy:
                d.text((x + dx, y + dy), text, font=font, fill=outline)
    d.text((x, y), text, font=font, fill=fill)


def draw_legend(img, title, rows, keys=()):
    """THE legend box - map_style.legend (Duchess 3 Dec 2026: one size rule for every
    map, scaled to the image width). rows = [(label, count[, colour[, shape]])].
    Returns img; the box is in img.info-free map_style.legend's return if needed."""
    rows = [(r[0], r[1], r[2] if len(r) > 2 else DOT_FILL, r[3] if len(r) > 3 else "circle")
            for r in rows]
    map_style.legend(img, title, rows, keys)
    return img


# ---------------------------------------------------------------- data loading

def _slug_us(slug):
    return slug.replace("-", "_")


# slug -> (doc path, geo cache path), per family.
#
# Two doc shapes exist and `doc_regions()` reads both:
#   A. regions[] at the top level            — farming, nuka, chainsaw
#   B. fixed_spawns.regions[]                — meat, plants, insects
# Under either, a region is {region, locations[]} and a location is
# {marker, coords, spawns[]}, so everything below this point is shape-agnostic.
SOURCES = {
    "farming":  lambda slug: (
        os.path.join(REPO, "dist", "farming_spawns", f"{slug}_spawns.json"),
        os.path.join(REPO, "data", "farming_spawns", f"geo_cache_{_slug_us(slug)}.json")),
    "nuka":     lambda slug: (
        # The guide page doc (build_nuka_cola_guide_docs.py), not the raw placement doc:
        # it holds only the real fixed spawns, under the region / marker the page shows.
        os.path.join(REPO, "dist", "farming_spawns", f"nuka-{slug}_spawns.json"),
        os.path.join(REPO, "data", "nuka_cola_spawns", "geo_cache.json")),
    # Nuka-Cola Machines (src/build_nuka_cola_machines.py): one dot per machine, not per bottle.
    "nuka-machines": lambda slug: (
        os.path.join(REPO, "dist", "farming_spawns", "nuka-machines_spawns.json"),
        os.path.join(REPO, "data", "nuka_cola_spawns", "machines_geo.json")),
    "chainsaw": lambda slug: (
        os.path.join(REPO, "dist", "chainsaws", f"{slug}.json"),
        os.path.join(REPO, "data", "chainsaw_spawns", "geo_cache.json")),
    "meat":     lambda slug: (
        os.path.join(REPO, "dist", "meat", f"{slug}.json"),
        os.path.join(REPO, "data", "meat_spawns", f"{slug}.json")),
    "plants":   lambda slug: (
        os.path.join(REPO, "dist", "plants", f"{slug}.json"),
        os.path.join(REPO, "data", "plant_spawns", f"{slug}.json")),
    # A finished plant page (build_plant_combo_guides.py) instead of its plain plant
    # doc: the plants plus the loose items lying about (Cranberries).
    "plant-guide": lambda slug: (
        os.path.join(REPO, "dist", "farming_spawns", f"plant-{slug}_spawns.json"),
        [os.path.join(REPO, "data", "plant_spawns", f"{slug}.json"),
         os.path.join(REPO, "data", "plant_loose_spawns", f"{slug}.json")]),
    # DF Score Challenges enemy pages (src/build_npc_spawn_guides.py). Farming-shaped
    # doc (shape A) keyed npc-<slug>; one geo cache per page, keyed `<page>:<inst>`.
    "npc":      lambda slug: (
        os.path.join(REPO, "dist", "farming_spawns", f"npc-{slug}_spawns.json"),
        os.path.join(REPO, "data", "npc_spawns", "geo", f"{slug}.json")),
    # DF Score Challenges - Level N Terminal Locations (src/build_terminal_locations.py).
    # Farming-shaped doc keyed level-<N>-terminals; geo cache keyed `<page>:<inst>`.
    "terminal": lambda slug: (
        os.path.join(REPO, "dist", "farming_spawns", f"{slug}_spawns.json"),
        os.path.join(REPO, "data", "terminal_locations", "geo", f"{slug}.json")),
    # DF Collectables - Robot Models (spawns_configs/robot_models.py). Farming-shaped
    # doc (shape A); one geo cache keyed by the bare decimal ref.
    # DF Farming - Consumables - Magazines (spawns_configs/magazines.py). Farming-shaped
    # doc (shape A); one geo cache keyed by the bare decimal ref.
    "magazines": lambda slug: (
        os.path.join(REPO, "dist", "magazine_spawns", "magazines_spawns.json"),
        os.path.join(REPO, "data", "magazine_spawns", "geo_cache.json")),
    "robot-models": lambda slug: (
        os.path.join(REPO, "dist", "robot_model_spawns", "robot_models_spawns.json"),
        os.path.join(REPO, "data", "robot_model_spawns", "geo_cache.json")),
    # DF Cryptids (src/build_cryptid_guide_docs.py). Farming-shaped doc (shape A)
    # keyed cryptid-<slug>; ONE geo cache for every cryptid, keyed by the bare
    # decimal ref (spawns_configs/cryptids.py writes it).
    "cryptid":  lambda slug: (
        os.path.join(REPO, "dist", "farming_spawns", f"cryptid-{slug}_spawns.json"),
        os.path.join(REPO, "data", "cryptid_spawns", "geo_cache.json")),
    "insects":  lambda slug: (
        os.path.join(REPO, "dist", "insects", f"{slug}.json"),
        os.path.join(REPO, "data", "insect_spawns", f"{slug}.json")),
}


def source_paths(slug, source):
    fn = SOURCES.get(source)
    if not fn:
        raise SystemExit(f"unknown source {source!r}; expected one of {sorted(SOURCES)}")
    return fn(slug)


# Sources whose maps leave ambush points off. Cryptid ambush spots are only a
# chance to spawn and mostly belong to events / event bosses, so they read wrong as
# "go here" dots (Duchess, 30 Nov 2026). Scorchbeast fissures are not affected.
NO_AMBUSH_SOURCES = {"cryptid"}


def doc_regions(data):
    """The region list, whichever shape the family writes it in (see SOURCES)."""
    if isinstance(data.get("regions"), list):
        return data["regions"]
    fs = data.get("fixed_spawns")
    if isinstance(fs, dict) and isinstance(fs.get("regions"), list):
        return fs["regions"]
    return []


def load_geo(geo_p):
    """Geo cache as {decimal-ref-string: row}.

    The farming / nuka caches are keyed by the bare decimal ref. The meat, plant and
    insect caches are keyed `<page>:<decimal ref>` because one file holds one page,
    so the suffix is indexed as well and both shapes look the same from here."""
    if isinstance(geo_p, (list, tuple)):        # several caches, one page
        merged = {}
        for p in geo_p:
            merged.update(load_geo(p))
        return merged
    if not os.path.exists(geo_p):
        return {}
    raw = json.load(open(geo_p, encoding="utf-8"))
    out = {}
    for k, v in raw.items():
        out[str(k)] = v
        if ":" in str(k):
            out[str(k).rsplit(":", 1)[1]] = v
    return out


def _marker_type(loc):
    """The marker's dominant source type — used for a ref recovered from the
    marker-level list, which carries no type of its own. Keeps the dot colour and
    legend honest on dense pages."""
    srcs = loc.get("sources") or {}
    return max(srcs, key=srcs.get) if srcs else ""


def load_points(slug, source):
    """
    -> (name, page_title, points)
    points = [ {ref, space, x, y, region, marker} ]  one row per spawn instance
    """
    dist, geo_p = source_paths(slug, source)
    if not os.path.exists(dist):
        raise SystemExit(f"no doc at {dist} — build the page first.")

    data = json.load(open(dist, encoding="utf-8"))
    geo = load_geo(geo_p)

    pts = []
    stop_of = {r: s for s in data.get("stops") or [] for r in s["refs"]}
    for reg in doc_regions(data):
        for loc in reg.get("locations", []):
            # A DENSE page keeps only the spawn entries that carry authored photos —
            # the blank placeholders are stripped at build time because the renderer
            # collapses to one marker-level slot anyway (spawns_engine.build
            # .compact_spawns). The marker-level `refs` are always complete, so fall
            # back to those and every point still lands on the map. Without this the
            # 13,342-point Blackberries map would draw nothing.
            entries = loc.get("spawns") or []
            # Spots sharing one block on the page (`refs` on the spawn) are still one
            # dot each, in the block's own source type.
            entries = [dict(e, ref=r) for e in entries for r in (e.get("refs") or [e.get("ref")])]
            # Only when the spawn list is actually short of the marker's count: a
            # marker's `refs` can also hold its shared-pool (chance) points, which
            # must never be drawn as fixed spawns.
            if (len(entries) < int(loc.get("count") or 0)
                    and len(entries) < len(loc.get("refs") or [])):
                have = {e.get("ref") for e in entries}
                entries = list(entries) + [{"ref": r} for r in loc["refs"]
                                           if r not in have]
            for sp in entries:
                ref = sp.get("ref") or ""
                g = geo.get(str(int(ref, 16))) if ref else None
                if g:
                    space, x, y = int(g["space"]), float(g["x"]), float(g["y"])
                else:
                    c = sp.get("coords") or loc.get("coords")
                    if not c:
                        continue
                    space, x, y = APPALACHIA_SPACE, float(c[0]), float(c[1])
                pts.append({
                    "ref": ref, "space": space, "x": x, "y": y,
                    "region": reg.get("region", ""),
                    "marker": loc.get("marker", ""),
                    "label": sp.get("label", ""),
                    "source_type": sp.get("source_type") or _marker_type(loc),
                })
                k = (loc.get("spot_kinds") or {}).get(ref)
                if k:
                    pts[-1]["kind"] = "kind-" + k.lower()
                    if space != APPALACHIA_SPACE:      # indoors every spot has its own dot
                        pts[-1]["source_type"] = pts[-1]["kind"]
                # Pages with numbered stops (farming_location_pages.py): the dot carries
                # the page's own number, not the map's A-Z one.
                if ref.upper() in stop_of:
                    pts[-1]["stop"] = stop_of[ref.upper()]
    # Honeycomb: the Honey Beasts have their own block on the page and their own colour here.
    for reg in ((data.get("honey_beast") or {}).get("fixed_spawns") or {}).get("regions") or []:
        for loc in reg.get("locations") or []:
            for sp in loc.get("spawns") or []:
                pts.append({"ref": sp["ref"], "space": APPALACHIA_SPACE, "x": float(sp["coords"][0]),
                            "y": float(sp["coords"][1]), "region": reg["region"],
                            "marker": loc["marker"], "label": "", "source_type": "npc"})
    # A doc can narrow what counts as a fixed spawn (Sugar Bombs: ["direct"] — NPC
    # inventories are not places to walk to). Same rule the page uses.
    fixed = data.get("fixed_sources")
    if isinstance(fixed, list) and fixed:
        pts = [p for p in pts if p.get("source_type") in fixed]
    return data.get("name", slug), data.get("page_title", slug), pts


def filter_mappable(pts):
    """Drop the source types that are sources but not PLACES (see EXCLUDE_TYPES).
    Returns (kept, {dropped_type: n})."""
    kept, dropped = [], defaultdict(int)
    for p in pts:
        if p.get("source_type") in EXCLUDE_TYPES:
            dropped[p["source_type"]] += 1
            continue
        kept.append(p)
    return kept, dict(dropped)


# Optional per-set base-form filter, slug -> {base formid ints}.
#
# NOTE: Sugar Bombs needs NO entry here. farming_spawns_config.SUGAR_BOMBS already
# targets 000330F2 / SugarBombs only, so Clean Sugar Bombs are never in the data.
# The 17,950 figure is the LVLI closure fanning one item out across containers and
# NPCs, not a second item leaking in. Do not add a base filter for it - most of those
# spawns are container-sourced, so geo_cache `base` is the CONTAINER's form, not the
# item's, and filtering on it would silently delete ~two thirds of the real spawns.
BASE_FILTERS = {}


def apply_base_filter(slug, source, pts):
    keep = BASE_FILTERS.get(slug)
    if not keep:
        return pts, 0
    _, geo_p = source_paths(slug, source)
    geo = load_geo(geo_p)
    out, dropped = [], 0
    for p in pts:
        g = geo.get(str(int(p["ref"], 16))) if p["ref"] else None
        base = int(g["base"]) if g and "base" in g else None
        if base is not None and base not in keep:
            dropped += 1
            continue
        out.append(p)
    return out, dropped


# ---------------------------------------------------------------- renderers

SPLIT_DIST = 6000.0   # game units; one POI's spawns sit well inside this


def _split_far(pts):
    """Index groups of pts, single-linkage within SPLIT_DIST."""
    n = len(pts)
    seen, out = set(), []
    for i in range(n):
        if i in seen:
            continue
        stack, grp = [i], []
        seen.add(i)
        while stack:
            k = stack.pop()
            grp.append(k)
            for j in range(n):
                if j not in seen and math.hypot(pts[k][0] - pts[j][0], pts[k][1] - pts[j][1]) <= SPLIT_DIST:
                    seen.add(j)
                    stack.append(j)
        out.append(sorted(grp))
    return out


def cluster_by_marker(pts, to_px):
    """Group exterior spawns by map marker AND source type, so a dot = one kind of
    thing at one location. Splitting on source type is what lets a Deathclaw nest
    carry its own colour and its own count instead of being averaged into the loose
    eggs at the same POI."""
    groups = OrderedDict()
    for p in pts:
        key = (p["region"], p["marker"] or "Unmarked", p.get("source_type", ""))
        g = groups.setdefault(key, {"pts": [], "refs": [], "kinds": []})
        g["pts"].append((p["x"], p["y"]))
        g["kinds"].append(p.get("kind"))
        g["refs"].append(p["ref"])
    rows = []
    for (region, marker, stype), g in groups.items():
        # Several separate places can share one marker name (every Scorchbeast
        # "Fissure Site" in a region, Oct 2026). Split a group into clusters of
        # points within SPLIT_DIST of each other, so far-apart places keep their
        # own dot instead of one averaged dot between them.
        for idx in _split_far(g["pts"]):
            xs = [g["pts"][i][0] for i in idx]
            ys = [g["pts"][i][1] for i in idx]
            cx, cy = sum(xs) / len(xs), sum(ys) / len(ys)
            px, py = to_px(cx, cy)
            rows.append({"region": region, "marker": marker, "source_type": stype,
                         "count": len(idx), "x": cx, "y": cy, "px": px, "py": py,
                         "refs": [g["refs"][i] for i in idx]})
            if any(g["kinds"]):
                rows[-1]["kinds"] = {k: sum(g["kinds"][i] == k for i in idx) for k in KIND_ORDER}
    rows.sort(key=lambda r: (r["region"], r["marker"], r["source_type"]))
    for i, r in enumerate(rows, 1):
        r["n"] = i
    return rows


def cluster_by_stop(pts, to_px, conn, spaces):
    """Pages with numbered stops: one dot per STOP, numbered as on the page. A stop
    inside a building goes at the door nearest its fast travel point (cyan diamond),
    so every number in the region is on the map. No door and no marker (expeditions)
    means no dot; the interior map covers those."""
    marks = {l: (x, y) for x, y, l in conn.execute(
        "SELECT x, y, label FROM MapMarker WHERE spaceFormID=?", (APPALACHIA_SPACE,))}

    def door(space, ft):
        seen, todo, found = {space}, [space], []
        while todo and not found:
            nxt = []
            for s in todo:
                for sf, x, y in conn.execute(
                        "SELECT spaceFormID, x, y FROM Position WHERE teleportsToFormID=?", (s,)):
                    if sf == APPALACHIA_SPACE:
                        found.append((x, y))
                    elif sf not in seen:
                        seen.add(sf)
                        nxt.append(sf)
            todo = nxt
        m = marks.get(ft)
        if not m:
            return None
        found.sort(key=lambda p: math.hypot(p[0] - m[0], p[1] - m[1]))
        # A "door" far from the fast travel point is a quest teleport, not the entrance.
        return found[0] if found and math.hypot(found[0][0] - m[0], found[0][1] - m[1]) < 10000 else m

    groups = OrderedDict()
    for p in sorted((p for p in pts if p.get("stop")), key=lambda p: p["stop"]["n"]):
        groups.setdefault(p["stop"]["n"], []).append(p)
    rows = []
    for n, g in groups.items():
        inside = g[0]["space"] != APPALACHIA_SPACE
        if inside:
            at = door(g[0]["space"], g[0]["stop"].get("ft") or "")
            if not at:
                continue
            cx, cy = at
        else:
            cx = sum(p["x"] for p in g) / len(g)
            cy = sum(p["y"] for p in g) / len(g)
        px, py = to_px(cx, cy)
        rows.append({"n": n, "region": g[0]["region"], "marker": g[0]["stop"].get("ft") or g[0]["marker"],
                     "source_type": "inside" if inside else g[0]["source_type"], "count": len(g),
                     "x": cx, "y": cy, "px": px, "py": py, "refs": [p["ref"] for p in g]})
    # Stops one after the other behind the same door share one dot: "68-72".
    out = []
    for r in rows:
        q = out[-1] if out else None
        if (q and q["source_type"] == r["source_type"] == "inside"
                and (q["x"], q["y"]) == (r["x"], r["y"]) and q["last"] == r["n"] - 1):
            q["n"] = f"{str(q['n']).split('-')[0]}-{r['n']}"
            q["count"] += r["count"]
            q["refs"] += r["refs"]
            q["last"] = r["n"]
        else:
            out.append(dict(r, last=r["n"]))
    return out


def legend_rows(rows):
    """Per-source-type totals for the legend, biggest bucket first."""
    tally = defaultdict(int)
    for r in rows:
        tally[r.get("source_type", "")] += r["count"]
    return [(type_label(t), n, type_colour(t), type_shape(t))
            for t, n in sorted(tally.items(), key=lambda kv: (-kv[1], kv[0]))]


def spread_dots(rows, keep_direction=False):
    """Nudge dots that sit on top of each other apart, so every dot can be seen.

    Two source types at one marker (a loose egg and a nest at the same POI) cluster
    to almost the same pixel, and the second dot hid the first. Dots closer than one
    dot-width are spread round a small ring centred on where they were."""
    import math
    groups, used = [], set()
    for i, a in enumerate(rows):
        if i in used:
            continue
        g = [i]
        used.add(i)
        for j in range(i + 1, len(rows)):
            if j in used:
                continue
            b = rows[j]
            if any(math.hypot(rows[k]["px"] - b["px"], rows[k]["py"] - b["py"]) < DOT_D
                   for k in g):
                g.append(j)
                used.add(j)
        groups.append(g)
    for g in groups:
        if len(g) < 2:
            continue
        cx = sum(rows[k]["px"] for k in g) / len(g)
        cy = sum(rows[k]["py"] for k in g) / len(g)
        rad = DOT_D * 0.75 if len(g) == 2 else DOT_D
        if keep_direction:
            # keep each dot on the side it really is (Brain in a Jar 1 north of 2, 7 Nov 2026):
            # ring order follows the real angles, starting from the first dot's real angle
            real = {k: math.atan2(rows[k]["py"] - cy, rows[k]["px"] - cx) for k in g}
            g = sorted(g, key=lambda k: real[k])
            a0 = real[g[0]]
            for n, k in enumerate(g):
                ang = a0 + 2 * math.pi * n / len(g)
                rows[k]["px"] = cx + rad * math.cos(ang)
                rows[k]["py"] = cy + rad * math.sin(ang)
            continue
        for n, k in enumerate(g):
            ang = math.pi + 2 * math.pi * n / len(g)
            rows[k]["px"] = cx + rad * math.cos(ang)
            rows[k]["py"] = cy + rad * math.sin(ang)


def place_labels(d, rows, font, gap=None):
    """Pick a spot for each number that doesn't sit on another number or dot.

    Tries right, left, above, below, then the four corners, and keeps the first
    that is clear. Fixes numbers printed over each other (Deathclaw Egg #8 / #11
    on The Mire). Sets r["label_xy"] (where to draw) and r["label_box"] (what it
    covers, so the region tile crop can include the whole number)."""
    taken = [(r["px"] - DOT_D / 2, r["py"] - DOT_D / 2,
              r["px"] + DOT_D / 2, r["py"] + DOT_D / 2) for r in rows]

    def hits(b):
        return any(not (b[2] <= t[0] or b[0] >= t[2] or b[3] <= t[1] or b[1] >= t[3])
                   for t in taken)

    numbers = gap is None
    for r in rows:
        bb = d.textbbox((0, 0), str(r["n"]), font=font)
        w, h = bb[2] - bb[0], bb[3] - bb[1]
        ox, oy = bb[0], bb[1]
        # gap=None keeps the old spacing (numbers). Callers with long text labels
        # pass a bigger gap: at 0.6 the label box clips its own dot by 0.4 px, so
        # every spot "hits" and the label is pushed out a whole label-width.
        gap = DOT_D * 0.6 if gap is None else gap
        px, py = r["px"], r["py"]
        spots = [(px + gap, py - h / 2), (px - gap - w, py - h / 2),
                 (px - w / 2, py - gap - h), (px - w / 2, py + gap),
                 (px + gap, py - gap - h), (px - gap - w, py - gap - h),
                 (px + gap, py + gap), (px - gap - w, py + gap)]
        choice = spots[0]
        for step in ((1,) if numbers else (1, 2, 3)):
            found = None
            for sx, sy in spots:
                # step 2 / 3 push the same spot further out, one label-width at a time
                push = (step - 1) * (w + 8)
                sx2 = sx + push if sx >= px else sx - push
                sy2 = sy
                box = (sx2 - 4, sy2 - 4, sx2 + w + 4, sy2 + h + 4)
                if not hits(box):
                    found = (sx2, sy2)
                    break
            if found:
                choice = found
                break
        else:
            # Crowded corner: look further out, all the way round, nearest first, so a number
            # stays beside its own dot.
            for reach in [1.2 + 0.2 * i for i in range(50)]:
                ring = [(px - w / 2 + math.cos(a * math.pi / 8) * reach * DOT_D,
                         py - h / 2 + math.sin(a * math.pi / 8) * reach * DOT_D) for a in range(16)]
                free = [q for q in ring if not hits((q[0] - 4, q[1] - 4, q[0] + w + 4, q[1] + h + 4))]
                if free:
                    choice = free[0]
                    break
        lx, ly = choice
        r["label_box"] = (lx - 4, ly - 4, lx + w + 4, ly + h + 4)
        taken.append(r["label_box"])
        r["label_xy"] = (lx - ox, ly - oy)


# Region tiles are cut from a numbered copy WITHOUT the legend box (31 Oct 2026):
# cutting them from the saved numbered map put a slice of the legend in the corner of
# any region near the top-left (Scorchbeast Toxic Valley / Savage Divide tiles).
# render_exterior() keeps returning (plain, numbered) so no caller changes; the
# legend-free copy is looked up here by render_region_tiles().
_TILE_SRC = {}


def render_exterior(bg_path, rows, title, out_plain, out_numbered):
    base = Image.open(bg_path).convert("RGB")
    if base.size != (S, S):
        base = base.resize((S, S), Image.LANCZOS)

    spread_dots(rows)

    plain = base.copy()
    d = ImageDraw.Draw(plain)
    for r in rows:
        if r.get("kinds"):
            draw_kinds(d, r["px"], r["py"], r["kinds"])
            continue
        draw_dot(d, r["px"], r["py"], fill=type_colour(r.get("source_type", "")),
                 shape=type_shape(r.get("source_type", "")))
    dotted = plain.copy()                      # dots only, no legend (for tiles)
    kinds = any(r.get("kinds") for r in rows)
    if not kinds:
        draw_legend(plain, title, legend_rows(rows))
    finish = (lambda im: kinds_strip(im, title, rows)) if kinds else (lambda im: im)
    os.makedirs(os.path.dirname(out_plain), exist_ok=True)
    # Watermarked on the way out — see src/map_watermark.py. Maps of ours were
    # being reposted uncredited, so nothing leaves this script unmarked.
    finish(map_watermark.apply(plain)).save(out_plain, "JPEG", quality=88, optimize=True)

    numbered = plain.copy()
    dn = ImageDraw.Draw(numbered)
    f = _font(56)
    # Numbered-stop pages keep each number tight against its own dot (the default gap
    # pushes every number out a full label width, so 53 read as the number of dot 37).
    place_labels(dn, rows, f, gap=DOT_D * 0.75 if kinds or any("last" in r for r in rows) else None)
    for r in rows:
        draw_outlined_text(dn, r["label_xy"], str(r["n"]), f, w=3)
    os.makedirs(os.path.dirname(out_numbered), exist_ok=True)
    finish(map_watermark.apply(numbered)).save(out_numbered, "JPEG", quality=88, optimize=True)
    dt = ImageDraw.Draw(dotted)
    for r in rows:
        draw_outlined_text(dt, r["label_xy"], str(r["n"]), f, w=3)
    _TILE_SRC.clear()
    _TILE_SRC[id(numbered)] = dotted
    return plain, numbered


def render_region_tiles(numbered_img, rows, boxes, to_px, out_dir, slug,
                        name_fn=None):
    """Crop one tile per region out of the numbered map — ONE file per region.

    `name_fn` names the tile, and both callers pass the name the site expects:
    `<region-slug>-spawn-map.jpg` for the fixed-spawn tiles, `<region-slug>-chance-map.jpg`
    for the chance tiles, so uploading is a straight drag into the item's guide-images
    folder. An earlier version also wrote a `<Region>_<slug>.jpg` archive copy of every
    tile, which was byte-identical to the file beside it — don't bring it back."""
    os.makedirs(out_dir, exist_ok=True)
    made = []
    by_region = defaultdict(list)
    for r in rows:
        by_region[r["region"]].append(r)

    for region, rrows in sorted(by_region.items()):
        box = boxes.get(region)
        if box:
            x0, y0 = to_px(box[0], box[3])
            x1, y1 = to_px(box[2], box[1])
        else:
            xs = [r["px"] for r in rrows]; ys = [r["py"] for r in rrows]
            x0, x1 = min(xs), max(xs); y0, y1 = min(ys), max(ys)
        # Grow the crop to take in every dot AND its number. A dot sitting on the
        # region's edge used to have its number sliced off the tile (Radstag #20 on
        # The Mire), because the crop followed the region box, not what was drawn.
        for r in rrows:
            lb = r.get("label_box") or (r["px"], r["py"], r["px"], r["py"])
            x0 = min(x0, r["px"] - DOT_D, lb[0]); y0 = min(y0, r["py"] - DOT_D, lb[1])
            x1 = max(x1, r["px"] + DOT_D, lb[2]); y1 = max(y1, r["py"] + DOT_D, lb[3])
        pad = 120
        x0 = max(0, int(x0 - pad)); y0 = max(0, int(y0 - pad))
        x1 = min(S, int(x1 + pad)); y1 = min(S, int(y1 + pad))
        if x1 - x0 < 200 or y1 - y0 < 200:
            cxm = (x0 + x1) // 2; cym = (y0 + y1) // 2
            x0, x1 = max(0, cxm - 400), min(S, cxm + 400)
            y0, y1 = max(0, cym - 400), min(S, cym + 400)

        crop = _TILE_SRC.get(id(numbered_img), numbered_img).crop((x0, y0, x1, y1))
        w, h = crop.size
        crop = crop.resize((TILE_WIDTH, max(1, int(h * TILE_WIDTH / w))), Image.LANCZOS)
        rslug = region.replace(" ", "")
        path = os.path.join(out_dir, name_fn(region) if name_fn else f"{rslug}_{slug}.jpg")
        # A region tile is a crop of the full map, so it carries the mark too.
        crop = map_watermark.apply(crop, corner="bottom-left")
        if any(r.get("kinds") for r in rrows):
            crop = kinds_strip(crop, f"{type_page_title(slug)} - {region}", rrows)
        crop.save(path, "JPEG", quality=88, optimize=True)

        with open(os.path.join(out_dir, f"{rslug}_coords.csv"), "w",
                  newline="", encoding="utf-8") as fh:
            w_ = csv.writer(fh)
            w_.writerow(["n", "region", "marker", "source_type", "count",
                         "game_x", "game_y", "refs"])
            for r in rrows:
                w_.writerow([r["n"], r["region"], r["marker"],
                             r.get("source_type", ""), r["count"],
                             round(r["x"], 1), round(r["y"], 1), " ".join(r["refs"])])
        made.append((region, path))
    return made


QTY_FONT = 118                 # number height setting on a 2600-wide region tile


INSIDE_FILL = (255, 255, 255)  # internal spawns on the quantity tiles (Duchess, 24 Dec 2026)


def inside_rows(pts, to_px, conn):
    """One row per way in, for the spawns behind a load screen: how many are inside, at
    the outside door (Executive's Apartment sits on Athens). A room only reached through
    another interior uses that interior's door, so both share one number. No outside
    door and no map marker (expeditions) = no number; the interior map covers those."""
    marks = [(l, x, y) for l, x, y in conn.execute(
        "SELECT label, x, y FROM MapMarker WHERE spaceFormID=?", (APPALACHIA_SPACE,))]

    def door(space, marker):
        seen, todo, found = {space}, [space], []
        while todo and not found:
            nxt = []
            for s in todo:
                for sf, x, y in conn.execute(
                        "SELECT spaceFormID, x, y FROM Position WHERE teleportsToFormID=?", (s,)):
                    if sf == APPALACHIA_SPACE:
                        found.append((x, y))
                    elif sf not in seen:
                        seen.add(sf)
                        nxt.append(sf)
            todo = nxt
        own = [(x, y) for l, x, y in marks if l == marker]
        if own:
            near = [(math.hypot(d[0] - m[0], d[1] - m[1]), d) for d in found for m in own]
            # a "door" far from its own marker is a quest teleport, not the entrance
            return min(near)[1] if near and min(near)[0] < 10000 else own[0]
        return min(found, key=lambda d: min(math.hypot(d[0] - x, d[1] - y)
                                            for _l, x, y in marks)) if found else None

    def way_in(space, marker):
        at = door(space, marker)
        if at:
            return at
        # An instanced copy (WatogaCivicCenterDungeon, "Watoga Raider Arena") has no door
        # of its own: use the building it copies (WatogaCivicCenter01).
        eid = (conn.execute("SELECT spaceEditorID FROM Space WHERE spaceFormID=?",
                            (space,)).fetchone() or [""])[0]
        if not eid.endswith("Dungeon"):
            return None
        for sid, name in conn.execute(
                "SELECT spaceFormID, spaceDisplayName FROM Space WHERE spaceEditorID LIKE ? "
                "AND spaceFormID<>? ORDER BY spaceEditorID", (eid[:-7] + "%", space)).fetchall():
            at = door(sid, name)
            if at:
                return at
        return None

    groups, missing = OrderedDict(), []
    for p in pts:
        if p["space"] == APPALACHIA_SPACE:
            continue
        at = way_in(p["space"], p["marker"])
        if at:
            groups.setdefault((p["region"], at), []).append(p)
        else:
            missing.append(p["marker"])
    if missing:
        print(f"    no outside door, left off the tiles: {', '.join(sorted(set(missing)))}")
    rows = []
    for (region, (x, y)), g in groups.items():
        px, py = to_px(x, y)
        rows.append({"n": "", "region": region, "source_type": "inside", "count": len(g),
                     "marker": " + ".join(sorted({p["marker"] for p in g})),
                     "x": x, "y": y, "px": px, "py": py, "refs": [p["ref"] for p in g]})
    return rows


def qty_tiles_ok(rows):
    """Quantity numbers suit every page EXCEPT the ones whose tiles carry their own
    meaning: numbered stops (the number is the stop on the page) and the sliced
    Salt / Pepper / Sugar / Spices dots."""
    return bool(rows) and not any("last" in r or r.get("kinds") for r in rows)


def _qty_boxes(d, rows, font):
    """Number boxes at their real spots, nudged apart only where two would overlap."""
    out = []
    for r in rows:
        b = d.textbbox((0, 0), str(r["count"]), font=font, anchor="mm", stroke_width=9)
        out.append([r["tx"], r["ty"], (b[2] - b[0]) / 2 + 3, (b[3] - b[1]) / 2 + 3])
    for _ in range(60):
        moved = False
        for i in range(len(out)):
            for j in range(i + 1, len(out)):
                a, b = out[i], out[j]
                ox = a[2] + b[2] - abs(a[0] - b[0])
                oy = a[3] + b[3] - abs(a[1] - b[1])
                if ox <= 0 or oy <= 0:
                    continue
                k = 0 if ox <= oy else 1
                push = (ox if k == 0 else oy) / 2 + 0.5
                lo, hi = (a, b) if a[k] <= b[k] else (b, a)
                lo[k] -= push
                hi[k] += push
                moved = True
        if not moved:
            break
    return out


def _badge_size():
    """(right edge, distance from the bottom to the top edge) of the logo box on a tile."""
    if not _BADGE:
        im = Image.new("RGB", (TILE_WIDTH, 1600))
        x0, y0, x1, y1 = map_watermark.apply(im, corner="bottom-left", tile=False).getbbox()
        _BADGE.append((x1, 1600 - y0))
    return _BADGE[0]


_BADGE = []


def render_qty_tiles(bg_path, rows, boxes, to_px, out_dir, title, name_fn, kind="Fixed Spawns"):
    """THE fixed-spawn region tiles (Duchess, 24 Dec 2026): no dots. Each spot shows HOW
    MANY spawn there, in yellow, on the spot itself, with the title box top-left:
    "<Item>" / "# <Region> Fixed Spawns (N)". N counts this region's outdoor spawns, and
    only this region's numbers are drawn: a spot over the border goes on its own region's
    tile (Duchess: the game files decide the region). The page's main kind of spawn is always
    yellow; any other kind on the same page (nest, loose pie ...) gets its own colour and
    its own box line."""
    os.makedirs(out_dir, exist_ok=True)
    base = Image.open(bg_path).convert("RGB")
    if base.size != (S, S):
        base = base.resize((S, S), Image.LANCZOS)
    rows = [dict(r) for r in rows]
    for r in rows:
        r["px"], r["py"] = to_px(r["x"], r["y"])      # real spot, not the spread-out dot
    font = _font(QTY_FONT)
    plain_types = {"", "static", "direct", "placement"} | ({"chance"} if "Chance" in kind else set())
    total = defaultdict(int)
    for r in rows:
        total[r.get("source_type", "")] += r["count"]
    inside = total.pop("inside", 0)                       # always white, never the main colour
    colour, spare = {}, [(0, 209, 255), (255, 255, 255), (255, 138, 30), (76, 217, 100)]
    second = PAGE_TYPE_COLOURS.get(_PAGE["slug"], {})     # a kind given its own colour is never the yellow one
    for t in sorted(total, key=lambda t: (t in second, -total[t], t)):
        c = DOT_FILL if not colour else type_colour(t)
        if c in colour.values():
            c = next((v for v in spare if v not in colour.values()), c)
        colour[t] = c
    colour["inside"] = INSIDE_FILL
    outside_label = ("External " if inside else "") + kind
    made = []
    for region in sorted({r["region"] for r in rows}):
        mine = [r for r in rows if r["region"] == region]
        xs, ys = [r["px"] for r in mine], [r["py"] for r in mine]
        x0, y0, x1, y1 = min(xs), min(ys), max(xs), max(ys)
        if boxes.get(region):
            b = boxes[region]
            (bx0, by0), (bx1, by1) = to_px(b[0], b[3]), to_px(b[2], b[1])
            x0, y0, x1, y1 = min(x0, bx0), min(y0, by0), max(x1, bx1), max(y1, by1)
        elif max(x1 - x0, y1 - y0) < 600:
            x0, y0, x1, y1 = x0 - 200, y0 - 200, x1 + 200, y1 + 200
        x0, y0 = max(0, int(x0 - 120)), max(0, int(y0 - 120))
        x1, y1 = min(S, int(x1 + 120)), min(S, int(y1 + 120))
        k = TILE_WIDTH / (x1 - x0)

        tally = defaultdict(int)
        for r in mine:
            tally[r.get("source_type", "")] += r["count"]
        key = []
        for t, n in sorted(tally.items(), key=lambda kv: (kv[0] == "inside", -kv[1], kv[0])):
            own = t in PAGE_TYPE_LABELS.get(_PAGE["slug"], {})
            label = ("Internal " + kind if t == "inside" else
                     ("External " if inside else "") + type_label(t)
                     if own or t not in plain_types else outside_label)
            key.append({"text": f"{region} {label} ({n})",
                        "swatch": (lambda c: lambda d, cx, cy, size: d.text(
                            (cx, cy), "#", font=_font(int(size * 1.7)), fill=c, anchor="mm"))(colour[t])})
        lw, lh = map_style.legend_size(TILE_WIDTH, title, key)
        m = TILE_WIDTH * map_style.MARGIN_U / 1000

        # Show more map above when the title box would sit on a number.
        probe = ImageDraw.Draw(Image.new("RGB", (8, 8)))
        for _ in range(6):
            h = int((y1 - y0) * k)
            seen = []
            for r in mine:
                r["tx"], r["ty"] = (r["px"] - x0) * k, (r["py"] - y0) * k
                seen.append(r)
            whole = list(zip(seen, _qty_boxes(probe, seen, font)))
            under = [p for _r, p in whole if p[0] - p[2] < m + lw + 10 and p[1] - p[3] < m + lh + 10]
            if not under or y0 <= 0:
                break
            y0 = max(0, y0 - int(math.ceil((m + lh + 20 - min(p[1] - p[3] for p in under)) / k)))

        # And more map below when the logo box would sit on one (Honey, Skyline Valley, 31 Dec 2026).
        bw, bh = _badge_size()
        low = [p[1] + p[3] for _r, p in whole
               if p[0] - p[2] < bw + 10 and p[1] + p[3] > h - bh - 10]
        if low and y1 < S:
            y1 = min(S, y1 + int(math.ceil((max(low) - (h - bh - 20)) / k)))
            h = int((y1 - y0) * k)

        im = base.crop((x0, y0, x1, y1)).resize((TILE_WIDTH, h), Image.LANCZOS)
        im = map_watermark.apply(im, corner="bottom-left")
        d = ImageDraw.Draw(im)
        for r, p in whole:
            d.text((p[0], p[1]), str(r["count"]), font=font, anchor="mm", stroke_width=9,
                   fill=colour[r.get("source_type", "")], stroke_fill=(0, 0, 0))
        map_style.legend(im, title, key, avoid=[(p[0], p[1]) for p in under])
        path = os.path.join(out_dir, name_fn(region))
        im.save(path, "JPEG", quality=88, optimize=True)
        with open(os.path.join(out_dir, f"{region.replace(' ', '')}_coords.csv"), "w",
                  newline="", encoding="utf-8") as fh:
            w_ = csv.writer(fh)
            w_.writerow(["n", "region", "marker", "source_type", "count",
                         "game_x", "game_y", "refs"])
            for r in mine:
                w_.writerow([r["n"], r["region"], r["marker"], r.get("source_type", ""), r["count"],
                             round(r["x"], 1), round(r["y"], 1), " ".join(r["refs"])])
        made.append((region, path))
    return made


QTY_FULL_FONT = 92             # number height setting on the 4096 full map


def render_qty_full(bg_path, rows, title, out, kind="Fixed Spawns"):
    """The 4096 full map with quantity numbers in place of dots, like the region tiles:
    yellow = external, white = internal (at the outside door). Duchess, 28 Dec 2026."""
    im = Image.open(bg_path).convert("RGB")
    if im.size != (S, S):
        im = im.resize((S, S), Image.LANCZOS)
    im = map_watermark.apply(im)
    d = ImageDraw.Draw(im)
    font = _font(QTY_FULL_FONT)
    rows = [dict(r, tx=r["px"], ty=r["py"]) for r in rows]
    n = defaultdict(int)
    for r in rows:
        n[r["source_type"]] += r["count"]
    second = PAGE_TYPE_COLOURS.get(_PAGE["slug"], {})      # Honey Beasts, Port-A-Diners ...
    named = PAGE_TYPE_LABELS.get(_PAGE["slug"], {})
    fill = {t: INSIDE_FILL if t == "inside" else second.get(t) or DOT_FILL for t in n}
    key, groups = [], OrderedDict()
    for t in sorted(n, key=lambda t: (t == "inside", t in second, -n[t], t)):
        label = (f"Internal {kind}" if t == "inside" else
                 ("External " if n.get("inside") else "") + type_label(t) if t in named else f"External {kind}")
        groups[(label, fill[t])] = groups.get((label, fill[t]), 0) + n[t]
    for (label, c), many in groups.items():
        if many:
            key.append({"text": f"{label} ({many})",
                        "swatch": (lambda c: lambda d, cx, cy, size: d.text(
                            (cx, cy), "#", font=_font(int(size * 1.7)), fill=c, anchor="mm"))(c)})
    boxes = _qty_boxes(d, rows, font)
    for r, p in zip(rows, boxes):
        d.text((p[0], p[1]), str(r["count"]), font=font, anchor="mm", stroke_width=8,
               fill=fill[r["source_type"]], stroke_fill=(0, 0, 0))
    map_style.legend(im, title, key, avoid=[(p[0], p[1]) for p in boxes])
    os.makedirs(os.path.dirname(out), exist_ok=True)
    im.save(out, "JPEG", quality=88, optimize=True)


def _region_slug(name):
    return re.sub(r"-+$", "", re.sub(r"[^a-z0-9]+", "-", str(name or "").lower()).lstrip("-"))


def load_chance_points(slug, source):
    """Points for the Chance to Spawn maps, from the doc's chance_spawns refs.

    These are the shared-loot-pool placements (spawn-guide 9k) — the place is real
    but the item is a roll, so they are NEVER drawn on the fixed-spawn tiles. The
    page lists them by name only and links out to these maps, one per ITEM per
    region: a shared blank region tile would have to carry every farming page's
    points at once, which is useless."""
    dist, geo_p = source_paths(slug, source)
    if not os.path.exists(dist):
        return "", []
    data = json.load(open(dist, encoding="utf-8"))
    geo = load_geo(geo_p)
    pts = []
    # Only the families whose chance_spawns carry `regions[].markers[].refs` can be
    # drawn. Meat / plants / insects list chance points as a flat `locations[]` with
    # no refs, so there is nothing to resolve through the geo cache and they get no
    # chance maps — that is a data gap, not a render failure.
    for reg in (data.get("chance_spawns") or {}).get("regions", []):
        for m in reg.get("markers", []):
            name = m.get("name", "") if isinstance(m, dict) else str(m)
            for ref in (m.get("refs") or []) if isinstance(m, dict) else []:
                g = geo.get(str(int(ref, 16)))
                if not g:
                    continue
                pts.append({"ref": ref, "space": int(g["space"]),
                            "x": float(g["x"]), "y": float(g["y"]),
                            "region": reg.get("region", ""), "marker": name,
                            "label": "", "source_type": "chance"})
    return data.get("name", slug), pts


def render_chance(slug, source, out_root, spaces, boxes):
    """Per-item chance maps: one full map + one tile per region.

    Tiles are named EXACTLY as the site expects them, so uploading is a straight
    drag into the item's guide-images folder:
        <region-slug>-chance-map.jpg   ->   .../guide-images/<cat>/<item>/<same>.avif
    """
    name, pts = load_chance_points(slug, source)
    ext = [p for p in pts if p["space"] == APPALACHIA_SPACE]
    if not ext:
        return []

    out_dir = os.path.join(out_root, "05 Chance Maps")
    os.makedirs(out_dir, exist_ok=True)
    to_px = projector(spaces[APPALACHIA_SPACE])
    rows = cluster_by_marker(ext, to_px)
    bg = icon_background(to_px)

    _plain, numbered = render_exterior(
        bg, rows, f"{name} — chance spawns",
        os.path.join(out_dir, f"{slug}_chance.jpg"),
        os.path.join(out_dir, f"{slug}_chance_numbered.jpg"))

    tiles = render_region_tiles(numbered, rows, boxes, to_px, out_dir, slug,
                                name_fn=lambda r: f"{_region_slug(r)}-chance-map.jpg")
    return tiles


def render_own_chance(name, key, root, rows, inside, bg, to_px, boxes):
    """A page that splits its spots (doc["chance_items"]): the ones under 100% get their own
    full, numbered and region maps in 05 Chance Maps, never mixed with the fixed ones
    (28 Dec 2026). `rows` = outdoor markers, `inside` = inside_rows()."""
    out = os.path.join(root, "05 Chance Maps")
    os.makedirs(out, exist_ok=True)
    qty = rows + inside
    tiles = render_qty_tiles(bg, qty, boxes, to_px, out, name,
                             lambda r: f"{_region_slug(r)}-chance-map.jpg", kind="Chance Spawns")
    full = os.path.join(out, f"{key}-chance-map.jpg")
    if rows:
        render_exterior(bg, rows, name, full, os.path.join(out, f"{key}-chance-map_numbered.jpg"))
    full_qty(bg, qty, to_px, name, full, "Chance Spawns")
    return tiles


def full_qty(bg, qty, to_px, name, path, kind="Fixed Spawns"):
    """Full map with quantity numbers, each at its real spot, not the spread-out dot."""
    rows = [dict(r) for r in qty]
    for r in rows:
        r["px"], r["py"] = to_px(r["x"], r["y"])
    render_qty_full(bg, rows, name, path, kind)


def chance_item_points(slug, source):
    """(is this page split?, points of its own chance spots)."""
    dist, geo_p = source_paths(slug, source)
    data = json.load(open(dist, encoding="utf-8"))
    geo, pts = load_geo(geo_p), []
    for reg in [r for c in data.get("chance_items") or [] for r in c["regions"]]:
        for loc in reg["locations"]:
            for ref in loc["refs"]:
                g = geo[str(int(ref, 16))]
                pts.append({"ref": ref, "space": int(g["space"]), "x": float(g["x"]), "y": float(g["y"]),
                            "region": reg["region"], "marker": loc["marker"], "label": "",
                            "source_type": "chance"})
    return isinstance(data.get("chance_items"), list), pts


def render_interiors(pts, spaces, out_dir, slug, item_name):
    interiors = defaultdict(list)
    for p in pts:
        if p["space"] != APPALACHIA_SPACE:
            interiors[p["space"]].append(p)
    if not interiors:
        return []

    os.makedirs(out_dir, exist_ok=True)
    made, csv_rows = [], []
    used_names = {}      # file name -> how many cells already use it
    for space_id, ipts in sorted(interiors.items(), key=lambda kv: -len(kv[1])):
        sp = spaces.get(space_id)
        if not sp:
            csv_rows.append([space_id, "(unknown space)", "", len(ipts), 0, "no Space row"])
            continue
        # The new-character rooms are copies of one place: one map is enough.
        if sp["name"] == "Vault 76" and "vault-76" in used_names:
            csv_rows.append([sp["edid"], sp["name"], ipts[0]["region"], len(ipts), 0,
                             "same room as the Vault 76 map"])
            continue
        bg = os.path.join(MAPPALACHIA, "img", "cell", f"{sp['edid']}.jpg")
        if not os.path.exists(bg):
            csv_rows.append([sp["edid"], sp["name"], ipts[0]["region"], len(ipts), 0,
                             "no cell image in Mappalachia"])
            continue

        _PAGE["mixed"] = len({p.get("source_type") == "chance" for p in ipts}) == 2
        img = Image.open(bg).convert("RGB")
        if img.size != (S, S):
            img = img.resize((S, S), Image.LANCZOS)
        to_px = projector(sp)
        d = ImageDraw.Draw(img)

        drawn = 0
        for p in ipts:
            px, py = to_px(p["x"], p["y"])
            if -DOT_D <= px <= S + DOT_D and -DOT_D <= py <= S + DOT_D:
                draw_dot(d, px, py, fill=type_colour(p.get("source_type", "")),
                         shape=type_shape(p.get("source_type", "")))
                drawn += 1
        # Numbered stops: one number per stop, beside its dots.
        nums = OrderedDict()
        for p in ipts:
            if p.get("stop"):
                nums.setdefault(p["stop"]["n"], []).append(to_px(p["x"], p["y"]))
        if nums:
            nrows = [{"n": n, "px": sum(q[0] for q in v) / len(v), "py": sum(q[1] for q in v) / len(v)}
                     for n, v in nums.items()]
            nf = _font(110)
            place_labels(d, nrows, nf, gap=DOT_D * 0.9)
            for r in nrows:
                draw_outlined_text(d, r["label_xy"], str(r["n"]), nf, w=5)
        tally = defaultdict(int)
        for p in ipts:
            tally[p.get("source_type", "")] += 1
        draw_legend(img, f"{sp['name']}",
                    [((type_label(t) if t.startswith("kind-") or item_name.lower() in type_label(t).lower()
                       else f"{item_name} — {type_label(t)}"), n, type_colour(t), type_shape(t))
                     for t, n in sorted(tally.items(), key=lambda kv: (-kv[1], kv[0]))])

        # Written under the name the site uses — <region>-<cell name>-cell-map.jpg —
        # so the folder holds ONE copy (31 Oct 2026; Radstag/Deathclaw Egg were
        # renamed by hand before). interior_cells.csv's `file` column records it.
        fname = f"{_region_slug(ipts[0]['region'])}-{_region_slug(sp['name'])}-cell-map.jpg"
        # Two different cells can share a display name (Emmett Mountain Disposal
        # Site); the second one used to overwrite the first one's map.
        used_names[_region_slug(sp["name"])] = 1
        used_names[fname] = used_names.get(fname, 0) + 1
        if used_names[fname] > 1:
            fname = fname.replace("-cell-map.jpg", f"-{used_names[fname]}-cell-map.jpg")
        path = os.path.join(out_dir, fname)
        if INTERIOR_SIZE != S:
            img = img.resize((INTERIOR_SIZE, INTERIOR_SIZE), Image.LANCZOS)
        # Interior-cell images are small, so the badge would swamp them — the
        # repeating tile alone carries the credit here.
        map_watermark.apply(img, badge=False).save(
            path, "JPEG", quality=INTERIOR_QUALITY, optimize=True)
        made.append((sp["edid"], path))
        csv_rows.append([sp["edid"], sp["name"], ipts[0]["region"], len(ipts), drawn,
                         "" if drawn == len(ipts) else "some coords fell outside the cell image",
                         fname])

    with open(os.path.join(out_dir, "interior_cells.csv"), "w",
              newline="", encoding="utf-8") as fh:
        w_ = csv.writer(fh)
        w_.writerow(["cell_edid", "display_name", "region", "total_spawns", "markers_drawn", "note",
                     "file"])
        w_.writerows(csv_rows)
    return made


# ---------------------------------------------------------------- driver

def icon_background(to_px):
    """The house background with the in-game map-marker icons on it, under the dots, so
    readers can find each spot by its icon (Duchess, Oct 2026). EVERY outdoor map uses
    this: fixed, chance and Pre-War Food (24 Dec 2026 - the last two were missed).
    Falls back to the plain map, with a warning, if the icons can't be drawn."""
    bg = map_style.BACKGROUND
    try:
        import render_event_swap_maps as _ESW
        # --channel pts: the game's own PTS markers (dist/pts/locations), so new
        # PTS locations show and cut ones don't. Default: Mappalachia's (live).
        marks = _ESW.channel_marker_icons("pts") if _PAGE.get("channel") == "pts" else None
        return _ESW._icon_background(bg, to_px, marks=marks)
    except Exception as e:
        print(f"  [WARN] map-marker icons skipped ({e})")
        return bg


def render_set(slug, source, out_root, conn, spaces, boxes, verbose=True):
    name, page_title, pts = load_points(slug, source)
    pts, dropped = apply_base_filter(slug, source, pts)
    pts, off_map = filter_mappable(pts)
    if source in NO_AMBUSH_SOURCES:
        n_amb = sum(1 for p in pts if p.get("source_type") == "ambush")
        pts = [p for p in pts if p.get("source_type") != "ambush"]
        if n_amb:
            off_map = dict(off_map)
            off_map["ambush-removed"] = n_amb

    ext = [p for p in pts if p["space"] == APPALACHIA_SPACE]
    to_px = projector(spaces[APPALACHIA_SPACE])
    rows = (cluster_by_stop(pts, to_px, conn, spaces) if any(p.get("stop") for p in pts)
            else cluster_by_marker(ext, to_px))

    os.makedirs(out_root, exist_ok=True)
    split, low = chance_item_points(slug, source)
    _PAGE["slug"], _PAGE["title"], _PAGE["split"] = slug, name, split
    bg = icon_background(to_px)

    p_plain = os.path.join(out_root, "01 Full Maps (4096)", f"{slug}.jpg")
    p_num = os.path.join(out_root, "02 Numbered Maps (4096)", f"{slug}_numbered.jpg")
    plain, numbered = render_exterior(bg, rows, name, p_plain, p_num) if rows or not split else (None, None)

    t_dir, t_name = os.path.join(out_root, "03 Region Tiles"), (lambda r: f"{_region_slug(r)}-spawn-map.jpg")
    if qty_tiles_ok(rows):         # yellow "how many" numbers, no dots (24 Dec 2026)
        tiles = render_qty_tiles(bg, rows + inside_rows(pts, to_px, conn), boxes, to_px,
                                 t_dir, name, t_name)
    else:
        tiles = render_region_tiles(numbered, rows, boxes, to_px, t_dir, slug, name_fn=t_name)
    ints = render_interiors(pts + low, spaces, os.path.join(out_root, "04 Interior Maps"), slug, name)
    # Sugar Bombs keeps every spot as fixed (Duchess), so it has no chance_items, but its
    # full map gets the same yellow / white counts as the other foods (29 Dec 2026).
    # The tiles and the numbered map keep her route stop numbers.
    if slug == "sugar-bombs" and not split:
        full_qty(bg, cluster_by_marker(ext, to_px) + inside_rows(pts, to_px, conn), to_px, name, p_plain)
    # Chance to Spawn maps — their own files, never mixed into the fixed-spawn tiles.
    if split:
        # 100% / chance pages: quantity numbers on the full map, and the page's OWN chance
        # spots in 05. The shared loot pools have no maps there (the page never shows them).
        if qty_tiles_ok(rows):
            full_qty(bg, rows + inside_rows(pts, to_px, conn), to_px, name, p_plain)
        chance = render_own_chance(name, slug, out_root, cluster_by_marker(
            [p for p in low if p["space"] == APPALACHIA_SPACE], to_px),
            inside_rows(low, to_px, conn), bg, to_px, boxes) if low else []
    else:
        chance = render_chance(slug, source, out_root, spaces, boxes)

    with open(os.path.join(out_root, f"{slug}_exterior_coords.csv"), "w",
              newline="", encoding="utf-8") as fh:
        w_ = csv.writer(fh)
        w_.writerow(["n", "region", "marker", "source_type", "count",
                     "game_x", "game_y", "refs"])
        for r in rows:
            w_.writerow([r["n"], r["region"], r["marker"], r.get("source_type", ""),
                         r["count"], round(r["x"], 1), round(r["y"], 1),
                         " ".join(r["refs"])])

    if verbose:
        off = ("  off-map=" + ",".join(f"{k}:{v}" for k, v in sorted(off_map.items()))
               if off_map else "")
        print(f"  {slug:28} ext={len(ext):5} markers={len(rows):4} "
              f"tiles={len(tiles):2} chance-tiles={len(chance):2} interiors={len(ints):3}"
              + (f" dropped={dropped}" if dropped else "") + off)
    return {"slug": slug, "markers": len(rows), "ext": len(ext),
            "tiles": len(tiles), "chance_tiles": len(chance),
            "interiors": len(ints), "dropped": dropped,
            "off_map": off_map}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--set")
    ap.add_argument("--source", default="farming", choices=sorted(SOURCES))
    ap.add_argument("--out")
    ap.add_argument("--manifest", help="JSON list of {slug, source, out}")
    ap.add_argument("--channel", default="live", choices=["live", "pts"],
                    help="pts = the game's PTS map markers (page docs are always the live build)")
    args = ap.parse_args()
    _PAGE["channel"] = args.channel

    conn = _db()
    spaces = load_spaces(conn)
    boxes = region_bboxes(conn)

    jobs = []
    if args.manifest:
        jobs = json.load(open(args.manifest, encoding="utf-8"))
    elif args.set and args.out:
        jobs = [{"slug": args.set, "source": args.source, "out": args.out}]
    else:
        ap.error("give --set/--out or --manifest")

    for j in jobs:
        try:
            render_set(j["slug"], j.get("source", "farming"), j["out"], conn, spaces, boxes)
        except Exception as e:
            print(f"  !! {j['slug']}: {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
