"""Fixed = 100%, Chance = anything less (Duchess, 28 Dec 2026).

On non-perishable food pages (and chems, as each page is moved over) a spot is a FIXED
SPAWN only if the item is always there. A spot dedicated to the item that only sometimes
has it (25%, 50% ...) goes to `chance_items`, which the page shows by region: a map with
quantity numbers, then place names and counts. Shared loot pools stay in `chance_spawns`.

Doc shape after the split:
    regions / fixed_items[]   the 100% spots only
    chance_items[]            {name, key, total, internal_total, full_map, regions, chances}
A page with `chance_items: []` has nothing under 100%.
A spot's own chance is `spawn["chance"]`; no key = always there.
"""
import collections

from . import internal

PHOTO_KEYS = ("image_bottom", "image_entrance", "images_way", "images_more")


def is_low(spawn):
    return spawn.get("chance", 1) < 0.9999


def part_of(loc, sps, low, name):
    """One place's fixed (or chance) spots only, renumbered from #1."""
    part = collections.OrderedDict(loc)
    refs = [s.get("refs") or [s["ref"]] for s in sps]
    part["refs"] = [r for rs in refs for r in rs]
    part["count"] = len(part["refs"])
    part["sources"] = {}
    part["spawns"], n, seq = [], 0, collections.Counter()
    size = collections.Counter()
    for s, rs in zip(sps, refs):
        size[s["source_type"] == "machine"] += len(rs)
    for s, rs in zip(sps, refs):
        k, mach = s["source_type"], s["source_type"] == "machine"
        part["sources"][k] = part["sources"].get(k, 0) + len(rs)
        own = (s.get("label") or name).rpartition(" #")[0] or (s.get("label") or name) if mach else name
        n = seq[mach]
        num = f" #{n + 1}" + (f" to #{n + len(rs)}" if len(rs) > 1 else "")
        part["spawns"].append({**s, "label": own + (num if size[mach] > 1 else "")})
        seq[mach] += len(rs)
    part["coords"] = sps[0].get("coords") or loc.get("coords")
    if loc.get("breakdown"):
        part["breakdown"] = [b for b in loc["breakdown"] if _low_row(b) == low]
    return part


def _low_row(b):
    """A breakdown row for spots under 100%. A machine row has no rate of its own."""
    return b.get("rate_key") == "world_spawns" or bool(b.get("rate_key") != "static" and b.get("rate_display"))


def halves(regions, name):
    """(fixed regions, chance regions). A place with both kinds is listed in both."""
    out = {False: [], True: []}
    for reg in regions:
        for low, dest in out.items():
            locs = []
            for loc in reg["locations"]:
                sps = [s for s in loc["spawns"] if is_low(s) == low]
                # `refs` can also hold the place's shared-pool points (config-driven pages):
                # part_of() lists only the spots that are really on the page.
                whole = len(loc.get("refs") or []) == loc["count"]
                if sps and whole and len(sps) == len(loc["spawns"]):
                    locs.append(loc)
                elif sps:
                    locs.append(part_of(loc, sps, low, name))
            dest.append({**reg, "locations": locs})
    return out[False], out[True]


def total(regions):
    return sum(l["count"] for r in regions for l in r["locations"])


def strip_photos(regions):
    """Chance spots: names and region maps only, no photos. A written direction stays, and
    so does an interior map (Atlantic City and The Pitt are not on the Appalachia map)."""
    for loc in [l for r in regions for l in r["locations"]]:
        for x in [loc] + loc["spawns"]:
            for k in PHOTO_KEYS:
                x.pop(k, None)
            if not (x.get("image_top") or "").endswith("-cell-map.jpg"):
                x["image_top"] = ""


def chance_item(head, regions, full_map, cache, fmt):
    """The chance_items[] row, or None when nothing is under 100%. `head`: name, key ..."""
    n = total(regions)
    if not n:
        return None
    strip_photos(regions)
    ch = collections.OrderedDict(head)
    ch["total"] = n
    ch["full_map"] = full_map.replace(".jpg", "-chance-map.jpg")
    ch["regions"] = regions
    ch["chances"] = sorted({fmt(s["chance"]) for r in regions for l in r["locations"] for s in l["spawns"]})
    internal.stamp(ch, regions, cache)
    return ch
