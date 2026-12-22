#!/usr/bin/env python3
r"""
build_nuka_cola_machines.py — Nuka-Cola Machines (BNB, Farming - Nuka Cola), 22 Dec 2026.

    /bnb/farming/nuka-cola/nuka-cola-machines/nuka-cola-machines-guide/      the guide
    /bnb/farming/nuka-cola/nuka-cola-machines/location-guide/<region>/       one per region

The old Nuka-Cola machines standing around the map. The machine itself is scenery; the
bottles behind its door are separate leveled spots (LPI_Drink_NukaCola_ForMachine,
usually six), each rolling Nuka-Cola, Cherry, Quantum or an empty bottle. They are
mixed, so no single drink page can call them fixed: this guide lists the MACHINES.

A machine is on the page when at least one bottle spot sits inside it (within
NEAR units). Machines with no bottles in them are not listed. Bottle spots that use the
machine list but stand on a shelf or table are not machines and stay on the drink pages.

  in : Mappalachia DB (local only)  -> data/nuka_cola_spawns/machines_geo.json (committed)
       CI has no DB and reads that file.
       data/nuka_cola_spawns/guide_pages.json   directions / photos already written for a
                                                bottle that stands in a machine
  out: dist/farming_spawns/nuka-machines_spawns.json        (--pts: dist/pts/...)

  python src/build_nuka_cola_machines.py            # live
  python src/build_nuka_cola_machines.py --pts
Also runs at the end of build_plant_combo_guides.py, like the drink pages.
Maps: python src/render_spawn_maps.py --set nuka-cola-machines --source nuka-machines --out "<...>\Nuka-Cola Machines"
then run this again so the interior maps are listed.
"""
import collections
import json
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_farming_used_for as B
import build_nuka_cola_guide_docs as NG
import build_plant_combo_guides as P
from nuka_cola_spawns_config import ALL_REGIONS
from spawns_engine.geo import Geo
from spawns_engine.instances import duplicate_instances, twin_map

SLUG = "nuka-machines"
NAME = "Nuka-Cola Machine"
BASE_URL = "/bnb/farming/nuka-cola/nuka-cola-machines/"
MAP_BASE = "/wp-content/uploads/guide-images/farming-nuka-cola/nuka-cola-machines/"
GEO = os.path.join(REPO, "data", "nuka_cola_spawns", "machines_geo.json")
DB = os.environ.get("MAPPALACHIA_DB", r"D:\Mappalachia\data\mappalachia.db")
MACHINE_LIST = "LPI_Drink_NukaCola_ForMachine"
LOOSE_LIST = "LPI_Drink_NukaCola"
NEAR, TALL = 100, 260          # game units: sideways / up-down from the machine
FULL = 6                       # bottle spots in a normal machine
DENSE_SPOT = "bottle spot"
# Interiors with a machine that have no place on the map in the game files, so no region
# page can send anyone there (checked 22 Dec 2026: no door, quest or map marker leads to
# The Climb; HIDEOUT TUNNEL is a raider hideout still carrying its working name).
NOT_LISTED = {"The Climb", "HIDEOUT TUNNEL"}


def find_machines():
    """{decimal ref: {space, x, y, region, marker, slots{list edid: n}, bottles[refs]}}"""
    con = sqlite3.connect(DB)
    cur = con.cursor()
    bodies = collections.defaultdict(list)
    for ed, inst, sp, x, y, z in cur.execute(
            "SELECT e.editorID, p.instanceFormID, p.spaceFormID, p.x, p.y, p.z FROM Position p "
            "JOIN Entity e ON e.entityFormID = p.referenceFormID WHERE e.signature IN "
            "('STAT','MSTT','ACTI') AND (e.editorID LIKE '%NukaColaMachine%' "
            "OR e.editorID LIKE '%NukaColaVendingMachine%') AND e.editorID NOT LIKE '%Panel%' "
            "AND e.editorID NOT LIKE '%DoorFrame%' AND e.editorID NOT LIKE '%Candy%'"):
        bodies[sp].append((inst, x, y, z, ed))
    slots = collections.defaultdict(list)
    left = collections.Counter()
    for inst, sp, x, y, z, ed in cur.execute(
            "SELECT p.instanceFormID, p.spaceFormID, p.x, p.y, p.z, e.editorID FROM Position p "
            "JOIN Entity e ON e.entityFormID = p.referenceFormID "
            "WHERE e.signature = 'LVLI' AND e.editorID LIKE 'LPI_Drink_NukaCola%'").fetchall():
        best = min((((x - m[1]) ** 2 + (y - m[2]) ** 2, m) for m in bodies.get(sp, ())
                    if abs(z - m[3]) < TALL), default=None, key=lambda t: t[0])
        if best and best[0] <= NEAR ** 2:
            slots[best[1][0]].append((ed, inst))
        elif ed == MACHINE_LIST:
            left[sp] += 1
    spaces = {s: (e, n) for s, e, n in cur.execute(
        "SELECT spaceFormID, spaceEditorID, spaceDisplayName FROM Space")}
    geo = Geo(DB)
    rows = [(m[0], sp, m[4]) for sp, ms in bodies.items() for m in ms if m[0] in slots]
    drop = duplicate_instances(rows, twin_map(spaces))
    out = {}
    for sp, ms in bodies.items():
        for inst, x, y, _z, ed in ms:
            if inst not in slots or inst in drop:
                continue
            region, marker, _ = geo.resolve(sp, x, y)
            region = NG.REGION_FORCE.get(marker, region)
            out[str(inst)] = {"space": sp, "x": round(x, 1), "y": round(y, 1),
                              "region": region or "", "marker": marker or "", "body": ed,
                              "slots": dict(collections.Counter(e for e, _ in slots[inst])),
                              "bottles": [f"{i:06X}" for _e, i in sorted(slots[inst])]}
    print(f"[nuka-machines] {len(out)} machines with bottles ({len(drop)} instanced copies counted "
          f"once); {sum(left.values())} machine-list bottle spots are not in a machine")
    con.close()
    return dict(sorted(out.items(), key=lambda kv: int(kv[0])))


def slot_contents(ctx, edid):
    """[(name, chance)] for one bottle spot: every item its list can put there."""
    lid = NG.list_ids(ctx).get(edid)
    found, todo, seen = collections.OrderedDict(), [lid], set()
    while todo:
        fid = todo.pop(0)
        if not fid or fid in seen:
            continue
        seen.add(fid)
        for e in ctx["lvli"].entries_by_list.get(fid, []):
            m = P._REF.match((e.get("LVLO_Reference") or "").strip())
            if not m:
                continue
            if m.group(3).upper() == "LVLI":
                todo.append(m.group(1).upper())
            else:
                found[m.group(1).upper()] = m.group(3).upper()
    out = []
    for fid, sig in found.items():
        p = ctx["rates"].appearance([lid], {fid})
        name = ctx["misc_name"](fid) if sig == "MISC" else (ctx["alch"].get(fid) or {}).get("FULL", "")
        out.append((name.strip(), p, sig))
    return sorted(out, key=lambda r: -r[1])


def written(ref_list, by_ref):
    """Directions and photos already written for a bottle in this machine."""
    for r in ref_list:
        if r in by_ref:
            return by_ref[r]
    return {}


def build(ctx, machines):
    with open(os.path.join(NG.DATA, "guide_pages.json"), encoding="utf-8") as fh:
        pages = json.load(fh)["pages"]
    by_ref = {s["ref"]: s for p in (pages.values() if isinstance(pages, dict) else pages)
              for s in p.get("spawns") or []}
    out_path = os.path.join(ctx["out_dir"], SLUG + "_spawns.json")
    keep, keep_markers = P._existing_slots(out_path)
    prev = json.load(open(out_path, encoding="utf-8")) if os.path.exists(out_path) else {}

    flavour = {}                       # one-drink list -> (drink, chance)
    for m in machines.values():
        for ed in m["slots"]:
            if ed not in (MACHINE_LIST, LOOSE_LIST) and ed not in flavour:
                c = [r for r in slot_contents(ctx, ed) if r[2] == "ALCH"]
                flavour[ed] = (c[0][0], c[0][1]) if c else (ed, 0)

    def note(m):
        n = sum(m["slots"].get(k, 0) for k in (MACHINE_LIST, LOOSE_LIST))
        bits = [f"{n} mixed {DENSE_SPOT}{'' if n == 1 else 's'}"] if n else []
        for ed, k in sorted(m["slots"].items()):
            if ed in flavour:
                d, p = flavour[ed]
                bits.append(f"{k} {d} spot{'' if k == 1 else 's'} ({B._fmt_rate(p)})")
        return ", ".join(bits)

    spots = collections.defaultdict(list)
    for ref, m in machines.items():
        if m["marker"] in NOT_LISTED:
            continue
        spots[(m["region"] or "Unknown", m["marker"] or "Unknown location")].append((f"{int(ref):06X}", m))
    unknown = sorted(k[1] for k in spots if k[0] not in ALL_REGIONS)
    if unknown:
        print(f"::warning::[nuka-machines] no region for: {', '.join(unknown)}")
    regions = []
    for region in ALL_REGIONS:
        locs = []
        for key in sorted((k for k in spots if k[0] == region), key=lambda k: k[1].lower()):
            rows = sorted(spots[key], key=lambda r: r[0])
            n = len(rows)
            nb = sum(sum(m["slots"].values()) for _r, m in rows)
            km = keep_markers.get(key) or {}
            spawns = []
            for i, (ref, m) in enumerate(rows, 1):
                w, k = written(m["bottles"], by_ref), keep.get(ref) or {}
                spawns.append(collections.OrderedDict(
                    [("label", f"{NAME} #{i}" if n > 1 else NAME), ("ref", ref),
                     ("source_type", "machine"), ("coords", [m["x"], m["y"]]), ("note", note(m))]
                    + [(f, w.get(f) or k.get(f) or "") for f in ("image_top", "directions", "image_bottom")]))
            locs.append(collections.OrderedDict([
                ("marker", key[1]), ("count", n), ("sources", {"machine": n}),
                ("image_top", km.get("image_top", "")), ("directions", km.get("directions", "")),
                ("image_bottom", km.get("image_bottom", "")),
                ("refs", [r for r, _m in rows]), ("coords", [rows[0][1]["x"], rows[0][1]["y"]]),
                ("breakdown", [{"label": NAME + ("" if n == 1 else "s"), "count": n, "source_type": "machine"},
                               {"label": DENSE_SPOT + ("" if nb == 1 else "s"), "count": nb,
                                "source_type": "machine"}]),
                ("spawns", spawns)]))
        regions.append({"region": region, "locations": locs})

    # ── the guide page (data.layout "blocks") ──
    mixed = slot_contents(ctx, MACHINE_LIST)
    drinks = [r for r in mixed if r[2] == "ALCH"]
    listed = [m for m in machines.values() if m["marker"] not in NOT_LISTED]
    full = sum(1 for m in listed if sum(m["slots"].values()) >= FULL)
    total = len(listed)
    pct = B._fmt_rate
    any_drink = sum(p for _n, p, _s in drinks)
    inside = [
        {"text": "Open the door and take the bottles. Each spot in the machine rolls on its own, so what "
                 "you get is mixed. A spot can also have nothing in it at all."},
        {"table": {"heads": ["What can be there", "Each spot", f"At least one in a full machine ({FULL} spots)"],
                   "rows": [[n + (" (empty)" if s == "MISC" else ""), pct(p), pct(round(1 - (1 - p) ** FULL, 3))]
                            for n, p, s in mixed]}},
        {"text": f"That works out at about {round(any_drink * FULL)} full bottle{'' if round(any_drink * FULL) == 1 else 's'} in a machine with {FULL} spots. "
                 f"{full} of the {total} machines have {FULL} or more."},
    ]
    extra = collections.Counter()
    for m in listed:
        for ed, k in m["slots"].items():
            if ed in flavour:
                extra[ed] += k
    if extra:
        inside.append({"text": "A few machines also have a spot that can only hold one flavour. "
                               "Those are marked on the region pages:"})
        inside.append({"list": [f"{flavour[ed][0]}: {k} spot{'' if k == 1 else 's'}, {pct(flavour[ed][1])} chance each"
                                for ed, k in sorted(extra.items(), key=lambda t: flavour[t[0]][0])]})
    links = [{"name": r["region"], "url": f"{BASE_URL}location-guide/{P_slug(r['region'])}/",
              "note": f"{sum(l['count'] for l in r['locations'])} machine"
                      f"{'' if sum(l['count'] for l in r['locations']) == 1 else 's'}"}
             for r in regions if r["locations"]]
    links.sort(key=lambda l: l["name"].replace("The ", "").lower())
    chal, seen = [], set()
    for s in ("nuka-cola", "cherry", "quantum"):
        path = os.path.join(ctx["out_dir"], f"nuka-{s}_spawns.json")
        if not os.path.exists(path):
            path = os.path.join(ctx["repo_dist"], "farming_spawns", f"nuka-{s}_spawns.json")
        if os.path.exists(path):
            for c in json.load(open(path, encoding="utf-8"))["used_for"]["challenges"]:
                line = f"{c.get('type')} \u2013 {c.get('name')} ({c.get('required')})"
                if "collect" in (c.get("name") or "").lower() and line not in seen:
                    seen.add(line)
                    chal.append(line)
    blocks = [{"title": "What's Inside", "parts": inside}]
    if chal:
        blocks.append({"title": "Challenges These Help With", "parts": [{"list": chal}]})
    blocks += [
        {"title": "Farming Tips and Tricks", "parts": [
            {"text": "The bottles are a player activated, per server, pick up history affected spawn, "
                     "the same as loose drinks. If you have farmed drinks recently, refresh your pick-up "
                     "history first."},
            {"links": [{"name": "How Spawns Work", "url": "/df/farming/how-spawns-work/"}]},
            {"text": "Looking for one drink? These pages list the bottles that are always that drink:"},
            {"links": [{"name": "Nuka-Cola", "url": "/bnb/farming/nuka-cola/nuka-cola-locations/"},
                       {"name": "Nuka-Cherry", "url": "/bnb/farming/nuka-cola/cherry-locations/"},
                       {"name": "Nuka-Cola Quantum", "url": "/bnb/farming/nuka-cola/quantum-locations/"}]}]},
        {"title": "Machine Locations", "parts": [
            {"text": f"There are {total} machines with bottles in them. Machines that are always empty are "
                     f"left off. Pick a region:"},
            {"links": links}]},
    ]
    doc = collections.OrderedDict([
        ("_meta", {"source": "src/build_nuka_cola_machines.py"}),
        ("set", "nuka-cola"), ("slug", SLUG), ("name", NAME + "s"),
        ("page_title", "Nuka-Cola Machines Guide"), ("layout", "blocks"), ("total", total),
        ("blocks", blocks), ("map_base", MAP_BASE), ("map_ext", ".jpg"), ("maps_expand", True),
        ("full_map", MAP_BASE + "nuka-cola-machines.jpg"), ("region_root", True),
        ("map_labels", {"full_desc": "Every machine", "region_desc": "Machines"}),
        ("breakdown_lead", "Here:"), ("in_place_caption", "Machine in place"),
        ("empty_region_note", "There are no machines with bottles in this region."),
        ("interior_maps", interiors(prev.get("interior_maps"))),
        ("regions", regions)])
    if prev.get("gallery"):
        doc["gallery"] = prev["gallery"]
    os.makedirs(ctx["out_dir"], exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    print(f"  {SLUG}: {total} machines, " + ", ".join(
        f"{r['region']} {sum(l['count'] for l in r['locations'])}" for r in regions if r["locations"])
        + f"; int{len(doc['interior_maps'])}")
    print("   per spot: " + ", ".join(f"{n} {pct(p)}" for n, p, _s in mixed))
    return doc


def P_slug(region):
    return region.lower().replace(" ", "-")


def interiors(prev):
    rows = NG.interiors("Nuka-Cola Machines", "nuka-cola-machines", MAP_BASE, prev)
    for r in rows:
        r["desc"] = r["desc"].replace(" spawns inside", " machines inside").replace(" spawn inside", " machine inside")
    return rows


def main(argv=None, ctx=None):
    argv = sys.argv[1:] if argv is None else argv
    if os.path.exists(DB):
        machines = find_machines()
        with open(GEO, "w", encoding="utf-8") as fh:
            json.dump(machines, fh, ensure_ascii=False, indent=1)
    elif os.path.exists(GEO):
        machines = json.load(open(GEO, encoding="utf-8"))
    else:
        print("[nuka-machines] no Mappalachia DB and no saved machine list - skipped")
        return
    build(ctx or P.load_ctx("--pts" in argv), machines)


if __name__ == "__main__":
    main()
