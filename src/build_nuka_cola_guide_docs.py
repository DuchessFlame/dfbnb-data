#!/usr/bin/env python3
r"""
build_nuka_cola_guide_docs.py — the Nuka-Cola "{Type} Locations" pages on the
farming renderer (Dec 2026).

    /bnb/farming/nuka-cola/<slug>-locations/

The 12 drink pages used to have their own renderer (df-bnb-spawns.js). They now use
the Deathclaw Egg design like every other farming page
(df-bnb-farming-non-perishable-guide.js), with the Maps expand and the gallery.

  in : dist/nuka_cola_spawns_<slug>.json     placements (spawns_configs/nuka_cola.py)
       data/nuka_cola_spawns/guide_pages.json  directions, photos, gallery, route order
       data/nuka_cola_spawns/geo_cache.json    what each placement really is
  out: dist/farming_spawns/nuka-<slug>_spawns.json         (default = live)
       dist/pts/farming_spawns/nuka-<slug>_spawns.json      (--pts)

WHAT COUNTS AS A FIXED SPAWN
  * the drink itself placed in the world                                  100%
  * a leveled list that can only hand out this drink (LPI_Drink_NukaCola_<X>), or
    this drink and an EMPTY Nuka-Cola bottle (Quantum)          its own chance
  Everything else is left off:
  * "machine" placements are Ice Coolers holding a trash loot list (0.16% for a
    Nuka-Cola). They are containers and show in Containers with that rate.
  * XMarker 6E575D (Slumber Mill Motel) is a scripted lightning drop, not a bottle.
    It is a Random Encounters row instead.

  python src/build_nuka_cola_guide_docs.py              # live, all 12
  python src/build_nuka_cola_guide_docs.py dark --pts
Also runs at the end of build_plant_combo_guides.py, so CI needs no extra step.
"""
import collections
import contextlib
import csv
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_farming_used_for as B
import build_plant_combo_guides as P
import perk_ranks
from nuka_cola_spawns_config import VARIANTS, ALL_REGIONS
from spawns_configs import nuka_cola as N

DATA = os.path.join(REPO, "data", "nuka_cola_spawns")
MAPS = "/wp-content/uploads/guide-images/farming-nuka-cola/"
EMPTY_BOTTLE = N.EMPTY_BOTTLE
XMARKER = 0x3B
ALLIES_URL = "/bnb/camp-items/allies/"

# Interiors / markers the nearest-region guess puts in the wrong region. Taken from
# the region headings in Duchess's own guide.
REGION_FORCE = {
    "Belching Betty": "Ash Heap",
    "Hornwright Estate": "Ash Heap",
    "Vault 63 Entrance": "Ash Heap",
    "Clancy Manor": "Toxic Valley",
}

# Shared bottle spots, in plain words. A list not named here shows as "Other drink spots".
CHANCE_LISTS = [
    ("LPI_Drink_NukaCola", "Loose Nuka-Cola bottles"),
    ("LPI_Drink_NukaCola_ForMachine", "Nuka-Cola vending machines (open the door)"),
    ("LPI_Drink_Any_Small", "Loose drinks of any kind"),
]

# CAMP machines you pay to use: root list -> name. Rates: machine_rate().
def camp_machines(ctx):
    """[(list EDID, machine name)] for every CAMP machine you pay to use: an Atom Shop or
    Scoreboard leveled list (ATX_ / SCORE_) that a CAMP activator hands out. Read from the
    game files on every build, so a new machine shows up by itself (28 Dec 2026).
    Only the ones that can give this page's drink end up on it (machine_rate > 0)."""
    if "camp_machines" not in ctx:
        names = {}
        path = B._newest_export(ctx["tsv"], "ACTI_Export_*_ACTI.tsv") or \
            B._newest_export(os.path.join(REPO, "tsv"), "ACTI_Export_*_ACTI.tsv")
        if path:
            with open(path, encoding="utf-8-sig", errors="replace", newline="") as fh:
                for r in csv.DictReader(fh, delimiter="\t"):
                    if r.get("ACTI_FULL"):
                        names[(r.get("ACTI_FormID") or "").upper()] = r["ACTI_FULL"].strip()
        found = {}
        for lid, refs in ctx["tables"]["lvli_refs"].items():
            edid = ctx["tables"]["parent_edid"].get(lid, "")
            if not re.match(r"(ATX|SCORE)_", edid):
                continue
            acti = [names.get((r[0] or "").upper()) for r in refs if r[2] == "ACTI"]
            acti = [a for a in acti if a]
            if acti:
                found[edid] = acti[0]
        if not found:
            print("  [camp machines] none found - is the ACTI export missing?")
        ctx["camp_machines"] = sorted(found.items())
    return ctx["camp_machines"]

# Vending machines with no NPC behind them, so they are not in vendors.json.
NWOT_LIST = "NWOT_Vendor_VendingMachine_NukaCola"
VENDOR_NAME = "Nuka-Cola Vending Machine"

# Safes and coolers also run this list. Every entry in it needs an ACTIVE daily or
# weekly "Collect ..." challenge for that drink, so its loot is only there while you
# have the challenge. rng76 counts it as always on, which made every safe read 38.6%.
CHALLENGE_LIST = "RA_SCORE_LLS_Loot_ContextualConsumable"

# What you brew at the Brewing Station -> the drink it ages into.
BREWED_FROM = {"00113294": "003F3053",      # Fermentable Nuka-Cola Dark -> Nuka-Cola Dark
               "0047BC14": "0047BC13"}      # Fermentable Nukashine -> Nukashine
BREWING = {
    "00113294": ("Fermentable Nuka-Cola Dark ages into Nuka-Cola Dark. It takes 60 minutes in your "
                 "stash or 30 minutes in the fermenter. Super Duper does not work when you craft it."),
    "0047BC14": ("Fermentable Nukashine ages into Nukashine, and Nukashine ages into Vintage Nukashine. "
                 "Super Duper does not work when you craft it."),
    "0047BC08": "Vintage Nukashine is what Nukashine turns into when it ages.",
}

# Effects that need a perk or magazine you may not have, or that say nothing on a card.
SKIP_EFFECT = re.compile(r"^(Happy-Go-Lucky|Live & Love|Duration$|Fortify$|Bottlecap Collector$)")


def list_ids(ctx):
    if "edid_to_list" not in ctx:
        ctx["edid_to_list"] = {e: f for f, e in ctx["tables"]["parent_edid"].items()}
    return ctx["edid_to_list"]


def machine_rate(ctx, root, target):
    """Chance of `target` from a CAMP mystery machine, one use.

    These lists pick ONE entry, and each entry first has to pass its own
    GetRandomPercent check. Entries that fail are out, then one of those left is
    picked evenly. rng76.appearance_prob picks evenly WITHOUT that check, which
    makes the rare drinks look common, so it is worked out here."""
    res = ctx["rates"].res
    rows = []
    for e in ctx["lvli"].entries_by_list.get(root, []):
        chance = res.extract_grp_chance(res._entry_conditions(e))
        sub = (e.get("LVLO_Reference") or "").split(":")[0].upper()
        rows.append((1.0 if chance is None else chance,
                     res.appearance_prob(sub, {target}) if (e.get("LVLO_Reference") or "").endswith(":LVLI")
                     else float(sub == target)))
    # Same sum as going through every set of entries that pass, but quick for long lists
    # (28 Dec 2026): entry i is picked with chance c_i x E[1 / (1 + how many OTHERS pass)].
    total = 0.0
    for i, (c, a) in enumerate(rows):
        if not a or not c:
            continue
        dist = [1.0]                       # chance that k of the other entries pass
        for j, (cj, _aj) in enumerate(rows):
            if j != i:
                nxt = [0.0] * (len(dist) + 1)
                for k, pk in enumerate(dist):
                    nxt[k] += pk * (1 - cj)
                    nxt[k + 1] += pk * cj
                dist = nxt
        total += a * c * sum(pk / (k + 1) for k, pk in enumerate(dist))
    return total


def camp_machine_cards(ctx, fid, name):
    out = []
    for edid, label in camp_machines(ctx):
        lid = list_ids(ctx).get(edid)
        p = machine_rate(ctx, lid, fid) if lid else 0
        if p > 0:
            out.append({"name": label, "edid": edid, "obtain": "", "interval": "",
                        "items": [{"name": name, "form_id": fid, "rate": round(p, 6),
                                   "rate_display": B._fmt_rate(p), "rate_source": "computed"}]})
    return out


def tips(cons, kw, ctx, fid, name, has_fixed):
    ft = N.compute_farming_tips(cons)
    if not ft:
        return None
    ft["perk_cards"] = perk_ranks.cards([ft["weight_perk"]], ctx["channel"])
    if not has_fixed:
        ft["spawn_note"] = f"{name} has no fixed spawns in the world. The sections below show where it comes from."
    if "DrinkTypeSoda[" in kw:
        c = perk_ranks.card("cola_nut", ctx["channel"])
        if c:
            text = f"makes the good effects of {name} 2 times as strong at rank 1 and 3 times at rank 2."
            if "DrinkTypeAlcohol[" in kw:
                text += (" It also stacks with Party Boy / Party Girl: rank 2 of both makes them "
                         "6 times as strong.")
            ft["extra_perks"] = [{"name": c["name"], "special": c["special"],
                                  "min_level": c["min_level"], "ranks": c["rank_count"],
                                  "text": text}]
    blocks = []
    if name in leo_takes(ctx):
        blocks.append({"heading": "Leo Petrov (C.A.M.P. ally)",
                       "text": f"Leo Petrov takes {name}. Give him 1 and he gives you one "
                               "Nuka-Inspiration buff, picked at random, for 1 hour.",
                       "links": [{"name": "C.A.M.P. allies page", "url": ALLIES_URL}],
                       "links_lead": "Every buff he can give is on the"})
    if fid in BREWING:
        blocks.append({"heading": "Brewing", "text": BREWING[fid]})
    if blocks:
        ft["tips"] = blocks
    return ft


def leo_takes(ctx):
    """Drink names Leo Petrov accepts, from his Nuka-Inspiration cost line."""
    if "leo" not in ctx:
        ctx["leo"] = set()
        try:
            with open(ctx["dist_file"]("allies.json"), encoding="utf-8") as fh:
                txt = fh.read()
        except OSError:
            txt = ""
        m = re.search(r'"Cost: 1 of any of these: (Nuka-Cola[^"]*)"', txt)
        if m:
            ctx["leo"] = {x.strip() for x in m.group(1).split(",")}
    return ctx["leo"]


@contextlib.contextmanager
def no_challenge_loot(ctx):
    """rng76 with the challenge-only list switched off."""
    lid = list_ids(ctx).get(CHALLENGE_LIST)
    table, cache = ctx["lvli"].entries_by_list, ctx["rates"].res._cache
    saved = table.get(lid)
    try:
        if saved is not None:
            table[lid] = []
        cache.clear()
        yield
    finally:
        if saved is not None:
            table[lid] = saved
        cache.clear()


def loot_sections(ctx, doc, fid):
    """Containers and Creatures: what is always there, then the extra containers that
    only hold the drink while a matching challenge is active."""
    src = P.sources.get_sources([{"formid": fid, "sig": "ALCH"}], ctx["tables"])
    closure, targets = src["lvli_closure"], {fid}
    live = B.live_cont_bases(ctx["tsv"])

    def types():
        d = {"drop_rates": {}}
        B._patch_containers(d, closure, targets, ctx["rates"], ctx["cont_names"], ctx["tables"],
                            placed_bases=live, corpse_bodies=True, npc_dir=ctx["tsv"])
        return [t for t in (d["drop_rates"].get("containers") or {}).get("types") or []
                if not re.match(r"(?i)^(test|qa|debug)\b", t["name"])]
    with no_challenge_loot(ctx):
        always = types()
        B._patch_creatures(doc, {"creatures_per_type": True}, closure, targets,
                           ctx["rates"], ctx["tables"], ctx["tsv"])
    have = {(t["name"], t["rate_display"]) for t in always}
    extra = [t for t in types() if (t["name"], t["rate_display"]) not in have]
    node = {"types": always}
    if extra:
        node["challenge_types"] = extra
        node["challenge_lead"] = ("While you have an active daily or weekly \u201cCollect Nuka-Cola\u201d "
                                  "challenge that counts this drink, these also have a chance:")
    doc["drop_rates"]["containers"] = node


def clean_events(ctx, rows):
    """Plain names, and nothing that belongs in another section."""
    out, seen = [], set()
    machines = {e for e, _n in camp_machines(ctx)}
    for r in rows:
        if r.get("edid") in machines:
            continue
        quests = [x for x in ctx["tables"]["lvli_refs"].get((r.get("list_id") or "").upper(), ())
                  if x[2] == "QUST"]
        nm = r.get("name") or ""
        if quests and re.sub(r"[\W_]", "", nm).lower() == re.sub(r"[\W_]", "", r.get("edid") or "").lower():
            nm = quest_names(ctx).get(quests[0][0].upper()) or nm
        nm = re.sub(r"^(HIDE|SDOW|SCORE S\d+|CB\d+)\s+", "", nm)
        nm = re.sub(r"\s+on <Alias=[^>]*>", "", nm)
        nm = re.sub(r"\s*<Alias=[^>]*>", "", nm).strip()
        k = (nm, r.get("type"), r.get("rate_display"))
        if k not in seen:
            seen.add(k)
            out.append(dict(r, name=nm))
    return out


def quest_names(ctx):
    if "quest_names" not in ctx:
        path = B._newest_export(ctx["tsv"], "QUEST_Export_*.tsv")
        names = {}
        if path:
            with open(path, encoding="utf-8", errors="replace", newline="") as fh:
                rd = csv.reader(fh, delimiter="\t")
                next(rd, None)
                for row in rd:
                    if len(row) > 2 and row[2].strip():
                        names[row[0].strip().upper()] = row[2].strip()
        ctx["quest_names"] = names
    return ctx["quest_names"]


def reward_quests(ctx):
    """{quest editor ID: in-game quest name}, from the quest rewards export."""
    if "reward_quests" not in ctx:
        path = (B._newest_export(ctx["tsv"], "GMRW_Export_*.tsv")
                or B._newest_export(os.path.join(REPO, "tsv"), "GMRW_Export_*.tsv"))
        names = {}
        if path:
            with open(path, encoding="utf-8", errors="replace", newline="") as fh:
                for r in csv.DictReader(fh, delimiter="\t"):
                    link = (r.get("ParentQuestLink") or "").split(":")
                    if len(link) > 1 and (r.get("ParentQuestDisplay") or "").strip():
                        names[link[1]] = r["ParentQuestDisplay"].strip()
        ctx["reward_quests"] = names
    return ctx["reward_quests"]


def plain_names(ctx, node):
    """No editor IDs in anything the page prints."""
    if isinstance(node, list):
        for x in node:
            plain_names(ctx, x)
    elif isinstance(node, dict):
        if isinstance(node.get("effects"), list):
            node["effects"] = [e for e in node["effects"]
                               if not (isinstance(e, dict) and "_" in (e.get("name") or ""))]
            for e in node["effects"]:
                # "+1 Reduce Perception" reads as a gain; it is Perception -1.
                if (isinstance(e, dict) and e.get("label") == "Reduce Perception"
                        and (e.get("value") or 0) > 0):
                    e["label"], e["value"] = "Perception", -e["value"]
        for k, v in node.items():
            if k == "how_to_obtain" and isinstance(v, str) and v.startswith("Quest: "):
                q = v[len("Quest: "):]
                node[k] = "Quest: " + reward_quests(ctx).get(q, q)
            elif k == "note" and isinstance(v, str):
                v = re.sub(r"\s+on <Alias=[^>]*>", "", v)
                if re.search(r"^only during [A-Z][a-z]+(?:[A-Z][a-z]+)+$", v):
                    v = "only in one quest or event"
                node[k] = v
            else:
                plain_names(ctx, v)


def vendor_rows(ctx, fid, slug):
    """The two self-serve machines, in vendor_list row shape."""
    lid = list_ids(ctx).get(NWOT_LIST)
    p = ctx["rates"].appearance([lid], {fid}) if lid else 0
    if not p:
        return []
    row = lambda marker, region: {"name": VENDOR_NAME, "marker": marker, "region": region,
                                  "count": 1, "rate": round(p, 6), "rate_display": B._fmt_rate(p),
                                  "rate_lines": [B._fmt_rate(p)]}
    rows = [row("Nuka-World on Tour", "Ash Heap")]
    if p >= 0.9999:            # Duchess's screenshot of the pier machine: the seven always-stocked ones
        rows.append(row("Showman's Pier", "Atlantic City"))
    return rows


def one_item(ctx, slug, fid, name, has_fixed):
    with no_challenge_loot(ctx):
        doc = P.item_doc({"form_id": fid, "name": name}, ctx, None)
    loot_sections(ctx, doc, fid)
    doc["events_activities"] = clean_events(ctx, doc["events_activities"])
    uf = doc["used_for"]
    if uf["consumption"]:
        uf["consumption"]["effects"] = [e for e in uf["consumption"]["effects"]
                                        if not SKIP_EFFECT.match(e.get("name") or "")]
    uniq = collections.OrderedDict()
    for c in uf["challenges"]:
        uniq.setdefault((c.get("type"), c.get("name"), c.get("required")), c)
    uf["challenges"] = list(uniq.values())
    row = ctx["alch"].get(fid) or {}
    t = tips(doc["used_for"]["consumption"], row.get("Keywords_Flat") or "", ctx, fid, name, has_fixed)
    doc.pop("farming_tips", None)
    if t:
        doc["farming_tips"] = t
    made = BREWED_FROM.get(fid, fid)
    made_row = ctx["alch"].get(made) or row
    ob = B.build_obtain((made_row.get("FULL") or name).strip(), made, False,
                        made_row.get("ALCH_EDID") or "", ctx["recipe_guide"],
                        ctx["bench_cat"], ctx["tsv"], ctx["guide_urls"])
    if ob.get("recipes"):
        doc["used_for"]["obtain"] = {"recipes": ob["recipes"]}
    cards = camp_machine_cards(ctx, fid, name)
    if cards:
        node = doc["drop_rates"].get("resource_generators") or {"entries": []}
        node["entries"] = sorted((node.get("entries") or []) + cards,
                                 key=lambda e: -(e["items"][0]["rate"] or 0))
        doc["drop_rates"]["resource_generators"] = node
    doc["vendor_list"] = vendor_rows(ctx, fid, slug) + list(doc["vendor_list"] or [])
    return doc


def build_regions(src, geo, ids, dedicated, page, name, rate):
    """Fixed spawns from the placement doc, with the written directions laid over."""
    by_ref = {s["ref"]: s for s in page.get("spawns") or []}
    order = {s["ref"]: i for i, s in enumerate(page.get("spawns") or [])}
    groups = {(g["region"], g["marker"]): g for g in page.get("groups") or []}
    lead = {(m["region"], m["marker"]): m["directions"] for m in page.get("markers") or []}
    route = collections.OrderedDict()
    for s in (page.get("spawns") or []) + (page.get("groups") or []):
        route.setdefault((s["region"], s["marker"]), len(route))
    spots, used = collections.defaultdict(list), set()
    for reg in src["regions"]:
        for loc in reg["locations"]:
            for sp in loc["spawns"]:
                if sp["source_type"] != "direct":
                    continue
                base = (geo.get(str(int(sp["ref"], 16))) or {}).get("ref")
                if base == XMARKER:
                    continue
                kind = "static" if base in ids else "direct"
                if kind == "direct" and base is not None and f"{base:08X}" in dedicated:
                    kind = "static" if dedicated[f"{base:08X}"] >= 0.9999 else "direct"
                w = by_ref.get(sp["ref"]) or {}
                used.add(sp["ref"])
                region = w.get("region") or REGION_FORCE.get(loc["marker"], reg["region"])
                spots[(region, w.get("marker") or loc["marker"])].append((sp, kind, w))
    for r in by_ref:
        if r not in used:
            print(f"::warning::[nuka-guides] {name}: directions for {r} have no spawn in the game data")
    out = []
    for region in ALL_REGIONS:
        locs = []
        for key in sorted((k for k in spots if k[0] == region),
                          key=lambda k: (route.get(k, 999), k[1].lower())):
            rows = sorted(spots[key], key=lambda r: (order.get(r[0]["ref"], 999), r[1], r[0]["ref"]))
            g = groups.get(key)
            n = len(rows)
            kinds = collections.Counter(k for _s, k, _w in rows)
            loc = collections.OrderedDict([
                ("marker", key[1]), ("count", n), ("sources", {"direct": n}),
                ("image_top", (g or {}).get("image_top", "")),
                ("directions", (g or {}).get("directions") or lead.get(key, "")),
                ("image_bottom", (g or {}).get("image_bottom", "")),
                ("refs", [s["ref"] for s, _k, _w in rows]),
                ("coords", rows[0][0]["coords"]),
                ("breakdown", [{"label": name, "count": c, "source_type": "direct",
                                "rate_key": "static" if k == "static" else "world_spawns"}
                               for k, c in sorted(kinds.items(), reverse=True)]),
            ])
            if g:       # one shelf: one set of directions and photos for all of them
                loc["spawns"], loc["spawns_compacted"] = [], True
            else:
                loc["spawns"] = [collections.OrderedDict([
                    ("label", f"{name} #{i}" if n > 1 else name), ("ref", s["ref"]),
                    ("source_type", "direct"), ("coords", s["coords"]),
                    ("image_top", w.get("image_top", "")), ("directions", w.get("directions", "")),
                    ("image_bottom", w.get("image_bottom", ""))])
                    for i, (s, _k, w) in enumerate(rows, 1)]
            locs.append(loc)
        out.append({"region": region, "locations": locs})
    return out


def build_chance(src, ctx, fid, name, map_base):
    cs = json.loads(json.dumps(src.get("chance_spawns") or {}))
    if not cs.get("total_markers"):
        return {"regions": [], "total_markers": 0, "total": 0}
    cs["map_base"] = map_base
    rows = []
    for edid, label in CHANCE_LISTS:
        lid = list_ids(ctx).get(edid)
        p = ctx["rates"].appearance([lid], {fid}) if lid else 0
        if p:
            rows.append({"name": label, "rate_display": B._fmt_rate(p)})
    cs["pools"] = [{"name": "Shared drink spots", "contents": rows}]
    cs["pools_heading"] = "Kind of spot"
    n = cs["total_markers"]
    cs["lead"] = (f"{name} can turn up at {n} locations where the spot is shared with other drinks, "
                  f"so what you find is a roll of the dice. They are listed by name only.")
    return cs


def interiors(folder_name, slug, map_base, prev):
    import render_all_maps as A
    root = os.path.join(A.GUIDES_ROOT, ".Farming - Nuka Cola")
    if not os.path.isdir(root):
        return prev or []              # CI has no Guides folder: keep the last list
    path = os.path.join(A.item_folder(root, folder_name, slug), "04 Interior Maps", "interior_cells.csv")
    if not os.path.exists(path):
        return []
    out = []
    with open(path, encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            if r.get("file"):
                c = int(r.get("total_spawns") or 0)
                out.append({"name": r["display_name"], "url": map_base + r["file"],
                            "desc": f"{c} spawn{'' if c == 1 else 's'} inside ({r['region']})"})
    return sorted(out, key=lambda m: m["name"].lower())


def build_page(v, pages, ctx, geo):
    slug = v["slug"].replace("-locations", "")
    src_path = ctx["dist_file"](f"nuka_cola_spawns_{slug}.json")
    if not os.path.exists(src_path) or not os.path.getsize(src_path):
        print(f"  [skip] nuka-{slug}: no placement doc")
        return
    src = json.load(open(src_path, encoding="utf-8"))
    page = pages["pages"].get(slug) or {}
    out_path = os.path.join(ctx["out_dir"], f"nuka-{slug}_spawns.json")
    prev = json.load(open(out_path, encoding="utf-8")) if os.path.exists(out_path) else {}
    fids = [f for f in N.drink_alch(slug) if f in ctx["alch"]]
    if not fids:
        print(f"::warning::[nuka-guides] {slug}: no drink FormID resolved")
        return
    names = {f: (ctx["alch"][f].get("FULL") or "").strip() for f in fids}
    lead = fids[0]
    name = names[lead]
    base = MAPS + B._region_slug(v["name"]) + "/"

    t = ctx["tables"]
    ded = {}
    for lid in N.dedicated_to(fids, t):
        ded[lid] = ctx["rates"].appearance([lid], set(fids))
    regions = build_regions(src, geo, {int(f, 16) for f in fids}, ded, page, name, None)
    total = sum(l["count"] for r in regions for l in r["locations"])
    items = [one_item(ctx, slug, f, names[f], total > 0) for f in fids]

    doc = collections.OrderedDict()
    doc["_meta"] = {"generated": (src.get("_meta") or {}).get("generated") or "",
                    "source": f"dist/nuka_cola_spawns_{slug}.json + farming pipeline "
                              "(src/build_nuka_cola_guide_docs.py)"}
    doc["set"], doc["slug"] = "nuka-cola", f"nuka-{slug}"
    if len(items) == 1:
        doc.update(items[0])
    else:
        doc["name"] = name
        doc["items"] = [{"name": names[f], "form_id": f} for f in fids]
        doc["sub_items"] = items
    doc["page_title"] = v["name"] + " Locations"
    doc["blurb"] = ""
    doc["map_base"], doc["map_ext"] = base, ".jpg"
    doc["maps_expand"] = True
    doc["interior_maps"] = interiors(v["name"], slug, base, prev.get("interior_maps")) if total else []
    # The full map only draws outdoor spots, so a drink found only indoors (Nukashine)
    # or not at all has no full map to link.
    if total > sum(int(m["desc"].split()[0]) for m in doc["interior_maps"]):
        doc["full_map"] = base + slug + ".jpg"
    doc["regions"] = regions
    rolled = sorted({round(ded.get(f"{(geo.get(str(int(r, 16))) or {}).get('ref') or 0:08X}", 1), 6)
                     for g in regions for l in g["locations"] for r in l["refs"]})
    part = [r for r in rolled if r < 0.9999]
    if part:
        doc.setdefault("drop_rates", collections.OrderedDict())
        n_roll = sum(b["count"] for g in regions for l in g["locations"] for b in l["breakdown"]
                     if b["rate_key"] == "world_spawns")
        doc["drop_rates"]["world_spawns"] = {
            "rate": part[0], "rate_display": B._fmt_rate(part[0]), "marker_label": name,
            "banner_label": name if n_roll == total else f"{name} ({n_roll} of the {total} spots)"}
    notes = []
    if slug == "quantum" and part:
        lid = next((l for l, p in ded.items() if round(p, 6) == part[0]), None)
        e = ctx["rates"].appearance([lid], {EMPTY_BOTTLE}) if lid else 0
        notes.append(f"Each of those {n_roll} spots has a {B._fmt_rate(part[0])} chance of a {name}, a "
                     f"{B._fmt_rate(e)} chance of an empty Nuka-Cola bottle and a "
                     f"{B._fmt_rate(1 - part[0] - e)} chance of nothing.")
    if page.get("fixed_note"):
        notes.append(page["fixed_note"])
    if notes:
        doc["fixed_note"] = notes
    doc["chance_spawns"] = build_chance(src, ctx, lead, name, base)
    guides = pages["vendor_guides"]
    stocked = {r["marker"] for i in items for r in i["vendor_list"] if r["name"] in (VENDOR_NAME, "Bubbles")}
    doc["vendor_guides"] = [guides[k] for k, m in (("nwot", "Nuka-World on Tour"), ("refuge", "Whitespring Refuge"),
                                                   ("pier", "Showman's Pier")) if m in stocked]
    if slug in ("nuka-cola", "quantum"):
        doc["random_encounters"] = [{
            "name": "Slumber Mill Motel", "type": "Skyline Valley storm",
            "type_url": "/df/random-encounters/random-encounter-guides/slumber-mill-motel/",
            "note": "Lightning can drop a drink here during a storm. The guide has the details."}]
    doc["gallery"] = page.get("gallery") or []
    plain_names(ctx, doc)
    os.makedirs(ctx["out_dir"], exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    done = sum(1 for g in regions for l in g["locations"] for s in ([l] if l.get("spawns_compacted") else l["spawns"])
               if s["directions"])
    print(f"  nuka-{slug:<20} fixed:{total:>4} chance:{doc['chance_spawns']['total_markers']:>4} "
          f"written:{done:>3} | " + "; ".join(
              f"{i['name']} v{len(i['vendor_list'])} e{len(i['events_activities'])} "
              f"m{len(i['treasure_maps']['maps'])} r{len(i['used_for']['recipes'] or [])} "
              f"c{len(i['used_for']['challenges'])} ob{len((i['used_for'].get('obtain') or {}).get('recipes') or [])} "
              f"cont{len(((i['drop_rates'].get('containers') or {}).get('types')) or [])}" for i in items))


def main(argv=None, ctx=None):
    argv = sys.argv[1:] if argv is None else argv
    want = {a.lower().replace("-locations", "") for a in argv if not a.startswith("-")}
    ctx = ctx or P.load_ctx("--pts" in argv)
    pages = json.load(open(os.path.join(DATA, "guide_pages.json"), encoding="utf-8"))
    geo = json.load(open(os.path.join(DATA, "geo_cache.json"), encoding="utf-8"))
    print(f"[nuka-guides] {ctx['channel']}")
    for v in VARIANTS:
        if not want or v["slug"].replace("-locations", "") in want:
            build_page(v, pages, ctx, geo)


if __name__ == "__main__":
    main()
