#!/usr/bin/env python3
r"""
build_magazines_checklist_json.py -> dist/magazines_checklist.json

Data for the DF Magazines Checklist:
    /df/farming/consumables/magazines/checklist/
    renderer: df-bnb-magazines-checklist.js (checklist-style-guide v2 rows)

One row per live issue (96), sorted A-Z by series then issue number. Each row has
Item Image, How to Obtain (route ledger), Buffs & Effects and Technical.

WHERE EACH PART COMES FROM (nothing typed per issue):
  * name / series / issue / picture / in-game text / effects / buff keywords:
    dist/buff_guides/magazines.json (build_buff_guides - the BnB Magazine Buffs
    page), so the two pages can never disagree about what an issue does.
  * BOOK + ALCH records: the BOOK export (world copy) and ALCH export (the
    inventory copy you read). Both are seeds for the obtain routes.
  * How to Obtain: rng76 per issue (targets = that issue's BOOK + ALCH) over the
    same joins the Magazines Location Guide uses (build_farming_used_for):
    world spawn list, vendors (NPC2 vendor master), creature death lists,
    containers, events / quests, CAMP producers, treasure maps.

Run:  python src/build_magazines_checklist_json.py
Needs dist/buff_guides/magazines.json, dist/vendors.json,
dist/magazine_spawns/magazines_spawns.json (for the world spawn total).
"""
import collections
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

TSV = os.path.join(REPO, "tsv")
DIST = os.path.join(REPO, "dist")
OUT = os.path.join(DIST, "magazines_checklist.json")
BUFFS = os.path.join(DIST, "buff_guides", "magazines.json")
SPAWN_DOC = os.path.join(DIST, "magazine_spawns", "magazines_spawns.json")

WORLD_LIST_ID = "00322788"          # LPI_Loot_Magazines - the world spawn point list
LOCATION_GUIDE = "/df/farming/consumables/magazines/location-guide/"

# Route ledger, display order (checklist-style-guide "How to Obtain - route
# ledger": base list minus Scrap to Learn, plus the magazine-only rows).
LEDGER_ROWS = ["Caps", "Stamps", "Scoreboard", "Gold Bullion", "Atom Shop",
               "Limited Time Bundle", "Containers", "Enemies", "Events & Activities",
               "Mystery Magazine Package", "Quests", "Challenges", "Collectrons", "Resource Generators",
               "Prize Terminal", "Random Encounters", "Treasure Maps", "World Spawns"]

QUEST_TYPES = re.compile(r"(secondary|side|main|quest|miscellaneous|ally)", re.I)

# Keyword prefix -> plain group word, for the buff-keyword pills.
KW_GROUPS = [("WeaponType", "Weapon"), ("ActorType", "Enemy"), ("ObjectType", "Item"),
             ("DamageType", "Damage"), ("ArmorType", "Armour"), ("AnimsType", "Weapon"),
             ("SURV_EffectType", "Effect"), ("IngredientType", "Ingredient"),
             ("dn_Has", "Mod"), ("ma_", "Weapon")]
KW_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\[KYWD:")
ITEM_RE = re.compile(r"GetIsID\(([^\[]+?)\s*\[(?:ALCH|WEAP|MISC|ARMO|BOOK):")


def split_camel(s):
    s = s.replace("_", " ")
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def kw_label(kw):
    for pre, grp in KW_GROUPS:
        if kw.startswith(pre):
            return split_camel(kw[len(pre):]) or kw, grp
    return split_camel(kw), "Other"


AV_VS_RE = re.compile(r"^STAT_(?:Dmg|Damage)Vs([A-Za-z]+)$")


def buff_keywords(effects):
    """Keywords the buff tests (weapon type, enemy type, item type...), read from
    the perk entry-point conditions and the MGEF conditions. A "damage vs X"
    buff tests an actor value (STAT_DmgVsMirelurks), not a keyword, so its
    enemy comes from the AV name."""
    seen, out = set(), []
    for e in effects or []:
        m = AV_VS_RE.match(e.get("av") or "")
        if m and e["av"] not in seen:
            seen.add(e["av"])
            out.append({"kw": e["av"], "label": split_camel(m.group(1)), "group": "Enemy"})
        raws = list(e.get("condRaw") or [])
        for ep in e.get("ep") or []:
            raws.append(ep.get("raw") or "")
        for raw in raws:
            for kw in KW_RE.findall(raw):
                if kw.startswith("Magazine") or kw in seen:
                    continue
                seen.add(kw)
                label, grp = kw_label(kw)
                out.append({"kw": kw, "label": label, "group": grp})
            for item in ITEM_RE.findall(raw):
                item = item.strip()
                if item and item not in seen:
                    seen.add(item)
                    out.append({"kw": item, "label": item, "group": "Item"})
    return out


def effect_conditions(e):
    words = list(e.get("condWords") or [])
    for ep in e.get("ep") or []:
        for c in ep.get("conds") or []:
            if c not in words:
                words.append(c)
    return words


def load_records():
    """{(series_key, no): {"BOOK": fid, "ALCH": fid, "book_edid":..., "alch_edid":...}}"""
    import magazine_guide_enrich as mge
    out = collections.defaultdict(dict)
    for r in mge.load_seed_records():
        m = (mge.BOOK_RE if r["sig"] == "BOOK" else mge.ALCH_RE).match(r["edid"])
        key = (m.group(1), int(m.group(2)))
        out[key][r["sig"]] = r["formid"]
        out[key][r["sig"].lower() + "_edid"] = r["edid"]
    return out


def main():
    import rng76
    import build_farming_used_for as bfu
    import treasure_map_sources as tms
    from spawns_engine import sources as esources
    from spawns_engine import events as eevents
    from spawns_engine.classify import nuka_classify
    import magazine_guide_enrich as mge

    buffs = json.load(open(BUFFS, encoding="utf-8"))
    recs = load_records()
    by_alch = {v.get("ALCH"): k for k, v in recs.items() if v.get("ALCH")}

    seeds = mge.load_seed_records()
    tables = esources.load_tables()
    src = esources.get_sources(seeds, tables, nuka_classify)
    closure = src["lvli_closure"]
    rates = bfu.VendorRates(rng76.Rng76Data.from_tsv_root(TSV))
    app = lambda L, t: rates.appearance([L], t)
    lvli_refs = tables.get("lvli_refs", {})
    parent_edid = tables.get("parent_edid", {})
    npc_names = bfu._load_npc_names(TSV)
    quests = bfu._event_quests(TSV)
    cont_names = bfu._load_cont_names(TSV)
    placed = bfu.live_cont_bases(TSV)
    vendor_master = bfu._load_vendor_master(DIST)
    closure_set = {f.upper() for f in closure}
    events = mge.drop_vendor_stock(
        eevents.detect(closure, parent_edid, c2p=tables.get("c2p")), vendor_master)

    spawn_doc = json.load(open(SPAWN_DOC, encoding="utf-8"))
    # The spawn doc has no top-level total: add up the placed points per marker.
    world_points = sum(loc.get("count") or 0 for reg in spawn_doc.get("regions") or []
                       for loc in reg.get("locations") or [])
    gens = (spawn_doc.get("drop_rates") or {}).get("resource_generators") or {}
    cols = (spawn_doc.get("drop_rates") or {}).get("collectrons") or {}

    def producer_lines(node, fids):
        out = []
        for st in (node or {}).get("entries") or []:
            for it in st.get("items") or []:
                if (it.get("form_id") or "").upper() in fids and (it.get("rate") or 0) > 0:
                    out.append({"name": st.get("name"), "rate_display": it.get("rate_display"),
                                "conditions": []})
        return out

    # Mystery Magazine Packages: each package rolls one random issue from its
    # open list, so an issue's chance from a source = chance of a package there
    # x chance that package gives this issue (both rng76). Scoreboard packages
    # come in a stack (x3), so at least one of them is this issue.
    pkgs, _per, pkg_sources = mge.package_sources(tables, rates, vendor_master)
    pkg_scoreboard = mge.package_scoreboard()
    open_list = pkgs[0]["open_list"] if pkgs else None

    items = []
    missing = []
    for b in buffs["items"]:
        key = by_alch.get((b.get("id") or "").upper())
        if not key:
            missing.append(b.get("n"))
            continue
        rec = recs[key]
        fids = {rec.get("BOOK"), rec.get("ALCH")} - {None}
        routes = collections.OrderedDict((r, []) for r in LEDGER_ROWS)

        p = app(WORLD_LIST_ID, fids)
        if p > 0:
            routes["World Spawns"].append({
                "name": f"Magazine spawn points ({world_points} across Appalachia)",
                "url": LOCATION_GUIDE, "rate_display": bfu._fmt_rate(p),
                "conditions": []})

        vseen = set()
        live_vendors = [v for v in vendor_master if not mge.DEV_RE.search(v.get("edid") or "")]
        for v in bfu.build_vendor_list_named({}, closure_set, live_vendors, rates, fids):
            where = " - ".join(x for x in (v.get("marker"), v.get("region")) if x)
            label = v["name"] + (f" ({where})" if where else "")
            if v.get("rate_value") and label not in vseen:
                vseen.add(label)
                routes["Caps"].append({"name": label,
                                       "rate_display": v.get("rate_display"), "conditions": []})

        for r in bfu.creature_rows(closure, fids, app, lvli_refs, npc_names,
                                   parent_edid=parent_edid, quests=quests):
            routes["Enemies"].append({"name": r["name"], "rate_display": r["rate_display"],
                                      "conditions": [r["note"]] if r.get("note") else []})

        for t in bfu.container_types(closure, fids, app, cont_names, lvli_refs, parent_edid,
                                     placed_bases=placed):
            routes["Containers"].append({"name": t["name"], "rate_display": t["rate_display"],
                                         "conditions": []})

        for ev in events:
            pr = app(ev.get("list_id"), fids)
            if pr <= 0:
                continue
            row = "Quests" if QUEST_TYPES.search(ev.get("type") or "") and \
                not re.search(r"event", ev.get("type") or "", re.I) else "Events & Activities"
            routes[row].append({"name": ev.get("name"), "type": ev.get("type"),
                                "rate_display": bfu._fmt_rate(pr), "conditions": []})

        routes["Collectrons"] = producer_lines(cols, fids)
        routes["Resource Generators"] = producer_lines(gens, fids)

        # Terminal / dialogue / script givers (magazine_guide_enrich.EXTRA_SOURCES).
        e2f = {v: k for k, v in rates.lvli.edid_by_formid.items()}
        for edid, row, giver, how in mge.EXTRA_SOURCES:
            fid = e2f.get(edid)
            p_ = app(fid, fids) if fid else 0.0
            if p_ > 0 and not any(x["name"] == giver for x in routes[row]):
                routes[row].append({"name": giver, "rate_display": bfu._fmt_rate(p_),
                                    "conditions": [how]})

        q = app(open_list, fids) if open_list else 0.0
        if q > 0:
            for src_ in pkg_sources:
                routes["Mystery Magazine Package"].append({
                    "name": src_["name"], "type": src_["route"],
                    "rate_display": bfu._fmt_rate(src_["rate"] * q),
                    "conditions": list(src_.get("conditions") or [])
                                  + [f"Comes in a {mge.PKG_NAME} ({bfu._fmt_rate(src_['rate'])} "
                                     f"chance of a package, then {bfu._fmt_rate(q)} it is this issue)"]})
            for sb in pkg_scoreboard:
                routes["Scoreboard"].append({
                    "name": f"{mge.PKG_NAME} x{sb['qty']} - {sb['name']}",
                    "rate_display": bfu._fmt_rate(1 - (1 - q) ** sb["qty"]),
                    "conditions": [f"Each package is a {bfu._fmt_rate(q)} chance of this issue"]})

        for m in tms.build_maps(DIST, fids, app, rates.lvli, bfu._fmt_rate) or []:
            routes["Treasure Maps"].append({"name": m["name"], "rate_display": m["rate_display"],
                                            "conditions": []})

        for k in routes:
            routes[k].sort(key=lambda x: (-(float(re.sub(r"[^0-9.]", "", (x.get("rate_display") or "0").split("/")[0]) or 0)),
                                          (x.get("name") or "").lower()))

        live = [k for k, v in routes.items() if v]
        source = "World Spawn" if routes["World Spawns"] else (live[0] if live else "")
        effects = []
        for line, e in zip(b.get("lines") or [], b.get("effects") or []):
            effects.append({"text": line.get("t"), "duration": line.get("d"),
                            "polarity": line.get("p"), "name": e.get("full"),
                            "conditions": effect_conditions(e)})
        items.append(collections.OrderedDict([
            ("id", rec.get("ALCH")),
            ("book_id", rec.get("BOOK")),
            ("name", b.get("n")),
            ("series", b.get("series")),
            ("no", b.get("no")),
            ("image", b.get("img")),
            ("text", (b.get("msg") or {}).get("text") or ""),
            ("quote", (b.get("msg") or {}).get("quote") or ""),
            ("effects", effects),
            ("buff_keywords", buff_keywords(b.get("effects"))),
            ("item_keywords", [k.strip() for k in (b.get("kw") or "").split(",") if k.strip()]),
            ("weight", b.get("weight")),
            ("value", b.get("value")),
            ("sellable", "UnsellableObject" not in (b.get("kw") or "")),
            ("tradeable", True),
            ("source", source),
            ("routes", routes),
            ("technical", collections.OrderedDict([
                ("alch_edid", rec.get("alch_edid")), ("book_edid", rec.get("book_edid")),
                ("effects", [{"edid": e.get("mgef"), "formid": e.get("mgefId"),
                              "perk": e.get("perk") or ""} for e in b.get("effects") or []]),
                ("msg", (b.get("msg") or {}).get("edid") or ""),
            ])),
        ]))

    items.sort(key=lambda x: ((x["series"] or "").lower(), x["no"] or 0))
    doc = collections.OrderedDict([
        ("version", datetime.date.today().isoformat()),
        ("generated", datetime.datetime.now().isoformat(timespec="seconds")),
        ("page", "magazines-checklist"),
        ("url", "/df/farming/consumables/magazines/checklist/"),
        ("title", "Farming - Consumables - Magazines Checklist"),
        ("blurb", "Every magazine issue in Fallout 76: where to get it, what it does "
                  "when you read it, and the keywords its buff works with. Tick them "
                  "off as you collect them."),
        ("ledger_rows", LEDGER_ROWS),
        ("location_guide", LOCATION_GUIDE),
        ("challenge_notes", [mge.CHALLENGE_NOTES["counts"], mge.CHALLENGE_NOTES["not_counts"]]),
        ("count", len(items)),
        ("items", items),
    ])
    json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    rc = collections.Counter(k for it in items for k, v in it["routes"].items() if v)
    print(f"[magazines-checklist] {len(items)} issues -> {os.path.relpath(OUT, REPO)}")
    print("  live routes per row:", dict(rc))
    if missing:
        print("  [warn] no BOOK/ALCH pair for:", missing)


if __name__ == "__main__":
    main()
