#!/usr/bin/env python3
r"""
magazine_guide_enrich.py - brings the Magazines Location Guide up to the
Deathclaw Egg expand set (spawn-guide skill, "Root expands").

    /df/farming/consumables/magazines/location-guide/
    doc: dist/magazine_spawns/magazines_spawns.json  (built by spawns_configs/magazines.py)

The spawn build (python src/build_spawns.py magazines) places the world spawn
points and needs the Mappalachia DB or its geo cache. Everything here is a
DB-free post-step over that doc, using the SAME shared joins the farming pages
use (build_farming_used_for), so the magazine page and the egg page can never
drift apart:

    Used For                 challenges that need a magazine + what a magazine does
    Farming Tips and Tricks  spawn type, spoil, perk cards, mags, backpack, armour
    Activities/Events        re-detected + rated (rng76)
    Collectrons / Resource Generators   joined from dist/collectrons.json etc.
    Containers               container TYPE -> rng76 rate
    Creatures                NPC death lists that can drop a magazine
    Random Encounters        key present (hand-authored list, empty by default)
    Treasure Maps            joined from dist/treasure_maps.json
    Vendors                  NPC2 vendor master join

SEEDS. A magazine has TWO records: the BOOK the world places
(Magazine_<Series>NN_Book) and the inventory ALCH you read
(Magazine_<Series>NN_Potion). Events, collectrons, boxes and quest lists hand out
the ALCH; world spawn lists place the BOOK. Both are seeds or half the sources
are missed. Found by EDID pattern in the BOOK / ALCH exports - no FormIDs typed.

Usage:  python src/magazine_guide_enrich.py
Runs automatically at the end of spawns_configs/magazines.run().
"""
import collections
import csv
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import tsv_source  # noqa: E402

TSV = os.path.join(REPO, "tsv")
DIST = os.path.join(REPO, "dist")
DOC_PATH = os.path.join(DIST, "magazine_spawns", "magazines_spawns.json")

BOOK_RE = re.compile(r"^Magazine_([A-Za-z]+?)(\d+)_Book$")
ALCH_RE = re.compile(r"^Magazine_([A-Za-z]+?)(\d+)_Potion$")
DEV_RE = re.compile(r"(^qa|^test|_test|debug|zzz_|babylon|^recipe_|^backup_)", re.I)

CHECKLIST_URL = "/df/farming/consumables/magazines/checklist/"
# Which ways of getting a magazine count towards the collect-magazine challenges
# (Atom and Pioneer Scout badge ones). Not in the game files - the challenges
# only test the item - so this is Duchess's in-game knowledge (15 Dec 2026).
CHALLENGE_NOTES = {
    "counts": "In Adventure mode (public or private worlds), a magazine counts when you find it, "
              "loot it, get it from an event or quest, buy it from an NPC vendor or CAMP ally, "
              "win it at the Camden Park prize terminal, open it from a Mystery Magazine Package "
              "or get it as a gift.",
    "not_counts": "Buying it from a player vendor, or picking up a magazine another player dropped, "
                  "does not count.",
}
# Server folder for the maps rendered by render_spawn_maps.py --source magazines
# (01 Full Maps / 03 Region Tiles, JPEG). The renderer HEAD-checks every map link
# and only shows it once the file is on the server, so stamping this early is safe.
MAP_BASE = "/wp-content/uploads/guide-images/farming-consumables/magazines/"


def _newest(pattern, exclude=None):
    return tsv_source.newest(os.path.join(TSV, pattern), exclude=exclude, required=False)


def load_seed_records():
    """[{formid, sig, edid, full}] for every live issue - BOOK + ALCH."""
    recs = []
    book = _newest("BOOK_Export_*.tsv", exclude="_Locations")
    if book:
        with open(book, encoding="utf-8", errors="replace") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                e = (r.get("EDID") or "").strip()
                if BOOK_RE.match(e) and not DEV_RE.search(e):
                    recs.append({"formid": (r.get("FormID") or "").strip().upper(),
                                 "sig": "BOOK", "edid": e, "full": (r.get("FULL") or "").strip()})
    alch = _newest("ALCH_Export_*.tsv", exclude="_Effects")
    if alch:
        with open(alch, encoding="utf-8", errors="replace") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                e = (r.get("ALCH_EDID") or "").strip()
                if ALCH_RE.match(e) and not DEV_RE.search(e):
                    recs.append({"formid": (r.get("ALCH_FormID") or "").strip().upper(),
                                 "sig": "ALCH", "edid": e, "full": (r.get("FULL") or "").strip()})
    return recs


def drop_vendor_stock(events, vendor_master):
    """Drop Events rows that are really a vendor's stock list (Maul's Season 6
    SCORE_S6_Maul_Loot_Magazines_Unstoppables reads as a 'score_s#' event by
    name, but it is what Maul sells - it belongs under Vendors only)."""
    stock = set()
    for v in vendor_master or []:
        sells = v.get("sells") or []
        stock.update(sells if isinstance(sells, list) else [sells])
    return [e for e in events or [] if (e.get("edid") or "") not in stock]


def magazine_challenges(dist_dir):
    """Challenges that ask for ANY magazine or any issue of a series: their
    conditions test a magazine keyword (MagazineKeyword, MagazineType<Series>),
    read from dist/challenges/challenges.json. The 96 one-issue "Collect Issue #N"
    lifetime challenges are left off - they name one issue each and belong with
    that issue, not on the location guide. Cut challenges are skipped."""
    import build_farming_used_for as bfu
    path = os.path.join(dist_dir, "challenges", "challenges.json")
    try:
        pages = json.load(open(path, encoding="utf-8")).get("pages") or {}
    except Exception:
        return []
    kw_re = re.compile(r"HasKeyword\(Magazine[A-Za-z]*\s*\[KYWD:")
    seen, out = set(), []

    def walk(o, page):
        if isinstance(o, dict):
            conds = o.get("conditions_display") or []
            if (o.get("edid") and not o.get("is_cut") and page != "cut"
                    and isinstance(conds, list)
                    and any(kw_re.search(str(c)) for c in conds)
                    and o["edid"] not in seen):
                seen.add(o["edid"])
                out.append({"name": o.get("full") or o["edid"], "edid": o["edid"],
                            "page": page, "type": bfu._challenge_type(page, o),
                            "required": o.get("required")})
            for v in o.values():
                walk(v, page)
        elif isinstance(o, list):
            for v in o:
                walk(v, page)

    for page, node in pages.items():
        walk(node, page)
    order = {"Daily": 0, "Weekly": 1, "Mini Season": 2, "Event": 3, "Lifetime": 4}
    out.sort(key=lambda c: (order.get(c["type"], 9), (c["type"] or ""), c["name"].lower()))
    return out


def farming_tips():
    """Magazines are not food, drink or chems: they never spoil and no weight
    perk, backpack or armour mod touches them (those all key on
    ObjectTypeFood / Drink / Chem, which no magazine carries). No perk card,
    magazine or mod raises how many you find."""
    return collections.OrderedDict([
        ("subject", "Magazines"),
        ("spoils", False),
        ("spoil_duration_hours", None),
        ("object_type", "Magazine"),
        ("yield_perk", None),
        ("weight_perk", None),
        ("weight_perk_ranks", []),
        ("backpack_mod", None),
        ("armour_mod", None),
        ("magazines_affect_yield", False),
        ("good_with_salt", False),
        ("extra_perks", mag_perk_cards()),
        ("tips", [{"heading": h, "text": t} for h, t in MAG_TIPS]),
    ])



# ── Mystery Magazine Packages ────────────────────────────────────────────────
# A package (ALCH, "Contains one randomized Book or Magazine!") is opened by a
# magic effect whose script names the leveled list it rolls
# (Creatures:FestiveGiftAddItem::FestiveLeveledList). The LVLI closure walk
# never crosses that script link, so the packages are found from the other
# side: any list in the magazines' closure that an MGEF references is an
# "open" list, and every ALCH using that MGEF is a package. Nothing typed.
PKG_NAME = "Mystery Magazine Package"


def _quest_family_names():
    """EDID prefix (HIDE, HTO, RD01 ...) -> the activity's player-facing name,
    read from the QUEST export: the prefix's master quest ("Hideouts Master
    Quest" -> Hideouts) or its named Raid / Event quest."""
    import build_farming_used_for as bfu
    out = {}
    for edid, full in bfu._event_quests(TSV):
        pre = re.split(r"_", edid)[0]
        pre = re.sub(r"MasterQuest$", "", pre)
        if not full or "<" in full or "[" in full:
            continue
        name = re.sub(r"\s*Master Quest$", "", full)
        score = 3 if "master" in edid.lower() else 2 if re.match(r"(Raid|Event):", full) else 0
        if score and (pre not in out or score > out[pre][0]):
            out[pre] = (score, name)
    return {k: v[1] for k, v in out.items()}


def _cont_full(fid):
    import build_farming_used_for as bfu
    return bfu._load_cont_names(TSV).get(fid.upper().zfill(8), "")


def find_packages(closure, tables):
    """[{formid, edid, open_list}] - ALCHs that open a list in `closure`."""
    lvli_refs = tables.get("lvli_refs", {})
    mgefs = {}
    for L in closure:
        for rf, red, rs in lvli_refs.get(L) or ():
            if rs == "MGEF":
                mgefs[rf.upper()] = L
    if not mgefs:
        return []
    out = []
    path = _newest("MGEF_Export_*.tsv", exclude="_Explosions")
    with open(path, encoding="utf-8", errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter="\t")
        head = next(rd)
        i_ref = head.index("ReferencedByCount")
        for row in rd:
            fid = (row[0] or "").strip().upper()
            if fid not in mgefs:
                continue
            for c in row[i_ref + 1:]:
                p = c.strip().split(":")
                if len(p) == 3 and p[2] == "ALCH" and not DEV_RE.search(p[1]):
                    out.append({"formid": p[0].upper(), "sig": "ALCH", "edid": p[1],
                                "open_list": mgefs[fid]})
    return out


def _season_names():
    path = os.path.join(TSV, "fallout76_seasons.tsv")
    out = {}
    try:
        for r in csv.DictReader(open(path, encoding="utf-8"), delimiter="\t"):
            out[str(r.get("SeasonNumber") or "").strip()] = (r.get("SeasonName") or "").strip()
    except Exception:
        pass
    return out


def package_scoreboard():
    """Scoreboard rows from tsv/season_rewards.tsv whose reward is a package."""
    names = _season_names()
    out = []
    path = os.path.join(TSV, "season_rewards.tsv")
    try:
        rows = list(csv.DictReader(open(path, encoding="utf-8"), delimiter="\t"))
    except Exception:
        return out
    for r in rows:
        nm = (r.get("name") or "").strip()
        if not nm.lower().startswith(PKG_NAME.lower()):
            continue
        m = re.search(r"x\s*(\d+)", nm)
        qty = int(m.group(1)) if m else 1
        sn = str(r.get("seasonNumber") or "").strip()
        sname = names.get(sn, "")
        label = (f"{sname} (Season {sn} Scoreboard)" if sname else f"Season {sn} Scoreboard")
        out.append({"season": int(sn) if sn.isdigit() else sn, "name": label, "qty": qty})
    out.sort(key=lambda x: (x["season"] if isinstance(x["season"], int) else 999))
    seen, uniq = set(), []
    for x in out:
        k = (x["name"], x["qty"])
        if k not in seen:
            seen.add(k)
            uniq.append(x)
    return uniq


def package_sources(tables, rates, vendor_master):
    """Where a Mystery Magazine Package comes from, with the chance of getting
    one from each source (rng76). Returns (packages, per_issue_rate, sources)."""
    import build_farming_used_for as bfu
    from spawns_engine import sources as esources
    from spawns_engine import events as eevents
    from spawns_engine.classify import nuka_classify

    recs = load_seed_records()
    mag_closure = esources.get_sources(recs, tables, nuka_classify)["lvli_closure"]
    # the open list sits ABOVE the issues, so it is in their up-closure
    pkgs = find_packages(set(mag_closure), tables)
    if not pkgs:
        return [], None, []
    T = {p["formid"] for p in pkgs}
    one_issue = next((r["formid"] for r in recs if r["sig"] == "ALCH"), None)
    per_issue = rates.appearance([pkgs[0]["open_list"]], {one_issue}) if one_issue else None

    cl = esources.get_sources(pkgs, tables, nuka_classify)["lvli_closure"]
    lvli_refs = tables.get("lvli_refs", {})
    pe = tables.get("parent_edid", {})
    fam = _quest_family_names()
    ev_names = {e.get("list_id"): e for e in eevents.detect(cl, pe, c2p=tables.get("c2p"))}
    out = []
    for L in sorted(cl):
        p = rates.appearance([L], T)
        if p <= 0:
            continue
        edid = pe.get(L) or ""
        family = fam.get(edid.split("_")[0], "")
        for rf, red, rs in lvli_refs.get(L) or ():
            if rs == "CONT":
                full = _cont_full(rf)
                if not full or DEV_RE.search(red):
                    continue
                lvl = re.search(r"_(Easy|Medium|Hard|Marked)$", red)
                name = (f"{family}: " if family else "") + full + (f" ({lvl.group(1)})" if lvl else "")
                route = "Events & Activities" if re.search(r"loot_?bag", red, re.I) else "Containers"
                out.append({"route": route, "name": name, "rate": p, "conditions": []})
            elif rs == "GMRW":
                e = ev_names.get(L) or {}
                stage = e.get("name") or red
                name = f"{family} - {stage}" if family and family not in stage else stage
                out.append({"route": "Events & Activities", "name": name, "rate": p,
                            "conditions": []})
            elif rs == "NPC_":
                if any(o.get("list") == L for o in out):
                    continue
                npc_full = (bfu._load_npc_names(TSV).get(rf.upper().zfill(8)) or ("",))[0]
                what = (family + " bosses") if (family and "boss" in edid.lower()) \
                    else (npc_full or family or red)
                out.append({"route": "Enemies", "name": what, "rate": p, "list": L,
                            "conditions": [f"only during {family}"] if family else []})
    for o in out:
        o.pop("list", None)
    d = {"drop_rates": {}}
    bfu._patch_camp_producers(d, T, DIST, rates)
    for st in ((d["drop_rates"].get("collectrons") or {}).get("entries") or []):
        for it in st.get("items") or []:
            if it.get("rate"):
                out.append({"route": "Collectrons", "name": st["name"], "rate": it["rate"],
                            "conditions": []})
    for st in ((d["drop_rates"].get("resource_generators") or {}).get("entries") or []):
        for it in st.get("items") or []:
            if it.get("rate"):
                out.append({"route": "Resource Generators", "name": st["name"],
                            "rate": it["rate"], "conditions": []})
    live = [v for v in vendor_master or [] if not DEV_RE.search(v.get("edid") or "")]
    for v in bfu.build_vendor_list_named({}, {f.upper() for f in cl}, live, rates, T):
        if v.get("rate_value"):
            out.append({"route": "Caps", "name": v["name"], "rate": v["rate_value"],
                        "conditions": []})
    for o in out:
        o["rate_display"] = bfu._fmt_rate(o["rate"])
    out.sort(key=lambda o: (o["route"], -o["rate"], o["name"].lower()))
    return pkgs, per_issue, out


def packages_node(tables, rates, vendor_master):
    """doc['mystery_packages'] for the Location Guide expand of the same name."""
    import build_farming_used_for as bfu
    pkgs, per_issue, sources = package_sources(tables, rates, vendor_master)
    if not pkgs:
        return None, []
    return collections.OrderedDict([
        ("name", PKG_NAME),
        ("lead", f"A {PKG_NAME} holds one random magazine. Every issue has the same "
                 f"chance: {bfu._fmt_rate(per_issue)} each."),
        ("vendor_note", "No vendor sells them." if not any(s["route"] == "Caps" for s in sources) else ""),
        ("per_issue", round(per_issue, 6) if per_issue else None),
        ("sources", sources),
        ("scoreboard", package_scoreboard()),
        ("records", [{"formid": p["formid"], "edid": p["edid"]} for p in pkgs]),
    ]), sources


def add_package_rows(doc, sources):
    """Put each package source in its own expand too (Events & Activities,
    Containers, Creatures), named as a package, so a reader on that expand
    sees it."""
    tag = " (" + PKG_NAME + ")"
    evs = doc.setdefault("events_activities", [])
    evs[:] = [e for e in evs if not str(e.get("name", "")).endswith(tag)]
    dr = doc.setdefault("drop_rates", collections.OrderedDict())
    cont = dr.get("containers") or {"types": []}
    cont["types"] = [t for t in cont.get("types") or [] if not t["name"].endswith(tag)]
    cre = dr.get("creatures") or {"note": "", "items": []}
    cre["items"] = [c for c in cre.get("items") or [] if not c["name"].endswith(tag)]
    for s in sources:
        if s["route"] == "Events & Activities":
            evs.append({"name": s["name"] + tag, "type": "Mystery package",
                        "rate_display": s["rate_display"], "rate_lines": [s["rate_display"]],
                        "rate_value": s["rate"]})
        elif s["route"] == "Containers":
            cont["types"].append({"name": s["name"] + tag, "rate": round(s["rate"], 6),
                                  "rate_display": s["rate_display"]})
        elif s["route"] == "Enemies":
            cre["items"].append({"name": s["name"] + tag, "rate": round(s["rate"], 6),
                                 "rate_display": s["rate_display"],
                                 "note": "; ".join(s.get("conditions") or [])})
    evs.sort(key=lambda e: -(e.get("rate_value") or 0))
    cont["types"].sort(key=lambda t: (-(t.get("rate") or 0), t["name"].lower()))
    dr["containers"] = cont
    if cre["items"]:
        dr["creatures"] = cre


# ── Perk cards + tips (Farming Tips and Tricks) ──────────────────────────────
# Cards that matter for magazines, read from the PCRD export (name, SPECIAL,
# level, ranks, the card's own line) and the rank PERK's DESC when it has one.
MAG_PERK_CARDS = [
    ("PannapictagraphistCard", "Plays a sound when you are near a magazine, so you can find it by ear."),
    ("CuratorCard", ""),
]
MAG_TIPS = [
    ("Leave the explosives at home",
     "Explosions can throw a magazine away from where it spawned, which makes it harder to find. Use other weapons while you farm."),
    ("Only take what you need",
     "Pick up only the issues you are still after."),
    ("Server hop",
     "Each server rolls its own magazines. If the issue you want isn't there, a new server gives every spawn point a fresh roll."),
]


def mag_perk_cards():
    pcrd = _newest("PCRD_Export_*.tsv")
    perk = _newest("PERK_Export_*.tsv")
    if not pcrd:
        return []
    perk_desc = {}
    if perk:
        with open(perk, encoding="utf-8", errors="replace", newline="") as f:
            rd = csv.reader(f, delimiter="\t")
            h = next(rd)
            ie, idesc = h.index("PERK_EDID"), h.index("DESC")
            for row in rd:
                if len(row) > idesc:
                    perk_desc[row[ie]] = row[idesc]
    rows = {r["PCRD_EDID"]: r for r in csv.DictReader(
        open(pcrd, encoding="utf-8", errors="replace"), delimiter="\t")}
    out = []
    for edid, extra in MAG_PERK_CARDS:
        r = rows.get(edid)
        if not r:
            continue
        rank1 = (r.get("Rank_1_MalePerk_EDID") or "").strip()
        desc = perk_desc.get(rank1, "").strip()
        out.append({"name": (r.get("MNAM_MaleName") or "").strip(),
                    "special": (r.get("DATA_Special") or "").strip(),
                    "min_level": int(float(r.get("DATA_MinLevel") or 0)) or None,
                    "ranks": int(float(r.get("RankCount") or 0)) or None,
                    "card_line": (r.get("DESC") or "").strip(),
                    "text": desc or extra})
    return out


# ── Sources started by a terminal, dialogue or script ────────────────────────
# The LVLI walk finds these lists, but nothing in the leveled-list data says who
# hands them out: a terminal menu, a dialogue line or a quest script does. Each
# row is a list EDID the files tie to that giver (TERM / INFO / QUST refs, or
# the giver's quest prefix), with the giver's in-game name from the files.
EXTRA_SOURCES = [
    # list EDID, ledger row, giver, how
    ("MTR04_LL_ComicBookPrizes", "Prize Terminal",
     "Mr. Fuzzy's Prize O' Rama (Camden Park)",
     "Buy a Super Comic Book for 100 Mr. Fuzzy tokens. Tokens come from the Camden Park dailies."),
    ("COMP_Astronaut_LL_ComicBooks", "Quests",
     "Commander Daguerre (CAMP ally)", "A gift from her daily quests."),
    # MILE_LL_Scavenger_Master (Axel, Milepost Zero) left out: cut content (Duchess, 15 Dec 2026).
    ("LLQ_W05_BethyMangano_ScienceMags", "Quests", "Dr. Bethy Mangano (Clarksburg, Toxic Valley)",
     "Given in conversation. She stands at Clarksburg in Toxic Valley."),
    ("LLQ_W05_BethyMangano_Scrapables_IntHigh", "Quests", "Dr. Bethy Mangano (Clarksburg, Toxic Valley)",
     "Given in conversation. She stands at Clarksburg in Toxic Valley."),
    ("LLQ_W05_BethyMangano_Scrapables_IntMed", "Quests", "Dr. Bethy Mangano (Clarksburg, Toxic Valley)",
     "Given in conversation. She stands at Clarksburg in Toxic Valley."),
    ("W05_Denizen_LPI_Loot_Magazines_Backwoodsman", "Random Encounters",
     "Wandering settlers, raiders and scavengers", "A gift when you talk to them (Backwoodsman issues)."),
    ("W05_Denizen_LPI_Loot_Magazines_LiveLove", "Random Encounters",
     "Wandering settlers, raiders and scavengers", "A gift when you talk to them (Live & Love issues)."),
    ("W05_Denizen_LPI_Loot_Magazines_Unstoppables", "Random Encounters",
     "Wandering settlers, raiders and scavengers", "A gift when you talk to them (Unstoppables issues)."),
    ("W05_Denizen_LPI_Loot_Magazines_GunsBullets", "Random Encounters",
     "Wandering settlers, raiders and scavengers", "A gift when you talk to them (Guns and Bullets issues)."),
    ("W05_Denizen_LPI_Loot_Magazines_Grognak", "Random Encounters",
     "Wandering settlers, raiders and scavengers", "A gift when you talk to them (Grognak the Barbarian issues)."),
]


def extra_sources(rates, targets):
    """[{route, name, how, list, rate}] - rate = chance of a magazine from it."""
    e2f = {v: k for k, v in rates.lvli.edid_by_formid.items()}
    out = []
    for edid, route, name, how in EXTRA_SOURCES:
        fid = e2f.get(edid)
        if not fid:
            continue
        p = rates.appearance([fid], targets)
        if p > 0:
            out.append({"route": route, "name": name, "how": how, "list": fid, "edid": edid, "rate": p})
    return out


def add_extra_rows(doc, extras):
    """Location guide: prize terminal under Vendors, gifts under Activities,
    the wandering NPC gifts under Random Encounters."""
    import build_farming_used_for as bfu
    tag = "extra_source"
    vl = [v for v in doc.get("vendor_list") or [] if v.get(tag) is None]
    evs = [e for e in doc.get("events_activities") or [] if e.get(tag) is None]
    res = [r for r in doc.get("random_encounters") or [] if r.get(tag) is None]
    seen = set()
    for x in extras:
        rd = bfu._fmt_rate(x["rate"])
        if x["route"] == "Prize Terminal":
            vl.append({"name": x["name"], "marker": "Camden Park", "region": "Ash Heap",
                       "vendor_type": "Prize terminal", "rate_display": rd, "rate_lines": [rd],
                       "rate_value": x["rate"], "count": 1, tag: True, "note": x["how"]})
        elif x["route"] == "Quests":
            if (x["name"], "q") in seen:
                continue
            seen.add((x["name"], "q"))
            evs.append({"name": x["name"], "type": "Quest gift", "rate_display": rd,
                        "rate_lines": [rd], "rate_value": x["rate"], "note": x["how"], tag: True})
        elif x["route"] == "Random Encounters":
            if (x["name"], "re") in seen:
                continue
            seen.add((x["name"], "re"))
            res.append({"name": x["name"], "type": "Talk to them",
                        "note": "They can gift you a magazine from one series (Backwoodsman, Live & Love, "
                                "Unstoppables, Guns and Bullets or Grognak the Barbarian).", tag: True})
    vl.sort(key=lambda r: -(r.get("rate_value") or 0))
    evs.sort(key=lambda e: -(e.get("rate_value") or 0))
    doc["vendor_list"], doc["events_activities"], doc["random_encounters"] = vl, evs, res


# ── Region location pages (briefcase style) ──────────────────────────────────
#   /df/farming/consumables/magazines/location-guide/<region>/
#   renderer: assets/df-bnb-magazine-locations.js (Abraxodyne look)
# One row per spawn point. Numbers match the numbered map: a marker that is dot
# 3 on the map and holds three spawns gives rows 3a, 3b, 3c. Interior spawns are
# not numbered on their cell maps, so each interior cell takes the next number
# after the last outdoor dot. Numbers are FIXED once written to
# data/magazine_spawns/numbering.tsv (a new spawn gets the next free number), so
# a reader's ticks and the map never drift apart.
APPALACHIA_SPACE = 2480661
NUMBERING = os.path.join(REPO, "data", "magazine_spawns", "numbering.tsv")
PAGES_OUT = os.path.join(DIST, "magazine_location_pages.json")
GUIDES_ROOT = os.environ.get(
    "GUIDES_ROOT", os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff"))
COORDS_CSV = os.environ.get(
    "MAGAZINE_COORDS_CSV",
    os.path.join(GUIDES_ROOT, ".Farming - Consumables", "Magazines", "magazines_exterior_coords.csv"))
REGION_PAGE_BASE = "/df/farming/consumables/magazines/location-guide/"
NUM_COLS = ["ref", "label", "kind", "region", "marker", "cell", "map_file"]


def _slug(s):
    return re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")


def _label_key(lbl):
    m = re.match(r"^(\d+)([a-z]*)$", lbl or "")
    return (int(m.group(1)), m.group(2)) if m else (10 ** 6, lbl or "")


def _letters(i):
    s = ""
    i += 1
    while i:
        i, r = divmod(i - 1, 26)
        s = chr(97 + r) + s
    return s


def _read_numbering():
    out = collections.OrderedDict()
    if os.path.exists(NUMBERING):
        with open(NUMBERING, encoding="utf-8") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                out[r["ref"].upper()] = r
    return out


def _space_names():
    db = os.environ.get("MAPPALACHIA_DB", r"D:\Mappalachia\data\mappalachia.db")
    if not os.path.exists(db):
        return {}
    import sqlite3
    # Same cell names the map renderer writes its interior maps under
    # (render_spawn_maps.CELL_DISPLAY_OVERRIDES), so the map file names match.
    try:
        from render_spawn_maps import CELL_DISPLAY_OVERRIDES as over
    except Exception:
        over = {}
    con = sqlite3.connect(db)
    try:
        return {sid: (over.get(edid) or name or edid) for sid, edid, name in con.execute(
            "SELECT spaceFormID, spaceEditorID, spaceDisplayName FROM Space")}
    finally:
        con.close()


def refresh_numbering(doc):
    """Keep every number already given; number new spawns. Exterior numbers come
    from the map renderer's coords CSV (only on Duchess's PC); interiors from the
    geo cache + Mappalachia Space names. CI just reads the committed file."""
    nums = _read_numbering()
    spawns = {}
    for reg in doc.get("regions") or []:
        for loc in reg.get("locations") or []:
            for sp in loc.get("spawns") or []:
                if sp.get("source_type") != "vendor" and sp.get("ref"):
                    spawns[sp["ref"].upper()] = (reg["region"], loc["marker"])
    changed = False
    if os.path.exists(COORDS_CSV):
        with open(COORDS_CSV, encoding="utf-8") as f:
            for r in csv.DictReader(f):
                refs = (r.get("refs") or "").split()
                for i, ref in enumerate(refs):
                    ref = ref.upper()
                    if ref in nums or ref not in spawns:
                        continue
                    nums[ref] = {"ref": ref, "label": r["n"] + (_letters(i) if len(refs) > 1 else ""),
                                 "kind": "exterior", "region": r["region"], "marker": r["marker"],
                                 "cell": "", "map_file": ""}
                    changed = True
    missing = [ref for ref in spawns if ref not in nums]
    interiors = [r for r in nums.values() if r.get("kind") == "interior"]
    names = None
    if interiors:
        names = _space_names()
        if names:
            try:
                cache0 = json.load(open(os.path.join(REPO, "data", "magazine_spawns",
                                                     "geo_cache.json"), encoding="utf-8"))
            except Exception:
                cache0 = {}
            for r in interiors:
                sp_ = (cache0.get(str(int(r["ref"], 16))) or {}).get("space")
                cell = names.get(sp_)
                if cell and cell != r.get("cell"):
                    r["cell"] = cell
                    r["map_file"] = f"{_slug(r['region'])}-{_slug(cell)}-cell-map.jpg"
                    changed = True
    if missing:
        cache = {}
        try:
            cache = json.load(open(os.path.join(REPO, "data", "magazine_spawns", "geo_cache.json"),
                                   encoding="utf-8"))
        except Exception:
            pass
        names = names if names is not None else _space_names()
        top = max([_label_key(r["label"])[0] for r in nums.values()
                   if _label_key(r["label"])[0] < 10 ** 6] or [0])
        groups = collections.OrderedDict()
        for ref in sorted(missing, key=lambda x: (spawns[x][0], spawns[x][1], x)):
            c = cache.get(str(int(ref, 16))) or {}
            space = c.get("space")
            interior = space not in (None, APPALACHIA_SPACE)
            cell = names.get(space, "") if interior else ""
            key = (spawns[ref][0], cell or spawns[ref][1], interior)
            groups.setdefault(key, []).append((ref, cell))
        for (region, where, interior), refs in groups.items():
            top += 1
            for i, (ref, cell) in enumerate(refs):
                nums[ref] = {"ref": ref, "label": str(top) + (_letters(i) if len(refs) > 1 else ""),
                             "kind": "interior" if interior else "exterior",
                             "region": region, "marker": spawns[ref][1], "cell": cell,
                             "map_file": (f"{_slug(region)}-{_slug(cell)}-cell-map.jpg"
                                          if interior and cell else "")}
                changed = True
    if changed:
        os.makedirs(os.path.dirname(NUMBERING), exist_ok=True)
        rows = sorted(nums.values(), key=lambda r: _label_key(r["label"]))
        with open(NUMBERING, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=NUM_COLS, delimiter="\t", extrasaction="ignore")
            w.writeheader()
            w.writerows(rows)
    return nums


def _on_server():
    path = os.path.join(REPO, "data", "server_listing.tsv")
    out = set()
    try:
        for line in open(path, encoding="utf-8"):
            if line.startswith("#") or not line.strip():
                continue
            out.add("/wp-content/uploads/" + line.split("\t")[0].strip())
    except Exception:
        pass
    return out


ROUTE_FILE = os.path.join(REPO, "data", "magazine_spawns", "route.json")


def _route():
    """{ref: {order, directions, image_top, image_bottom, stop}} from
    data/magazine_spawns/route.json - Duchess's walking route (her Wix guide,
    directions word for word, photos matched by picture)."""
    try:
        doc = json.load(open(ROUTE_FILE, encoding="utf-8"))
    except Exception:
        return {}
    out = {}
    for st in doc.get("stops") or []:
        for sp in st.get("spawns") or []:
            out[sp["ref"].upper()] = dict(sp, stop=st.get("stop", ""))
    return out


def build_location_pages(doc):
    nums = refresh_numbering(doc)
    route = _route()
    live = _on_server()
    base = doc.get("map_base") or MAP_BASE
    up = lambda name: (base + name) if (base + name) in live else ""
    regions = sorted(doc.get("regions") or [], key=lambda r: r["region"])
    all_real = sum(1 for r in regions for l in r.get("locations") or []
                   for s in l.get("spawns") or [] if s.get("source_type") != "vendor")
    pages = []
    for reg in regions:
        locs = []
        for loc in reg.get("locations") or []:
            for sp in loc.get("spawns") or []:
                if sp.get("source_type") == "vendor" or not sp.get("ref"):
                    continue
                n = nums.get(sp["ref"].upper()) or {}
                rt = route.get(sp["ref"].upper()) or {}
                img = lambda v: (v if v.startswith("/") else up(v)) if v else ""
                locs.append({
                    "id": sp["ref"].upper(),
                    "n": n.get("label") or "",
                    "fast_travel": loc["marker"],
                    "cell": n.get("cell") or "",
                    "directions": rt.get("directions") or sp.get("directions") or loc.get("directions") or "",
                    "image_map": (up(n["map_file"]) if n.get("map_file") else ""),
                    "image_top": img(rt.get("image_top") or sp.get("image_top") or ""),
                    "image_bottom": img(rt.get("image_bottom") or sp.get("image_bottom") or ""),
                    "route": rt.get("order"),
                    "exists": True,
                })
        # Duchess's walking route first (route.json order), then the rest by map number.
        locs.sort(key=lambda l: ((0, l["route"]) if l.get("route") else (1, 0)) + _label_key(l["n"]))
        slug = _slug(reg["region"])
        maps = []
        for name, file_, desc in (
                (f"{reg['region']} map", f"{slug}-spawn-map.jpg", "Numbered spawn map for this region"),
                ("Full map (4K)", "magazines.jpg", "Every outdoor magazine spawn"),
                ("Numbered map (4K)", "magazines_numbered.jpg", "Every outdoor spawn, numbered")):
            if up(file_):
                maps.append({"name": name, "url": base + file_, "desc": desc})
        pages.append({"slug": slug, "region": reg["region"],
                      "title": f"Magazines Location Guide - {reg['region']}",
                      "url": f"{REGION_PAGE_BASE}{slug}/", "locations": locs, "maps": maps})
    out = collections.OrderedDict([
        ("generated", datetime.date.today().isoformat()),
        ("set", "magazines"), ("category", "Farming - Consumables"),
        ("item_word", "magazine spawns"),
        ("hub", REGION_PAGE_BASE),
        ("total_real", all_real), ("regions", len(pages)),
        ("spawn_chance", ((doc.get("drop_rates") or {}).get("world_spawns") or {}).get("rate_display", "")),
        ("pages", pages),
    ])
    json.dump(out, open(PAGES_OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"[magazine-enrich] region pages: {len(pages)} pages, {all_real} spawns, "
          f"{len(nums)} numbered -> {os.path.relpath(PAGES_OUT, REPO)}")
    return out

def enrich(doc_path=DOC_PATH, write=True):
    import rng76
    import build_farming_used_for as bfu
    from spawns_engine import sources as esources
    from spawns_engine.classify import nuka_classify

    doc = json.load(open(doc_path, encoding="utf-8"),
                    object_pairs_hook=collections.OrderedDict)
    recs = load_seed_records()
    targets = {r["formid"] for r in recs}
    print(f"[magazine-enrich] seeds: {sum(r['sig']=='BOOK' for r in recs)} BOOK + "
          f"{sum(r['sig']=='ALCH' for r in recs)} ALCH")

    tables = esources.load_tables()
    src = esources.get_sources(recs, tables, nuka_classify)
    closure = src["lvli_closure"]
    rates = bfu.VendorRates(rng76.Rng76Data.from_tsv_root(TSV))
    print(f"[magazine-enrich] closure {len(closure)} lists")

    dr = doc.get("drop_rates")
    if not isinstance(dr, dict):
        dr = collections.OrderedDict()
        doc["drop_rates"] = dr

    bfu._patch_events_activities(doc, rates, targets, closure_lists=closure, tables=tables)
    vendor_master = bfu._load_vendor_master(DIST)
    doc["events_activities"] = drop_vendor_stock(doc.get("events_activities"), vendor_master)
    bfu._patch_camp_producers(doc, targets, DIST, rates)
    bfu._patch_treasure_maps(doc, rates, targets, DIST)
    bfu._patch_containers(doc, closure, targets, rates, bfu._load_cont_names(TSV), tables,
                          placed_bases=bfu.live_cont_bases(TSV), npc_dir=TSV)
    bfu._patch_creatures(doc, {"creatures_per_type": True}, closure, targets, rates,
                         tables, TSV)

    named = bfu.build_vendor_list(doc.get("regions", []), {"items": recs},
                                  item_closure={f.upper() for f in closure},
                                  vendor_master=[v for v in vendor_master
                                                 if not DEV_RE.search(v.get("edid") or "")],
                                  rates=rates)
    named = [v for v in named if v.get("rate_value")]
    if named:
        doc["vendor_list"] = named

    doc["map_base"] = MAP_BASE
    doc["full_map"] = MAP_BASE + "magazines.jpg"

    # Mystery Magazine Packages: their own expand + a row in each source expand.
    pk_node, pk_sources = packages_node(tables, rates, vendor_master)
    if pk_node:
        doc["mystery_packages"] = pk_node
        add_package_rows(doc, pk_sources)
        # Collectron / generator cards for stations that make a package too.
        bfu._patch_camp_producers(doc, targets | {r["formid"] for r in pk_node["records"]},
                                  DIST, rates)

    if not isinstance(doc.get("random_encounters"), list):
        doc["random_encounters"] = []
    add_extra_rows(doc, extra_sources(rates, targets))
    bfu._patch_random_encounters(doc)

    used_for = collections.OrderedDict([
        ("lead", "Read a magazine for a timed buff. Each issue has its own buff, "
                 "and every one is listed on the Magazines Checklist."),
        ("lead_link", {"text": "Magazines Checklist", "url": CHECKLIST_URL}),
        ("consumption", None),
        ("challenges_heading", "Challenges"),
        ("challenge_notes", [CHALLENGE_NOTES["counts"], CHALLENGE_NOTES["not_counts"]]),
        ("challenges", magazine_challenges(DIST)),
        ("recipes", None),
    ])

    out = collections.OrderedDict()
    for k, v in doc.items():
        if k in ("used_for", "farming_tips"):
            continue
        out[k] = v
        if k == "drop_rates":
            out["farming_tips"] = farming_tips()
            out["used_for"] = used_for
    out.setdefault("farming_tips", farming_tips())
    out.setdefault("used_for", used_for)

    if write:
        json.dump(out, open(doc_path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        build_location_pages(out)
    dr = out["drop_rates"]
    n = lambda node, key: len(((node or {}).get(key) or [])) if isinstance(node, dict) else 0
    print(f"[magazine-enrich] events {len(out.get('events_activities') or [])} · "
          f"collectrons {n(dr.get('collectrons'), 'entries')} · "
          f"generators {n(dr.get('resource_generators'), 'entries')} · "
          f"containers {n(dr.get('containers'), 'types')} · "
          f"creatures {n(dr.get('creatures'), 'items')} · "
          f"treasure maps {len((out.get('treasure_maps') or {}).get('maps') or [])} · "
          f"vendors {len(out.get('vendor_list') or [])} · "
          f"challenges {len(used_for['challenges'])}")
    return out


if __name__ == "__main__":
    enrich()
