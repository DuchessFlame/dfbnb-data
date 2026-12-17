#!/usr/bin/env python3
r"""
build_camp_workshops_json.py - data for two CAMP guide pages (17 Dec 2026):

  /df/camp/how-water-purifiers-work/   every purifier's Water rating, storage,
                                       power and placement, the water cycle,
                                       and the CAMP's own Water rating
  /df/camp/workshop-guide/             every public workshop's resource
                                       ratings (the numbers the map shows)

Everything is read from the exports, nothing is typed in:
  tsv/WorkshopRatings_Export_*.tsv  workbench -> (RESO, rating) + place name
                                    (tools/export_workshop_ratings_from_esm.py)
  tsv/RESO_Export_*.tsv             RESO -> actor value, produce list, cycle GLOB
  tsv/GLOB_Export_*.tsv             cycle length in hours
  tsv/LVLI_Export_*_LVLI_Entries.tsv what each produce list hands out
  tsv/ALCH / MISC / AMMOCONV        item names (+ Purified Water's weight)
  tsv/CONT_Export_*.tsv             purifiers: Water, CarryWeight, PowerRequired,
                                    WorkshopBudgetObjectMultiplier, placement AVs
  tsv/COBJ_Export_*.tsv             which purifiers can actually be built

Output: dist/camp_workshops.json (or --out-dir). --channel pts reads tsv/pts/.
"""
import argparse
import csv
import json
import math
import os
import re
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

csv.field_size_limit(10 ** 9)
FID = re.compile(r"\[([A-Z]{4}):([0-9A-F]{8})\]")


def rows(path):
    if not path:
        return []
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def link(cell):
    """'Water "Water" [AVIF:00000332]' -> ('AVIF', '00000332', 'Water', 'Water')"""
    s = str(cell or "")
    m = FID.search(s)
    if not m:
        return None
    full = re.search(r'"([^"]*)"', s)
    return {"sig": m.group(1), "fid": m.group(2), "edid": s.split(" ", 1)[0],
            "full": full.group(1) if full else ""}


def fmt_cycle(hours):
    sec = int(round(hours * 3600))
    if sec <= 0:
        return ""
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if h:
        parts.append(f"{h} hour{'s' if h != 1 else ''}")
    if m:
        parts.append(f"{m} min")
    if s:
        parts.append(f"{s} sec")
    return " ".join(parts)


def num(v):
    try:
        return float(str(v).strip())
    except (TypeError, ValueError):
        return None


def clean(v):
    return int(v) if v is not None and float(v).is_integer() else v


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default="live", choices=["live", "pts"])
    ap.add_argument("--out-dir", default=os.path.join(os.path.dirname(HERE), "dist"))
    a = ap.parse_args()
    ch = a.channel

    def newest(pattern, exclude=None, required=True):
        p = tsv_source.newest(pattern, channel=ch, exclude=exclude, required=False)
        if not p and ch != "live":
            p = tsv_source.newest(pattern, channel="live", exclude=exclude, required=False)
        if not p and required:
            sys.exit(f"[camp workshops] no export for {pattern}")
        return p

    ratings_p = newest("WorkshopRatings_Export_*.tsv")
    reso_p = newest("RESO_Export_*.tsv")
    glob_p = newest("GLOB_Export_*.tsv")
    lvli_p = newest("LVLI_Export_*_LVLI_Entries.tsv")
    cont_p = newest("CONT_Export_*.tsv", exclude=["Placements", "Refs"])
    cobj_p = newest("COBJ_Export_*.tsv")
    alch_p = newest("ALCH_Export_*.tsv", exclude=["Effects"])
    misc_p = newest("MISC_Export_*.tsv", required=False)
    ammo_p = newest("AMMOCONV_Export_*.tsv", required=False)
    lctn_p = newest("LCTN_Export_*_LCTN.tsv")
    lcsr_p = newest("LCTN_Export_*_LCSR.tsv")
    avif_p = newest("AVIF_Export_*.tsv", exclude=["Refs"], required=False)
    for n, p in [("ratings", ratings_p), ("RESO", reso_p), ("GLOB", glob_p), ("LVLI", lvli_p),
                 ("CONT", cont_p), ("COBJ", cobj_p), ("ALCH", alch_p), ("MISC", misc_p), ("AMMO", ammo_p),
                 ("LCTN", lctn_p), ("LCSR", lcsr_p), ("AVIF", avif_p)]:
        print(f"  {n}: {os.path.basename(p) if p else '-'}")

    glob = {(r.get("FormID") or "").strip(): num(r.get("FLTV")) for r in rows(glob_p)}

    # item names + weights
    names, weight = {}, {}
    for r in rows(alch_p):
        f = (r.get("ALCH_FormID") or r.get("FormID") or "").strip()
        names[f] = (r.get("FULL") or r.get("ALCH_FULL") or "").strip()
        weight[f] = num(r.get("Weight"))
    for r in rows(misc_p):
        names.setdefault((r.get("FormID") or "").strip(), (r.get("FULL") or "").strip())
    for r in rows(ammo_p):
        names.setdefault((r.get("AMMO_FormID") or "").strip(), (r.get("AMMO_FULL") or "").strip())

    lvli = {}
    for r in rows(lvli_p):
        ref = (r.get("LVLO_Reference") or "").split(":")
        if len(ref) >= 3:
            lvli.setdefault((r.get("LVLI_FormID") or "").strip(), []).append((ref[0], ref[1], ref[2]))

    def produced(lfid, depth=0):
        out = []
        for f, ed, sig in lvli.get(lfid, []):
            if sig == "LVLI" and depth < 3:
                out += produced(f, depth + 1)
            elif names.get(f):
                out.append({"formId": f, "name": names[f]})
        seen, uniq = set(), []
        for x in out:
            if x["name"] not in seen:
                seen.add(x["name"]); uniq.append(x)
        return uniq

    # RESO: actor value name, produce list, cycle
    reso = {}
    for r in rows(reso_p):
        f = (r.get("FormID") or "").strip()
        av = link(r.get("NAM1_ActorValue")) or {}
        pl = link(r.get("NAM2_Produce"))
        gl = link(r.get("NAM4_Interval"))
        hours = glob.get(gl["fid"]) if gl else None
        reso[f] = {
            "edid": (r.get("EDID") or "").strip(),
            "avEdid": av.get("edid", ""), "label": av.get("full", "") or av.get("edid", ""),
            "produce": pl["fid"] if pl else "",
            "cycleHours": hours, "cycleGlobal": gl["edid"] if gl else "",
        }

    def readable(av_edid, label):
        """ResourceAV_FertilizerBrahmin -> Fertilizer (Brahmin);
        PETS_Cat_PlayerGifts_ResourceCollectorAV -> Cat Player Gifts"""
        core = re.sub(r"^(ATX_)?ResourceAV_", "", av_edid)
        core = re.sub(r"^PETS_", "", core)
        core = re.sub(r"_?ResourceCollectorAV$|_?Resource$", "", core)
        words = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", core.replace("_", " ")).split()
        if label and not re.match(r"^[A-Za-z]+_", label) and words and words[0].lower() == label.lower().split()[0]:
            rest = " ".join(words[1:])
            return f"{label} ({rest})" if rest else label
        return " ".join(words)

    def resource_label(rinfo, items):
        lab = rinfo["label"]
        # one row per ammo type: the RESOs all call their value just "Ammo"
        if lab == "Ammo" and len(items) == 1:
            return f"Ammo: {items[0]['name']}"
        return lab

    # objects that feed each resource: any buildable CONT carrying that actor value
    cobj_rows = rows(cobj_p)
    cobj_made = {(c.get("CNAM_FormID") or "").strip() for c in cobj_rows}
    ws_members = set()
    for lf, ents in lvli.items():
        for f, ed, sig in ents:
            ws_members.add(f)
    feeders = {}
    cont_rows = rows(cont_p)
    for r in cont_rows:
        f = (r.get("FormID") or "").strip()
        ed = (r.get("EDID") or "").strip()
        nm = (r.get("FULL") or "").strip()
        if not nm or ed.lower().startswith(("zzz", "cut_", "del_", "post_", "test")):
            continue
        if f not in cobj_made and f not in ws_members:
            continue
        for i in range(1, 7):
            av = (r.get(f"Prop_{i}_AV") or "").strip()
            v = num(r.get(f"Prop_{i}_Val"))
            if av and v:
                lst = feeders.setdefault(av, [])
                if nm not in lst:
                    lst.append(nm)

    avif_full = {(r.get("EDID") or "").strip(): (r.get("FULL") or "").strip() for r in rows(avif_p)}

    def creature_name(av):
        # ESSChanceMainSuperMutants -> Super Mutants (the AVIF has no name)
        core = re.sub(r"^ESSChance(Main|Sub|Critter[AB]?)", "", av)
        core = re.sub(r"(LARGE|GIANTONLY)$", "", core)
        core = re.sub(r"^[A-Z]{3,}(?=[A-Z][a-z])", "", core)   # BURNScorpion -> Scorpion
        return re.sub(r"(?<=[a-z])(?=[A-Z])", " ", core).strip()

    lctn = {}
    for r in rows(lctn_p):
        f = (r.get("LCTN_FormID") or "").strip()
        kws = [(r.get(f"KW_{i}") or "").split(":")[1] if ":" in (r.get(f"KW_{i}") or "") else ""
               for i in range(1, 14)]
        props = {}
        for i in range(1, 45):
            av = (r.get(f"Prop_{i}_AV") or "").strip()
            if av:
                props[av] = num(r.get(f"Prop_{i}_Val"))
        parent = r.get("PNAM_ParentLocation") or ""
        region = parent.rsplit(":", 1)[-1].strip() if ":" in parent else ""
        pm = re.match(r"([0-9A-F]{8}):", parent)
        lctn[f] = {"keywords": [k for k in kws if k], "props": props, "region": region,
                   "full": (r.get("LCTN_FULL") or "").strip(),
                   "parent": pm.group(1) if pm else "",
                   "minLevel": num(r.get("DATA_MinLocationLevel")),
                   "maxLevel": num(r.get("DATA_MaxLocationLevel"))}

    lcsr = {}
    for r in rows(lcsr_p):
        lcsr.setdefault((r.get("LCTN_FormID") or "").strip(), []).append(r)

    def encounter_pool(loc_fid):
        """The encounter chances a location really uses: its own ESS / EMS
        values, with anything it doesn't set taken from its parent (the
        sub-region, then the region). The Defend event's waves spawn from this
        pool: GQ_WorkshopAttack fills a regionLocation alias and its wave
        script reads the location's current encounter type (LocEnc_Current /
        LocSubEnc_Current in EncounterWaveParentScript)."""
        chain, f, seen = [], loc_fid, set()
        while f and f in lctn and f not in seen and len(chain) < 6:
            seen.add(f); chain.append(lctn[f]); f = lctn[f].get("parent")
        merged = {}
        for L in reversed(chain):          # region first, the workshop last (wins)
            for av, v in (L.get("props") or {}).items():
                if av.startswith(("ESSChance", "EMSChance")) and v is not None:
                    merged[av] = v
        def pool(prefix):
            items = [(creature_name(av), v) for av, v in merged.items() if av.startswith(prefix) and v]
            tot = sum(v for _n, v in items)
            out = {}
            for nm, v in items:
                out[nm] = out.get(nm, 0) + v
            return [{"name": nm, "weight": clean(v), "chance": round(100 * v / tot, 1) if tot else None}
                    for nm, v in sorted(out.items(), key=lambda kv: (-kv[1], kv[0]))]
        variants = {re.sub(r"^EMSChanceVariant", "", av): v for av, v in merged.items()
                    if av.startswith("EMSChanceVariant") and v is not None}
        vt = sum(variants.values())
        return {"main": pool("ESSChanceMain"), "sub": pool("ESSChanceSub"),
                "variants": [{"name": re.sub(r"(?<=[a-z])(?=[A-Z])", " ", k), "chance": round(100 * v / vt, 1)}
                             for k, v in sorted(variants.items(), key=lambda kv: -kv[1])] if vt else []}

    def place_details(loc_fid):
        L = lctn.get(loc_fid) or {}
        props = L.get("props") or {}
        main, sub, critters = [], [], []
        for av, v in props.items():
            if not av.startswith("ESSChance") or not v:
                continue
            nm = creature_name(av)
            bucket = main if "Main" in av else (sub if "Sub" in av else critters)
            if nm and nm not in bucket:
                bucket.append(nm)
        refs = lcsr.get(loc_fid, [])
        types = [(x.get("LocRefType_EDID") or "") for x in refs]
        placed, benches_here, marker = [], [], None
        for x in refs:
            t = x.get("LocRefType_EDID") or ""
            disp = x.get("Ref_Display") or ""
            m = re.search(r'"([^"]+)" \[(CONT|ACTI|FURN):', disp)
            if t == "WorkshopEditorPlacedCollectorRefType" and m and m.group(1) not in placed:
                placed.append(m.group(1))
            if t.startswith("Workbench") and t.endswith("RefType"):
                nm = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", t[len("Workbench"):-len("RefType")]).strip()
                if nm and nm not in benches_here:
                    benches_here.append(nm)
            if t == "MapMarkerRefType" and marker is None:
                try:
                    marker = {"gridX": int(x.get("GridX") or 0), "gridY": int(x.get("GridY") or 0)}
                except ValueError:
                    pass
        lo, hi = L.get("minLevel"), L.get("maxLevel")
        return {
            "region": L.get("region", ""),
            "levels": {"min": clean(lo), "max": clean(hi)} if (lo or hi) else None,
            "budget": clean(props.get("WorkshopBudgetLocation")) if props.get("WorkshopBudgetLocation") else None,
            "fastTravel": "LocTypeFastTravelDestination" in (L.get("keywords") or []),
            "creaturesMain": sorted(main), "creaturesSub": sorted(sub), "critters": sorted(critters),
            "bosses": types.count("Boss"),
            "enemiesPlaced": len({x.get("Ref_FormID") for x in refs
                                  if (x.get("LocRefType_EDID") or "") == "LocationCreaturesAll"}),
            "prePlaced": placed,
            "workbenches": benches_here,
            "mapMarker": marker,
            # Defend waves come from the AREA the workshop sits in (the quest's
            # regionLocation alias), not the workshop's own list: the own list is
            # what stands at the workshop when it is first claimed (Duchess, 17 Dec).
            "defendPool": encounter_pool(L.get("parent", "")),
            "defendArea": (lctn.get(L.get("parent", "")) or {}).get("full", "") or L.get("region", ""),
        }

    # workbenches
    benches = {}
    for r in rows(ratings_p):
        wb = r["Workbench_FormID"]
        b = benches.setdefault(wb, {
            "formId": wb, "edid": r["Workbench_EDID"], "base": r["Base_EDID"],
            "location": r["Location_FULL"], "locationFormId": r["Location_FormID"],
            "locationEdid": r["Location_EDID"], "ratings": []})
        b["ratings"].append((r["RESO_FormID"], num(r["Rating"])))

    def bench_resources(b):
        groups = {}
        for rf, val in b["ratings"]:
            ri = reso.get(rf)
            if not ri or val is None:
                continue
            items = produced(ri["produce"]) if ri["produce"] else []
            # a family of numbered RESOs (FoodPackaged00..04) is one resource:
            # named by the member that has its own name, rated by its best member
            fam = re.sub(r"\d+$", "", ri["avEdid"])
            g = groups.setdefault(fam, {"members": [], "items": [], "rating": 0.0})
            g["members"].append((ri, items, val))
            g["rating"] = max(g["rating"], val)
            for it in items:
                if it["name"] not in [x["name"] for x in g["items"]]:
                    g["items"].append(it)
        out = []
        for fam, g in groups.items():
            labels = [resource_label(ri, its) for ri, its, _v in g["members"]]
            distinct = [l for l in labels if l and l not in ("Food",)] if len(g["members"]) > 1 else labels
            label = (distinct or labels or [fam])[0]
            ri0 = g["members"][0][0]
            hrs = ri0["cycleHours"]
            feeds = []
            for m in g["members"]:
                for n in feeders.get(m[0]["avEdid"], []):
                    if n not in feeds:
                        feeds.append(n)
            out.append({
                "avEdid": fam,
                "builtWith": feeds,
                "label": label,
                "rating": clean(g["rating"]),
                "cycleHours": hrs,
                "cycle": fmt_cycle(hrs) if hrs else "",
                "produces": [x["name"] for x in g["items"]],
                "reso": [m[0]["edid"] for m in g["members"]],
            })
        # two different resources with the same in-game name (Fertilizer from
        # crops vs from a Brahmin) get the part of their value name that differs
        from collections import Counter
        dup = Counter(x["label"] for x in out)
        for x in out:
            if dup[x["label"]] > 1 or re.match(r"^[A-Za-z]+_", x["label"]):
                x["label"] = readable(x["avEdid"], x["label"])
        for x in out:
            x.pop("avEdid", None)
        out.sort(key=lambda x: (x["label"] not in ("Food", "Water"), x["label"] != "Food", x["label"].lower()))
        return out

    public, camp = [], None
    for wb, b in benches.items():
        base = b["base"].lower()
        if "test" in b["edid"].lower() or (b["locationEdid"] or "").lower().startswith("test"):
            continue
        if base == "workshopworkbenchpublic":
            if not b["location"]:
                continue
            slug = re.sub(r"[^a-z0-9]+", "-", b["location"].lower()).strip("-")
            w = {"name": b["location"], "slug": slug, "workbenchFormId": wb, "workbenchEdid": b["edid"],
                 "locationFormId": b["locationFormId"], "locationEdid": b["locationEdid"],
                 "image": f"/wp-content/uploads/guide-images/camp/workshop-guide/{slug}.avif",
                 "resources": bench_resources(b)}
            w.update(place_details(b["locationFormId"]))
            public.append(w)
        elif base == "workshopworkbenchcamp" and camp is None:
            camp = {"workbenchFormId": wb, "workbenchEdid": b["edid"], "baseEdid": b["base"],
                    "resources": bench_resources(b)}
    public.sort(key=lambda x: x["name"].lower())
    # same place twice (old + new workbench): keep the richer one
    dedup = {}
    for w in public:
        k = w["name"].lower()
        if k not in dedup or len(w["resources"]) > len(dedup[k]["resources"]):
            dedup[k] = w
    public = sorted(dedup.values(), key=lambda x: x["name"].lower())

    # every CAMP workbench skin carries the same ratings - list the ones that don't
    camp_skins_same = True
    if camp:
        ref = sorted((r["label"], r["rating"]) for r in camp["resources"])
        for b in benches.values():
            if "camp" in b["base"].lower() and "public" not in b["base"].lower():
                if sorted((r["label"], r["rating"]) for r in bench_resources(b)) != ref:
                    camp_skins_same = False
        camp["allCampSkinsSame"] = camp_skins_same

    # ---------------- water purifiers
    water_reso = next((f for f, ri in reso.items() if ri["edid"] == "WaterResource"), None)
    wr = reso.get(water_reso, {})
    water_items = produced(wr.get("produce", "")) if wr else []
    water_item = water_items[0] if water_items else None
    w_weight = weight.get(water_item["formId"]) if water_item else None
    cyc = wr.get("cycleHours")
    ticks_per_hour = (1.0 / cyc) if cyc else None

    build_lists = {}
    for r in rows(lvli_p):
        if "workshop" in (r.get("LVLI_EDID") or "").lower():
            ref = (r.get("LVLO_Reference") or "").split(":")
            if ref and ref[0]:
                build_lists.setdefault(ref[0], True)

    purifiers = []
    for r in cont_rows:
        f = (r.get("FormID") or "").strip()
        ed = (r.get("EDID") or "").strip()
        props = {}
        for i in range(1, 7):
            av = (r.get(f"Prop_{i}_AV") or "").strip()
            if av:
                props[av] = num(r.get(f"Prop_{i}_Val"))
        if not props.get("Water"):
            continue
        if ed.lower().startswith(("zzz", "cut_", "del_", "post_")):
            continue
        if f not in build_lists and f not in cobj_made:
            continue
        cw = props.get("CarryWeight")
        storage = int(math.floor(cw / w_weight + 1e-9)) if cw and w_weight else None
        if props.get("WorkshopPlacementRestrictToWaterAV"):
            place = "In water"
        elif props.get("WorkshopPlacementRestrictToDirtAV"):
            place = "On the ground"
        else:
            place = "Anywhere"
        rating = props["Water"]
        purifiers.append({
            "name": (r.get("FULL") or "").strip(), "formId": f, "edid": ed,
            "rating": clean(rating),
            "perHourAlone": clean(round(rating * ticks_per_hour, 2)) if ticks_per_hour else None,
            "carryWeight": clean(cw) if cw is not None else None,
            "storage": storage,
            "power": clean(props.get("PowerRequired") or 0),
            "budget": clean(props.get("WorkshopBudgetObjectMultiplier")) if props.get("WorkshopBudgetObjectMultiplier") else None,
            "placement": place,
        })
    # same name + same figures = one row (pre-placed copies of a buildable)
    seen, uniq = set(), []
    for p in sorted(purifiers, key=lambda x: (-x["rating"], x["name"].lower())):
        k = (p["name"], p["rating"], p["storage"], p["power"], p["placement"])
        if k not in seen:
            seen.add(k); uniq.append(p)
    purifiers = uniq

    camp_water = None
    if camp:
        camp_water = next((r["rating"] for r in camp["resources"] if r["label"] == "Water"), None)

    # workshop events (claim / defend / retake): name, waves and the enemy
    # type the event's waves are set to in the quest's script properties
    events = []
    quest_p = newest("QUEST_Export_*.tsv", required=False)
    props_p = newest("QUST2_Export_*_ScriptProps.tsv", required=False)
    qprops = {}
    for r in rows(props_p):
        qprops.setdefault((r.get("QuestEDID") or "").strip(), []).append(r)
    for r in rows(quest_p):
        ed = (r.get("EDID") or r.get("QUST_EDID") or "").strip()
        full = (r.get("FULL") or r.get("FULL - Name") or r.get("QUST_FULL") or "").strip()
        if not ed.startswith("GQ_Workshop") or not full:
            continue
        name = re.sub(r"<Alias=[^>]+>", "{workshop}", full).strip()
        ps = qprops.get(ed, [])
        waves = {m.group(1) for x in ps for m in [re.match(r"EncounterWaves\[(\d+)\]", x.get("Property") or "")] if m}
        enc = []
        for x in ps:
            v = x.get("Value") or ""
            m = re.search(r":(LocEnc(?:Main|Sub)?([A-Za-z]+)|SQ_([A-Za-z]+?)Keyword):KYWD", v)
            if m:
                nm = m.group(2) or m.group(3)
                nm = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", nm)
                if nm not in enc:
                    enc.append(nm)
        maxa = [num(x.get("Value")) for x in ps if (x.get("Property") or "").endswith("MaxWaveActorsOverride")]
        events.append({"name": name, "edid": ed, "waves": len(waves) or None,
                       "enemyTypes": enc, "maxEnemiesPerWave": clean(max(maxa)) if maxa and maxa[0] else None})

    data = {
        "generated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "channel": ch,
        "source": {k: os.path.basename(v) if v else "" for k, v in
                   [("ratings", ratings_p), ("reso", reso_p), ("glob", glob_p), ("cont", cont_p)]},
        "water": {
            "resourceEdid": wr.get("edid", ""), "cycleGlobal": wr.get("cycleGlobal", ""),
            "cycleHours": cyc, "cycle": fmt_cycle(cyc) if cyc else "",
            "cyclesPerHour": clean(round(ticks_per_hour, 2)) if ticks_per_hour else None,
            "item": {"name": water_item["name"], "formId": water_item["formId"], "weight": clean(w_weight)} if water_item else None,
            "campRating": camp_water,
            "purifiers": purifiers,
        },
        "camp": camp,
        "workshops": public,
        "events": events,
    }
    os.makedirs(a.out_dir, exist_ok=True)
    out = os.path.join(a.out_dir, "camp_workshops.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print(f"[camp workshops] {len(purifiers)} purifiers, {len(public)} workshops, "
          f"CAMP Water {camp_water}, cycle {data['water']['cycle']} -> {out}")
    if not purifiers or not public or camp_water is None:
        sys.exit("[camp workshops] refusing a thin build")


if __name__ == "__main__":
    main()
