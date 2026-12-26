#!/usr/bin/env python3
r"""
build_legendary_mod_farming_json.py
/bnb/legendary-mods/legendary-mod-farming-tool/
    ->  dist/calculators/legendary_mod_farming.json
        (--pts  ->  dist/pts/calculators/legendary_mod_farming.json)
Kat 30 Nov 2026. Remake of the old Wix "Legendary Mod Farming Tool"
(made with u/thrillington89). The old page was a hand-typed list; this one is
built from the game files on every patch, through two JSONs that are already
built from them:

  dist/legendary_star_pages/{1..4}-star.json   (build_legendary_star_pages_json.py)
      every legendary mod, what it does, which items it fits, the scrap-to-learn
      chance (COBJ2 co_LegendaryShard_* -> GLOB Learn_Scrap_Chance_LegendaryShard_N),
      where the mod box drops (rng76 rates), the Purveyor (LGDI pools + ScripCost)
  dist/unique_weapons_armour/unique_weapons_armour.json
      (build_unique_weapons_armour_json.py)
      every unique weapon / armour piece, its fixed star effects (OMOD edids),
      how to get it and whether it has a plan

So it must run AFTER both of those (patch + PTS workflows, and
build-legendary-star-pages.yml).

The page answers: "I want to learn mod X - what do I scrap, and how many?"
  * uniques that always carry the mod (scrap = one learn roll each, and the
    craftable ones can be made again and again from their plan)
  * Murmrgh's legendary items (rolled from a pool: chance it carries the mod)
  * the mod box itself (drops ready to attach, no learning)
The page does the "how many for a 90% chance" maths from these numbers.
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

STARS = (1, 2, 3, 4)
MAX_BOX_ROWS = 8   # the page shows the best few mod-box drops, not all 300+ enemies


def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def edid_of(ref):
    """'mod_Legendary_Weapon1_X [OMOD:004F577A]' -> 'mod_legendary_weapon1_x'"""
    return str(ref or "").split(" [")[0].strip().lower()


def trim_pct(text):
    """'3.3333%' stays, '10.0000%' -> '10%', '2.4000%' -> '2.4%'."""
    def fix(m):
        s = m.group(1)
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s + "%"
    return re.sub(r"(\d+(?:\.\d+)?)%", fix, str(text or ""))


def parse_cost(text):
    """'25 Legendary Scrip' -> (25, 'Legendary Scrip')"""
    m = re.match(r"\s*([\d,]+(?:\.\d+)?)\s+(.*)$", str(text or ""))
    if not m:
        return None, str(text or "")
    n = float(m.group(1).replace(",", ""))
    return (int(n) if n.is_integer() else n), m.group(2).strip()


def item_types(applies):
    """star-page appliesTo -> the three picker types (Weapon / Armour / Power Armour)."""
    out = []
    for a in applies or []:
        a = str(a).lower()
        if "weapon" in a and "Weapon" not in out:
            out.append("Weapon")
        elif a == "armour" and "Armour" not in out:
            out.append("Armour")
        elif a == "power armour" and "Power Armour" not in out:
            out.append("Power Armour")
    return out


def weapon_kind(applies):
    """'Ranged weapons' / 'Melee weapons' narrow a weapon mod; None = any weapon."""
    a = [str(x).lower() for x in applies or []]
    if "weapons" in a:
        return None
    r, m = "ranged weapons" in a, "melee weapons" in a
    if r and not m:
        return "Ranged"
    if m and not r:
        return "Melee"
    return None


# ── uniques ──────────────────────────────────────────────────────────────
def unique_sources(item):
    """obtainRoutes -> [{route, what, lines:[{k,v}], plan}] (player words, rates trimmed)."""
    out = []
    for r in item.get("obtainRoutes") or []:
        if not r.get("populated"):
            continue
        what, plan, lines = "", "", []
        for ln in r.get("lines") or []:
            ln = trim_pct(ln)
            k, sep, v = ln.partition(": ")
            if not sep:
                lines.append({"k": "", "v": ln})
                continue
            if k == "Drops":
                what = v
            elif k == "Plan":
                plan = v
            else:
                lines.append({"k": k, "v": v})
        out.append({"route": r.get("route", ""), "what": what, "plan": plan, "lines": lines,
                    "tradeable": r.get("tradeable"),
                    "conditions": r.get("conditions") or []})
    return out


def build_uniques(uwa):
    uniq = []
    by_edid = {}   # omod edid -> [(unique index, star)]
    for it in uwa.get("items") or []:
        if it.get("isCut"):
            continue
        stars = []
        for e in it.get("starEffects") or []:
            fixed = bool(e.get("fixed")) and str(e.get("name", "")).lower() != "random"
            stars.append({"star": e.get("star"), "name": "Random roll" if not fixed else e.get("name"),
                          "fixed": fixed})
        srcs = unique_sources(it)
        plan_name = it.get("planName") or ""
        has_plan = bool(it.get("craftable")) or any(s["plan"] for s in srcs)
        u = {
            "name": it.get("name"),
            "kind": it.get("kind"),                       # Weapon / Armour
            "type": it.get("subType") or "",
            "base": it.get("base") or "",
            "image": it.get("image") or "",
            "stars": sorted(stars, key=lambda s: s["star"] or 0),
            "craftable": has_plan,
            "plan": ("Plan: " + plan_name) if plan_name and not plan_name.startswith("Plan") else plan_name,
            "tradeable": it.get("tradeable"),
            "sources": srcs,
        }
        idx = len(uniq)
        uniq.append(u)
        for e in it.get("starEffects") or []:
            if e.get("fixed") and str(e.get("name", "")).lower() != "random" and e.get("edid"):
                by_edid.setdefault(e["edid"].lower(), []).append((idx, e.get("star")))
    return uniq, by_edid


# ── mods ─────────────────────────────────────────────────────────────────
def box_rows(drops):
    rows = []
    for b in drops or []:
        rows.append({"group": b.get("group", ""), "source": b.get("source", ""),
                     "rate": b.get("rate"), "rateText": trim_pct(b.get("rateText", "")),
                     "note": b.get("note", "")})
    # "Any 4★ legendary enemy" first (it covers every 4★ enemy), then best rate
    rows.sort(key=lambda r: (0 if r["group"] == "Legendary enemies" else 1, -(r["rate"] or 0), r["source"]))
    return rows


def purveyor_rows(purv):
    rows = []
    for p in purv or []:
        n, cur = parse_cost(p.get("cost"))
        rows.append({"item": p.get("item", ""), "cost": n, "currency": cur, "costText": p.get("cost", ""),
                     "rate": p.get("rate"), "poolSize": p.get("poolSize"),
                     "rateText": trim_pct(p.get("rateText", ""))})
    return rows


def source_names(names):
    """"Fallen Deputy's Pack - Basic", "... - Lethal" -> "Fallen Deputy's Packs (Basic, Lethal)" """
    fam = {}
    for n in names:
        head, _, tail = n.partition(" - ")
        fam.setdefault(head, []).append(tail)
    return [h if not t[0] else f"{h} - {t[0]}" if len(t) == 1 else f"{h}s ({', '.join(t)})" for h, t in fam.items()]


def drop_rows(ob):
    """legendary items that can roll the mod - only for mods Murmrgh doesn't sell
    (Duchess, 26 Dec 2026: a mod with no unique should still say what to scrap)"""
    if ob.get("purveyor"):
        return []
    return [{"items": r["items"], "poolSize": r["poolSize"], "rate": r["rate"],
             "sources": source_names(r["sources"])} for r in ob.get("itemDrops") or []]


def index_desc(base):
    """mod id -> the Legendary Mod Index's own descriptions ({to, text}); its "(see Values)"
    pointers mean a table that is only on that page"""
    p = os.path.join(base, "legendary_mod_index.json")
    if not os.path.isfile(p):
        return {}
    return {m["id"]: [{"to": d.get("to") or [], "text": re.sub(r"\s*\(see Values\)", "", d.get("text") or "")}
                      for d in m.get("desc") or [] if d.get("text")]
            for m in load(p).get("mods") or []}


def build_mods(star_files, by_edid, uniques, desc):
    mods = []
    for star, d in star_files:
        for it in d.get("items") or []:
            ob = it.get("obtain") or {}
            learn = ob.get("learn") or {}
            method = learn.get("method") or ""
            scrap = bool(re.search(r"scrap", method, re.I))
            # uniques that always carry this mod (match by the mod's OMOD edids)
            edids = {edid_of(m) for m in (it.get("technical") or {}).get("mods") or []}
            fixed_on = []
            seen = set()
            for e in edids:
                for idx, s in by_edid.get(e, []):
                    if idx in seen:
                        continue
                    seen.add(idx)
                    fixed_on.append(idx)
            # fall back to the star page's own names if the edids didn't match
            if not fixed_on:
                names = {(f.get("name"), f.get("kind")) for f in ob.get("fixedOn") or []}
                for i, u in enumerate(uniques):
                    if (u["name"], u["kind"]) in names:
                        fixed_on.append(i)
            fixed_on.sort(key=lambda i: (not uniques[i]["craftable"], uniques[i]["name"].lower()))
            boxes = box_rows(ob.get("boxDrops"))
            purv = purveyor_rows(ob.get("purveyor"))
            if not scrap and not boxes and not fixed_on:
                continue   # nothing a player can do (e.g. a locked 4★ slot)
            mods.append({
                "id": it.get("id"),
                "name": it.get("name"),
                "star": star,
                "types": item_types(it.get("appliesTo")),
                "weaponKind": weapon_kind(it.get("appliesTo")),
                "appliesTo": it.get("appliesTo") or [],
                "headline": it.get("headline") or "",      # the game's own line, if the index has none
                "desc": desc.get(it.get("id")) or [],
                "learn": {
                    "byScrap": scrap,
                    "method": method,
                    "chance": learn.get("chance"),          # percent, e.g. 1.0
                    "chanceText": learn.get("chanceText") or "",
                },
                "fixedOn": fixed_on,                         # indexes into uniques[]
                "purveyor": purv,
                "itemDrops": drop_rows(ob),
                "boxDrops": boxes[:MAX_BOX_ROWS],
                "boxDropCount": len(boxes),
            })
    mods.sort(key=lambda m: (m["star"], m["name"].lower()))
    return mods


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true", help="read and write dist/pts/ (local PTS runs)")
    ap.add_argument("--dist", default=os.path.join(ROOT, "dist"))
    a = ap.parse_args(argv)

    base = os.path.join(a.dist, "pts") if a.pts else a.dist
    star_dir = os.path.join(base, "legendary_star_pages")
    uwa_path = os.path.join(base, "unique_weapons_armour", "unique_weapons_armour.json")
    if not os.path.isdir(star_dir) or not os.path.isfile(uwa_path):
        print(f"[LMF] missing input ({star_dir} / {uwa_path}) - run the star pages and uniques builds first")
        return 1

    star_files = []
    shared = {}
    for s in STARS:
        p = os.path.join(star_dir, f"{s}-star.json")
        if os.path.isfile(p):
            d = load(p)
            star_files.append((s, d))
            if not shared:
                shared = d.get("shared") or {}
    uwa = load(uwa_path)
    uniques, by_edid = build_uniques(uwa)
    mods = build_mods(star_files, by_edid, uniques, index_desc(base))

    # keep only the uniques that carry at least one mod on the page
    used = sorted({i for m in mods for i in m["fixedOn"]})
    remap = {old: new for new, old in enumerate(used)}
    for m in mods:
        m["fixedOn"] = [remap[i] for i in m["fixedOn"]]
    uniques = [uniques[i] for i in used]
    # each unique: which page mods it carries (for the "more than one of your picks" check)
    for mi, m in enumerate(mods):
        for ui in m["fixedOn"]:
            uniques[ui].setdefault("mods", []).append(mi)

    out = {
        "version": 1,
        "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "channel": "pts" if a.pts else "live",
        "learnChance": shared.get("learnChance") or {},   # percent per star
        "mods": mods,
        "uniques": uniques,
        "counts": {
            "mods": len(mods),
            "byStar": {str(s): sum(1 for m in mods if m["star"] == s) for s in STARS},
            "uniques": len(uniques),
            "craftableUniques": sum(1 for u in uniques if u["craftable"]),
        },
    }
    od = os.path.join(a.dist, "pts", "calculators") if a.pts else os.path.join(a.dist, "calculators")
    os.makedirs(od, exist_ok=True)
    op = os.path.join(od, "legendary_mod_farming.json")
    with open(op, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(f"[LMF] {op}: {len(mods)} mods {out['counts']['byStar']}, {len(uniques)} uniques "
          f"({out['counts']['craftableUniques']} with a plan)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
