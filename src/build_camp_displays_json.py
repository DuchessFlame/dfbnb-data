#!/usr/bin/env python3
"""
build_camp_displays_json.py - the CAMP "Storage > Displays" page (/df/camp/displays/).

One row per display in the game's Build Menu (Storage > Displays), built like the
Services page (build_build_menu_items_json.make_item), plus what each one holds.
Nothing is typed: a new display, or a new item that fits one, turns up on its own.

What a display holds (tools/export_from_esm.py DISPLAYS):
  _Slots  every spot has an ALLOWED form list and an EXCLUDED form list
  _Items  every item with its keywords and how a player can get it
  An item fits a spot when it carries a keyword from (or is in) the allowed list
  and none from the excluded list. An empty allowed list = anything, so those
  displays list what can NOT go in instead (Duchess, 30 Dec 2026).
  - Items nothing in the game gives out, cut items and test items are left out.
  - A gun can get its type from its grip or stock (a Laser Gun is a pistol or a
    rifle): weapon_keyword_mods.py, the same source as the Weapon Keyword Index.
  - Named uniques are listed too: they follow their base weapon / armour.
  - Mannequins have no spot data. Their own store text says what they wear
    ("Display Armor, Underarmor, Outfits, and Headwear"), so that decides.

Output: dist/camp_displays.json  {items: [...], displayLists: {key: [names]}}
        (--pts: dist/pts/, falls back to the live DISPLAYS export)

  python src/build_camp_displays_json.py [--pts]
"""
import argparse
import collections
import datetime
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import build_build_menu_items_json as B   # noqa: E402  Data(), leaves(), make_item(), helpers
import build_camp_items_json as C         # noqa: E402
import camp_build_menu                    # noqa: E402
import tsv_source                         # noqa: E402
from cut_content import is_cut            # noqa: E402

SECTION = "Storage_Displays"
PAGE = "displays"
OUT_NAME = "camp_displays.json"
CASE_KW = "PlayerDisplayCaseKeyword"
NOT_REAL = re.compile(r"^backup_|donotuse|do_not_use|dont_use|template|debug|(^|_)test(_|$)", re.I)
POWER = {"ArmorTypePower", "ArmorPowerArmorChassis", "FurnitureTypePowerArmor"}


def _export(kind, ch):
    pat = f"DISPLAYS_Export_*_{kind}.tsv"
    return (tsv_source.newest(pat, channel=ch, required=False)
            or tsv_source.newest(pat, channel="live", required=False))


# ------------------------------------------------------------------ items
def load_items(ch):
    """[{fid, sig, edid, name, kw}] - every item a player can really get."""
    import build_spin_wheel_json as spin
    out = []
    for r in B.rows(_export("Items", ch)):
        name = " ".join((r.get("FULL") or "").split())
        edid, sig = r.get("EDID") or "", r["Sig"]
        src = set((r.get("Sources") or "").split("|")) - {""}
        if not name or r.get("NonPlayable") or is_cut(edid) or NOT_REAL.search(edid) or "TEMPLATE" in name.upper():
            continue
        if sig in ("WEAP", "ARMO"):
            src -= {"NPC_", "OMOD"}         # only ever worn or carried by an enemy
        if not src:
            continue
        kw = set((r.get("Keywords") or "").split("|")) - {""}
        if sig == "WEAP":
            if (any(p.search(edid) for p in spin._WEAP_SKIP_EDID)
                    or spin.is_enemy_weapon(edid, r["FormID"], name)
                    or re.match(r"^\d+\s*(DMG|DR|ER|Rad)", name)):
                continue
            name = spin._WEAP_NAME_REMAP.get(edid, name)
            if re.match(r"^[.\d]+(mm)?$", name) and "WeaponTypePistol" in kw:
                name += " Pistol"               # "10mm", ".44": the game adds the word from the grip
        out.append({"fid": r["FormID"].upper(), "sig": sig, "edid": edid, "name": name, "kw": kw})
    if len(out) < 5000:
        raise SystemExit(f"[displays] only {len(out)} items loaded - nothing written")
    return out


def load_uniques(ch, items):
    """Named uniques as items of their own: base record's keywords + their mods'."""
    import weapon_keyword_mods
    weapons = [(i["fid"], i["name"], i["kw"]) for i in items if i["sig"] == "WEAP"]
    mods, uniq, _src = weapon_keyword_mods.load(weapons, pts=ch == "pts")
    grip = collections.defaultdict(set)     # weapon name -> keywords a grip / stock can add
    for kw, pairs in mods.items():
        for _mod, weapon in pairs:
            grip[weapon].add(kw)
    by_fid = {i["fid"]: i for i in items}
    added = collections.defaultdict(set)
    for kw, names in uniq.items():
        for n in names:
            added[n].add(kw)
    path = os.path.join(B.REPO, "dist", "pts" if ch == "pts" else "", "unique_weapons_armour", "unique_weapons_armour.json")
    if not os.path.exists(path):
        path = os.path.join(B.REPO, "dist", "unique_weapons_armour", "unique_weapons_armour.json")
    flat = lambda n: re.sub(r"[^a-z0-9]", "", n.lower())     # Love-Tap / Love Tap
    have = {flat(i["name"]) for i in items}
    out = []
    for u in json.load(open(path, encoding="utf-8")).get("items") or []:
        base = by_fid.get((u.get("formId") or "").upper())
        if u.get("isCut") or not base or flat(u["name"]) in have:
            continue
        have.add(flat(u["name"]))
        out.append({"fid": base["fid"] + "#" + u["name"], "sig": base["sig"], "edid": base["edid"],
                    "name": u["name"], "kw": base["kw"] | added.get(u["name"], set()), "base": base["name"]})
    return out, grip


# ------------------------------------------------------------------ rules
class Rules:
    def __init__(self, ch):
        self.items = load_items(ch)
        uniq, self.grip = load_uniques(ch, self.items)
        self.items += uniq
        self.lists = collections.defaultdict(list)      # form list -> [(sig, fid, edid, name)]
        for r in B.rows(B.newest("FLST_Export_*_Entries.tsv", ch)):
            f = B.fid(r.get("Entry_FormID"))
            if f:
                self.lists[B.fid(r["FLST_FormID"])].append((r["Entry_Sig"], f, r["Entry_EDID"], r.get("Entry_FULL") or ""))
        self.names = {B.fid(r["FLST_FormID"]): (r.get("FLST_FULL") or "").strip()
                      for r in B.rows(B.newest("FLST_Export_*_Entries.tsv", ch))}
        self.slots, self.npc = collections.OrderedDict(), []
        for r in B.rows(_export("Slots", ch)):
            if r["Sig"] == "NPC_":
                self.npc.append(r)
            else:
                self.slots.setdefault(r["FormID"].upper(), []).append(r)
        self.out, self.made = {}, {}

    def _hit(self, it, lst, kw):
        return any((e in kw) if s == "KYWD" else (f == it["fid"].split("#")[0]) for s, f, e, _n in self.lists.get(lst, []))

    def _grip_note(self, it, allow, block):
        """A gun that only fits once a grip or stock gives it its type."""
        more = self.grip.get(it.get("base") or it["name"], set()) if it["sig"] == "WEAP" else set()
        want = {e for s, _f, e, _n in self.lists.get(allow, []) if s == "KYWD"} & more
        if not want or self._hit(it, block, it["kw"]):
            return None
        if {"WeaponTypePistol", "WeaponTypeRifle"} <= want:
            return ""                       # fits either way
        return " (with a pistol grip)" if "WeaponTypePistol" in want else \
               " (with a rifle stock)" if "WeaponTypeRifle" in want else None

    def store(self, key, names):
        self.out.setdefault(key, sorted(names, key=lambda n: (re.sub(r"^\W+", "", n).lower(), n)))
        return key

    def spot(self, allow, block):
        """-> {mode, list, label[, not]} for one allowed / excluded pair."""
        if (allow, block) in self.made:
            return self.made[(allow, block)]
        entries = self.lists.get(allow, [])
        fits, blocked, other = {}, set(), set()
        for it in self.items:
            ok = not entries or self._hit(it, allow, it["kw"])
            note = ""
            if not ok:
                note = self._grip_note(it, allow, block)
                ok = note is not None
            bad = bool(block) and self._hit(it, block, it["kw"])
            if ok and not bad:
                fits[it["name"]] = min(fits.get(it["name"], "~"), note)
            elif ok:
                blocked.add(it["name"])
        if entries:
            g = {"mode": "holds", "list": self.store(f"h-{allow}-{block or 0}", {n + x for n, x in fits.items()})}
            left = blocked - set(fits)
            if left:
                g["not"] = self.store(f"x-{allow}-{block}", left)
        else:
            # A name shared by two records where only one is blocked still fits.
            g = {"mode": "cannot", "list": self.store(f"n-{block}", blocked - set(fits))}
        self.made[(allow, block)] = g
        return g

    def spots(self, fid):
        """The display's spots, grouped where they follow the same rule."""
        groups = collections.OrderedDict()
        for r in self.slots.get(fid, []):
            groups.setdefault((B.fid(r["Allow_FormID"]), B.fid(r["Exclude_FormID"])), []).append(r)
        out = []
        for (a, b), rs in groups.items():
            g = dict(self.spot(a, b))
            g["spots"] = len(rs)
            ent = self.lists.get(a, [])
            # The list's own name; a nameless one takes the name of a list with the
            # same entries ("Heavy Weapons"), else its only item's.
            same = [n for f, n in self.names.items() if n and [e[1] for e in self.lists.get(f, [])] == [e[1] for e in ent]]
            one = self.out[g["list"]]
            g["label"] = "" if not ent else (rs[0]["Allow_FULL"] or (sorted(same) or [""])[0] or (one[0] if len(one) == 1 else ""))
            out.append(g)
        return out

    def wears(self, desc):
        """A mannequin, from its own store text."""
        m = re.search(r"\bDisplay ((?:Armor|your favorite)[^!.]*?)(?: at your| with the| and let|!)", desc or "", re.I)
        what = m.group(1) if m else ""
        worn = [i for i in self.items if i["sig"] == "ARMO" and not i["kw"] & POWER and not i["kw"] & {"ObjectTypeBackpack", "playerCannotEquip"}]     # not pet clothes
        if re.match(r"armor", what, re.I):
            key, pick = "wear-all", worn
        elif re.search(r"hats and clothing", what, re.I):
            key, pick = "wear-clothes", [i for i in worn if "ObjectTypeClothing" in i["kw"]
                                         and "ObjectTypeUnderarmor" not in i["kw"]]
        else:
            return None
        label = re.sub(r"^your favorite ", "", what).strip()
        return {"mode": "holds", "list": self.store(key, {i["name"] for i in pick}), "label": label[:1].upper() + label[1:]}


# ------------------------------------------------------------------ build
def base_route(D, it, of, recipe):
    """A base-game display: known from the start, or a challenge. One taught by a
    plan is left to the plan checklist (camp_plan_routes). Returns True when it is
    known from the start."""
    asked = D.entry_learn.get(of) or D.cobj_learn.get(recipe) or [recipe]
    for q in asked:
        gnam = B.fid((D.cobj.get(q) or {}).get("GNAM_FormID"))
        if "challenge" in D.learn_how.get(q, "").lower():
            full = next((C.clean_str(r.get("FULL") or "") for r in B.rows(B.newest("CHAL_Export_*.tsv", D.ch))
                         if B.fid(r.get("FormID")) == gnam), "")
            lines = [f"Reward for completing the challenge: {full}" if full else "Reward for completing a challenge."]
            B._set_route(it, "Challenges", lines)
            it["howToObtain"]["display"] = lines[0]
            it["noPlan"] = True
            return False
        if gnam:
            it["planName"] = it["planName"] or B._plan_name(D, q)
            return False
    B._set_route(it, "Unlocked by Default",
                 ["Every character can build this from the start. There is no plan to learn."], None)
    it["howToObtain"]["display"] = "Unlocked by default."
    it["noPlan"] = True
    return True


def mini_seasons():
    """{entitlement EDID: (mini-season line, picture)} from the Mini Seasons page data."""
    path = os.path.join(B.REPO, "dist", "mini_seasons", "mini_seasons.json")
    out = {}
    try:
        data = json.load(open(path, encoding="utf-8"))
    except OSError:
        return out
    for slug, m in data.items():
        if not isinstance(m, dict):
            continue
        name = m.get("title") or m.get("name") or slug.replace("-", " ").title()
        for w in m.get("rewards") or []:
            e = w.get("edid") or ""
            y = re.search(r"MiniSeason_(\d{4})_", e)
            out[e] = (name + (f" ({y.group(1)})" if y and y.group(1) not in name else ""), w.get("image_url") or "")
    return out


def build(ch):
    if not _export("Slots", ch) or not _export("Items", ch):
        print("::warning::[displays] no DISPLAYS export (tools/export_from_esm.py DISPLAYS) - page left as it was")
        return 0
    MINI = mini_seasons()
    with open(os.path.join(B.REPO, "data", "camp", "camp_displays.json"), encoding="utf-8") as f:
        off = {k.upper() for k in json.load(f).get("excluded") or {}}
    D = B.Data(ch)
    R = Rules(ch)
    C.HOSTED = C.load_reusable_images(D.dist)
    seasons = D.tsv if os.path.exists(os.path.join(D.tsv, "fallout76_seasons.tsv")) else os.path.join(B.REPO, "tsv")
    C._load_season_themes(seasons)
    for r in R.npc:                                   # mannequins: teach the menu walk about them
        f, lst = r["FormID"].upper(), r["List_FormID"].upper()
        D.kids[lst].append(f)
        D.entry_entm[f].append(r["ENTM_FormID"].upper())
        D.obj[f] = {"sig": "NPC", "edid": r["EDID"], "full": r["FULL"], "kw": "", "props": {}, "vmad": "", "premium": True}
    npc = {r["FormID"].upper() for r in R.npc}
    debug = {(v or "")[:8].upper() for g in D.glob_rows if (g.get("EDID") or "") == "WorkshopDebugRecipes"
             for k, v in g.items() if k.lower().startswith("ref")}
    art = {}                                          # the Display Checklist's own pictures
    p = os.path.join(D.dist, "displays.json")
    p = p if os.path.exists(p) else os.path.join(B.REPO, "dist", "displays.json")
    for d in json.load(open(p, encoding="utf-8")).get("displays") or []:
        for u in (d.get("images") or [])[:1]:
            u = u if u.startswith("/") else f"/wp-content/uploads/guide-images/plan-checklist/display/{u}.avif"
            for f in [d["id"].split("_")[-1], (d.get("entitlement") or {}).get("formid")]:
                if f:
                    art[f.upper()] = u

    plan_art = {}                                     # a plan-taught display: its plan row's picture
    try:
        for q in json.load(open(os.path.join(D.dist, "plan_master.json"), encoding="utf-8")).get("items") or []:
            u = (q.get("images") or [""])[0]
            if u.startswith("/") and "plan-item-image" not in u and not q.get("cut"):
                plan_art.setdefault(q["name"], u)
    except OSError:
        pass
    items, seen = [], {}
    for cat in D.menu:
        for sub in cat.get("SubCategories") or []:
            if not sub["CategoryKeyword"]["FormEditorID"].endswith(SECTION):
                continue
            for rec in sub.get("Recipes") or []:
                recipe = "%08X" % int(rec["FormID"])
                cobj = D.cobj.get(recipe, {})
                if B.DEAD.search(cobj.get("COBJ_EDID") or "") or recipe in debug:
                    continue
                for of in B.leaves(D, B.fid(cobj.get("CNAM_FormID")), set()):
                    o = D.obj.get(of, {})
                    if not o or of in off or B.DEAD.search(o["edid"]) or (of not in R.slots and of not in npc):
                        continue
                    ents = D.entry_entm.get(of) or D.cobj_entm.get(recipe) or []
                    ents = [x for x in ents if x in D.entm and not B.DEAD.search(D.entm[x].get("EDID") or "")]
                    it = B.make_item(D, PAGE, recipe, of, ents[0] if ents else "")
                    if not it:
                        continue
                    if of in npc:
                        g = R.wears((D.entm.get(ents[0]) or {}).get("DESC") if ents else "")
                        spots = [g] if g else []
                    else:
                        spots = R.spots(of)
                    if not spots:
                        print(f"::warning::[displays] {it['displayName']} ({of}): can't tell what it holds", file=sys.stderr)
                        continue
                    it["displays"] = spots
                    it["_obj"] = of
                    if art.get(of) or art.get(it["entmFormId"]):
                        it["imageUrl"] = art.get(of) or art[it["entmFormId"]]
                    # One row per item as a player sees it: looks sold under one
                    # entitlement or sharing a name are one row, unless they hold
                    # different things (the short and the tall Display Case).
                    rule = json.dumps(spots, sort_keys=True)
                    old = seen.setdefault((it["entmFormId"] or it["displayName"].lower()), [])
                    if any(r == rule for r, _i in old):
                        continue
                    old.append((rule, it))
                    if not ents and base_route(D, it, of, recipe):
                        it["knownFromStart"] = True
                    # Base-game displays have no store picture: camp-items/displays/<name>.avif
                    it["imageUrl"] = it["imageUrl"] or plan_art.get(it["planName"]) or "/".join(
                        (B.IMG_BASE.format("displays"), D.obj[of]["edid"].lower() + ".avif"))
                    items.append(it)
    for rows in seen.values():
        if len(rows) > 1:
            for _r, it in rows:
                m = re.search(r"Short|Tall|Small|Medium|Large", it["_obj"] and D.obj[it["_obj"]]["edid"])
                if m and m.group(0).lower() not in it["displayName"].lower():
                    it["displayName"] += f" ({m.group(0)})"
                it["formId"] = it["_obj"]             # same entitlement: ticks stay separate
    names = collections.Counter(i["displayName"].lower() for i in items)
    for it in items:                                  # two displays, one name: tell them apart
        if names[it["displayName"].lower()] > 1:
            n = sum(g.get("spots", 0) for g in it["displays"])
            it["displayName"] += f" ({n} spot{'s' if n != 1 else ''})"
        full = D.obj[it.pop("_obj")]["full"]          # store text typo ("Market Shevles")
        if sorted(full.lower()) == sorted(it["displayName"].lower()):
            it["displayName"] = full
    if len(items) < 60:
        raise SystemExit(f"[displays] only {len(items)} displays found - nothing written")

    camp_build_menu.annotate(items, PAGE, D.tsv)
    items.sort(key=lambda i: i["displayName"].lower())
    import gold_vendor
    gv = gold_vendor.index(ch)
    gv.apply_to_items(items, "display")
    gv.report_unstocked(items, "display")
    import camp_plan_routes
    camp_plan_routes.enrich(items, D.dist, PAGE)
    for it in items:
        season, pic = MINI.get(it["edid"], ("", ""))
        if season:
            it["imageUrl"] = it["imageUrl"] or pic
            B._set_route(it, "Events & Activities", [f"Mini-season reward: {season}"])
            it["howToObtain"]["display"] = f"Mini-season reward: {season}"
        elif not any(r.get("populated") for r in it["obtainRoutes"]):
            print(f"::warning::[displays] {it['displayName']}: no source found", file=sys.stderr)
    B.set_tradeable(items)
    used = {g[k] for i in items for g in i["displays"] for k in ("list", "not") if g.get(k)}
    out = {"generatedAt": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
           "type": "camp_displays", "count": len(items), "items": items,
           "displayLists": {k: v for k, v in sorted(R.out.items()) if k in used}}
    empty = [k for k, v in out["displayLists"].items() if not v]
    if empty:
        raise SystemExit(f"[displays] nothing fits {empty} - an export is missing keywords, nothing written")
    os.makedirs(D.dist, exist_ok=True)
    path = os.path.join(D.dist, OUT_NAME)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[OK] {os.path.relpath(path, B.REPO)}: {len(items)} displays, "
          f"{len(out['displayLists'])} lists, {sum(1 for i in items if not i.get('imageUrl'))} without a picture")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    a = ap.parse_args()
    sys.exit(build("pts" if a.pts else "live"))
