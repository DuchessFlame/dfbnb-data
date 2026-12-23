#!/usr/bin/env python3
r"""
token_guides.py - the "guide + reward checklist" version of a Currency page
(Duchess, 22 Dec 2026: collectable guide layout with the checklist on the same page).

Used for things you hand in for a random reward:
  /df/currency/guide-pleasant-valley-claim-tickets/   (Bellhop)
  /df/currency/guide-technical-data/                  (Forbidden Knowledge)
  /df/currency/guide-mr-fuzzy-tokens/                 (Prize O' Rama terminal)
  /df/currency/guide-claim-tokens/                    (Hornwright hauls)

Called by build_currency_guides_json.build -> apply(D, doc). There is no script
or workflow step of its own: a page listed in data/currency/token_guides.json
gets `sections` + `checklist` added to its dist/currency_guides/<slug>.json, and
df-bnb-currency-guide.js hands any doc with `sections` to the collectable guide
renderer (df-bnb-collectable-guide.js).

PROSE lives in data/currency/token_guides.json. Numbers never do: write
{placeholders}, filled here from the exports:
  {rate:LIST:ITEM}   chance LIST gives ITEM (rng76)      {max}  most you can hold
  {enemies} {containers} {places} {prize_table} {haul_table}
  {tokens:GMRW}      how many of this page's token a quest-reward record pays
                     ({tokens:GMRW:most} / {tokens:GMRW:least} for one end)
  {caps:GMRW} {xp:GMRW} {glob:FORMID} (a percentage)
Every rate is "at least one from ONE hand-in", and every amount in brackets is
how many that hand-in can give. Both come from totals() below, so they agree.
totals() walks the lists with rng76's own readers (pick weight, ChanceNone,
quantity, flags, max count). It is used instead of appearance_prob() because that
re-picks the parent's entry on every roll of a For Each list: a pick-one ammo
list with "3 x 2mm" in it came out at 8.13% instead of 3.33%, and one hand-in's
ammo added up to over 200% (22 Dec 2026).

POOLS ("pools" in the JSON), one per thing you can buy / hand in:
  script    {"quest", "prop"}  -> list named by a QUST script property
  lists     {"lists": [...]}   -> leveled lists
  gmrw      {"gmrw": EDID}     -> every reward on a quest-reward record
  terminal  {"term", "prizes": {button text: [FormID,...]}} -> price read from
            the terminal's own button text. Which record a button hands out sits
            in the terminal's script (VMAD), which is not in the TERM export, so
            that map is typed once in the JSON (read from SeventySix.esm,
            22 Dec 2026). A button with no map entry prints a WARNING.

PICTURES of junk, scrap and valuables come from the shared junk pool on the
server (/wp-content/uploads/junk_images/): data/junk_images.json says which file
belongs to which FormID (made by src/render_junk_images_local.py).
LEGENDARY STARS of a weapon that a list hands out as a named preset (if_tmp_*
keyword, e.g. the Fancy guns) come from preset_stars() -> row["legendary"].
"""
import collections
import json
import os
import re

import rate_format

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
CONFIG = os.path.join(REPO, "data", "currency", "token_guides.json")
IMG = "/wp-content/uploads/guide-images/"
SECTION_ORDER = ["Weapons", "Armour", "Legendary Items", "Apparel", "Plans", "Plushies & Pencils",
                 "Comics & Magazines", "Valuables", "Food & Chems", "Ammo", "Scrap"]
JUNK_MAP = os.path.join(REPO, "data", "junk_images.json")
HEADWEAR = re.compile(r"Headwear|_Hat|Helmet|Mask", re.I)
_CFG = None


def config():
    global _CFG
    if _CFG is None:
        with open(CONFIG, encoding="utf-8") as fh:
            _CFG = json.load(fh)
    return _CFG


def pages():
    return {k for k in config() if not k.startswith("_")}


def fid(tok):
    return str(tok or "").split(":")[0].strip().upper()


def glob(D, f):
    """A GLOB's value (D.globs holds (EDID, value))."""
    v = D.globs.get(fid(f))
    return v[1] if v else None


def slug(name):
    """Same file-name spelling as build_no_plan_apparel_json.slug()."""
    return re.sub(r"[^a-z0-9]+", "-", (name or "").lower()).strip("-")


class Items:
    """Name, keywords, picture and trade state of any item in a pool."""

    def __init__(self, D, rows):
        self.D = D
        self.names, self.kw = {}, collections.defaultdict(str)
        for pat, f, n, kws in (
                ("ARMO_Export_*_ARMOUR.tsv", "ARMO_FormID", "ARMO_FULL", None),
                ("WEAP_Export_*_Base.tsv", "WEAP_FormID", "WEAP_FULL", "Keywords"),
                ("ALCH_Export_*.tsv", "ALCH_FormID", "FULL", "Keywords_Flat"),
                ("MISC_Export_*.tsv", "FormID", "FULL", "Keywords")):
            for r in rows(D.pick(pat, exclude=["Effects"]) if "ALCH" in pat else D.pick(pat)):
                k = (r.get(f) or "").upper()
                if not k:
                    continue
                if (r.get(n) or "").strip():
                    self.names[k] = r[n].strip()
                self.kw[k] = r.get(kws) or "" if kws else " ".join(
                    v or "" for c, v in r.items() if c and re.match(r"KW\d+$", c))
        # No AMMO export: every ammo carries a keyword, and RefName is its FULL.
        for r in rows(D.pick("KYWD_Export_*_Refs.tsv")):
            if r.get("RefSignature") == "AMMO" and r.get("RefName"):
                self.names.setdefault((r.get("RefFormID") or "").upper(), r["RefName"])
        self.apparel = set(self._dist("apparel_formids.json").get("formids") or [])
        self.plans = {}
        for p in self._dist("plan_master.json").get("items") or []:
            f = ((p.get("plan_item") or {}).get("formid") or "").upper()
            if f:
                self.plans.setdefault(f, p)
        self.mags = {i["id"].upper(): i for i in self._dist("magazines_checklist.json").get("items") or []}
        self.junk = {}
        if os.path.exists(JUNK_MAP):
            with open(JUNK_MAP, encoding="utf-8") as fh:
                j = json.load(fh)
            self.junk = {f: j["base"] + n for f, n in j["forms"].items()}
        self.server = set()
        p = os.path.join(REPO, "data", "server_listing.tsv")
        if os.path.exists(p):
            with open(p, encoding="utf-8") as fh:
                self.server = {ln.split("\t", 1)[0].strip() for ln in fh if not ln.startswith("#")}

    def _dist(self, name):
        for base in (self.D.dist, os.path.join(REPO, "dist")):
            p = os.path.join(base, name)
            if os.path.exists(p):
                with open(p, encoding="utf-8") as fh:
                    return json.load(fh)
        print(f"  WARNING token_guides: dist/{name} is missing")
        return {}

    def section(self, f, sig, edid):
        if sig == "WEAP":
            return "Weapons"
        if sig == "ARMO":
            return "Apparel" if f in self.apparel else "Armour"
        if sig == "BOOK":
            return "Plans"
        if sig == "LGDI":
            return "Legendary Items"
        if sig == "AMMO":
            return "Ammo"
        if sig == "ALCH":
            return "Comics & Magazines" if f in self.mags else "Food & Chems"
        if re.search(r"_scrap$|Scrap$", edid or "", re.I):
            return "Scrap"
        if re.search(r"Plush|Pencil", edid or ""):
            return "Plushies & Pencils"
        return "Valuables"

    def tradeable(self, f, sig):
        if sig == "BOOK":
            return (self.plans.get(f) or {}).get("tradeable")
        if sig in ("LGDI", "AMMO", "CNCY") or f not in self.names:
            return None
        return not re.search(r"NonPlayerTradable|NonDroppable", self.kw.get(f, ""))

    def on_server(self, url):
        return url.replace("/wp-content/uploads/", "", 1) in self.server

    def pictures(self, f, sig, name, key, override, edid=""):
        """(row thumb, Item Image box). A picture that isn't uploaded yet still
        gets its URL: the page shows the dashed box until the file is there."""
        if f in override:
            u = override[f]
            u = u if u.startswith("/") else (IMG + u if "/" in u else f"{IMG}currency/{key}/rewards/{u}.avif")
            return u, u
        if sig == "BOOK":
            pics = (self.plans.get(f) or {}).get("images") or []
            u = next((p for p in pics if str(p).startswith("/")), IMG + "plan-checklist/plan-item-image.avif")
            return u, u
        if f in self.mags and self.mags[f].get("image"):
            return self.mags[f]["image"], self.mags[f]["image"]
        if f in self.apparel:
            own, sl = IMG + "plan-checklist/apparel-without-plans/", slug(name)
            old = IMG + f"plan-checklist/apparel/{sl}.avif"
            if self.on_server(old):
                return old, old
            if HEADWEAR.search(edid or ""):          # hats have one picture, no full-body shot
                return own + sl + ".avif", own + sl + ".avif"
            return own + sl + ".avif", own + sl + "-full.avif"
        u = self.junk.get(f, "")                     # the shared junk pool
        return u, u


_GHOUL = re.compile(r"GetIsPlayerGhoul\(.*?\)\s+(\d+)\s+([\d.]+)")
is_worn = lambda c: "WornHasKeyword" in c


def leaves(D, root):
    out = {}
    if root in D.rng.lvli.entries_by_list:
        for x in D.res.resolve_deep(root):
            f = x["formid"].upper()
            cur = out.setdefault(f, {"sig": x["sig"], "edid": x["edid"], "conds": []})
            cur["conds"] += [str(c) for c in x.get("conditions") or []]
    return out


def tree_lists(D, root):
    """`root` and every leveled list under it."""
    seen, todo = set(), [root]
    while todo:
        x = todo.pop()
        if x in seen or x not in D.rng.lvli.entries_by_list:
            continue
        seen.add(x)
        todo += [fid(e.get("LVLO_Reference")) for e in D.rng.lvli.entries_by_list[x]]
    return seen


def preset_stars(D, rows, roots, f):
    """Legendary stars of a weapon handed out as a named preset, or None.
    The list filters on an if_tmp_* keyword (KYWD Refs), the keyword picks the
    weapon's template, and that template only carries the paint. The legendary
    part sits on the named weapon record with the same paint (0034CBD8 Fancy
    Single Action Revolver: MTNL01_modcol_Legendary_Weapons_Fancy) - the same
    reading as the Mutated Events page (build_mutated_events_json)."""
    if not hasattr(D, "_presets"):
        kws = collections.defaultdict(set)
        for r in rows(D.pick("KYWD_Export_*_Refs.tsv")):
            k = r.get("KeywordEDID") or r.get("KYWD_EDID") or r.get("EDID") or ""
            if k.lower().startswith("if_tmp_"):
                kws[k].add((r.get("RefFormID") or "").upper())
        combos = collections.OrderedDict()
        for r in rows(D.pick("WEAP_Export_*_ObjectTemplate.tsv")):
            c = combos.setdefault((r["WEAP_FormID"].upper(), r["CombinationIndex"]), {"edid": r["WEAP_EDID"], "kw": "", "mods": []})
            c["kw"] += " " + (r.get("OBTS_Keywords") or "")
            c["mods"] += re.findall(r"\[OMOD:([0-9A-F]{8})\]", r.get("Include_Mod") or "")
        omod = {r["OMOD_FormID"].upper(): r for r in rows(D.pick("OMOD_Export_*.tsv", exclude=["_Properties"]))}
        level = {r["WEAP_FormID"].upper(): r.get("EILV_Level") for r in rows(D.pick("WEAP_Export_*_Base.tsv"))}
        D._presets = kws, combos, omod, level
    kws, combos, omod, level = D._presets
    lists = set().union(*[tree_lists(D, r) for r in roots]) if roots else set()
    kw = next((k for k, refs in sorted(kws.items()) if f in refs and refs & lists), None)
    hit = next((c for (w, _), c in combos.items() if kw and w == f and re.search(re.escape(kw) + r"\b", c["kw"])), None)
    if not hit:
        return None
    src, mods = f, hit["mods"]
    paint = {m for m in mods if "_paint_" in (omod.get(m) or {}).get("OMOD_EDID", "").lower()}
    for (w, _), c in combos.items():
        if w != f and paint & set(c["mods"]) and not re.match(r"zzz|DEL_|CUT", c["edid"], re.I):
            src, mods = w, c["mods"]
            break
    stars, pools = {}, {}
    for m in mods:
        o = omod.get(m) or {}
        st = re.match(r"ap_Legendary(\d)$", o.get("AttachPoint_EDID") or "")
        if not st:
            continue
        n = int(st.group(1))
        if "modcol" in o["OMOD_EDID"].lower():
            stars[n] = "Random Legendary Mod"
            pools[n] = sorted(set(re.findall(r'mod_Legendary_\w+\s+"+([^"]+?)"+\s*\[', o.get("Includes_Flat") or "")), key=str.lower)
        else:
            stars[n] = (o.get("FULL") or "").strip()
    if not stars:
        return None
    lv = re.search(r"\d+", level.get(src) or "")
    return {"modSlots": [{"label": f"{n}\u2605 Legendary", "value": v} for n, v in sorted(stars.items())],
            "pools": {str(n): p for n, p in pools.items() if p}, "minLevel": int(lv.group()) if lv else None,
            "keyword": kw, "from": src}


def prob(D, root, f):
    """rng76's own number, for the enemy death lists."""
    return min(1.0, D.res.appearance_prob(root, f))


# ─────────────────────── chance and amount of one item ──────────────────────
NOBODY = (None, 0)      # (keyword of the weapon you have equipped, are you a Ghoul)


def passes(D, conds, who, wanted=True):
    """Do an entry's conditions hold at a hand-in, for this character? `wanted`: the
    entry is the item being asked about. "Not learned yet" lists hand out the next
    plan you don't have, so the other plans count as already learned."""
    def one(c):
        want = float(c.split()[-1])
        if "GetIsInExpedition" in c or "GetIsInDailyOps" in c:
            return want == 0                      # you hand things in out in the world
        if "GetIsPlayerGhoul" in c:
            return want == who[1]
        if "WornHasKeyword" in c:
            return want == float(bool(who[0]) and who[0] in c)
        if "GetGlobalValue" in c:
            m = re.search(r"GLOB:([0-9A-F]{8})", c)
            v = glob(D, m.group(1)) if m else None
            return v is None or float(v) == want
        if "HasLearnedRecipe" in c:
            return wanted
        if c not in _SEEN_CONDS:
            _SEEN_CONDS.add(c)
            print(f"  WARNING token_guides: condition not understood, taken as met: {c[:120]}")
        return True
    either = [c for c in conds if "GetIsInExpedition" in c or "GetIsInDailyOps" in c]   # an OR pair
    rest = [c for c in conds if c not in either]
    return all(one(c) for c in rest) and (not either or any(one(c) for c in either))


_SEEN_CONDS = set()


def quantity(D, root, i, e):
    """Entry quantity. Old-layout lists have a blank quantity in the LVLI export
    (their count sits inside LVLO), so those are typed in "_list_counts"."""
    if (e.get("LVIV_Quantity") or "").strip() or (e.get("LVIG_QuantityGlobal") or "").strip():
        return D.res._entry_qty(e)
    known = (config().get("_list_counts") or {}).get(root) or []
    if i < len(known):
        return known[i]
    if root not in _SEEN_CONDS:
        _SEEN_CONDS.add(root)
        print(f"  WARNING token_guides: {root} {D.lvli_edid.get(root, '')} has no quantities in the export - add it to _list_counts")
    return 1


def add(a, b):
    out = collections.defaultdict(float)
    for x, p in a.items():
        for y, q in b.items():
            out[x + y] += p * q
    return dict(out)


def totals(D, root, f, who=NOBODY):
    """{how many of `f`: chance} from ONE roll of `root`. 0 = didn't get it."""
    if root == f:
        return {1: 1.0}
    if not hasattr(D, "_token_totals"):
        D._token_totals = {}
    memo = D._token_totals
    if (root, f, who) in memo:
        return memo[(root, f, who)]
    memo[(root, f, who)] = {0: 1.0}               # a list inside itself gives nothing
    lv, fl, hits = D.rng.lvli, D.rng.lvli.flags_for(root), []
    for i, e in enumerate(lv.entries_by_list.get(root, [])):
        math = lv.math_by_entry.get((root, e.get("EntryIndex")))
        if not math or not passes(D, D.res._entry_conditions(e), who,
                                  fid(e.get("LVLO_Reference")) == f):
            continue
        pw, cn = D.res._entry_pick_and_cn(math, e, root)
        n, sub = quantity(D, root, i, e), (math.get("SubLVLI_FormID") or "").strip()
        if sub:
            one = totals(D, sub, f, who)
            if lv.flags_for(sub)["for_each"]:     # rolled n separate times
                got = {0: 1.0}
                for _ in range(n if set(one) != {0} else 0):
                    got = add(got, one)
            else:                                  # rolled once, then times n
                got = {a * n: p for a, p in one.items()}
        else:
            got = {n if fid(e.get("LVLO_Reference")) == f else 0: 1.0}
        hits.append((pw, cn, got))
    out = collections.defaultdict(float)
    if fl["first_match"] or (fl["use_all"] and lv.max_count_for(root, D.res.globs, D.res.curvs) == 1):
        left = 1.0                                 # first entry that fires wins
        for _, cn, got in hits:
            for a, p in got.items():
                out[a] += left * cn * p
            left *= 1.0 - cn
        out[0] += left
    elif fl["use_all"]:
        out = {0: 1.0}
        for _, cn, got in hits:
            fired = {a: p * cn for a, p in got.items()}
            fired[0] = fired.get(0, 0.0) + 1.0 - cn
            out = add(out, fired)
    else:                                          # picks one entry
        weight = sum(h[0] for h in hits)
        for pw, cn, got in hits:
            for a, p in got.items():
                out[a] += pw / weight * cn * p
            out[0] += pw / weight * (1.0 - cn)
        if not weight:
            out[0] = 1.0
    memo[(root, f, who)] = {a: p for a, p in out.items() if p > 0}
    return memo[(root, f, who)]


def any_chance(tot):
    return min(1.0, sum(p for a, p in tot.items() if a > 0))


def common(tot, rare=0.001):
    """The amounts left once flukes are dropped from both ends (under 1 in 1,000)."""
    got, whole = sorted(a for a in tot if a > 0), any_chance(tot)
    for end in (0, -1):
        gone = 0.0
        while len(got) > 1 and gone + tot[got[end]] < rare * whole:
            gone += tot[got.pop(end)]
    return set(got)


def span(amts):
    """"1" or "10-55"."""
    a = [x for x in amts if x > 0]
    return "" if not a else str(min(a)) if min(a) == max(a) else f"{min(a)}-{max(a)}"


# ─────────────────────────────── pools ──────────────────────────────────────
def term_prices(D, term):
    """{button text without the price: tokens} from the terminal itself."""
    out = collections.OrderedDict()
    for r in D.term_rows.get(term) or []:
        if (r.get("Row") or "").strip('"') != "ITEM":
            continue
        m = re.match(r"^(.*?)\s*-\s*([\d,]+)\s*tokens?\s*$", (r.get("Text") or "").strip('"'), re.I)
        if m:
            out[m.group(1).strip()] = int(m.group(2).replace(",", ""))
    return out


def gmrw_rows(D, edid, rows):
    return [r for r in rows(D.pick("GMRW_Export_*.tsv")) if r.get("EDID") == edid]


def build_pools(D, cfg, rows):
    """[{label, cost, roots: [(FormID, sig, edid, chance)]}]"""
    out = []
    for p in cfg["pools"]:
        kind = p["type"]
        if kind == "script":
            hit = next((r for r in rows(D.pick("QUST2_Export_*_ScriptProps.tsv"))
                        if r.get("QuestEDID") == p["quest"] and r.get("Property") == p["prop"]), None)
            if not hit:
                print(f"  WARNING token_guides: {p['quest']}.{p['prop']} not in the script export")
                continue
            out.append({"label": p["label"], "cost": None, "roots": [(fid(hit["Value"]), "LVLI", "", 1.0)]})
        elif kind == "gmrw":
            roots = []
            for r in gmrw_rows(D, p["gmrw"], rows):
                it = r.get("RewardedItem") or ""
                if it:
                    sig = it.rsplit(":", 1)[-1]
                    roots.append((fid(it), sig, it.split(":")[1], 1.0))
                lg = r.get("QRLI_LegendaryItemRewardList") or ""
                if lg:
                    g = next((v for k, v in r.items() if k == "ConditionGlobs" and v), "")
                    ch = glob(D, g) if g else None
                    roots.append((fid(lg), "LGDI", f"rank{r.get('QRLR_LegendaryItemRewardRank') or 1}",
                                  float(ch) / 100 if ch is not None else 1.0))
            if not roots:
                print(f"  WARNING token_guides: no rewards on {p['gmrw']}")
            out.append({"label": p["label"], "cost": None, "roots": roots})
        elif kind == "terminal":
            prices = term_prices(D, p["term"])
            for btn, cost in prices.items():
                if btn not in p["prizes"]:
                    print(f"  WARNING token_guides: new terminal prize '{btn}' ({cost}) has no record in token_guides.json")
                    continue
                out.append({"label": p["label"].replace("{prize}", btn).replace("{cost}", str(cost)),
                            "prize": btn, "cost": cost,
                            "roots": [(fid(x), "LVLI" if fid(x) in D.rng.lvli.entries_by_list else "", "", 1.0)
                                      for x in p["prizes"][btn]],
                            "pick_one": len(p["prizes"][btn]) > 1})
            for btn in p["prizes"]:
                if btn not in prices:
                    print(f"  WARNING token_guides: '{btn}' is no longer on terminal {p['term']}")
    return out


def build_checklist(D, items, key, cfg, pools, rows):
    names, notes_cfg = cfg.get("names") or {}, cfg.get("notes") or {}
    table = collections.OrderedDict()
    for pool in pools:
        n = len(pool["roots"])
        got = collections.OrderedDict()
        for root, sig, edid, chance in pool["roots"]:
            if sig == "LVLI":
                for f, x in leaves(D, root).items():
                    e = got.setdefault(f, {"sig": x["sig"], "edid": x["edid"], "conds": [], "from": []})
                    e["conds"] += x["conds"]
                    e["from"].append(root)
            else:
                f = root
                s = sig or ("ARMO" if f in items.names and f in items.apparel else
                            "WEAP" if "ObjectTypeWeapon" in items.kw.get(f, "") else
                            "MISC" if f in D.misc else "ALCH" if f in items.kw else "AMMO")
                if s == "LGDI":
                    ed = edid
                else:
                    ed = edid or (D.misc.get(f) or {}).get("EDID", "")
                got[f] = {"sig": s, "edid": ed, "conds": [], "from": [], "flat": chance / n if pool.get("pick_one") else chance}
        for f, e in got.items():
            row = table.setdefault(f, {"sig": e["sig"], "edid": e["edid"], "lines": [], "ghoul": set(), "worn": None, "amounts": []})
            if e["sig"] == "WEAP" and not row.get("legendary"):
                row["legendary"] = preset_stars(D, rows, e["from"], f)

            def ask(who):
                t = {0: 1.0}
                for r in e["from"]:
                    t = add(t, totals(D, r, f, who))
                return t

            if "flat" in e:
                row["lines"].append({"name": pool["label"], "rate": rate_format.fmt_rate(e["flat"])})
                m = re.match(r"(\d+) ", pool.get("prize") or "")        # "10 Paddle Ball Ammo"
                row["amounts"].append({int(m.group(1)) if m else 1})
                continue
            worn = sorted({k for c in e["conds"] if is_worn(c) for k in re.findall(r"KYWD:([0-9A-F]{8})", c)})
            tots = {who: ask(who) for g in (0, 1) for who in [(None, g)] + [(k, g) for k in worn]}
            best = {g: max((any_chance(t) for w, t in tots.items() if w[1] == g), default=0.0) for g in (0, 1)}
            human, ghoul = best[0], best[1]
            if human > 0 and ghoul > 0 and abs(human - ghoul) > 5e-7:
                row["lines"].append({"name": pool["label"] + " (not a Ghoul)", "rate": rate_format.fmt_rate(human)})
                row["lines"].append({"name": pool["label"] + " (Ghoul)", "rate": rate_format.fmt_rate(ghoul)})
            else:
                row["lines"].append({"name": pool["label"], "rate": rate_format.fmt_rate(max(human, ghoul))})
                if not (human > 0 and ghoul > 0):
                    row["ghoul"].add("Ghoul characters only" if ghoul > 0 else "Not on Ghoul characters")
            sec = items.section(f, e["sig"], e["edid"])
            if sec in (cfg.get("qty_common") or []):      # same character as the rate: weapon equipped
                row["amounts"].append(common(max(tots.values(), key=any_chance)))
            else:
                row["amounts"].append({a for t in tots.values() for a in t if a > 0})
            if worn:
                row["worn"] = "some" if any(any_chance(t) > 0 for w, t in tots.items() if not w[0]) else "only"

    secs = collections.defaultdict(list)
    for f, r in table.items():
        variants = (cfg.get("variants") or {}).get(f)
        sig = r["sig"]
        base = names.get(f) or items.names.get(f) or (items.plans.get(f) or {}).get("name") or D.item_name(f, r["edid"], sig)
        sec = (cfg.get("section_of") or {}).get(f) or items.section(f, sig, r["edid"])
        notes = []
        if sig == "LGDI":
            stars = re.search(r"[Rr]ank(\d)", r["edid"] or "")
            star = f"{stars.group(1)}\u2605 " if stars else ""
            what = ("Power Armour Piece" if "PowerArmor" in (r["edid"] or "") else "Armour Piece" if "Armor" in (r["edid"] or "")
                    else "Weapon" if "Weapon" in (r["edid"] or "") else "Item")
            base = names.get(f) or f"{star}Legendary {what}"
        if r["worn"] and sig == "AMMO":
            notes.append("That rate is while you have a weapon equipped that uses it." +
                         (" Without one it can still come from the random ammo pool, at a lower chance." if r["worn"] == "some"
                          else " You can't get it without one."))
        elif r["worn"]:
            notes.append("You have a better chance with a melee weapon equipped, because it replaces the ammo.")
        notes += sorted(r["ghoul"])
        plan = items.plans.get(f) if sig == "BOOK" else None
        if notes_cfg.get(f):
            notes.append(notes_cfg[f])
        guides = []
        if f in items.mags:
            guides.append({"title": "Magazines Checklist", "url": "/df/farming/consumables/magazines/checklist/"})
        elif sec == "Apparel":
            guides.append({"title": "Apparel Without Plans Checklist", "url": "/df/collectables/apparel-without-plans/checklist/"})
        for v in variants or [None]:
            nm = base if not v else v["name"]
            thumb, box = items.pictures(f, sig, nm, key, {**(cfg.get("images") or {}), **({f: v["image"]} if v else {})}, r["edid"])
            lines = r["lines"]
            if v:
                lines = [dict(x, rate=rate_format.fmt_rate(1.0 / len(variants))) for x in lines]
            row = {"id": f"{key}-{f}" + (f"-{v['id']}" if v else ""), "name": nm, "img": thumb, "box": box,
                   "tradeable": items.tradeable(f, sig), "lines": lines, "notes": notes, "guides": guides,
                   "records": [{"title": "Item", "formid": f, "edid": r["edid"], "sig": sig}] if sig != "LGDI" else
                              [{"title": "Legendary list", "formid": f, "edid": r["edid"] if not re.match(r"rank\d$", r["edid"] or "") else "", "sig": sig}]}
            if r.get("legendary"):
                row["legendary"] = r["legendary"]
            if sec in (cfg.get("qty_sections") or []):      # "Pre-War Money (10-51)"
                row["name"] += f" ({span(set().union(*r['amounts']))})"
                each = [span(a) for a in r["amounts"]]
                if len(set(each)) > 1 and len(each) == len(row["lines"]):     # hauls give different amounts
                    row["lines"] = [dict(x, name=f"{x['name']} ({a})") for x, a in zip(row["lines"], each)]
            if plan and plan.get("stops_dropping") is not None:
                row["stops"] = bool(plan["stops_dropping"])
            secs[sec].append(row)
    out = []
    for s in sorted(secs, key=lambda x: SECTION_ORDER.index(x) if x in SECTION_ORDER else 99):
        out.append({"label": s, "rows": sorted(secs[s], key=lambda r: [int(t) if t.isdigit() else t for t in
                                                                      re.split(r"(\d+)", r["name"].lower())])})
    return {"list_id": "df-currency-" + key + "-rewards", "title": cfg["name"] + " Reward Checklist",
            "sentence": cfg["checklist_sentence"], "route": cfg["route"], "sections": out,
            "count": sum(len(s["rows"]) for s in out)}


# ─────────────────────────────── text ───────────────────────────────────────
def table_html(heads, body):
    return ('<div class="abg-table-wrap"><table class="abg-table abg-table--handin"><thead><tr>'
            + "".join(f"<th>{h}</th>" for h in heads) + "</tr></thead><tbody>"
            + "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in body) + "</tbody></table></div>")


def filler(D, items, doc, cfg, pools, rows):
    src = doc.get("sources") or {}

    def fill(t):
        def one(m):
            tok = m.group(1)
            parts = tok.split(":")
            k = parts[0]
            if k == "rate":
                return rate_format.fmt_rate(any_chance(totals(D, parts[1], parts[2])))
            if k == "max":
                v = (doc.get("limits") or {}).get("max_limit")
                return f"{int(v):,}" if v else "?"
            if k in ("caps", "xp"):
                r = next(iter(gmrw_rows(D, parts[1], rows)), {})
                v = glob(D, r.get("NAM8_CapsGlobal" if k == "caps" else "NAM7_XPGlobal"))
                return f"{int(float(v)):,}" if v is not None else "?"
            if k == "glob":
                return rate_format.fmt_pct(glob(D, parts[1]))
            if k == "containers":
                by = collections.OrderedDict()
                for c in src.get("containers") or []:
                    by.setdefault(c["amounts"][0]["rate_display"], set()).add(c["name"])
                return "".join(f"<p>{r} chance each time you open one of these:</p><ul>"
                               + "".join(f"<li>{n}</li>" for n in sorted(ns)) + "</ul>" for r, ns in by.items())
            if k == "places":
                pl = [p for v in (doc.get("vendors") or {}).get("fixed") or [] for p in v["locations"]]
                return "<ul>" + "".join(f"<li>{p['location']}</li>" for p in sorted(pl, key=lambda p: p["location"])) + "</ul>"
            if k == "enemies":
                ls = cfg.get("enemy_lists") or {}
                held = set(D.c2p.get(cfg["enemy_list"], []))
    
                for p in sorted(held - set(ls)):
                    print(f"  NOTE token_guides: {cfg['enemy_list']} is also in {p} {D.lvli_edid.get(p, '')} - no name for it in token_guides.json")
                tok_ = doc["currency"]["form_id"]
                line = {f"<li>{n} &ndash; {rate_format.fmt_rate(prob(D, l, tok_))}</li>" for l, n in ls.items() if n and l in held}
                return "<ul>" + "".join(sorted(line)) + "</ul>"
            if k == "tokens":
                me = {doc["currency"]["form_id"]}
                qs = sorted({int(float(r.get("RewardedItemCount") or 1)) for r in gmrw_rows(D, parts[1], rows)
                             if fid(r.get("RewardedItem")) in me})
                if k == "tokens" and len(parts) > 2:
                    return str(qs[0] if parts[2] == "least" else qs[-1]) if qs else "?"
                return str(qs[0]) if len(qs) == 1 else (f"{qs[0]} to {qs[-1]}" if qs else "?")
            if k == "prize_table":
                return table_html(["Prize", "Tokens", "What you get"],
                                  [[p["prize"], p["cost"], (cfg.get("prize_text") or {}).get(p["prize"], "")] for p in pools])
            if k == "haul_table":
                leg = cfg["legendary_list"]
                body = []
                for p in pools:
                    root = p["roots"][0][0]
                    pr = min(1.0, sum(any_chance(totals(D, root, x)) for x in leaves(D, leg)))
                    body.append([p["prize"], p["cost"], rate_format.fmt_rate(pr), f"{p['cost'] / pr:,.0f}" if pr else "-",
                                 (cfg.get("prize_text") or {}).get(p["prize"], "")])
                return table_html(["Haul", "Tokens", "3\u2605 legendary item", "Average tokens per legendary", "Also gives"], body)
            print(f"  WARNING token_guides: unknown placeholder {{{tok}}} on {doc['slug']}")
            return ""
        return re.sub(r"\{(?!img:)([a-z_]+(?::[A-Za-z0-9_]+)*)\}", one, t)
    return fill


def apply(D, doc, rows):
    """Add title / sections / checklist / gallery to a currency doc, in place."""
    cfg = config().get(doc["slug"])
    if not cfg:
        return doc
    key = re.sub(r"^guide-", "", doc["slug"])
    if not hasattr(D, "_token_items"):
        D._token_items = Items(D, rows)
    items = D._token_items
    pools = build_pools(D, cfg, rows)
    fill = filler(D, items, doc, cfg, pools, rows)
    base = f"{IMG}currency/{key}/"
    img = lambda n: n if n.startswith("/") else (IMG + n if "/" in n else f"{base}{n}.avif")
    secs, dims = [], {}
    for s in cfg["sections"]:
        html = fill(s.get("html") or "")
        if s.get("faq"):
            html = "".join(f"<h4>{fill(q['q'])}</h4><p>{fill(q['a'])}</p>" for q in s["faq"])
        pics = []

        def inline(m):
            us = [img(x.strip()) for x in m.group(1).split(",")]
            pics.extend(us)
            return "{img:" + ",".join(us) + "}"
        html = re.sub(r"\{img:([^}]*)\}", inline, html)
        out = {"title": s["title"], "html": html}
        if pics:
            out["images"] = pics
        if s.get("item_image"):
            out["item_image"] = img(s["item_image"])
        if s.get("faq"):
            out["closed"] = True
        secs.append(out)
    for n, d in (cfg.get("image_dims") or {}).items():
        dims[img(n)] = d
    chk = build_checklist(D, items, key, cfg, pools, rows)
    q = cfg.get("quest")
    if q:
        r = next((r for r in rows(D.pick("QUST2_Export_*_Quests.tsv")) if r.get("EDID") == q), None)
        nm = (r or {}).get("FULL") or next((x.get("QuestName") for x in rows(D.pick("QUST2_Export_*_RewardQuests.tsv"))
                                            if x.get("QuestEDID") == q), "")
        if nm:
            doc["quest"] = {"name": nm, "desc": (r or {}).get("DESC") or ""}
    gal = [{"url": g["url"], "caption": g["caption"]} for g in doc.get("gallery") or []]
    credit = {g["url"]: re.sub(r"^Image credit:\s*", "", g["credit"]) for g in doc.get("gallery") or [] if g.get("credit")}
    for s in secs:
        for u in (s.get("images") or []) + ([s["item_image"]] if s.get("item_image") else []):
            credit.setdefault(u, "DuchessFlame")
    # enemy names here come from NPC templates (junk like "0DR 0ER 0Rad"); the page uses the death lists instead
    doc["sources"]["creatures"] = []
    want = [u for s in secs for u in (s.get("images") or []) + ([s["item_image"]] if s.get("item_image") else [])]
    want += [r["box"] or r["img"] for s in chk["sections"] for r in s["rows"] if r["box"] or r["img"]]
    doc.update({"title": cfg["title"], "subtitle": cfg.get("subtitle", ""), "covers": True, "sections": secs,
                "image_dims": dims, "image_credits": credit, "gallery": gal, "checklist": chk,
                "missing_images": sorted({u for u in want if u.startswith("/") and not items.on_server(u)}),
                "no_picture": [r["name"] for s in chk["sections"] for r in s["rows"] if not r["img"]]})
    print(f"  {'':<22} guide + checklist: {len(secs)} sections, {chk['count']} rewards ("
          + ", ".join(f"{s['label']} {len(s['rows'])}" for s in chk["sections"])
          + f"), {len(doc['missing_images'])} pictures not on the server yet")
    return doc
