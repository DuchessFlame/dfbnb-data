"""camp_plan_routes.py - one post-pass that keeps every CAMP page's How to
Obtain in step with the rest of the site (12 Dec 2026).

Two things used to drift, and both were found by hand:

1. Sources the plan checklist knows and the CAMP page didn't. The CAMP
   builders derive their routes from storefront / Scoreboard / gold-vendor
   signals only, so a plan that drops from an event (Weenie Wagon - Grahm's
   Meat-Cook, Motorized Butter Churn - Fasnacht Day) or is a challenge reward
   (Beer Keg) showed N/A there while the plan checklist listed it.
   -> Every RESOLVED route in dist/plan_master.json for the item's plan is
      copied into the matching CAMP route row when that row is still empty.

2. Limited Time Bundles. Items sold in a real-money bundle said only "Atom
   Shop" (15 pet items, Dec 2026).
   -> Any item whose ENTM sits in dist/atom_shop.json "ltb" gets the
      Limited Time Bundle row, and its generic Atom Shop line is cleared.

Called by every CAMP builder just before it writes a page JSON, so a new item,
plan or bundle is picked up on the next build with nothing to hand-edit.
verify_camp_items_json.py fails the build if either gap reappears.

What is deliberately NOT copied:
- "Named in the game files as ..." sentences: EditorID inference, not a
  resolved route (plan-obtain-pipeline rule). Mr. Moore / Crashed Cargo Bot /
  Rip Daring's Survival Cache stay N/A until a vendor list really stocks them.
- recipe-only / scrap-to-learn rows and OMOD-created plans. "Shredder" is both
  a CAMP junk shredder (Atom Shop) and a Minigun muzzle mod (scrap to learn);
  a name-only match paired them. Plans are matched on the created object's
  FormID first, and by name only to a plan that makes a CAMP object.

No rate maths here: rates are rng76's, read from plan_master as published.
"""
import json
import re
from datetime import datetime
from pathlib import Path

_DIST = Path(__file__).resolve().parent.parent / "dist"

try:
    from plan_sources import LEDGER_MAX_ROWS as _MAX_ROWS
except Exception:          # plan_sources is the authority; 8 is its value (Dec 2026)
    _MAX_ROWS = 8

# Plan rows that can never be a CAMP object.
_CAMP_SIGS = {"FURN", "CONT", "STAT", "ACTI", "LIGH", "PKIN", "SCOL", "MSTT", "TERM", "NPC_"}


def _norm_plan_name(s):
    s = re.sub(r"^\s*(plan|recipe)\s*:\s*", "", str(s or ""), flags=re.I)
    return re.sub(r"\s+", " ", s).strip().lower()


def _fid(s):
    s = str(s or "").strip().upper()
    m = re.search(r"([0-9A-F]{8})$", s)
    return m.group(1) if m else ""


class _Index:
    def __init__(self, dist_dir):
        dist_dir = Path(dist_dir)
        self.by_cnam = {}
        self.by_name = {}
        self.by_cobj = {}
        try:
            plans = json.load(open(dist_dir / "plan_master.json", encoding="utf-8")).get("items") or []
        except Exception:
            plans = []
        for p in plans:
            if p.get("cut") or p.get("recipe_only") or p.get("scrap_learn"):
                continue
            cn = p.get("cnam") if isinstance(p.get("cnam"), dict) else {}
            sig = str(cn.get("sig") or "").upper()
            if sig == "OMOD":
                continue
            f = _fid(cn.get("formid"))
            if f:
                self.by_cnam.setdefault(f, p)
            # Gold-vendor plans with no created object (Season 1 Ammo
            # Converter): their CondProxy recipe is the item's own recipe EDID
            # with "CondProxy_" added and "_GoldVendor" on the end, so it maps
            # to the item's cobjFormId exactly (Duchess, 17 Dec 2026).
            ced = str((p.get("cobj") or {}).get("edid") or "") if isinstance(p.get("cobj"), dict) else ""
            if not f and "CondProxy_" in ced and ced.endswith("_GoldVendor"):
                real = self._cobj_ids(dist_dir).get(ced.replace("CondProxy_", "", 1)[:-len("_GoldVendor")])
                if real:
                    self.by_cobj.setdefault(real, p)
            # A name match is only trusted for a plan that makes a CAMP object
            # or whose created object is unknown (Beer Keg's plan has no CNAM).
            if sig and sig not in _CAMP_SIGS:
                continue
            if str(p.get("type") or "").lower() in ("weapon", "armour", "apparel", "backpack-mod"):
                continue
            self.by_name.setdefault(_norm_plan_name(p.get("name")), p)
        self.by_proxy = self._proxy_plans(dist_dir, plans)
        self.ltb = self._load_ltb(dist_dir)
        self.shop = self._load_shop(dist_dir)

    @classmethod
    def _proxy_plans(cls, dist_dir, plans):
        """{item EDID tail: plan} from CondProxy recipes. A kit plan (Plan:
        Pittsburgh Street Kit) unlocks several pieces, each through its own
        workshop_co_CondProxy_<Group>_<Piece> recipe whose GNAM is the plan,
        but plan_master keeps only one of them, so the Pitt Fire Hydrant read
        as base game (Duchess, 21 Dec 2026). Keys are the EDID tails of two or
        more parts (FireHydrant_Pitt, Water_FireHydrant_Pitt)."""
        by_plan = {}
        for p in plans:
            if p.get("cut"):
                continue
            pi = p.get("plan_item") if isinstance(p.get("plan_item"), dict) else {}
            f = _fid(pi.get("formid"))
            if f:
                by_plan.setdefault(f, p)
        out = {}
        if not by_plan:
            return out
        ch = "pts" if Path(dist_dir).name == "pts" else "live"
        try:
            import csv, tsv_source
            path = tsv_source.newest("COBJ_Export_*.tsv", channel=ch, required=False)
            if not path:
                return out
            with open(path, encoding="utf-8", errors="replace", newline="") as fh:
                for r in csv.DictReader(fh, delimiter="\t"):
                    ed = (r.get("COBJ_EDID") or "").strip()
                    if "CondProxy_" not in ed or ed.endswith("_GoldVendor"):
                        continue
                    p = by_plan.get(_fid(r.get("GNAM_FormID")))
                    if not p:
                        continue
                    parts = ed.split("CondProxy_", 1)[1].split("_")
                    for i in range(0, len(parts) - 1):
                        out.setdefault("_".join(parts[i:]).lower(), p)
        except Exception:
            return {}
        return out

    _COBJ = {}

    @classmethod
    def _cobj_ids(cls, dist_dir):
        """{COBJ EDID: FormID} from the newest COBJ export of this channel."""
        ch = "pts" if Path(dist_dir).name == "pts" else "live"
        if ch not in cls._COBJ:
            out = {}
            try:
                import csv, tsv_source
                path = tsv_source.newest("COBJ_Export_*.tsv", channel=ch, required=False)
                if path:
                    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
                        for r in csv.DictReader(fh, delimiter="\t"):
                            ed = (r.get("COBJ_EDID") or "").strip()
                            if ed:
                                out[ed] = _fid(r.get("COBJ_FormID"))
            except Exception:
                out = {}
            cls._COBJ[ch] = out
        return cls._COBJ[ch]

    @staticmethod
    def _load_shop(dist_dir):
        """{ENTM FormID: line} for everything on the Atom Shop request list
        (dist/atom_shop.json "items"): sold alone, or only inside a bundle."""
        out = {}
        try:
            rows = json.load(open(dist_dir / "atom_shop.json", encoding="utf-8")).get("items") or []
        except Exception:
            return out
        for r in rows:
            for b in r.get("bundleItems") or []:
                if _fid(b.get("formId")):
                    out.setdefault(_fid(b.get("formId")),
                                   "Can be purchased with certain bundles from the Atom Shop.")
        for r in rows:
            if not r.get("isBundle") and _fid(r.get("formId")):
                out[_fid(r.get("formId"))] = "Can be purchased with certain bundles from the Atom Shop."
        return out

    @staticmethod
    def _load_ltb(dist_dir):
        out = {}
        try:
            bundles = json.load(open(dist_dir / "atom_shop.json", encoding="utf-8")).get("ltb") or []
        except Exception:
            return out
        for b in bundles:
            name = (b.get("name") or "").strip()
            if not name:
                continue
            when = ""
            try:
                d = datetime.strptime(str(b.get("released") or ""), "%Y-%m-%d")
                when = f"{d.day} {d.strftime('%B %Y')}"
            except ValueError:
                pass
            upd = (b.get("update") or "").strip()
            tail = (f" (released {when}" + (f" with the {upd} update" if upd else "") + ")") if when else ""
            line = f"Limited Time Bundle: {name}{tail}."
            for f in re.findall(r'"formId":\s*"([0-9A-Fa-f]{8})"', json.dumps(b)):
                out.setdefault(f.upper(), line)
        return out

    def plan_for(self, item):
        p = self._plan_for(item)
        # A build-list plan (Plan: Pianos / Acoustic Instruments, whose created
        # object is a workshop_LL_ list) only unlocks the base-game pieces.
        # Atom Shop / Scoreboard pieces in the same list (Drum Set, Pipe Organ,
        # Black Piano) are unlocked by their entitlement, not by that plan, so
        # they must not get its vendor / drop routes (Duchess, 17 Dec 2026).
        if p and item.get("entmFormId"):
            cn = p.get("cnam") if isinstance(p.get("cnam"), dict) else {}
            if "_ll_" in str(cn.get("edid") or "").lower():
                return None
        return p

    def _plan_for(self, item):
        for k in ("furnFormId", "formId", "contFormId"):
            p = self.by_cnam.get(_fid(item.get(k)))
            if p:
                return p
        p = self.by_cobj.get(_fid(item.get("cobjFormId")))
        if p:
            return p
        # A plan that unlocks a whole build list (Plan: Pianos -> the
        # workshop_LL_Instruments_Pianos list) matches the items whose
        # Technical block names that list (Duchess, 17 Dec 2026: the Upright
        # and Grand Piano showed only "Base Game").
        for m in re.finditer(r"Build List:\s*([0-9A-Fa-f]{8})", str(item.get("technicalNotes") or "")):
            p = self.by_cnam.get(m.group(1).upper())
            if p:
                return p
        # Kit plans unlock pieces through CondProxy recipes (no ENTM items only).
        if not item.get("entmFormId"):
            ed = str(item.get("edid") or "")
            tail = re.sub(r"^(?:workshop_|ATX_workshop_)", "", ed, flags=re.I).lower()
            if tail.count("_") >= 1:
                p = self.by_proxy.get(tail)
                if p:
                    return p
        for n in (item.get("planName"), item.get("displayName"), item.get("name")):
            p = self.by_name.get(_norm_plan_name(n)) if n else None
            if p:
                return p
        return None


_IDX = {}


def index(dist_dir=None):
    key = str(dist_dir or _DIST)
    if key not in _IDX:
        _IDX[key] = _Index(dist_dir or _DIST)
    return _IDX[key]


def _pct(rate):
    try:
        return f"{float(rate) * 100:.4f}%"
    except (TypeError, ValueError):
        return ""


def plan_route_lines(plan):
    """{ledger label: (lines, dropRate)} for every RESOLVED route of a plan."""
    routes = plan.get("obtain_routes") or []
    unlocks = plan.get("obtain_unlocks") or []
    shown = re.sub(r"^\s*(plan|recipe)\s*:\s*", "", str(plan.get("name") or ""), flags=re.I).strip()
    prefix = "Recipe" if str(plan.get("name") or "").lower().startswith("recipe") else "Plan"
    out = {}
    for row in plan.get("obtain_ledger") or []:
        if not isinstance(row, dict) or row.get("applies") is False:
            continue
        label = row.get("label")
        lines, rates = [], []
        for i in row.get("routes") or []:
            if 0 <= i < len(routes):
                r = routes[i]
                pct = _pct(r.get("rate"))
                src = str(r.get("route") or "").strip()
                if src:
                    lines.append(f"Source: {src}" + (f" - {pct}" if pct else ""))
                    rates.append(pct)
        for i in row.get("unlocks") or []:
            if 0 <= i < len(unlocks):
                u = str(unlocks[i]).strip()
                if not u or u.lower().startswith("named "):
                    continue          # EditorID inference, not a route
                lines.append(f"Note: {u}")
        if not lines:
            continue
        # Same cap as the plan checklists (plan_sources.LEDGER_MAX_ROWS): past
        # eight the row stops reading as a source list and becomes a wall.
        if len(lines) > _MAX_ROWS:
            extra = len(lines) - _MAX_ROWS
            lines = lines[:_MAX_ROWS] + [f"Note: and {extra} more - see this plan on the plan checklist"]
        if rates and len(set(rates)) == 1:
            drop = rates[0]
        elif rates:
            drop = "See each source"
        else:
            drop = "N/A"
        out[label] = ([f"{prefix}: {shown}"] + lines, drop)
    return out


def enrich(items, dist_dir=None, page=""):
    """Fill empty route rows from the item's plan, and swap Atom Shop for the
    Limited Time Bundle where one applies. Returns a list of change strings."""
    idx = index(dist_dir)
    changes = []
    # 0 - main picture: use the uploaded copy when the derived path was never
    # uploaded (camp_images.py). Runs here because every CAMP builder calls
    # enrich() just before it writes its page.
    try:
        import camp_images
        camp_images.fix(items, page)
    except ImportError:
        pass
    # NEW pill: first-seen month from the monthly exports (camp_first_seen.py).
    try:
        import camp_first_seen
        camp_first_seen.stamp(items, dist_dir)
    except ImportError:
        pass
    # "Fallout 1st members only" on 1st-only Scoreboard rewards
    # (scoreboard_first.py). Printed, not returned: verify_camp_items_json.py
    # fails on returned changes, and a corrected season_rewards.tsv flag must
    # not block a build of some other page.
    try:
        import scoreboard_first
        ch = "pts" if Path(dist_dir or _DIST).name == "pts" else "live"
        for n in scoreboard_first.note(items, ch):
            print(f"  [1st-only] {page}: {n}")
    except ImportError:
        pass
    for it in items or []:
        routes = it.get("obtainRoutes")
        if not isinstance(routes, list) or not routes:
            continue
        by = {r.get("route"): r for r in routes}

        # 1 - Limited Time Bundle
        ltb = idx.ltb.get(_fid(it.get("entmFormId"))) or idx.ltb.get(_fid(it.get("formId")))
        lr = by.get("Limited Time Bundle")
        if ltb and lr is not None and not lr.get("populated"):
            atx = by.get("Atom Shop") or {}
            trade = atx.get("tradeable") if atx.get("populated") else it.get("tradeable")
            lr.update(populated=True, lines=[ltb], tradeable=trade, dropRate="N/A")
            if atx.get("populated"):
                atx.update(populated=False, lines=[], tradeable=None, dropRate=None)
            changes.append(f"{page}: {it.get('displayName')} -> Limited Time Bundle")

        # 1b - Scoreboard pieces the Atom Shop sells later (F.E.T.C.H. is on
        # Bethesda's items-available-to-request list). Duchess, 20 Dec 2026.
        atx = by.get("Atom Shop")
        if (atx is not None and not atx.get("populated")
                and not (lr or {}).get("populated")
                and not (it.get("cutContent") or it.get("cut")
                         or it.get("status") in ("cut", "unreleased"))):
            line = idx.shop.get(_fid(it.get("entmFormId")))
            if line:
                atx.update(populated=True, lines=[line], tradeable=False, dropRate="N/A")
                changes.append(f"{page}: {it.get('displayName')} -> Atom Shop")

        # 2 - resolved plan routes. Never for an item the page already calls
        # cut / not released: a plan source there contradicts the page, and the
        # contradiction is Duchess's call, not this step's.
        if it.get("cutContent") or it.get("cut") or any(
                "not released" in str(ln).lower()
                for r in routes if r.get("populated") for ln in (r.get("lines") or [])):
            continue
        # A display everyone can build from the start: a plan with its name teaches
        # something else ("Plan: Magazine Rack" is a container). Displays page.
        if it.get("knownFromStart"):
            continue
        plan = idx.plan_for(it)
        if not plan:
            continue
        trade = plan.get("tradeable")
        for label, (lines, drop) in plan_route_lines(plan).items():
            r = by.get(label)
            if r is None or r.get("populated"):
                continue
            r.update(populated=True, lines=lines,
                     tradeable=(False if label in ("Challenges", "Scrap to Learn") else trade),
                     dropRate=drop)
            changes.append(f"{page}: {it.get('displayName')} -> {label} (from {plan.get('name')})")
            # A plan source means it is not base game (Pitt Fire Hydrant read
            # "Available in the base game." beside its kit plan, 21 Dec 2026).
            how = it.get("howToObtain")
            if isinstance(how, dict) and how.get("method") == "default":
                how.update(method="plan", planName=plan.get("name"),
                           display=plan.get("name"), badge="plan")
            if not it.get("planName"):
                it["planName"] = plan.get("name") or ""
    for c in changes:
        print("  [plan-routes] " + c)
    return changes


def apply_pages(dist_dir, names):
    """Run enrich() in place over already-built CAMP pages.

    The PTS build clears dist/ and builds the CAMP pages long before this
    run's plan_master.json and atom_shop.json exist, so the builders' own
    enrich() call finds nothing and the verify step (which re-runs enrich over
    the finished dist) failed on every plan source and bundle (13 Dec 2026,
    96 gaps). Running this once just before the verify step fills them from
    the same channel's data. Idempotent: a page with nothing to add is not
    rewritten. Returns the number of changes."""
    dist_dir = Path(dist_dir)
    _IDX.pop(str(dist_dir), None)            # read this run's plan/atom files
    total = 0
    for name in names:
        f = dist_dir / name
        try:
            data = json.load(open(f, encoding="utf-8"))
        except Exception:
            continue
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            continue
        before = json.dumps(items)
        changes = enrich(items, dist_dir, name)
        # A newly matched picture is not in `changes` but still has to be saved.
        if json.dumps(items) != before:
            f.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
            print(f"  {name}: {len(changes)} filled")
            total += len(changes)
    return total


if __name__ == "__main__":
    import argparse
    import sys
    ap = argparse.ArgumentParser(description="Fill built CAMP pages from plan_master / atom_shop (in place).")
    ap.add_argument("--dist", default=str(_DIST))
    a = ap.parse_args()
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from verify_camp_items_json import CONTRACT   # the CAMP page list, one authority
    print(f"[camp-plan-routes] {apply_pages(a.dist, sorted(CONTRACT))} change(s)")
