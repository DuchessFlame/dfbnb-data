#!/usr/bin/env python3
r"""
atom_shop_obtain.py - the full How to Obtain table for every Atom Shop checklist.

One shared post-pass for all eight pages under /df/atom-shop/ (requestable items,
limited time bundles, emotes, survival tents, player icons, wallpaper, photo mode
frames, photo mode poses). Each builder calls it just before it writes its JSON:

    import atom_shop_obtain
    extra = atom_shop_obtain.enrich(items, page="emotes")
    payload.update(extra)              # obtainRows + missingImages

and every item gets:

    "obtain": {
        "lead":    one sentence,
        "entries": [ {"row": "Scoreboard", "name": "The Big Score (Season 15 Scoreboard)",
                      "lines": [...], "drop": "N/A",
                      "guide": {...quest steps...}, "link": {"text","href"}} ],
        "default": true            (only on items unlocked for everyone)
    }

df-bnb-atom-shop.js draws payload["obtainRows"] top to bottom and prints N/A on
every row with no entry, the same table as the plan checklists and CAMP pages.

GENERATIVE. Nothing here lists an item. The routes come from:
    ENTM_Export      EDID, XALG flags, DESC, ReferencedBy (GMRW / CHAL / LVLI)
    fallout76_seasons.tsv, CHAL_Export           season and challenge names
    dist/atom_shop.json                          request list, bundles, Limited Time Bundles
    dist/world_pet_rewards.json                  pet level of each pet icon
    dist/plan_master.json                        gold bullion plans of old Scoreboard items
    QUST2_Export_*_RewardQuests.tsv              quest steps (plan_quest_guides.py)
    the builder's own howToObtain                in-game unlocks, legacy and default items

PICTURES. fix_images() points an item at the copy that is really on the server
(data/server_listing.tsv) when its own path was never uploaded but the same file
sits in another folder (a season folder, the request images). Whatever is left is
written to payload["missingImages"] and audits/atom_shop_missing_images.json.
"""
from __future__ import annotations

import json
import os
import re
import sys
from datetime import date, datetime
from urllib.parse import quote, unquote

import plan_sources
import tsv_repair
import tsv_source

_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
_LIVE_TSV = os.path.join(_ROOT, "tsv")
_UP = "/wp-content/uploads/"
TAG = "[atom-shop-obtain]"

# The plan checklists' rows, in their order, plus the three rows account unlocks
# need (same extras as the titles checklists).
ROWS = list(plan_sources.LEDGER_ROWS)
ROWS.insert(ROWS.index("Scoreboard") + 1, "Mini Season")
ROWS += ["Unlocked by Default", "Other"]

TICKETS_FROM_SEASON = 16      # Duel with the Devil swapped rank-up claims for tickets

KIND = {
    "items": "item", "ltb": "bundle", "emotes": "emote", "tents": "survival tent",
    "player-icons": "player icon", "wallpaper": "wallpaper",
    "photo-mode-frames": "photo mode frame", "photo-mode-poses": "photo mode pose",
}

_RE_SEASON = re.compile(r"(?:^|_)SCORE_S0*(\d+)_", re.I)
_RE_MINI = re.compile(r"SCORE_MiniSeason_(?:\d{4}_)?([A-Za-z0-9]+)_", re.I)
_RE_DE = re.compile(r"(?:^|_)DE(20\d\d)_([A-Za-z0-9]+)_")
_RE_INCLUDED = re.compile(r"\b(?:originally\s+)?included with (?:the )?(.+?)\.", re.I)
_RE_DEAD = re.compile(r"^(?:zzz|cut_|donotuse|del_)", re.I)
_RE_F1 = re.compile(r"(?:^|_)F1_", re.I)


def _fid(v):
    m = re.search(r"\b([0-9A-Fa-f]{8})\b", str(v or ""))
    return m.group(1).upper() if m else ""


def _nice_date(iso):
    try:
        d = datetime.strptime(str(iso or ""), "%Y-%m-%d")
        return f"{d.day} {d.strftime('%B %Y')}"
    except ValueError:
        return ""


def _dmy(s):
    try:
        return datetime.strptime((s or "").strip(), "%d/%m/%Y").date()
    except ValueError:
        return None


def _long(d):
    return f"{d.day} {d.strftime('%B %Y')}"


def _words(tok):
    parts = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", (tok or "").replace("_", " ")).split()
    if len(parts) > 1 and len(parts[-1]) == 1:          # "BoS" stays "BoS"
        parts = parts[:-2] + ["".join(parts[-2:])]
    return " ".join(parts)


def _json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


# ------------------------------------------------------------------ context
class Context:
    def __init__(self, channel="live", dist_dir=None, shop=None):
        self.channel = channel
        self.dist = dist_dir or os.path.join(_ROOT, "dist")
        new = lambda p: tsv_source.newest(p, channel=channel, required=False)
        rd = lambda p: tsv_repair.read_dicts(p) if p else []

        self.entm, self.entm_by_edid = {}, {}
        for r in rd(new("ENTM_Export_*.tsv")):
            self.entm[_fid(r.get("FormID"))] = r
            self.entm_by_edid[(r.get("EDID") or "").strip()] = r

        self.seasons = {}
        for r in rd(os.path.join(_LIVE_TSV, "fallout76_seasons.tsv")):
            try:
                self.seasons[int(r.get("SeasonNumber") or 0)] = r
            except ValueError:
                pass

        self.chal = {}
        try:
            import chal_names
            for r in rd(new("CHAL_Export_*.tsv")):
                e = (r.get("EDID") or "").strip()
                if e:
                    self.chal[e.upper()] = chal_names.display(r.get("FULL"), r.get("TNAM"))
        except Exception as ex:
            print(f"{TAG} [WARN] challenge names: {ex}", file=sys.stderr)

        shop = shop or _json(os.path.join(self.dist, "atom_shop.json"))
        self.request, self.bundles, self.ltb = set(), {}, {}
        for it in shop.get("items") or []:
            if it.get("isBundle"):
                for b in it.get("bundleItems") or []:
                    if _fid(b.get("formId")):
                        self.bundles.setdefault(_fid(b["formId"]), []).append(it.get("name") or "")
            if _fid(it.get("formId")):
                self.request.add(_fid(it["formId"]))
        for b in shop.get("ltb") or []:
            for i in b.get("items") or []:
                if _fid(i.get("formId")):
                    self.ltb.setdefault(_fid(i["formId"]), []).append(b)

        self.pets = {}
        for s in _json(os.path.join(self.dist, "world_pet_rewards.json")).get("species") or []:
            for i in s.get("items") or []:
                for rec in i.get("records") or []:
                    if "ENTM" in (rec.get("label") or ""):
                        self.pets[_fid(rec.get("formid"))] = (s.get("name") or "", i.get("level"))

        self._plans = None
        self._guides = None

    # gold bullion / Minerva plans are only read when an item needs them
    def plan(self, name):
        if self._plans is None:
            self._plans = {}
            for p in _json(os.path.join(self.dist, "plan_master.json")).get("items") or []:
                if not p.get("cut"):
                    self._plans.setdefault(_norm(re.sub(r"^\s*(?:plan|recipe)\s*:", "", p.get("name") or "", flags=re.I)), p)
        return self._plans.get(_norm(name))

    def quest_guide(self, name):
        if self._guides is None:
            import plan_quest_guides
            d = os.path.join(_LIVE_TSV, "pts") if self.channel == "pts" else _LIVE_TSV
            self._guides = plan_quest_guides.Guides(d)
        fids = getattr(self._guides, "by_name", {}).get((name or "").lower(), set())
        return self._guides.guide(next(iter(fids))) if len(fids) == 1 else None


def _norm(s):
    return re.sub(r"[^a-z0-9]+", "", (s or "").lower().replace("armour", "armor"))


# ------------------------------------------------------------------ entries
def _entry(row, name, lines=(), drop="N/A", **kw):
    e = {"row": row, "name": name, "lines": [x for x in lines if x], "drop": drop}
    e.update({k: v for k, v in kw.items() if v})
    return e


def season_entry(ctx, num, premium=False, f1=False):
    s = ctx.seasons.get(num) or {}
    nm = (s.get("SeasonName") or "").strip()
    lines = ["Bought with tickets" if num >= TICKETS_FROM_SEASON else "Claimed by ranking up the Scoreboard"]
    if f1:
        lines.append("Fallout 1st members only")
    elif premium and num >= TICKETS_FROM_SEASON:      # no paid pass before Season 16
        lines.append("Needs the paid Season Pass (included with Fallout 1st)")
    a, b = _dmy(s.get("StartDate")), _dmy(s.get("EndDate"))
    if a and b:
        lines.append(f"Season dates: {_long(a)} to {_long(b)}")
    elif a:
        lines.append(f"Season started: {_long(a)}")
    return _entry("Scoreboard", f"{nm} (Season {num} Scoreboard)" if nm else f"Season {num} Scoreboard", lines)


def event_entry(year, tok, chal_name):
    ev = _words(tok)
    if not re.search(r"\b(event|anniversary|halloween)$", ev, re.I):
        ev += " Event"
    return _entry("Events & Activities", f"{year} {ev}",
                  [f"Complete the challenge: {chal_name}" if chal_name else "Reward for an event challenge",
                   "Only while that event was running"])


def shop_entries(ctx, fid, edid, requestable_page=False):
    """Atom Shop + Limited Time Bundle rows from what dist/atom_shop.json knows."""
    out = []
    for b in ctx.ltb.get(fid, []):
        when = _nice_date(b.get("released"))
        out.append(_entry("Limited Time Bundle", b.get("name") or "",
                          ["Bought with real money: " + ", ".join(b.get("platforms") or []) if b.get("platforms") else "",
                           f"Released: {when}" if when else ""],
                          link={"text": "See what is in it", "href": "/df/atom-shop/limited-time-bundles/"}))
    bundles = sorted(set(ctx.bundles.get(fid, [])))
    if fid in ctx.request or requestable_page:
        out.append(_entry("Atom Shop", "Request it from Bethesda Customer Service", ["Paid for in Atoms"],
                          link={"text": "How to request items", "href": "/df/atom-shop/how-to-request-items/"}))
    for n in bundles:
        out.append(_entry("Atom Shop", f"Bundle: {n}",
                          [] if fid in ctx.request else ["Request the bundle from Bethesda Customer Service"],
                          link={"text": "How to request items", "href": "/df/atom-shop/how-to-request-items/"}))
    return out


def plan_entries(ctx, r):
    """An old Scoreboard item sold later as a gold bullion plan: the vendor list
    checks the entitlement, so the ENTM is referenced by that list."""
    if not re.search(r"(?:GoldVendor|Minerva)\w*:LVLI", r.get("ReferencedBy") or ""):
        return []
    p = ctx.plan(r.get("FULL"))
    if not p:
        return []
    out = []
    for row in p.get("obtain_ledger") or []:
        if row.get("label") not in ROWS:
            continue
        for i in row.get("routes") or []:
            rt = (p.get("obtain_routes") or [])[i]
            v = rt.get("vendor_detail") or {}
            rate = rt.get("rate")
            out.append(_entry(row["label"], p.get("name") or "",
                              v.get("lines") or [f"Source: {rt.get('route')}"],
                              drop="N/A" if v else (f"{float(rate) * 100:.4f}%" if rate is not None else "N/A"),
                              conditions=rt.get("conditions")))
    return out


def reference_entries(ctx, r):
    """Challenge rewards, read from the record's own GMRW / CHAL references."""
    out = []
    for ref in (r.get("ReferencedBy") or "").split("|"):
        p = ref.split(":")
        if len(p) < 3 or p[-1] not in ("GMRW", "CHAL"):
            continue
        ch = re.sub(r"^ChallengeReward_", "", p[1])
        if p[-1] == "GMRW" and not p[1].startswith("ChallengeReward_"):
            continue
        if _RE_DEAD.match(ch) or "Babylon" in ch or "_Vaults" in ch:
            continue                       # handled as removed content
        name = ctx.chal.get(ch.upper(), "")
        m = _RE_DE.search(ch)
        if m:
            out.append(event_entry(m.group(1), m.group(2), name))
        elif name:
            out.append(_entry("Challenges", name, ["Reward for completing this challenge"]))
    return out


# howToObtain methods that mean "nobody can get this any more"
_GONE = {"legacy", "legacy-nw", "nuclear-winter", "vault-raid", "unreleased", "alt-art", "cut"}


def build_obtain(ctx, it, page):
    kind = KIND.get(page, "item")
    how = it.get("howToObtain") if isinstance(it.get("howToObtain"), dict) else {}
    method = how.get("method") or ""
    fid = _fid(it.get("formId"))
    r = ctx.entm.get(fid) or ctx.entm_by_edid.get(it.get("rent") or "") or {}
    ent = _fid(r.get("FormID"))
    edid = (r.get("EDID") or it.get("rent") or it.get("edid") or "").strip()
    flags = (r.get("XALG_Flags") or "").lower()
    f1 = bool(_RE_F1.search(edid)) or "fallout 1st" in flags
    premium = "premium" in flags or bool(how.get("premium"))
    entries, default = [], False
    acct = f"This {kind} unlocks on your account, so it can't be traded."

    if method in _GONE:
        entries = shop_entries(ctx, ent, edid) if ent else []
        if not entries:
            return {"lead": how.get("text") or f"This {kind} can't be obtained.", "entries": []}

    # Vault raid and Nuclear Winter records whose page has no howToObtain of its own
    if edid.startswith("Vaults_") and not method:
        return {"lead": f"This {kind} was a Vault 94 raid reward. The raid was removed from the game in 2020, "
                        "so it can't be earned any more.", "entries": []}

    if page == "ltb":
        when = _nice_date(it.get("released"))
        plats = it.get("platforms") or []
        ents = [_entry("Limited Time Bundle", f"{pl} store", ["Bought with real money"]
                       + ([f"Released: {when}"] if when else [])) for pl in plats]
        want = _norm(it.get("name"))
        return {"lead": "This is a real-money bundle. The items in it unlock on your account, so they can't be traded.",
                "entries": ents + ([_entry("Atom Shop", "Request it from Bethesda Customer Service", ["Paid for in Atoms"],
                                           link={"text": "How to request items", "href": "/df/atom-shop/how-to-request-items/"})]
                                   if want in ctx_request_names(ctx) else [])}

    if method == "location":
        entries.append(_entry("Other", how["text"].rstrip("."), ["Unlocks the first time you find it"]))
    elif method == "pickup":
        entries.append(_entry("Other", how["text"].rstrip("."), ["Unlocks the first time you pick one up"]))
    elif method == "quest":
        for q in how["text"].rstrip(".").replace("Complete the quest: ", "").split(" / "):
            entries.append(_entry("Quests", q, ["Reward for finishing the quest"], guide=ctx.quest_guide(q)))
    elif method in ("default", "starter") or (page == "emotes" and not it.get("rent") and not it.get("petEmote")):
        default = True
    elif it.get("petEmote") and not it.get("rent"):
        pet = (it.get("name") or "").split(":")[0].strip()
        entries.append(_entry("Other", f"Comes with any {pet} C.A.M.P. pet", ["No separate unlock"],
                              link={"text": "See the C.A.M.P. pets", "href": "/df/camp/pets/"}))
    elif ent in ctx.pets:
        pet, lvl = ctx.pets[ent]
        entries.append(_entry("Challenges", f"Level up your {pet} to Level {lvl}", ["World Pets leveling reward"]))
    elif method == "world-pets":              # dist/world_pet_rewards.json not built yet
        entries.append(_entry("Challenges", how.get("text", "").rstrip("."), ["World Pets leveling reward"]))
    elif edid.startswith("ATX_TP_") or method == "twitch-prime":
        entries.append(_entry("Other", "Twitch / Prime Gaming promotion", ["That promotion has ended"]))
        entries += shop_entries(ctx, ent, edid, requestable_page=(page == "items"))
    elif method == "community":
        entries.append(_entry("Other", "Bethesda community event or promotion", []))
    elif edid and not entries:
        shop = shop_entries(ctx, ent, edid, requestable_page=(page == "items"))
        m = _RE_SEASON.search(edid)
        mm = _RE_MINI.search(edid)
        inc = _RE_INCLUDED.search(r.get("DESC") or "")
        if m:
            entries.append(season_entry(ctx, int(m.group(1)), premium, f1))
        elif mm:
            entries.append(_entry("Mini Season", _words(mm.group(1)),
                                  ["Bought with tickets", "Needs the paid Mini-Season Pass" if premium else ""]))
        entries += plan_entries(ctx, r)
        entries += reference_entries(ctx, r)
        entries += shop
        if inc and "Upgrade" in edid:
            entries.append(_entry("Other", inc.group(1).strip(), ["Bonus for buying that edition"]))
        if f1 and not m:
            entries.append(_entry("Atom Shop", "Free for Fallout 1st members", ["Claim it from the Atom Shop"]))
        elif page != "items" and not (m or mm or inc) and ent not in ctx.ltb and not reference_entries(ctx, r) \
                and (edid.startswith("ATX_") or method == "atom-shop"):
            entries.append(_entry("Atom Shop", "Bought with Atoms when it is in the shop", []))
    elif page == "items":
        entries += shop_entries(ctx, fid, edid, requestable_page=True)
    # merged rows (one icon sold two ways) carry their other record here
    for o in it.get("alsoObtain") or []:
        sub = build_obtain(ctx, {"formId": o.get("formId"), "edid": o.get("edid"), "name": it.get("name")}, page)
        entries += [e for e in sub["entries"] if e not in entries]

    if default:
        return {"lead": f"Every player has this {kind} from the start.", "entries": [], "default": True}
    if not entries:
        return {"lead": f"The game files don't say how this {kind} is handed out.", "entries": [], "unknown": True}
    order = {n: i for i, n in enumerate(ROWS)}
    entries.sort(key=lambda e: order[e["row"]])
    return {"lead": acct + (" It comes from the source below." if len(entries) == 1 else " It comes from the sources below."),
            "entries": entries}


def ctx_request_names(ctx):
    if not hasattr(ctx, "_req_names"):
        ctx._req_names = {_norm(i.get("name")) for i in
                          (_json(os.path.join(ctx.dist, "atom_shop.json")).get("items") or [])}
    return ctx._req_names


# ------------------------------------------------------------------ pictures
_SRV = {}


def _stem(p):
    s = os.path.basename(unquote(p or "")).lower()
    return re.sub(r"_l$", "", re.sub(r"\.(?:avif|webp|png|jpe?g)$", "", s))


def _server():
    if _SRV:
        return _SRV
    paths, by = set(), {}
    try:
        with open(os.path.join(_ROOT, "data", "server_listing.tsv"), encoding="utf-8") as f:
            for line in f:
                if line.startswith("#") or "\t" not in line:
                    continue
                p = line.split("\t", 1)[0]
                if p.lower().endswith(".avif"):
                    paths.add(p)
                    by.setdefault(_stem(p), []).append(p)
    except OSError:
        pass
    _SRV.update(paths=paths, by=by)
    return _SRV


def fix_images(items, page, label=None):
    """Swap in the uploaded copy of each picture; return what is still missing."""
    srv = _server()
    if not srv["paths"]:
        return []
    missing, moved = [], 0
    for it in items:
        u = unquote(str(it.get("imageUrl") or ""))
        u = re.sub(r"^https?://[^/]+", "", u)
        if u.startswith(_UP):
            rel = u[len(_UP):]
            if rel in srv["paths"]:
                continue
            hits = srv["by"].get(_stem(rel)) or []
            here = [h for h in hits if os.path.dirname(h) == os.path.dirname(rel)]
            pick = (here or sorted(hits, key=lambda h: ("gallery" in h, h)))[:1]
            if pick:
                new = _UP + quote(pick[0], safe="/")
                if it.get("images"):
                    it["images"] = [new if x == it["imageUrl"] else x for x in it["images"]]
                it["imageUrl"] = new
                moved += 1
                continue
        if it.get("isBundle") and not u:
            continue                                    # bundle covers are drawn from their items
        missing.append({"page": page, "name": (label(it) if label else it.get("name")) or "",
                        "file": u, "edid": it.get("edid") or "", "formId": it.get("formId") or ""})
    if moved or missing:
        print(f"{TAG} {page}: {moved} picture(s) pointed at the uploaded copy, {len(missing)} not on the server")
    return missing


def write_audit(page, missing, channel="live"):
    if channel != "live":
        return
    path = os.path.join(_ROOT, "audits", "atom_shop_missing_images.json")
    d = _json(path) or {"pages": {}}
    d.setdefault("pages", {})[page] = missing
    d["total"] = sum(len(v) for v in d["pages"].values())
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(d, f, indent=1, ensure_ascii=False, sort_keys=True)
        f.write("\n")


# ------------------------------------------------------------------ entry point
_CTX = {}


def context(channel="live", shop=None):
    if shop is not None:
        return Context(channel, shop=shop)
    if channel not in _CTX:
        _CTX[channel] = Context(channel)
    return _CTX[channel]


def enrich(items, page, channel="live", shop=None, images=True):
    """Stamp item["obtain"] on every item. Returns the payload keys to add."""
    ctx = context(channel, shop)
    for it in items:
        it["obtain"] = build_obtain(ctx, it, page)
    un = [i.get("name") for i in items if i["obtain"].get("unknown")]
    print(f"{TAG} {page}: {len(items)} tables, {len(un)} with no route in the files" + (f": {', '.join(un)}" if un else ""))
    out = {"obtainRows": ROWS}
    if images:
        out["missingImages"] = fix_images(items, page)
        write_audit(page, out["missingImages"], channel)
    return out
