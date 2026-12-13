#!/usr/bin/env python3
r"""
build_letters_numbers_json.py — /df/plan-checklists/letters-and-numbers/
Kat 13 Dec 2026: "Letters & Numbers Plan Checklists", a combo of the Atom Shop
letter sets and the in-game letter plans, one row per set, A to Z.

WHERE THE DATA COMES FROM (generative)
--------------------------------------
* ENTM export — every entitlement whose EDID is a letter set (…_Letters_…,
  …_LetterKit_…) or whose description says it has "a unique, placeable item for
  each letter of the alphabet". A new set shows up on the next TSV drop.
    ATX_…   -> Atom Shop (Limited Time Bundle when atom_shop.json -> ltb lists it)
    SCORE_… -> Scoreboard (season, rank / ticket cost from tsv/season_rewards.tsv)
    zzz_ / ZZZ… -> cut: still in the files, never given out
* plan_master.json — the in-game letter plans, copied row for row (their routes,
  ledger and Technical already come from the plan pipeline). Picked by name.

IMAGES — only files the server already has (data/server_listing.tsv):
  atom_shop.json imageUrl -> /season_images/season-N/<texture>.avif
  -> /guide-images/plan-checklist/letters-and-numbers/<texture or slug>.avif
Anything else renders the page's "Image not yet uploaded" slot; the build log lists them.

    python3 src/build_letters_numbers_json.py          -> dist/letters_numbers.json
    python3 src/build_letters_numbers_json.py --pts    -> dist/pts/letters_numbers.json
"""
from __future__ import annotations

import csv
import json
import os
import re
import sys
from datetime import datetime, timezone

SCHEMA = 2
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import tsv_source  # noqa: E402

PTS = "--pts" in sys.argv
CHANNEL = "pts" if PTS else "live"
DIST_DIR = os.path.join(REPO, "dist", "pts") if PTS else os.path.join(REPO, "dist")
OUT = os.path.join(DIST_DIR, "letters_numbers.json")
SEASONS_TSV = os.path.join(REPO, "tsv", "season_rewards.tsv")
LISTING = os.path.join(REPO, "data", "server_listing.tsv")
PAGE_DIR = "/wp-content/uploads/guide-images/plan-checklist/letters-and-numbers/"
csv.field_size_limit(10 ** 9)

SET_EDID = re.compile(r"_(Letters|LetterKit)_", re.I)
SET_DESC = re.compile(r"item for each letter of the alphabet", re.I)
NOT_SETS = re.compile(r"Letterman|Letterbox", re.I)
CUT = re.compile(r"^(zzz|CUT_|DEL_)", re.I)
# In-game letter plans (plan_master names). A plan is on the page when its name
# matches; new ones need adding here.
PLAN_NAME = re.compile(r"^Plan: (Signs and Letters|Small Letters Set|Greek Letters Set|Letter Labels)$")
# Hand-made full-set pictures for plans (plan id -> file in PAGE_DIR).
# Greek / Small: every letter model rendered from the game files
# (src/render_game_model.py) and laid out on one sheet, 13 Dec 2026.
PLAN_IMAGES = {"Plan: Signs and Letters": "signs-and-letters-set.avif",
               "Plan: Greek Letters Set": "greek-letters-set.avif",
               "Plan: Small Letters Set": "small-letters-set.avif"}

# Full-set gallery (13 Dec 2026): every letter / number / symbol model of a set,
# rendered from the game files (src/render_game_model.py) and laid out on sheets
# named <key>-<part>.avif in PAGE_DIR. Only sheets the server has are listed.
SET_KEY = {
    "ATX_ENTM_CAMP_Lights_Letters_Bulb": "bulb",
    "ATX_ENTM_CAMP_WallDeco_Letters_Giant": "giant",
    "ATX_ENTM_CAMP_WallDeco_Letters_RadioStationLetters": "radiostation",
    "ATX_ENTM_CAMP_WallDeco_Letters_SuperDuperMart": "superdupermart",
    "ATX_ENTM_CAMP_WallDeco_Letters_Backlit": "backlit",
    "ATX_ENTM_CAMP_WallDeco_Letters_Billboard": "billboard",
    "ATX_ENTM_CAMP_WallDeco_Letters_Chalk": "chalk",
    "ATX_ENTM_CAMP_WallDeco_Letters_Diner": "diner",
    "ATX_ENTM_CAMP_WallDeco_Letters_FarmersMarketLetterKit": "farmersmarket",
    "ATX_ENTM_CAMP_WallDeco_Letters_WavyWillards": "wavywillards",
    "SCORE_S13_ENTM_CAMP_WallDeco_Letters_Marquee": "marquee",
    "SCORE_S21_ENTM_CAMP_WallDecor_LetterKit_BloodLetters": "blood",
    "SCORE_S21_ENTM_CAMP_WallDecor_LetterKit_GooLetters": "goo",
}
SHEETS = [("letters", "Letters"), ("lowercase", "Lowercase"), ("numbers", "Numbers"),
          ("symbols", "Punctuation & Symbols")]


def full_set(edid):
    key = SET_KEY.get(edid)
    if not key:
        return []
    out = []
    for part, caption in SHEETS:
        url = PAGE_DIR + "%s-%s.avif" % (key, part)
        if is_hosted(url):
            out.append({"url": url, "caption": caption})
    return out


_HOSTED = None


def hosted():
    global _HOSTED
    if _HOSTED is None:
        _HOSTED = set()
        try:
            with open(LISTING, encoding="utf-8") as fh:
                for line in fh:
                    if not line.startswith("#"):
                        rel = line.split("\t", 1)[0].strip().lstrip("/")
                        if rel:
                            _HOSTED.add("/wp-content/uploads/" + rel)
        except OSError:
            pass
    return _HOSTED


def is_hosted(url):
    if not url:
        return False
    h = hosted()
    return url in h or url.lower() in {x.lower() for x in h}


def clean_desc(s):
    return re.sub(r"\s*-\s*C\.A\.M\.P\. ITEMS APPEAR.*$", "", s or "", flags=re.I).strip()


def season_names():
    out = {}
    p = os.path.join(REPO, "tsv", "fallout76_seasons.tsv")
    if os.path.exists(p):
        with open(p, encoding="utf-8", errors="replace", newline="") as fh:
            for r in csv.DictReader(fh, delimiter="\t"):
                k = {a.lower(): v for a, v in r.items() if a}
                num = next((k[x] for x in ("season", "seasonnumber", "number", "season_number") if k.get(x)), "")
                nm = next((k[x] for x in ("name", "theme", "seasonname", "title") if k.get(x)), "")
                if str(num).strip().isdigit() and nm:
                    out[int(num)] = nm.strip()
    return out


def season_rewards():
    out = {}
    with open(SEASONS_TSV, encoding="utf-8", errors="replace", newline="") as fh:
        for r in csv.DictReader(fh, delimiter="\t"):
            e = (r.get("storefrontEntitlement") or "").strip().lower()
            if e and e not in out:
                out[e] = r
    return out


def atom_shop():
    p = os.path.join(DIST_DIR, "atom_shop.json")
    if not os.path.exists(p):
        p = os.path.join(REPO, "dist", "atom_shop.json")
    img, ltb = {}, {}
    if not os.path.exists(p):
        print("  atom_shop.json not built yet - no Atom Shop pictures or bundle names this run")
        return img, ltb
    with open(p, encoding="utf-8") as fh:
        d = json.load(fh)
    for it in d.get("items") or []:
        if it.get("edid") and it.get("imageUrl"):
            img[it["edid"].lower()] = it["imageUrl"]
    for b in d.get("ltb") or []:
        for it in b.get("items") or []:
            if it.get("edid"):
                ltb[it["edid"].lower()] = b.get("name") or ""
    return img, ltb


def entm_sets():
    path = tsv_source.newest("ENTM_Export_*.tsv", channel=CHANNEL)
    rows = []
    with open(path, encoding="latin1", errors="replace", newline="") as fh:
        for r in csv.DictReader(fh, delimiter="\t"):
            e = (r.get("EDID") or "").strip()
            if NOT_SETS.search(e):
                continue
            if SET_EDID.search(e) or SET_DESC.search(r.get("DESC") or ""):
                rows.append(r)
    return path, rows


def build():
    entm_path, sets = entm_sets()
    rewards, names = season_rewards(), season_names()
    shop_img, ltb = atom_shop()
    items, no_img = [], []

    for r in sets:
        edid = r["EDID"].strip()
        full = (r.get("FULL") or edid).strip()
        cut = bool(CUT.search(edid))
        base = CUT.sub("", edid).lstrip("_")
        stem = os.path.splitext(os.path.basename((r.get("ETDI") or "").replace("\\", "/")))[0].lower()
        stem = re.sub(r"_l$", "", stem)
        m = re.match(r"^SCORE_S(\d+)_", base, re.I)
        season = int(m.group(1)) if m else None
        rw = rewards.get(edid.lower()) or {}

        if cut:
            label, line = None, ("Cut content. This set is still in the game files but nothing gives it out "
                                 "— it cannot be obtained in game.")
        elif season:
            theme = names.get(season, "")
            board = (re.sub(r"^the ", "", theme, flags=re.I) + " Scoreboard (Season %d)" % season) if theme \
                else "Season %d Scoreboard" % season
            rank = (rw.get("rank") or "").strip()
            if not rank:
                mm = re.search(r"_R(\d+)_", rw.get("id") or "")
                rank = mm.group(1) if mm else ""
            cost = (rw.get("cost") or "").strip()
            if season <= 15:
                line = "Claim from the %s" % board + (", rank %s." % rank if rank else ".")
            else:
                line = "Purchase with tickets from the %s" % board + (
                    ", %s tickets." % cost if cost and cost != "0" else ".")
            label = "Scoreboard"
        elif edid.lower() in ltb:
            label, line = "Limited Time Bundle", "Part of the %s." % ltb[edid.lower()]
        else:
            label, line = "Atom Shop", "Atom Shop"

        img = ""
        for cand in [shop_img.get(edid.lower(), ""),
                     ("/wp-content/uploads/season_images/season-%d/%s.avif" % (season, stem)) if season and stem else "",
                     (rw.get("imageUrl") or "").strip(),
                     ("/wp-content/uploads/season_images/season-%d/%s" % (season, os.path.basename((rw.get("imageUrl") or "").strip())))
                     if season and rw.get("imageUrl") else "",
                     (PAGE_DIR + stem + ".avif") if stem else ""]:
            if cand and is_hosted(cand):
                img = cand
                break
        if not img:
            no_img.append(full)
        src = label or "Cut"
        items.append({
            "kind": "plan", "brand": "df", "type": "letters-and-numbers",
            "id": "LETTERS_" + edid,
            "name": full,
            "display_name": full,
            "has_image_box": True,
            "image_dir": "letters-and-numbers",
            "obtain": line if cut else "A C.A.M.P. letter set from the %s." % ("Scoreboard" if season else "Atom Shop"),
            "category_label": "Letter Set — " + ("Scoreboard reward" if season else "Atom Shop"),
            "obtain_routes": [],
            "obtain_unlocks": [] if cut else [line],
            "obtain_ledger": [] if cut else [{"label": label, "unlocks": [0], "drop": "N/A"}],
            "plan_item": None, "cobj": None, "cnam": None,
            "tradeable": False,
            "stops_dropping": None, "effects": None,
            "cut": cut, "cut_reason": "Never released" if cut else None,
            "images": [img] if img else [],
            "image_source": "hosted" if img else "",
            "full_set": full_set(edid),
            "desc": clean_desc(r.get("DESC")),
            "description": clean_desc(r.get("DESC")),
            "source": src,
            "source_tag": label or "",
            "season": season or 0,
            "entitlement": edid,
            "formid": (r.get("FormID") or "").strip(),
            "texture": (r.get("ETDI") or "").strip(),
        })

    # in-game plans, straight from plan_master
    pm = os.path.join(DIST_DIR, "plan_master.json")
    if not os.path.exists(pm):
        pm = os.path.join(REPO, "dist", "plan_master.json")
    with open(pm, encoding="utf-8") as fh:
        master = json.load(fh)
    plans = 0
    for row in master.get("items") or []:
        if not PLAN_NAME.match(row.get("name") or ""):
            continue
        row = dict(row)
        row["type"] = "letters-and-numbers"
        f = PLAN_IMAGES.get(row["name"])
        if f and is_hosted(PAGE_DIR + f):
            row["images"] = [PAGE_DIR + f] + [i for i in (row.get("images") or []) if i != PAGE_DIR + f]
        if not row.get("images"):
            no_img.append(row["name"])
        items.append(row)
        plans += 1
    if plans == 0:
        raise SystemExit("no in-game letter plans found in plan_master - not writing a half page")

    # Cut sets / plans are left off, like every other plan page (the renderer
    # drops cut rows on plan_master pages too); the log still names them.
    cut = [i["name"] for i in items if i.get("cut")]
    if cut:
        print("  cut (left off the page): " + ", ".join(cut))
    items = [i for i in items if not i.get("cut")]
    items.sort(key=lambda i: re.sub(r"^Plan:\s*", "", i["name"]).lower())
    doc = {
        "schemaVersion": SCHEMA,
        "generated": datetime.now(timezone.utc).isoformat(),
        "isPts": PTS,
        "title": "Letters & Numbers Plan Checklists",
        "h1": "Plan Checklists - Letters & Numbers",
        "sub": "Track which letter and number sets you have, from the Atom Shop, the Scoreboard and in-game plans.",
        "noun": {"one": "letter set", "many": "letter sets"},
        "keep_order": False,
        "note": ["Atom Shop, Scoreboard and in-game sets.",
                 "Each row is a whole set: the letters, plus numbers and punctuation where the set has them."],
        "source_files": [os.path.basename(entm_path), os.path.basename(SEASONS_TSV), "atom_shop.json",
                         os.path.basename(pm)],
        "count": len(items),
        "groups": [{"key": "all", "label": "", "items": items}],
    }
    os.makedirs(DIST_DIR, exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=2)
    print(f"[letters-numbers] wrote {OUT} — {len(items)} sets ({plans} in-game plans, "
          f"{sum(1 for i in items if i.get('cut'))} cut)")
    if no_img:
        print("  no image yet: " + ", ".join(no_img))


if __name__ == "__main__":
    build()
