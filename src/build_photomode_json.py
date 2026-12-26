#!/usr/bin/env python3
r"""
build_photomode_json.py
-----------------------
Builds the data feeds for the two DF Atom Shop checklists:

    /df/atom-shop/photo-mode-frames/  ->  dist/photomode_frames.json
    /df/atom-shop/photo-mode-poses/   ->  dist/photomode_poses.json

(rendered by df-bnb-atom-shop.js, same v2 checklist look as Wallpaper / Emotes)

Two modes:
  (default / live)  reads tsv/      -> dist/
  --pts             reads tsv/pts/  -> dist/pts/
  (the PTS workflow normalises the PTS pull into tsv/ and relocates dist/ ->
   dist/pts/, so it runs this with no flag, the same as Wallpaper.)

GENERATIVE: there is no hand-kept list. Two sources:

1. ENTM, using Bethesda's own store filter keywords:
     ATX_Entitlement_Filter_Store_Photomode_Frames  -> frames
     ATX_Entitlement_Filter_Store_Photomode_Poses   -> poses
   Atom Shop, Scoreboard, mini-season, Vault, Twitch Prime ... whatever the route.
   Obtain routes are worked out by build_wallpapers_json.resolve_obtain (one rule set
   for every ENTM checklist). Cut EDIDs (zzz / CUT_ / REUSE ...) are dropped.

2. In-game unlocks, found by learn_unlocks.py: frames and poses the game teaches by
   script when you discover a location, finish a quest or pick up an item (e.g.
   the Charleston frames, the Brotherhood of Steel frames, the Salute pose). These
   have no ENTM, so the name comes from the PMFT / IDLE EDID (or the matched place
   for location frames) and the route text from learn_unlocks.

IMAGES
======
    ENTM rows:  ETDI texture, lowercased, _l dropped, .avif
                guide-images/atom-shop/photo-mode-frames/  |  .../photo-mode-poses/
    In-game:    the PMFT / IDLE EDID lowercased + .avif in the same folder.

USAGE
=====
    python src/build_photomode_json.py
    python src/build_photomode_json.py --pts
"""

from __future__ import annotations

import json
import os
import re
import sys
from datetime import datetime, timezone, timedelta

import atom_shop_obtain
import tsv_repair
import tsv_source
import learn_unlocks
import build_wallpapers_json as wp      # resolve_obtain / season + challenge names

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PTS = "--pts" in sys.argv
CHANNEL = "pts" if PTS else "live"
LIVE_TSV_DIR = os.path.join(SCRIPT_DIR, "..", "tsv")
TSV_DIR = os.path.join(LIVE_TSV_DIR, "pts") if PTS else LIVE_TSV_DIR
DIST_DIR = os.path.join(SCRIPT_DIR, "..", "dist", "pts" if PTS else "")
TAG = "[photomode]"

KINDS = {
    "frames": {
        "filter": "ATX_Entitlement_Filter_Store_Photomode_Frames",
        "out": "photomode_frames.json",
        "image_base": "/wp-content/uploads/guide-images/atom-shop/photo-mode-frames/",
        "learned_types": ("PMFT",),
        "word": "Frame",
    },
    "poses": {
        "filter": "ATX_Entitlement_Filter_Store_Photomode_Poses",
        "out": "photomode_poses.json",
        "image_base": "/wp-content/uploads/guide-images/atom-shop/photo-mode-poses/",
        "learned_types": ("IDLE",),
        "word": "Pose",
    },
}

_FIRST_SEEN_FILENAME = "photomode_first_seen.json"
_NEW_CUTOFF_DAYS = 31
_RE_RARITY = re.compile(r"ATX_ItemRarity_([A-Za-z]+)")
_DESC_TAIL = re.compile(r"\s*-\s*UNLOCKS A PHOTOMODE.*$", re.IGNORECASE)

# Readable names for in-game frame / pose tokens the EDID spells oddly.
_TOKEN_NAMES = {"BoS": "Brotherhood of Steel", "SnapMatic": "Snap-Matic", "MoM": "Mistress of Mystery",
                "MistressOfMystery": "Mistress of Mystery", "Nuke": "Nuke", "VTU": "Vault-Tec University"}


def is_cut(edid: str, full: str = "") -> bool:
    """Site cut rule (zzz / CUT_ / REUSE ...) plus dev-only test records."""
    return wp.is_cut(edid) or edid.startswith("DevUtility_") or bool(re.match(r"DEV ONLY", full or "", re.I))


_RE_NW_RANK = re.compile(r"Babylon_Challenge_Account_OverseerRank0*(\d+)", re.I)


def special_obtain(r: dict, edid: str):
    """Routes resolve_obtain can't name, read from the record's own references.
    Nuclear Winter (EDID prefix Babylon_) and the Vault 94 raids (Vaults_) were
    both removed from the game, so their rewards can't be earned any more."""
    ref = r.get("ReferencedBy") or ""
    if edid.startswith("Babylon_"):
        m = _RE_NW_RANK.search(ref)
        text = (f"Reached Overseer Rank {int(m.group(1))} in Nuclear Winter." if m
                else "Rewarded in Nuclear Winter.")
        return wp.route("nuclear-winter", "Nuclear Winter",
                        text + " Nuclear Winter was shut down on 8 September 2021. Bethesda moved some "
                        "Nuclear Winter cosmetics to public event rewards, but nothing in the current "
                        "game files awards this one.")
    if edid.startswith("Vaults_") and "Vault94" in ref:
        return wp.route("vault-raid", "Vault 94 Raid",
                        "Rewarded by a Vault 94 raid challenge. Vault 94 was shut down with the "
                        "Wastelanders update (April 2020), and nothing in the current game files awards it.")
    if edid.startswith("Vaults_") and "ChallengeReward" not in ref:
        return wp.route("unreleased", "Unreleased",
                        "Nothing in the game files awards this. It was made but never handed out.")
    return None


def clean_desc(desc: str) -> str:
    return _DESC_TAIL.sub("", " ".join((desc or "").split())).strip(" -").strip()


def display_name(full: str, edid: str, word: str) -> str:
    name = (full or "").strip() or wp.prettify(edid.split("Photomode_")[-1])
    name = re.sub(r"\s+Photo\s*mode(\s+(Frame|Pose))?$", r" \2", name, flags=re.I).strip()
    name = re.sub(r"\bPhotomode\s+", "", name, flags=re.I).strip()
    return name or edid


def pretty_token(tok: str) -> str:
    num = re.search(r"(\d+)$", tok)
    base = re.sub(r"\d+$", "", tok)
    base = _TOKEN_NAMES.get(base, re.sub(r"(?<=[a-z])(?=[A-Z])", " ", base))
    return base + (f" {int(num.group(1))}" if num else "")


# ---------------------------------------------------------------------------
# in-game (learned) frames / poses
# ---------------------------------------------------------------------------
def load_location_names() -> dict:
    """token -> place name, from the locations page alias file (same matching as
    build_locations_json.attach_photo_mode) so both pages name a place the same way."""
    out = {}
    path = os.path.join(SCRIPT_DIR, "..", "data", "locations", "photo_mode_frame_aliases.tsv")
    if os.path.exists(path):
        for r in tsv_repair.read_dicts(path):
            if (r.get("token") or "").strip():
                out[r["token"].strip().lower()] = (r.get("location_name") or "").strip()
    return out


def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", re.sub(r"^the\s+", "", str(s or "").strip(), flags=re.I).lower())


def location_index() -> list[dict]:
    """Places on the Fallout 76 Locations page (dist/locations/all_locations.json)."""
    path = os.path.join(SCRIPT_DIR, "..", "dist", "locations", "all_locations.json")
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return [l for r in d.get("regions", []) for l in r.get("locations", []) if not l.get("cut")]
    except Exception:
        return []


def match_place(tok: str, aliases: dict, locs: list[dict]) -> str:
    """Same rule as build_locations_json.attach_photo_mode: alias, then exact name,
    then one unique name / LCTN EDID hit."""
    base = re.sub(r"\d+$", "", tok)
    if aliases.get(base.lower()):
        return aliases[base.lower()]
    t = _norm(base)
    exact = [l["name"] for l in locs if _norm(l["name"]) == t]
    if exact:
        return exact[0]
    hits = {l["name"] for l in locs if t and (t in _norm(l["name"])
            or any(t in _norm(x.get("edid")) for x in l.get("lctn", [])))}
    return hits.pop() if len(hits) == 1 else ""


def in_game_names() -> dict:
    """FormID -> the name the photo mode menu shows (PMFT export). Blank when that
    export hasn't been run yet; the EDID-based name is used then."""
    path = tsv_source.newest("PMFT_Export_*.tsv", channel=CHANNEL, required=False)
    return {(r.get("FormID") or "").strip().upper(): (r.get("FULL") or "").strip()
            for r in (tsv_repair.read_dicts(path) if path else [])}


def learned_rows(kind: str, cfg: dict) -> list[dict]:
    hu = learn_unlocks.load(TSV_DIR)
    if not hu and PTS:
        hu = learn_unlocks.load(LIVE_TSV_DIR)
    aliases = load_location_names()
    locs = location_index()
    game_names = in_game_names()
    rows = []
    source_by_trigger = {"location": "Discover a Location", "quest": "Quest", "pickup": "Pick Up"}
    for u in hu.values():
        items = [x for x in u["unlocks"] if x["type"] in cfg["learned_types"]]
        if not items:
            continue
        for x in items:
            edid = x["edid"]
            if is_cut(edid):
                continue
            # Photomode_Frame_Town_Charleston02 -> "Charleston 2"
            m = re.search(r"Photomode_(?:Frame|Pose)?_?(?:Location|Landmark|Town|Faction|Quest)?_?([A-Za-z0-9]+?)(\d*)$", edid)
            tok, num = (m.group(1), m.group(2)) if m else (edid.split("_")[-1], "")
            tok = re.sub(r"(Frame|Pose)$", "", tok) or tok
            if edid.startswith("Photomode_") and kind == "poses":
                tok = edid[len("Photomode_"):]
            place = match_place(tok, aliases, locs) if u["trigger"] == "location" else ""
            base = place or pretty_token(tok)
            name = f"{base}{' ' + str(int(num)) if num and len(items) > 1 else ''} {cfg['word']}".strip()
            shown = game_names.get(x["form_id"].upper(), "")
            if shown:                      # what the player sees in the photo mode menu
                name = f"{re.sub(r' 0(?=[0-9]$)', ' ', shown)} {cfg['word']}"
            how = u["how"]
            if u["trigger"] == "location":
                how = f"Discover {place}." if place else "Discover the location this frame is named after."
            rows.append({
                "formId": x["form_id"],
                "edid": edid,
                "name": name,
                "fullName": shown,
                "desc": "",
                "rarity": "",
                "premium": False,
                "texture": "",
                "imageFilename": edid.lower() + ".avif",
                "imageUrl": cfg["image_base"] + edid.lower() + ".avif",
                "images": [cfg["image_base"] + edid.lower() + ".avif"],
                "source": source_by_trigger.get(u["trigger"], "In Game"),
                "howToObtain": {"method": u["trigger"], "source": source_by_trigger.get(u["trigger"], "In Game"),
                                "text": how, "unlockRecipe": u["cobj_edid"],
                                "learnMethod": u["learn_method"]},
                "isNew": False,
                "inGameUnlock": True,
            })
    return rows


# ---------------------------------------------------------------------------
# ENTM (store / scoreboard / event) frames and poses
# ---------------------------------------------------------------------------
def entm_rows(kind: str, cfg: dict, rows: list[dict], names: dict, chal: dict) -> tuple[list, int]:
    out, cut = [], 0
    for r in rows:
        if cfg["filter"] not in (r.get("KEYWORDS") or ""):
            continue
        edid = (r.get("EDID") or "").strip()
        if is_cut(edid, r.get("FULL")):
            cut += 1
            continue
        etdi = (r.get("ETDI") or "").strip()
        filename = wp.texture_file(etdi)
        obtain = special_obtain(r, edid) or wp.resolve_obtain(r, names, chal)
        rm = _RE_RARITY.search(r.get("KEYWORDS") or "")
        url = cfg["image_base"] + filename if filename else ""
        out.append({
            "formId": (r.get("FormID") or "").strip().upper(),
            "edid": edid,
            "name": display_name(r.get("FULL"), edid, cfg["word"]),
            "fullName": (r.get("FULL") or "").strip(),
            "desc": clean_desc(r.get("DESC")),
            "rarity": rm.group(1) if rm and rm.group(1).lower() != "none" else "",
            "premium": (r.get("XALG_Flags") or "").strip().lower() == "premium",
            "texture": os.path.basename(etdi.replace("\\", "/")),
            "imageFilename": filename,
            "imageUrl": url,
            "images": [url] if url else [],
            "source": obtain["source"],
            "howToObtain": obtain,
            "isNew": False,
            "inGameUnlock": False,
        })
    return out, cut


# ---------------------------------------------------------------------------
# first-seen ledger (31-day NEW pill) - same scheme as Wallpaper
# ---------------------------------------------------------------------------
def load_first_seen() -> tuple[dict, bool]:
    path = os.path.join(LIVE_TSV_DIR, _FIRST_SEEN_FILENAME)
    if not os.path.exists(path):
        return {}, True
    try:
        with open(path, encoding="utf-8") as f:
            return (json.load(f) or {}).get("byFormId", {}), False
    except Exception:
        return {}, False


def save_first_seen(first_seen: dict) -> None:
    with open(os.path.join(LIVE_TSV_DIR, _FIRST_SEEN_FILENAME), "w", encoding="utf-8") as f:
        json.dump({"schema": 1, "byFormId": dict(sorted(first_seen.items()))}, f, indent=2)
        f.write("\n")


def main() -> None:
    entm_path = tsv_source.newest("ENTM_Export_*.tsv", channel=CHANNEL)
    print(f"{TAG} ENTM: {os.path.basename(entm_path)}")
    rows = wp.read_tsv(entm_path)
    names = wp.season_names()
    chal = wp.challenge_names()

    first_seen, bootstrap = ({}, False) if PTS else load_first_seen()
    stamp = "2020-01-01" if bootstrap else datetime.now(timezone.utc).strftime("%Y-%m-%d")
    cutoff = (datetime.now(timezone.utc) - timedelta(days=_NEW_CUTOFF_DAYS)).strftime("%Y-%m-%d")

    os.makedirs(DIST_DIR, exist_ok=True)
    for kind, cfg in KINDS.items():
        items, cut = entm_rows(kind, cfg, rows, names, chal)
        seen = {i["formId"] for i in items}
        learned = [i for i in learned_rows(kind, cfg) if i["formId"] not in seen]
        items += learned
        items.sort(key=lambda i: (i["name"].lower(), i["edid"].lower()))
        if not PTS:
            for i in items:
                first_seen.setdefault(i["formId"], stamp)
                i["isNew"] = first_seen[i["formId"]] >= cutoff
        by_source: dict[str, int] = {}
        for i in items:
            by_source[i["source"]] = by_source.get(i["source"], 0) + 1
        extra = atom_shop_obtain.enrich(items, page=f"photo-mode-{kind}", channel=CHANNEL)
        payload = {
            "generated": datetime.now(timezone.utc).isoformat(),
            "schemaVersion": 1,
            "kind": kind,
            "isPts": PTS,
            "source": os.path.basename(entm_path),
            "observed": tsv_source.observed(),
            "newCutoffDays": _NEW_CUTOFF_DAYS,
            "imageBase": cfg["image_base"],
            "count": len(items),
            "countsBySource": by_source,
            "items": items,
            **extra,
        }
        path = os.path.join(DIST_DIR, cfg["out"])
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
            f.write("\n")
        print(f"{TAG} {kind}: {len(items)} ({len(learned)} unlocked in game, dropped {cut} cut) -> "
              f"{os.path.relpath(path, os.path.join(SCRIPT_DIR, '..'))}")
        for k in sorted(by_source, key=lambda k: -by_source[k]):
            print(f"{TAG}   {by_source[k]:4d}  {k}")
    if not PTS:
        save_first_seen(first_seen)


if __name__ == "__main__":
    main()
