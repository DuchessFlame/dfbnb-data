#!/usr/bin/env python3
"""
atom_shop_records.py - tie every requestable item and bundle item to its own ENTM.

The request list only gives names, and older links were made by loose matching:
twelve Free States signs, flags and icons all pointed at the Free States combat
knife skin, so they showed the knife's name, FormID and picture. relink() compares
names as WORD SETS ("Blue Free States Revolutionary Flag" = "Free States
Revolutionary Flag - Blue") and moves an item only when exactly one live ENTM has
the same words and the record it is on does not. data/atom_shop/record_aliases.json
holds the few pairs the words cannot settle.
"""
import json
import os
import re

import tsv_repair
import tsv_source

_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
_STOP = {"skin", "paint", "the", "of", "and", "a", "an", "player", "camp", "for", "with", "in",
         "costume", "photomode", "emote"}
IMAGES = "/wp-content/uploads/guide-images/atom-shop/request-item-images/"
_DEAD = re.compile(r"(?:zzz|del|cut|debug|template|reuse_)", re.I)


def words(s):
    s = (s or "").lower().replace("armour", "armor").replace("’", "'").replace("'", "")
    s = s.replace("pip-boy", "pipboy").replace("photoframe", "frame").replace("é", "e").replace(".", "")
    s = re.sub(r"\bbos\b", "brotherhood of steel", s)
    out = set()
    for w in re.sub(r"[^a-z0-9]+", " ", s).split():
        if w in _STOP:
            continue
        if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        out.add("armory" if w == "armoury" else w)
    return frozenset(out)


def _load():
    path = tsv_source.newest("ENTM_Export_*.tsv", required=False)
    by_id, by_words, by_edid = {}, {}, {}
    for r in tsv_repair.read_dicts(path) if path else []:
        edid = (r.get("EDID") or "").strip()
        by_id[(r.get("FormID") or "").strip().upper()] = r
        by_edid[edid] = r
        if not r.get("FULL") or _DEAD.match(edid):
            continue
        keys = {words(r["FULL"])}
        if "PipBoySkin" in edid:            # "Mothman Paint" is a Pip-Boy paint
            keys = {k | {"pipboy"} for k in keys}
        for k in keys:
            if k:
                by_words.setdefault(k, []).append(r)
    return by_id, by_words, by_edid


def emote_pictures(items):
    """An emote sold on this page uses its picture from the Emotes page."""
    try:
        with open(os.path.join(_ROOT, "dist", "emotes.json"), encoding="utf-8") as f:
            pics = {e.get("rent"): e.get("imageUrl") for e in json.load(f).get("emotes", []) if e.get("rent")}
    except Exception:
        return 0
    n = 0
    for it in items:
        for b in [it] + (it.get("bundleItems") or []):
            if not b.get("imageUrl") and pics.get(b.get("edid")):
                b["imageUrl"] = pics[b["edid"]]
                n += 1
    return n


def relink(items):
    """Returns ["name: old record -> new record", ...]."""
    by_id, by_words, by_edid = _load()
    try:
        with open(os.path.join(_ROOT, "data", "atom_shop", "record_aliases.json"), encoding="utf-8") as f:
            cfg = json.load(f)
    except Exception:
        cfg = {}
    alias, no_record = cfg.get("aliases", {}), cfg.get("no_record", {})
    log = []

    def one(it, parent=""):
        name = it.get("name") or ""
        if it.get("isBundle"):
            return
        if name in no_record:
            it.update(formId="", edid="", imageUrl=IMAGES + no_record[name])
            return
        cur = by_id.get((it.get("formId") or "").upper())
        want = by_edid.get(alias.get(name, ""))
        if not want:
            w = words(name)
            mine = words(cur["FULL"]) if cur else frozenset()
            if "PipBoySkin" in ((cur or {}).get("EDID") or ""):
                mine, w0 = mine - {"pipboy"}, w - {"pipboy"}
            else:
                w0 = w
            hits = by_words.get(w, [])
            if (cur and mine == w0) or len(hits) != 1:
                return
            want = hits[0]
        if cur is want or (cur and cur["FormID"] == want["FormID"]):
            return
        log.append(f"{parent + ' > ' if parent else ''}{name}: {cur['EDID'] if cur else it.get('edid') or 'no record'} -> {want['EDID']}")
        it["formId"], it["edid"] = want["FormID"].strip().upper(), want["EDID"].strip()
        it["imageUrl"], it["desc"] = "", ""          # refilled from the right record
        it.pop("relatedEdids", None)
        it["technicalNotes"] = ""

    for it in items:
        one(it)
        for b in it.get("bundleItems") or []:
            one(b, it.get("name") or "")
    return log
