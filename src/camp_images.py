"""camp_images.py - point every CAMP item at a picture that is really on the
server (12 Dec 2026).

The builders derive each item's picture path from its texture name and page
folder. When that exact file was never uploaded the page shows a broken image,
even though the same tile is often already on the server under another folder
or name (an Atom Shop request / bundle image, a season folder, the World Pets
levelling images, the mini-season folder).

fix(items, page) runs from camp_plan_routes.enrich(), which every CAMP builder
calls just before it writes its page. For an item whose imageUrl is not in
data/server_listing.tsv it looks for an uploaded file with the same NAME KEY and
swaps it in. The key strips only naming wrappers, never words that tell items
apart:

    atx_ / score_sNN_ / score_miniseason_<year>_<event>_ / de<year>_<event>_
    worldpets_reward_apparel_pet_ / wpimg / entm_       (prefixes)
    _l / _c<N>                                           (size / frame suffix)
    then every "_" and "-" removed, lower case

Carousel frames (_cN) and gallery shots are never used as a main picture. A key
that points at two different uploads is ambiguous and left alone (unless only
one of them is in a camp-items folder). Pairs that cannot be matched by name
but were checked by eye go in data/camp/image_aliases.json.

Only the main picture changes; nothing is renamed or uploaded. Items still
without a picture are listed in the build log: that is the upload list.
"""
import json
import os
import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
_LISTING = _ROOT / "data" / "server_listing.tsv"
_ALIASES = _ROOT / "data" / "camp" / "image_aliases.json"
_IMG_EXT = (".avif", ".png", ".webp", ".jpg", ".jpeg")
_UP = "/wp-content/uploads/"
_STATE = {"loaded": False, "paths": set(), "by_key": {}, "aliases": {}}

_PREFIX = re.compile(
    r"^(?:atx_+|score_s\d+_|score_miniseason_\d{4}_[a-z0-9]+_|de\d{4}_[a-z0-9]+_|"
    r"worldpets_reward_apparel_pet_|wpimg|entm_)+")


def key(name):
    s = os.path.basename(str(name or "")).lower()
    s = re.sub(r"\.(avif|png|webp|jpe?g)$", "", s)
    s = re.sub(r"_(?:l|c\d+)$", "", s)
    s = _PREFIX.sub("", s).replace("entm_", "")
    return re.sub(r"[_\-\s]+", "", s)


def _load():
    if _STATE["loaded"]:
        return
    _STATE["loaded"] = True
    if _LISTING.exists():
        by_key = {}
        for line in _LISTING.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line or line.startswith(("#", "path\t")):
                continue
            rel = line.split("\t", 1)[0].strip()
            low = rel.lower()
            if not low.endswith(_IMG_EXT):
                continue
            _STATE["paths"].add(_UP + rel)
            if re.search(r"_c\d+\.[a-z]+$", low) or "gallery" in low:
                continue
            by_key.setdefault(key(rel), set()).add(_UP + rel)
        _STATE["by_key"] = by_key
    if _ALIASES.exists():
        try:
            a = json.loads(_ALIASES.read_text(encoding="utf-8")).get("aliases", {})
            _STATE["aliases"] = {k.lower(): _UP + v for k, v in a.items()}
        except (ValueError, OSError):
            pass


def on_server(url):
    _load()
    return url in _STATE["paths"]


def fix(items, page=""):
    """Swap in an uploaded picture where the derived one is not on the server.
    Returns (changed, still_missing) lists of display names."""
    _load()
    if not _STATE["paths"]:
        return [], []
    changed, missing = [], []
    for it in items or []:
        if it.get("cutContent") or it.get("cut"):
            continue
        url = str(it.get("imageUrl") or "")
        if url and url in _STATE["paths"]:
            continue
        name = it.get("displayName") or it.get("name") or ""
        new = None
        alias = _STATE["aliases"].get(os.path.basename(url).lower()) if url else None
        if alias and alias in _STATE["paths"]:
            new = alias
        else:
            for src in (url, it.get("edid")):
                cands = sorted(_STATE["by_key"].get(key(src), ())) if src else []
                if len(cands) > 1:
                    camp = [c for c in cands if "/camp-items/" in c]
                    cands = camp if len(camp) == 1 else []
                if len(cands) == 1:
                    new = cands[0]
                    break
        if new:
            it["imageUrl"] = new
            changed.append(name)
        else:
            missing.append(name)
    for n in changed:
        print(f"  [camp-images] {page}: {n} -> picture already on the server")
    if missing:
        print(f"  [camp-images] {page}: {len(missing)} still not on the server (upload list): "
              + ", ".join(missing))
    return changed, missing
