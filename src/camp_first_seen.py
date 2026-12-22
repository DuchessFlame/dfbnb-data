"""First-seen month for CAMP items -> the NEW pill (Duchess, 21 Dec 2026).

Generative: an item's "added" month is the OLDEST game build that already
holds its ENTM / COBJ record: the Legacy ESM Archive Steam builds (2020-04 ..
2025-10, via data/camp/first_seen_legacy.tsv) then the monthly exports
(tsv/<TYPE>_Export_<Month>_<Year>.tsv). Anything in the Steam launch build
(Apr 2020) has no "added". The legacy builds are about 6 months apart, so an
older month is "first seen by" that build, not the exact patch. The page shows the NEW pill for 31 days
after the 1st of the "added" month, same rule as the pennant / plan pages.

An item's OWN store record (ENTM) decides whenever it has one. A recipe (COBJ)
is only used when it has none, because one recipe is often shared by several
skins: the Season 27 Vault-Tec Plasma Core Recharger uses the Season 19
recharger's recipe (22 Dec 2026). Producers with neither fall back to their
resource record (RESO, monthly exports only).

stamp(items, dist_dir) runs from camp_plan_routes.enrich(), which every CAMP
builder calls just before it writes its page.
"""
import glob
import os
import re

_MON = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}
_MON_NAME = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
_FILE_RE = re.compile(r"_Export_(?:[A-Za-z]+_)?([A-Za-z]{3})[a-z]*_(\d{4})", re.I)
_NOTE_RE = re.compile(r"(?:ENTM|COBJ) FormID:\s*([0-9A-Fa-f]{8})")
_CACHE = {}


def _month(path):
    m = _FILE_RE.search(os.path.basename(path))
    if not m or m.group(1).lower() not in _MON:
        return None
    return int(m.group(2)) * 12 + _MON[m.group(1).lower()] - 1


def _index(tsv_dir):
    """{FormID: first month}, {COBJ CNAM FormID: first month}, oldest month per type."""
    if tsv_dir in _CACHE:
        return _CACHE[tsv_dir]
    first, by_cnam, oldest = {}, {}, {}
    for typ, pat in (("ENTM", "ENTM_Export_*.tsv"), ("COBJ", "COBJ_Export_*.tsv"),
                     ("RESO", "RESO_Export_*.tsv")):
        files = []
        for p in glob.glob(os.path.join(tsv_dir, pat)):
            mo = _month(p)
            if mo is not None and "refs" not in p.lower():
                files.append((mo, p))
        files.sort()
        if not files:
            continue
        oldest[typ] = files[0][0]
        for mo, p in files:
            with open(p, encoding="utf-8", errors="replace") as f:
                head = f.readline().split("\t")
                cn = head.index("CNAM_FormID") if "CNAM_FormID" in head else None
                for line in f:
                    cells = line.split("\t", (cn or 0) + 1)
                    fid = cells[0].strip().strip('"').upper()
                    if fid and fid not in first:
                        first[fid] = (mo, typ)
                    if cn is not None and len(cells) > cn:
                        c = cells[cn].strip().strip('"').upper()
                        if c and c not in by_cnam:
                            by_cnam[c] = (mo, typ)
    # Legacy Steam builds 2020-04 .. 2025-10 (data/camp/first_seen_legacy.tsv,
    # made by tools/build_first_seen_legacy.py from the Legacy ESM Archive).
    # With it the history starts at Steam launch, not Dec 2025.
    leg = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                       "data", "camp", "first_seen_legacy.tsv")
    if os.path.exists(leg):
        with open(leg, encoding="utf-8") as f:
            for line in f:
                k, _, ym = line.rstrip("\n").partition("\t")
                if k.startswith("#"):
                    if k == "# oldest" and ym[:4].isdigit():
                        lo = int(ym[:4]) * 12 + int(ym[5:7]) - 1
                        oldest.update({t: lo for t in ("ENTM", "COBJ")})
                    continue
                if not ym[:4].isdigit():
                    continue
                mo = int(ym[:4]) * 12 + int(ym[5:7]) - 1
                if k.startswith("CNAM:"):
                    k = k[5:]
                    if k not in by_cnam or mo < by_cnam[k][0]:
                        by_cnam[k] = (mo, "COBJ")
                elif k not in first or mo < first[k][0]:
                    first[k] = (mo, "ENTM")
    _CACHE[tsv_dir] = (first, by_cnam, oldest)
    return _CACHE[tsv_dir]


def _tsv_for(dist_dir):
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tsv = os.path.join(here, "tsv")
    if dist_dir and os.path.basename(os.path.normpath(str(dist_dir))).lower() == "pts":
        tsv = os.path.join(tsv, "pts")
    return tsv


def stamp(items, dist_dir=None):
    first, by_cnam, oldest = _index(_tsv_for(dist_dir))
    if not first:
        return 0
    n = 0
    for it in items or []:
        if not isinstance(it, dict):
            continue
        own = str(it.get("entmFormId") or "").upper()
        if own in first:
            hits = [first[own]]
        else:
            keys = [it.get("cobjFormId"), it.get("formId")]
            keys += _NOTE_RE.findall(str(it.get("technicalNotes") or ""))
            hits = [first[k.upper()] for k in keys if k and k.upper() in first]
        if not hits and it.get("formId") and it["formId"].upper() in by_cnam:
            hits = [by_cnam[it["formId"].upper()]]
        if not hits:
            continue
        mo, typ = min(hits)
        if mo <= oldest.get(typ, mo):
            it.pop("added", None)
            continue
        it["added"] = f"{_MON_NAME[mo % 12 + 1]} {mo // 12}"
        n += 1
    return n
