"""scoreboard_first.py - says so when a Scoreboard reward was for Fallout 1st
members only (Duchess, 30 Dec 2026: the Spice Rack line left it out).

The game files don't hold this flag, so it comes from the curated board,
tsv/season_rewards.tsv (isFirst). Nothing to hand-edit per item: a new season's
rows are picked up on the next build.

note(items) runs from camp_plan_routes.enrich(), which every CAMP builder calls
just before it writes its page, and from build_world_pet_types_json.py.

Matching, in order, always inside the season named on the line:
  1. the item's entitlement EDID (entmFormId -> ENTM export -> storefrontEntitlement)
  2. the item's name (many season 24+ rows have no entitlement filled in)
If a season lists the same reward both ways (1st-only and open to all) nothing
is added: it was not 1st-only.
"""
import csv
import re
from pathlib import Path

_TSV = Path(__file__).resolve().parent.parent / "tsv"
NOTE = " \u2014 Fallout 1st members only."
_TRUE = ("1", "true", "yes")
_CACHE = {}


def _norm(s):
    return re.sub(r"\s+", " ", str(s or "")).strip().lower()


def _rewards():
    """({(season, entitlement): only1st}, {(season, name): only1st})"""
    if "rw" not in _CACHE:
        by_ent, by_name = {}, {}
        try:
            with open(_TSV / "season_rewards.tsv", encoding="utf-8-sig", newline="") as fh:
                for r in csv.DictReader(fh, delimiter="\t"):
                    s = (r.get("seasonNumber") or "").strip()
                    if not s.isdigit():
                        continue
                    first = _norm(r.get("isFirst")) in _TRUE
                    for d, v in ((by_ent, r.get("storefrontEntitlement")), (by_name, r.get("name"))):
                        if _norm(v):
                            k = (int(s), _norm(v))
                            d[k] = d.get(k, True) and first
        except OSError:
            pass
        _CACHE["rw"] = (by_ent, by_name)
    return _CACHE["rw"]


def _entm(channel):
    """{ENTM FormID: EDID} from the newest ENTM export of this channel."""
    if channel not in _CACHE:
        out = {}
        try:
            import tsv_source
            path = tsv_source.newest("ENTM_Export_*.tsv", channel=channel, required=False)
            if path:
                with open(path, encoding="utf-8-sig", errors="replace", newline="") as fh:
                    for r in csv.DictReader(fh, delimiter="\t"):
                        out[(r.get("FormID") or "").strip().upper()] = (r.get("EDID") or "").strip()
        except Exception:
            out = {}
        _CACHE[channel] = out
    return _CACHE[channel]


def is_first_only(item, season, channel="live"):
    by_ent, by_name = _rewards()
    ent = _entm(channel).get(str(item.get("entmFormId") or "").strip().upper(), "")
    for e in (ent, item.get("entmEdid"), item.get("edid")):
        hit = by_ent.get((season, _norm(e)))
        if hit is not None:
            return hit
    return by_name.get((season, _norm(item.get("displayName") or item.get("name"))), False)


def _add(line):
    return line.rstrip().rstrip(".") + NOTE


def note(items, channel="live"):
    """Add the note to each 1st-only Scoreboard line, and to the same sentence
    in howToObtain. Safe to run twice. Returns the names changed."""
    done = []
    for it in items or []:
        for r in it.get("obtainRoutes") or []:
            if not isinstance(r, dict) or r.get("route") != "Scoreboard":
                continue
            lines = r.get("lines") or []
            for i, line in enumerate(lines):
                m = re.search(r"\bSeason (\d+)\b", str(line))
                if (not m or "Scoreboard" not in line or "fallout 1st" in line.lower()
                        or not is_first_only(it, int(m.group(1)), channel)):
                    continue
                lines[i] = _add(line)
                how = it.get("howToObtain")
                if isinstance(how, str) and NOTE not in how:
                    it["howToObtain"] = how.replace(line, lines[i])
                elif isinstance(how, dict):
                    for k in ("display", "scoreboardLine"):
                        if how.get(k) == line:
                            how[k] = lines[i]
                done.append(it.get("displayName") or it.get("name") or "")
    return done
