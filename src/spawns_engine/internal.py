"""External / internal split of a page's fixed spawns.

The big Appalachia map can only show external spawns, so a page that says "124 fixed
spawns" above a map with 85 dots looks wrong (Duchess, 24 Dec 2026). The count line
in df-bnb-farming-non-perishable-guide.js gives both numbers when the doc carries
`internal_total`:

    There are currently 85 external and 35 internal fixed spawns, for a total of 120 per server.

Internal = behind a load screen (its own cell or worldspace). A building you can walk
into without a load screen is external.

`internal_total` is left off when any spawn has no known cell, and the page then
prints the total alone rather than a guess.
"""

APPALACHIA_SPACE = 2480661


def internal_total(regions, cache):
    """How many fixed spawns are inside interiors, or None when it can't be told.
    `regions` is group_regions() output; `cache` is the page's geo cache."""
    n = 0
    for reg in regions or []:
        for loc in reg.get("locations") or []:
            # `refs` is complete even on a page whose blank spawn slots were trimmed.
            refs = loc.get("refs") or [s.get("ref") for s in loc.get("spawns") or []]
            if "vendor" in (loc.get("sources") or {}):
                return None            # the page leaves vendors out of its total
            if len(refs) != (loc.get("count") or len(refs)):
                return None
            for ref in refs:
                e = cache.get(str(int(ref, 16))) if ref else None
                if not e or e.get("space") is None:
                    return None
                n += int(e["space"]) != APPALACHIA_SPACE
    return n


def stamp(doc, regions, cache):
    """Set doc["internal_total"], or clear an old one that can no longer be worked out."""
    n = internal_total(regions, cache)
    if n is None:
        doc.pop("internal_total", None)
    else:
        doc["internal_total"] = n
