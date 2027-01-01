#!/usr/bin/env python3
"""
whats_there_new_kinds.py - patch-day check for the All Locations page's "What's There".

    python src/whats_there_new_kinds.py            # live: list anything new the page doesn't show
    python src/whats_there_new_kinds.py --pts      # PTS
    python src/whats_there_new_kinds.py --seen     # add --seen once they have been looked at

What's There sorts things by rules (food, weapons, plants, nests ...). Something Bethesda has
never made before can fall outside every rule and be missed without a word. This lists every
named thing placed in the world that the page does NOT show and that wasn't there last time.
It reads the newest LOCITEMS export and data/locations/whats_there_seen.tsv (live and PTS share
it, so a PTS thing that has been looked at is not listed again when it reaches live).
Check 11 in docs/patch-manual-checks.md.
"""
import csv
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import location_contents as lc      # noqa: E402
import tsv_source                   # noqa: E402

SEEN = os.path.join(os.path.dirname(HERE), "data", "locations", "whats_there_seen.tsv")
WORDS = {"ACTI": "activator", "CONT": "container", "FURN": "furniture", "TERM": "terminal", "MISC": "item",
         "KEYM": "key", "NOTE": "holotape", "AMMO": "ammo", "LVLI": "random spot", "FLOR": "plant",
         "ALCH": "food / chem", "ARMO": "clothing / armour", "BOOK": "book / note", "WEAP": "weapon"}


def not_shown(channel):
    """{(type, EditorID): (name, how many, one cell it is in)}"""
    get = lambda s: tsv_source.newest("LOCITEMS_Export_*_%s.tsv" % s, channel=channel, required=False)
    if not get("Others"):
        raise SystemExit("No LOCITEMS _Others export for %s. Run: tools/export_from_esm.py LOCITEMS" % channel)
    out = {(r["Sig"], r["BaseEDID"]): (r["Name"], int(r["Count"]), r["FirstCell"]) for r in lc._rows(get("Others"))}
    rec = lc.Records(channel)
    classify, shown, missed = lc.Classifier(rec), set(), {}
    for r in lc._rows(get("Placements")):
        key = (r["Sig"], r["BaseEDID"])
        if key in shown:
            continue
        if classify(r["BaseFormID"], r["Sig"], r["CellLocation"]):
            shown.add(key)
            missed.pop(key, None)
            continue
        old = missed.get(key, ("", 0, ""))
        missed[key] = (rec.name.get(r["BaseFormID"], ""), old[1] + int(r["Count"]),
                       old[2] or r["CellName"] or r["CellEDID"])
    out.update(missed)
    return get("Others"), out


def main():
    channel = "pts" if "--pts" in sys.argv else "live"
    path, now = not_shown(channel)
    seen = set()
    if os.path.exists(SEEN):
        with open(SEEN, encoding="utf-8", newline="") as f:
            seen = {(r["Type"], r["EDID"]) for r in csv.DictReader(f, delimiter="\t")}
    new = sorted(k for k in now if k not in seen)
    print("[new kinds] %s, %s: %d things not on the page, %d new" % (channel, os.path.basename(path), len(now), len(new)))
    for sig, edid in new if seen else []:
        name, n, cell = now[(sig, edid)]
        print("   %-18s %s  x%d  [%s]%s" % (WORDS.get(sig, sig), name or "(no name)", n, edid, "  in " + cell if cell else ""))
    if "--seen" in sys.argv and new:
        with open(SEEN, "w", encoding="utf-8", newline="\n") as f:
            f.write("Type\tEDID\n" + "".join("%s\t%s\n" % k for k in sorted(seen | set(new))))
        print("[new kinds] marked as seen in data/locations/whats_there_seen.tsv")


if __name__ == "__main__":
    main()
