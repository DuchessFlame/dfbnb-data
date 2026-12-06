#!/usr/bin/env python3
r"""
plan_changes.py — what changed about a plan that was already here.

The New Plans page answers "what did this patch ADD", by diffing the plan
roster: FormIDs in the new BOOK export that were not in the previous one. A
plan that was always here and has since become tradeable, or picked up a second
source, keeps its FormID, so the roster diff can never see it. This module is
the other half: it snapshots the ATTRIBUTES of every plan at build time and
diffs those on the next build.

    python3 src/plan_changes.py dist/plan_master.json          # diff + report
    python3 src/plan_changes.py dist/plan_master.json --write   # …and re-snapshot

What it watches, and nothing else — every one of these is a fact a reader would
want to know had changed, and each is a single field the build already resolves:

    tradeable       can you trade or drop it
    stops_dropping  has it left the loot pools
    cut             is it unobtainable
    name            did the studio rename it
    routes          where it comes from, by route name and ledger bucket

Rates are deliberately NOT watched. A drop rate moves whenever the surrounding
loot pool moves, and a page that announces "the rate changed" every patch for
two thousand plans is noise that buries the six real changes.


THE BASELINE PROBLEM
--------------------
A naive attribute diff lies the first time a missing export comes back. In
September 2026 the BOOK export was current and COBJ was three months stale, so
every Slasher plan resolved no recipe and no source at all. When COBJ is
re-exported those plans will each appear to have "gained" a source they have
had all along — hundreds of false "now also drops from …" lines, in the exact
patch where the page is being trusted for the first time.

So a snapshot records WHICH EXPORT each field was read from, and a field's
change is only published when the export set was COHERENT — when the record
export the field depends on is at least as new as the BOOK export that defined
the roster. A field resolved against a stale export could not have seen what it
did not see, so its absence proves nothing and no claim is made from it. The
change is held, counted, and named by --report, not silently dropped.
"""

import argparse
import glob
import json
import os
import re
import sys

SNAPSHOT = os.path.join("data", "plan_snapshot.json")
VERSION = 1

# field -> the version of the RULE that decides it. Bump one when the PIPELINE
# changes what a field means, as opposed to the game changing. The first build
# after a bump holds that field's changes instead of publishing them, the same
# way a stale export holds a route change: a plan did not stop being tradeable
# because we started reading its route, and 47 plans announcing "No longer
# tradeable" on the day a rule shipped is a page full of news that never
# happened. Everything else in the same build still diffs normally.
#
#   tradeable v2 — Sept 2026: scrap-to-learn and challenge-reward plans are
#                  forced untradeable (plan_sources.apply_tradeable_rules).
RULE_VERSION = {"tradeable": 2}

# The record exports a plan's fields are resolved from. Only the types that
# actually gate a watched field are listed — this is the dependency map the
# coherence rule reads, not an inventory of the tsv folder.
# The prefix is the one the FILES use, not the record signature: the quest
# export is QUEST_Export_*.tsv, and a "QUST" entry here matches nothing, is
# permanently stale, and would suppress every route change forever.
RECORD_TYPES = ("BOOK", "COBJ", "LVLI", "OMOD", "ARMO", "WEAP",
                "ALCH", "ACTI", "MISC", "FURN", "QUEST", "CONT", "NPC")

# field -> the exports it is resolved from. BOOK defines the roster and is the
# yardstick every other export is judged against, so it is not listed as its own
# dependency.
FIELD_DEPENDS = {
    "name":           (),
    "tradeable":      (),
    "stops_dropping": ("LVLI",),
    "cut":            ("COBJ", "LVLI"),
    "routes":         ("COBJ", "LVLI", "QUEST", "CONT", "NPC"),
}

_ISO = re.compile(r"_(\d{4})-(\d{2})-(\d{2})")
_STAMP = re.compile(r"_([A-Za-z]{3,9})_(\d{4})")
MONTHS = {m: i for i, m in enumerate(
    ("jan", "feb", "mar", "apr", "may", "jun",
     "jul", "aug", "sep", "oct", "nov", "dec"), 1)}


def _stamp(path):
    """(year, month, day) from the filename — the same rule the builders use.

    The month in the NAME decides, never the mtime: tsv/ holds several exports
    with identical timestamps because a sync touched them all at once, and an
    mtime sort there silently picks May over July.
    """
    name = os.path.basename(path)
    m = _ISO.search(name)
    if m:
        return (int(m.group(1)), int(m.group(2)), int(m.group(3)))
    m = _STAMP.search(name)
    if not m:
        return (0, 0, 0)
    return (int(m.group(2)), MONTHS.get(m.group(1)[:3].lower(), 0), 0)


def export_fingerprint(tsv_dir="tsv"):
    """record type -> the newest export of it, as a filename.

    Companion sheets (…_Locations, …_Properties, …_Refs) are folded into their
    parent type: which sheet a build read is not the question, only which BUILD
    of the game the data came from.
    """
    out = {}
    for rtype in RECORD_TYPES:
        hits = glob.glob(os.path.join(tsv_dir, f"{rtype}_Export_*.tsv"))
        if not hits:
            out[rtype] = ""
            continue
        best = sorted(hits, key=lambda h: (_stamp(h), os.path.getmtime(h)),
                      reverse=True)[0]
        out[rtype] = os.path.basename(best)
    return out


def coherence(exports):
    """Which record exports are at least as new as the BOOK export.

    BOOK defines the roster. A record export older than it describes an earlier
    build of the game, so anything resolved through it is answering a question
    about the wrong version and cannot be used as evidence that something was
    absent.
    """
    book = _stamp(exports.get("BOOK") or "")
    out = {}
    for rtype in RECORD_TYPES:
        name = exports.get(rtype) or ""
        out[rtype] = bool(name) and _stamp(name) >= book
    out["BOOK"] = bool(exports.get("BOOK"))
    return out


# ── the game-files check ────────────────────────────────────────────────────
#
# Duchess, 6 Dec 2026. Comparing two builds of OUR page is not the same as
# comparing two builds of the GAME. Anything our build reads differently
# between two months shows up as a "change": rebuilt from the October exports
# with today's code, 24 power armour mod plans "gained" every activity in
# December although their loot lists are identical in both exports. So before a
# source is claimed as new (or lost), the game's own loot lists are asked:
#
#   added    only if the plan was NOT already reachable from that source's
#            lists in the OLD LVLI export
#   removed  only if the plan is NOT reachable from them in the NEW export
#
# A source's lists are its `lvli`, or for a container row the leveled lists its
# CONT records hold (read off the LVLI_Refs sheet: a list's referrers). When
# the old export is no longer in tsv/ or a row has neither, the check cannot be
# made and the change is HELD (only facts reach the page), counted
# "game-unchecked"; the build log prints a warning for a missing export.

_REF_ID = re.compile(r"^\s*([0-9A-Fa-f]{8})")


class GameLists:
    """One LVLI export: list -> children (Entries) and CONT -> lists (Refs)."""

    def __init__(self, entries_path, refs_path=None):
        import csv
        csv.field_size_limit(1 << 30)
        self.parents = {}                  # child fid -> {parent list fids}
        self.cont_lists = {}               # CONT fid -> {list fids}
        self._anc = {}
        with open(entries_path, encoding="utf-8", errors="replace", newline="") as f:
            rd = csv.reader(f, delimiter="\t")
            head = next(rd, [])
            try:
                i_l, i_r = head.index("LVLI_FormID"), head.index("LVLO_Reference")
            except ValueError:
                i_l, i_r = 0, 3
            for row in rd:
                if len(row) <= max(i_l, i_r):
                    continue
                par = row[i_l].strip().upper()
                m = _REF_ID.match(row[i_r])
                if par and m:
                    self.parents.setdefault(m.group(1).upper(), set()).add(par)
        if refs_path and os.path.exists(refs_path):
            with open(refs_path, encoding="utf-8", errors="replace", newline="") as f:
                rd = csv.reader(f, delimiter="\t")
                next(rd, None)
                for row in rd:
                    if len(row) < 4:
                        continue
                    lst = row[0].strip().upper()
                    for cell in row[3:]:
                        if ":CONT" in cell:
                            m = _REF_ID.match(cell)
                            if m:
                                self.cont_lists.setdefault(m.group(1).upper(), set()).add(lst)

    def ancestors(self, fid):
        """Every list the record sits under, at any depth."""
        fid = (fid or "").upper()
        if fid not in self._anc:
            seen, todo = set(), [fid]
            while todo:
                x = todo.pop()
                for p in self.parents.get(x, ()):
                    if p not in seen:
                        seen.add(p)
                        todo.append(p)
            self._anc[fid] = seen
        return self._anc[fid]

    def starts(self, route):
        """The lists a route rolls, or None when the row names none."""
        lv = {str(x).upper() for x in (route.get("lvli") or []) if x}
        for c in (route.get("conts") or []):
            lv |= self.cont_lists.get(str(c).upper(), set())
        return lv or None

    def gives(self, route, plan_fid):
        """True / False, or None when it cannot be told."""
        st = self.starts(route)
        if not st:
            return None
        return bool(st & (self.ancestors(plan_fid) | {plan_fid.upper()}))


def _lvli_sheets(tsv_dir, name):
    """(Entries, Refs) paths of the LVLI export a fingerprint names, or None."""
    m = re.match(r"(LVLI_Export_.+?_\d{4})", name or "")
    if not m:
        return None
    ent = os.path.join(tsv_dir, m.group(1) + "_LVLI_Entries.tsv")
    ref = os.path.join(tsv_dir, m.group(1) + "_LVLI_Refs.tsv")
    return (ent, ref) if os.path.exists(ent) else None


def game_lists(tsv_dir, name, _cache={}):
    sheets = _lvli_sheets(tsv_dir, name)
    if not sheets:
        return None
    if sheets not in _cache:
        _cache[sheets] = GameLists(*sheets)
    return _cache[sheets]


def plan_fid(item):
    """The plan's own record id: PLAN_0063A1B2 -> 0063A1B2."""
    m = re.search(r"([0-9A-Fa-f]{8})$", item.get("id") or "")
    return m.group(1).upper() if m else ""


# ── the snapshot ────────────────────────────────────────────────────────────

def route_key(route):
    """The identity of a source, with the rate deliberately left out."""
    return "{}|{}".format((route.get("route") or "").strip(),
                          (route.get("source_type") or "").strip())


def route_buckets(item):
    """route index -> its ledger label ("Events & Activities", "Caps", …)."""
    out = {}
    for entry in (item.get("obtain_ledger") or []):
        for idx in (entry.get("routes") or []):
            out[idx] = entry.get("label") or ""
    return out


def route_lists(route):
    """The game lists a source rolls (its LVLIs) plus its type: who it IS in the
    game files, whatever we call it on the site. "" when it has no lists."""
    lv = sorted({str(x).upper() for x in (route.get("lvli") or []) if x})
    if not lv:          # a container row: who it is = the CONT records behind it
        lv = sorted({"CONT:" + str(x).upper() for x in (route.get("conts") or []) if x})
    return "{}|{}".format(",".join(lv), (route.get("source_type") or "").strip()) if lv else ""


def plan_state(item):
    """The watched fields of one plan, in the shape the snapshot stores."""
    buckets = route_buckets(item)
    routes, lists, rows_by_key = {}, {}, {}
    for i, route in enumerate(item.get("obtain_routes") or []):
        k = route_key(route)
        routes[k] = buckets.get(i, "")
        lk = route_lists(route)
        if lk:
            lists[k] = lk
            ids = {"lvli": sorted(route.get("lvli") or []),
                   "conts": sorted(route.get("conts") or [])}
            rows_by_key[k] = {kk: v for kk, v in ids.items() if v}
    return {
        "name":           item.get("name") or "",
        "tradeable":      item.get("tradeable"),
        "stops_dropping": item.get("stops_dropping"),
        "cut":            bool(item.get("cut")),
        "routes":         routes,
        "route_lists":    lists,
        "route_ids":      rows_by_key,
    }


def snapshot(rows, tsv_dir="tsv", taken=""):
    import datetime
    exports = export_fingerprint(tsv_dir)
    return {
        "version": VERSION,
        "taken": taken or datetime.datetime.now(datetime.timezone.utc)
                                  .isoformat(timespec="seconds"),
        "exports": exports,
        "coherent": coherence(exports),
        "rules": dict(RULE_VERSION),
        "plans": {r["id"]: plan_state(r) for r in rows if r.get("id")},
    }


def read_snapshot(path=SNAPSHOT):
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        snap = json.load(f)
    return snap if snap.get("version") == VERSION else None


def write_snapshot(snap, path=SNAPSHOT):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(snap, f, ensure_ascii=False, indent=1, sort_keys=True)
    os.replace(tmp, path)


# ── the diff ────────────────────────────────────────────────────────────────

def _publishable(field, was_coherent, now_coherent,
                 was_exports=None, now_exports=None, was_rules=None):
    """Can a change in this field be claimed, given both export sets?

    Returns "" to publish, or the name of whatever holds it back.

    Both sides have to be trustworthy. If the OLD build could not see a source
    because its COBJ was stale, the source appearing now is not news about the
    game. If the NEW build cannot see one, its disappearance is not either.

    BUT staleness alone is not the test — what matters is whether the stale
    export MOVED between the two builds. A false "now comes from X" needs the
    export to have caught up and revealed sources the snapshot could not see. If
    both builds read the very same file, there is nothing it could have revealed,
    so the difference has to have come from somewhere trustworthy and is safe to
    publish. Blocking on staleness alone is what turned this into a permanent
    gag: CONT has been stale since July and lags for months at a time, so every
    route change on the site was being held indefinitely to guard against a false
    positive that could not occur. (This is the rule
    `tests/plan_changes_test.py` has always described; the shipped function had
    only the blunt version.)

    A MISSING export ("" on both sides) is not an unchanged one — nothing was
    read either time, so "identical" proves nothing and it holds.

    A rule change holds for the same reason from the other direction: the
    snapshot was taken under the old rule, so the two sides are not comparable
    and the difference is ours, not the game's.
    """
    was_exports = was_exports or {}
    now_exports = now_exports or {}
    for dep in FIELD_DEPENDS.get(field, ()):
        if was_coherent.get(dep) and now_coherent.get(dep):
            continue                      # both builds were reading current data
        was_file = (was_exports.get(dep) or "").strip()
        now_file = (now_exports.get(dep) or "").strip()
        if was_file and now_file and was_file == now_file:
            continue                      # stale, but it cannot have moved
        return dep
    if field in RULE_VERSION:
        # A snapshot from before this key existed counts as an older rule.
        was = (was_rules or {}).get(field, 0)
        if was != RULE_VERSION[field]:
            return "rule"
    return ""


_SINCE = "the previous build"


def _phrase(field, old, new, bucket=""):
    if field == "tradeable":
        # BOTH sides must be known. "old is not True" also fires on old=None,
        # which is "we had no answer last build", not "the game changed" — and
        # an unknown->known flip is a fact about our data. Saying "it could be
        # traded before" when we never knew that is a claim the snapshot cannot
        # support, and one pipeline change (the 863 scrap-to-learn rows moving
        # from null to False) would have published it on every one of them.
        if new is True and old is False:
            return "Now tradeable — it could not be traded or dropped before."
        if new is False and old is True:
            return "No longer tradeable — it could be traded or dropped before."
    if field == "stops_dropping":
        if new is True:
            return "No longer drops — it has been taken out of the loot pools."
        if new is False:
            return "Dropping again — it is back in the loot pools."
    if field == "cut":
        return ("Now cut content — it can no longer be obtained." if new
                else "No longer cut — it can be obtained again.")
    if field == "name":
        return f"Renamed — it was called “{old}”."
    if field == "route-added":
        where = f" ({bucket})" if bucket else ""
        return f"Now also comes from {new}{where}."
    if field == "route-removed":
        where = f" ({bucket})" if bucket else ""
        return f"No longer comes from {old}{where}."
    if field == "route-renamed":
        return f"Source renamed — “{old}” is now “{new}”."
    return ""


def diff(rows, snap, tsv_dir="tsv", stats=None):
    """Attach `changes` to every row that changed since `snap`. Returns stats.

    A row with nothing to say gets `changes: []` rather than no key, so the
    front end never has to distinguish "unchanged" from "built before this
    existed" — a page shipped against an older dataset just renders nothing.

    Newly-added sources are ALSO marked on the route itself (`"new": true`), so
    How to Obtain can point at the line that is new instead of making the
    reader match a sentence in Technical against a table above it.
    """
    stats = stats if stats is not None else {}

    def bump(key):
        stats[key] = stats.get(key, 0) + 1

    now_exports = export_fingerprint(tsv_dir)
    now_coherent = coherence(now_exports)
    was_coherent = (snap or {}).get("coherent") or {}
    was_exports = (snap or {}).get("exports") or {}
    was_rules = (snap or {}).get("rules") or {}
    prev = (snap or {}).get("plans") or {}
    since = (snap or {}).get("taken") or ""
    old_game = game_lists(tsv_dir, was_exports.get("LVLI"))
    new_game = game_lists(tsv_dir, now_exports.get("LVLI"))
    if old_game is None:
        stats["game-check:old-export-missing"] = was_exports.get("LVLI") or "?"

    for item in rows:
        item["changes"] = []
        for route in (item.get("obtain_routes") or []):
            route.pop("new", None)

        before = prev.get(item.get("id") or "")
        if before is None:
            bump("unseen")                       # new plan, or first snapshot
            continue
        after = plan_state(item)
        changes = []

        for field in ("tradeable", "stops_dropping", "cut", "name"):
            if before.get(field) == after.get(field):
                continue
            held = _publishable(field, was_coherent, now_coherent,
                                was_exports, now_exports, was_rules)
            if held:
                bump(f"held:{field}:{held}")
                continue
            text = _phrase(field, before.get(field), after.get(field))
            if text:
                changes.append({"field": field, "from": before.get(field),
                                "to": after.get(field), "text": text,
                                "since": since})
                bump(field)

        old_routes = before.get("routes") or {}
        new_routes = after.get("routes") or {}
        if old_routes != new_routes:
            held = _publishable("routes", was_coherent, now_coherent,
                                was_exports, now_exports)
            if held:
                bump(f"held:routes:{held}")
            else:
                # RENAMES (Duchess, 6 Dec 2026: "re names are super important
                # to include"). A source that rolls the very same game lists
                # under a new name is one change — a rename — not a lost source
                # plus a new one. Without this, "Large Handmade Holiday Gift" ->
                # "Handmade Holiday Gift - Large" put 90 plans on the page as
                # "No longer comes from …" AND "Now also comes from …".
                # Needs `route_lists` in the snapshot; an older snapshot simply
                # pairs nothing and reads as before.
                old_lists = before.get("route_lists") or {}
                new_lists = after.get("route_lists") or {}
                gained = set(new_routes) - set(old_routes)
                lost = set(old_routes) - set(new_routes)
                by_list = {}
                for key in sorted(lost):
                    lk = old_lists.get(key)
                    if lk:
                        by_list.setdefault(lk, []).append(key)
                renamed_new = set()
                for key in sorted(gained):
                    lk = new_lists.get(key)
                    if not lk or not by_list.get(lk):
                        continue
                    was = by_list[lk].pop(0)
                    lost.discard(was)
                    renamed_new.add(key)
                    old_label, new_label = was.split("|")[0], key.split("|")[0]
                    changes.append({"field": "routes", "kind": "renamed",
                                    "from": old_label, "route": new_label,
                                    "bucket": new_routes[key],
                                    "text": _phrase("route-renamed", old_label,
                                                    new_label),
                                    "since": since})
                    bump("route-renamed")
                gained -= renamed_new

                # The game-files check (see GameLists).
                fid = plan_fid(item)
                rows_now = {route_key(r): r for r in (item.get("obtain_routes") or [])}
                rows_was = before.get("route_ids") or {}
                for key in sorted(gained):
                    said = old_game.gives(rows_now.get(key, {}), fid) if (old_game and fid) else None
                    if said is True:            # it was in those lists already
                        gained.discard(key)
                        bump("held:routes:game-same")
                    elif said is None:          # cannot be told: say nothing
                        gained.discard(key)
                        bump("held:routes:game-unchecked")
                for key in sorted(lost):
                    said = new_game.gives(rows_was.get(key, {}), fid) if (new_game and fid) else None
                    if said is True:            # still in those lists
                        lost.discard(key)
                        bump("held:routes:game-same")
                    elif said is None:          # cannot be told: say nothing
                        lost.discard(key)
                        bump("held:routes:game-unchecked")

                for key in sorted(gained):
                    label = key.split("|")[0]
                    changes.append({"field": "routes", "kind": "added",
                                    "route": label, "bucket": new_routes[key],
                                    "text": _phrase("route-added", "", label,
                                                    new_routes[key]),
                                    "since": since})
                    bump("route-added")
                for key in sorted(lost):
                    label = key.split("|")[0]
                    changes.append({"field": "routes", "kind": "removed",
                                    "route": label, "bucket": old_routes[key],
                                    "text": _phrase("route-removed", label, "",
                                                    old_routes[key]),
                                    "since": since})
                    bump("route-removed")
                for route in (item.get("obtain_routes") or []):
                    if route_key(route) in gained:
                        route["new"] = True

        item["changes"] = changes
        if changes:
            bump("changed")
    return stats


def report(stats, stream=sys.stderr):
    changed = stats.get("changed", 0)
    held = {k: v for k, v in stats.items() if k.startswith("held:")}
    print(f"  {changed} plans changed"
          f"   (unseen {stats.get('unseen', 0)})", file=stream)
    for key in sorted(k for k in stats if not k.startswith("held:")
                      and not k.startswith("game-check:")
                      and k not in ("changed", "unseen")):
        print(f"    {key:16s} {stats[key]}", file=stream)
    if stats.get("game-check:old-export-missing"):
        print("  WARNING: the old LVLI export "
              f"({stats['game-check:old-export-missing']}) is not in tsv/, so new and "
              "lost sources could not be checked against the game files", file=stream)
    if held:
        print("  held back — the two builds are not comparable, so the change "
              "cannot be claimed:", file=stream)
        for key in sorted(held):
            _, field, dep = key.split(":", 2)
            # "rule" is not an export: the PIPELINE changed what this field
            # means, so the snapshot answers a different question. Printing it
            # as "the rule export is older than BOOK" reads as a data problem
            # and sends someone hunting for an export that does not exist.
            why = ("this build changed the rule that decides it"
                   if dep == "rule" else
                   "the game's loot lists are the same in both exports — our build "
                   "read them differently, the game did not change"
                   if dep == "game-same" else
                   "could not be checked against the game files (no loot lists on "
                   "the row, or the old LVLI export is missing)"
                   if dep == "game-unchecked" else f"{dep} export moved, and one side "
                   f"of the comparison was older than BOOK")
            print(f"    {field:16s} {held[key]:5d}  ({why})", file=stream)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("paths", nargs="+", help="dist JSON files to patch in place")
    ap.add_argument("--snapshot", default=SNAPSHOT)
    ap.add_argument("--tsv-dir", default="tsv")
    ap.add_argument("--write", action="store_true",
                    help="re-snapshot from the FIRST path after diffing")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    snap = read_snapshot(args.snapshot)
    if snap is None:
        print(f"[changes] no usable snapshot at {args.snapshot} — "
              f"this build becomes the baseline", file=sys.stderr)

    first_rows = None
    for path in args.paths:
        if not os.path.exists(path):
            print(f"[changes] skip (missing): {path}")
            continue
        with open(path, encoding="utf-8") as f:
            blob = json.load(f)
        rows = [it for it in _walk(blob)
                if isinstance(it, dict) and "plan_item" in it]
        if first_rows is None:
            first_rows = rows
        print(f"[changes] {path}: {len(rows)} rows")
        report(diff(rows, snap, args.tsv_dir), stream=sys.stdout)
        if args.dry_run:
            continue
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(blob, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)

    if args.write and first_rows is not None and not args.dry_run:
        write_snapshot(snapshot(first_rows, args.tsv_dir), args.snapshot)
        print(f"[changes] snapshot written: {args.snapshot} "
              f"({len(first_rows)} plans)")
    return 0


def _walk(node):
    if isinstance(node, dict):
        if "plan_item" in node:
            yield node
        for v in node.values():
            yield from _walk(v)
    elif isinstance(node, list):
        for v in node:
            yield from _walk(v)


if __name__ == "__main__":
    raise SystemExit(main())
