#!/usr/bin/env python3
"""
What a legendary mod does, saved with every History snapshot so the Legendary Mod Index
can see changes that are not in the mod's own properties: a perk's chance (Burning 5% ->
30%), a weapon version of an armour mod, an effect swapped for another, an extra stat.

  facts(star_items)        {OMOD FormID: {"to": [...], "text": [...], "sig": [...]}}
                           read from the finished star pages (all from the game files)
  changes(old, new, fids)  [text, ...] - what changed for one mod between two builds

"sig" holds the raw game values and "text" the wording made from them.  A change needs
BOTH to differ: new wording in our own builder is not a patch change, and neither is an
export that starts filling in a number it used to leave out.
"""
import re

NUM = re.compile(r"[+-]?\d+(?:\.\d+)?")


def _fid(s):
    m = re.search(r"\[OMOD:([0-9A-Fa-f]{8})\]", s)
    return m.group(1).upper() if m else None


def _sig(o):
    r = o.get("records") or {}
    chance = [c.split()[-1] for c in (r.get("conditions") or []) if "GetRandomPercent" in c]
    return [o.get("kind", "")] + [str(r.get(k, "")) for k in (
        "actorValue", "property", "function", "value", "value1", "value2",
        "magnitude", "duration", "curve", "perk", "spell")] + chance


def _words(o):
    """the output's wording, with a 0.3 multiplier written as the 30% the player sees"""
    t = (o.get("text") or "").strip()
    r = o.get("records") or {}
    raw = r.get("value2") or r.get("value")
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return t
    mult = r.get("function") == "MUL+ADD" or "STAT_DmgMult" in str(r.get("actorValue", ""))
    if mult and 0 < abs(v) < 1:
        t = re.sub(rf"^[+-]?{re.escape(f'{abs(v):g}')}%?(?=\s)", f"{v * 100:+g}%", t)
    return t


def _was(a, b):
    """only the numbers that moved: 5% Chance to deal 19 ... -> 5%"""
    x, y = (re.findall(r"[+-]?\d+(?:\.\d+)?%?", t) for t in (a, b))
    moved = [i for i, j in zip(x, y) if i != j]
    return " / ".join(moved) if len(x) == len(y) and moved else a


def facts(star_items):
    out = {}
    for it in star_items:
        for g in it.get("outputs") or []:
            text = []
            for o in g["outputs"]:
                t = _words(o)
                if t and not t.startswith("Damage Type ") and t not in text:
                    text.append(t)
            rec = {"to": list(g.get("appliesTo") or []), "text": text,
                   "sig": sorted((_sig(o) for o in g["outputs"]), key=str)}
            for om in g.get("omods") or []:
                f = _fid(om)
                if f:
                    out[f] = rec
    return out


def _side(to):
    if any("rmour" in t for t in to):
        return "Armour"
    return "Weapon"


def _pair(gone, new):
    """match an old line with a new line that differs only in its numbers"""
    pairs, left = [], list(new)
    rest = []
    for a in gone:
        hit = next((b for b in left if NUM.sub("#", b) == NUM.sub("#", a)), None)
        if hit:
            left.remove(hit)
            pairs.append((a, hit))
        else:
            rest.append(a)
    return pairs, rest, left


def changes(old, new, fids):
    if not old or not new:
        return []
    had = [f for f in fids if f in old]
    if not had:
        return []                                # the mod itself is new: "Added" says it
    out = []

    def add(t):
        if t not in out:
            out.append(t)

    old_sides = {_side(old[f]["to"]) for f in had}
    sides_now = {_side(new[f]["to"]) for f in fids if f in new}
    for f in fids:
        if f in new and f not in old and _side(new[f]["to"]) not in old_sides:
            t = "; ".join(new[f]["text"])
            add(f"{_side(new[f]['to'])} version added" + (f": {t}" if t else ""))
    for f in had:
        if f not in new:
            continue
        a, b = old[f], new[f]
        pre = f"{_side(b['to'])}: " if len(sides_now) > 1 else ""
        if a["sig"] != b["sig"]:
            pairs, gone, more = _pair([t for t in a["text"] if t not in b["text"]],
                                      [t for t in b["text"] if t not in a["text"]])
            for x, y in pairs:
                add(f"{pre}now {y} (was {_was(x, y)})")
            if gone and more:
                add(f"{pre}reworked, now {'; '.join(more)} (was {'; '.join(gone)})")
            elif more:
                add(f"{pre}also gives {'; '.join(more)}")
            elif gone:
                add(f"{pre}no longer gives {'; '.join(gone)}")
        if sorted(a["to"]) != sorted(b["to"]) and _side(a["to"]) == _side(b["to"]):
            add(f"Now goes on {' and '.join(b['to']).lower()} (was {' and '.join(a['to']).lower()})")
    return [t[:1].upper() + t[1:] for t in out]
