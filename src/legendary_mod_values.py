#!/usr/bin/env python3
"""Values tables for the Legendary Mod Index (the closed "Values" expand on each mod).

Used by build_legendary_mod_index_json.py.  Every number comes from the star-page JSON
(curve tables, perk conditions, effect sizes), so the tables follow the game files on
every live and PTS build.  Only the column headings can be set by hand
(data/legendary_mod_index/wording.json -> valueLabels), because the game has no
player-facing words for them.

tables(item, written, labels) -> [{to, head, rows, cap, smooth}]
    item     one mod from dist/legendary_star_pages/N-star.json
    written  the checked "What it does" wording [{to, text}], or None when the game text is shown
"""
import re

PIECES = "Pieces worn"
MATCHING = "Matching armour pieces + weapon"      # Burning, Frozen, Toxic: the weapon counts as one
# game input -> (heading, value is a fraction shown as %, "or more" on the last row)
INPUTS = {
    "Caps": ("Caps you carry", False, True),
    "Health": ("Your Health", False, True),
    "Damage Resistance": ("Your Damage Resistance", False, True),
    "Addiction Count": ("Addictions", False, True),
    "Mutation Count": ("Mutations", False, True),
    "Kill Streak": ("Kills in your streak", False, False),
    "GHL Feral Tier": ("Feral tier (0 to 8)", False, False),
    "Hunger Thirst Tier": ("Hunger and Thirst tier (0 to 8)", False, False),
    "Your health (%)": ("Your Health", True, False),
    "Pieces worn with this effect": (PIECES, False, False),
}
# the files only call these "Input": told apart by the curve's own name
CURVE_INPUTS = [
    (re.compile("Heavyweight", re.I), ("Weight carried (of your limit)", True, True)),
    (re.compile("Polished|Tarnished", re.I), ("Weapon condition", True, False)),
]
STEPS = [   # perk / effect conditions that pick one row of a table
    (re.compile(r"WornApparelHasKeywordCount\(.*?\]\) \d+ (\d+)\.0"), PIECES),
    (re.compile(r"^\d+\|(\d+)\.0+\|GetValue\|.*?\|Kill Streak "), "Kills in your streak"),
    (re.compile(r"GetGroupTargetCount\(.*?\) >?= (\d+)\.0"), "Enemies fighting you nearby"),
    (re.compile(r"GetPlayerTeammateCount\(.*?\) = (\d+)\.0"), "Teammates near you"),
]
# actor values that simply add up piece by piece
ADDS = re.compile(r"^(Health$|Strength|Perception|Endurance|Charisma|Intelligence|Agility|Luck|ActionPoints|HealthBonus|"
                  r"CarryWeight|PoisonResist\w*|FireResist\w*|FrostResist\w*|EnergyResist\w*|DamageResist\w*|RadResist\w*)\b")
NUM = re.compile(r"([+-]?\d[\d,]*(?:\.\d+)?)(%?)")


def n(v, dp=2):
    v = round(float(v), dp)
    return f"{v:,.0f}" if v == int(v) else f"{v:,.{dp}f}".rstrip("0")


def signed(v, unit=""):
    v = round(float(v), 2)
    return ("+" if v > 0 else "") + n(v) + unit


def _input(c):
    if c["input"] in INPUTS:
        return INPUTS[c["input"]]
    for rx, spec in CURVE_INPUTS:
        if rx.search(c.get("curve") or ""):
            return spec
    return None


def _points(c, inp):
    """Curve points, with even in-between steps added when the curve is only 2-3 points."""
    pts = [(p["x"], p["y"]) for p in c["points"]]
    if inp[0] in ("Weapon condition",):
        pts = [p for p in pts if p[0] > 0]
        while len(pts) > 1 and pts[-1][1] == pts[-2][1] == 0:
            pts.pop()
    if len(pts) > 3:
        return pts
    lo, hi = pts[0][0], pts[-1][0]
    step = 0.1 if inp[1] else (1 if hi <= 20 else hi / 10)
    out, x = [], lo
    while x <= hi + 1e-9:
        for (x1, y1), (x2, y2) in zip(pts, pts[1:]):
            if x1 - 1e-9 <= x <= x2 + 1e-9:
                out.append((x, y1 + (y2 - y1) * (x - x1) / (x2 - x1)))
                break
        x += step
    return out


def _rows(xs, cols, inp):
    """Rows of text; neighbouring rows with the same values become one."""
    _head, pct, more = inp
    fx = (lambda v: n(v * 100, 1) + "%") if pct else (lambda v: n(v))
    runs = []
    for i, x in enumerate(xs):
        vals = [c[i] for c in cols]
        if runs and runs[-1][2] == vals:
            runs[-1][1] = x
        else:
            runs.append([x, x, vals])
    rows = []
    for i, (a, b, vals) in enumerate(runs):
        if i == 0 and inp[0] == "Your Health" and pct:
            lab = fx(b) + " or less"
        elif i == len(runs) - 1 and more:
            lab = fx(a) + " or more"
        elif i == len(runs) - 1 and pct and a != b:
            lab = fx(a) + " or more"
        else:
            lab = fx(a) if a == b else f"{fx(a)} to {fx(b)}"
        rows.append([lab] + vals)
    return rows


def _heading(o):
    """Column heading from the output's own text: 'Up to +50% Damage bonus (all damage)' -> 'Damage'."""
    t = o["text"] or o.get("gameText") or ""
    if t.startswith("Damage you take"):
        return "Damage you take"
    if "Damage bonus (all damage)" in t:
        return "Damage"
    t = re.split(r":", t)[0] if re.search(r":\s*[+-]?\d", t) else t
    t = re.sub(r"(?i)^up to\s*", "", NUM.sub("", t))
    return re.sub(r"\s+", " ", t).strip(" :;") or "Value"


CAP_AT = {
    "Caps you carry": "at {} caps", "Your Health": "at {} Health", "Your Damage Resistance": "at {} Damage Resistance",
    "Addictions": "with {} addictions", "Mutations": "with {} mutations", "Kills in your streak": "at {} kills",
    "Feral tier (0 to 8)": "at tier {}", "Hunger and Thirst tier (0 to 8)": "at tier {}",
    "Weight carried (of your limit)": "at {} of your limit", "Weapon condition": "at {} condition",
    "Enemies fighting you nearby": "with {} enemies", "Teammates near you": "with {} teammates",
    "Extra Onslaught stacks": "at {} stacks",
}


def _cap(head, rows, xword):
    def size(r):
        m = NUM.search(r[-1])
        return abs(float(m.group(1).replace(",", ""))) if m else 0
    best = max(rows, key=size)
    if xword.startswith(PIECES) or xword == MATCHING:
        return f"{best[-1]} with {best[0]} piece{'' if best[0] == '1' else 's'}"
    more = " with 5 pieces" if head and head[-1] == "5 pieces" else ""
    m = re.match(r"(.*?)( or (?:more|less))?$", best[0])
    return f"{best[-1]}{more} {CAP_AT.get(xword, 'at {}').format(m.group(1))}{m.group(2) or ''}".replace("pieces with", "pieces and")


def _table(to, inp, xs, heads, cols, smooth):
    rows = _rows(xs, cols, inp)
    if len(rows) < 2:
        return None
    return {"to": to, "head": [inp[0]] + heads, "rows": rows,
            "cap": _cap(heads, rows, inp[0]), "smooth": smooth}


def _curve_tables(to, outs, label, on_weapons):
    real = [o for o in outs if o.get("curve") and (o.get("records") or {}).get("archetype") != "Script"]
    use = real or [o for o in outs if o.get("curve")]
    singles, matrix = {}, {}
    for o in use:
        c = o["curve"]
        inp = _input(c)
        if not inp or len(c["points"]) < 2:
            continue
        pts = _points(c, inp)
        if inp[0] == PIECES:
            pts = [p for p in pts if p[0] >= 1]
            if pts[-1][0] > 5:
                if on_weapons:
                    inp = (MATCHING, False, False)
                else:
                    pts = [p for p in pts if p[0] <= 5]
        taken = "Damage you take" in (o["text"] or "")
        unit = "%" if c.get("outputIsPercent") else ""
        ys = [signed((y - 1) * 100, "%") if taken and round(y, 4) != 1 else ("0%" if taken else signed(y, unit)) for _x, y in pts]
        m = re.match(r"With (\d+) pieces? worn", (o.get("when") or [""])[0])
        key = (inp, tuple(x for x, _y in pts))
        if m:
            matrix.setdefault(key, {})[int(m.group(1))] = ys
        else:
            singles.setdefault(key, []).append((_heading(o), ys))
    out = []
    for (inp, xs), cols in matrix.items():
        ks = sorted(cols)
        t = _table(to, inp, xs, [f"{k} piece{'' if k == 1 else 's'}" for k in ks], [cols[k] for k in ks], True)
        if t:
            t["what"] = label or "Damage you take"
            out.append(t)
    for (inp, xs), cols in singles.items():
        uniq = []
        for h, ys in cols:
            if ys not in [u[1] for u in uniq]:
                uniq.append((h, ys))
        heads = [label] if label and len(uniq) == 1 else [h for h, _y in uniq]
        t = _table(to, inp, xs, heads, [y for _h, y in uniq], inp[0] not in (PIECES, MATCHING))
        if t:
            out.append(t)
    return out


def _step_tables(to, outs, label):
    """One perk effect per piece / kill / enemy / teammate -> one table."""
    found = {}
    for o in outs:
        conds = (o.get("records") or {}).get("conditions") or []
        hit = next(((rx.search(c), w) for c in conds for rx, w in STEPS if rx.search(c)), None)
        if not hit:
            continue
        k, word = int(hit[0].group(1)), hit[1]
        chance = next((re.match(r"(\d+)% chance", w) for w in o.get("when") or [] if re.match(r"(\d+)% chance", w)), None)
        if chance:
            val, name = chance.group(1) + "%", "Chance"
        else:
            nums = NUM.findall(o["text"] or "")
            if len(nums) != 1:
                continue
            v, unit, name = float(nums[0][0].replace(",", "")), nums[0][1], _heading(o)
            if re.search(r"(?i)speed", name) and abs(v) < 1:
                v, unit = v * 100, "%"            # speed multipliers are fractions
            elif name == "Damage":
                unit = "%"                        # the damage bonus total is in percent
            val = signed(v, unit)
            name = label or name
        found.setdefault((word, name), {})[k] = val
    out = []
    for (word, name), vals in found.items():
        if len(vals) < 3:
            continue
        ks = sorted(vals)
        t = _table(to, (word, False, word == "Enemies fighting you nearby"), ks, [label or name], [[vals[k] for k in ks]], False)
        if t:
            out.append(t)
    return out


def _streak_value(to, outs, label):
    """An effect that uses the kill streak itself as its size: 1 kill = 1, up to 10."""
    for o in outs:
        r = o.get("records") or {}
        if r.get("curveInput") == "Kill Streak" and not o.get("curve") and not r.get("magnitude"):
            return [_table(to, INPUTS["Kill Streak"], range(1, 11), [label or "Bonus"],
                           [[f"+{i}" + ("%" if "Resistance" in (r.get("actorValue") or "") else "") for i in range(1, 11)]], False)]
    return []


def _per_piece(to, outs, text, label):
    if not any("rmour" in t for t in to):
        return []
    # the checked wording says it adds up: "+5% ... for each piece worn, up to +25% with all 5 pieces"
    m = re.search(r"([+-]?\d[\d,]*(?:\.\d+)?)(%?)[^.:\n]*?\bfor each piece worn.*?up to ([+-]?\d[\d,]*(?:\.\d+)?)(%?)", text or "")
    if m:
        v, top = (float(m.group(i).replace(",", "").lstrip("+-")) for i in (1, 3))
        if abs(v * 5 - top) < 1e-6:
            sign = "-" if re.search(r"\b(less|slower|fewer)\b", text) else "+"
            return [_table(to, INPUTS["Pieces worn with this effect"], range(1, 6), [label or "Bonus"],
                           [[f"{sign}{n(v * i)}{m.group(2)}" for i in range(1, 6)]], False)]
    cols = {}
    for o in outs:
        r = o.get("records") or {}
        if o.get("curve") or r.get("conditions"):
            continue
        name = r.get("actorValue") or ""
        flat = ADDS.match(name) or (o["kind"] == "stat" and "Resistance" in (o["text"] or ""))
        nums = NUM.findall(o["text"] or "")
        if flat and len(nums) == 1 and nums[0][0].startswith("+"):
            cols.setdefault(float(nums[0][0].replace(",", "")), (_heading(o), nums[0][1]))
    if len(cols) != 1:
        return []
    (v, (h, unit)), = cols.items()
    return [_table(to, INPUTS["Pieces worn with this effect"], range(1, 6), [label or h],
                   [[signed(v * i, unit) for i in range(1, 6)]], False)]


def _written_steps(to, text, label):
    """'1 charge = +50%' lines, or '+5% damage per stack, up to 9 extra stacks (+45%)'."""
    rows = [re.split(r"\s=\s", l, maxsplit=1) for l in (text or "").split("\n") if re.search(r"\d.*\s=\s.*\d", l)]
    if len(rows) >= 3:
        return [{"to": to, "head": ["Amount", label or "Bonus"], "rows": rows, "cap": rows[-1][1] + " (" + rows[-1][0] + ")", "smooth": False}]
    m = re.search(r"\+(\d+)% damage per stack, up to (\d+) extra stacks \(\+(\d+)%\)", text or "")
    if m and int(m.group(1)) * int(m.group(2)) == int(m.group(3)):
        k, top = int(m.group(1)), int(m.group(2))
        return [_table(to, ("Extra Onslaught stacks", False, False), range(1, top + 1), [label or "Damage"],
                       [[f"+{k * i}%" for i in range(1, top + 1)]], False)]
    return []


def tables(item, written, labels):
    key = f"{item['star']}|{item['name']}"
    out = []
    for g in item.get("outputs", []):
        to = g.get("appliesTo") or []
        side = "A" if any("rmour" in t for t in to) else "W"
        label = labels.get(f"{key}|{side}") or labels.get(key)
        text = next((d["text"] for d in written or [] if not d.get("to") or set(d["to"]) & set(to)), "")
        outs = [o for o in g.get("outputs", []) if not o.get("internal")]
        got = (_curve_tables(to, outs, label, any("eapon" in t for t in item.get("appliesTo") or [])) or _step_tables(to, outs, label) or _streak_value(to, outs, label)
               or _per_piece(to, outs, text, label) or _written_steps(to, text, label))
        out += [t for t in got if t]
    return out
