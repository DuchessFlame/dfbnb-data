#!/usr/bin/env python3
r"""
read_hideout_enemies_lore.py - what each Hideout enemy IS, which legendary effects
work on it, what wildlife each Hideout has, and every note / holotape / terminal
inside, read from SeventySix.esm (27 Dec 2026). None of this is in an export.

Needs the game files, so it runs on the PC and its output is committed:
  data/hideouts/enemy_types_<channel>.tsv  one row per HIDE_ enemy
  data/hideouts/wildlife_<channel>.tsv     which wildlife each Hideout's cell spawns
  data/hideouts/lore_<channel>.json        notes, holotapes, terminals with their text

Enemy type = the ActorType keywords on the enemy and its race. An effect works when
the game's own check matches those keywords:
  weapons  PERK STAT_DamageVsPerk: each "Damage to X" stat and the types it accepts,
           joined to the effect that raises the stat (OMOD properties export)
  armour   the PERK each effect adds and the type it tests
  The two can differ: Assassin's weapons test the HumanRace itself, so they miss
  The Drifter (own race), while Assassin's armour tests the Human type and works.
So a new effect or a changed check comes through by itself.

Run render_hideout_cache_maps.py first (caches_<channel>.tsv names the cells).
  python src\read_hideout_enemies_lore.py [--live] [--data <Data folder>]
"""
import argparse, csv, json, os, re, struct, sys
from collections import Counter, defaultdict
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE); sys.path.insert(0, os.path.join(REPO, "tools"))
import esm_reader as R
import tsv_source
import render_hideout_cache_maps as cm

SIGS = ["NPC_", "RACE", "KYWD", "PERK", "AVIF", "BOOK", "NOTE", "TERM", "SCEN", "QUST", "DIAL", "INFO"] + cm.BASE_SIGS
# keyword -> (type players know, what it is exactly). First match wins; most exact first.
TYPES = [("SentryBot", "Robot", "Sentry Bot"), ("Assaultron", "Robot", "Assaultron"), ("Protectron", "Robot", "Protectron"),
         ("MrHandy", "Robot", "Mr. Handy"), ("Robobrain", "Robot", "Robobrain"), ("Eyebot", "Robot", "Eyebot"),
         ("Liberator", "Robot", "Liberator"), ("Turret", "Robot", "Turret"), ("Robot", "Robot", ""),
         ("SuperMutant", "Super Mutant", ""), ("Scorched", "Scorched", ""),
         ("FeralGhoulGlowingOne", "Ghoul", "Glowing One"), ("FeralGhoul", "Ghoul", "Feral"), ("Ghoul", "Ghoul", ""),
         ("Human", "Human", ""), ("MirelurkQueen", "Mirelurk", "Queen"), ("MirelurkKing", "Mirelurk", "King"),
         ("MirelurkHunter", "Mirelurk", "Hunter"), ("Mirelurk", "Mirelurk", ""), ("Mothman", "Cryptid", "Mothman"),
         ("MutantHound", "Animal", "Mutant Hound"), ("YaoGuai", "Animal", "Yao Guai"), ("Molerat", "Animal", "Mole Rat"),
         ("Animal", "Animal", ""), ("RadScorpion", "Insect", "Radscorpion"), ("CaveCricket", "Insect", "Cave Cricket"),
         ("Bloatfly", "Insect", "Bloatfly"), ("Bug", "Insect", ""), ("Deathclaw", "Creature", "Deathclaw"),
         ("Floater", "Creature", "Floater"), ("RadHog", "Creature", "Radhog"), ("Gulper", "Creature", "Gulper"),
         ("Alien", "Alien", ""), ("Creature", "Creature", "")]


def u32(d, i=0):
    return struct.unpack_from("<I", d, i)[0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true"); ap.add_argument("--data", default=None)
    a = ap.parse_args()
    ch = "live" if a.live else "pts"
    out = lambda n: os.path.join(REPO, "data", "hideouts", n)
    esm = R.Esm(a.data or cm.DATA[ch], sorted(set(SIGS)))
    n = lambda f: esm.edid_of(f) or ""
    ids = {n(f): f for f in esm.index if n(f)}

    def text(rec, tag):
        d = rec.first(tag)
        return re.sub(r"\r\n?", "\n", (esm.lstring(d) if d and len(d) == 4 else "") or "").strip()

    def kws(rec):
        d = rec.first("KWDA") or b""
        return [n(u32(d, i)) for i in range(0, len(d) - 3, 4)]

    # -- which legendary effect works on which ActorType keyword ----------------
    stat_types, cur = {}, []
    for t, d in esm.get(ids["STAT_DamageVsPerk"]).subs:
        if t == "PRKE":
            cur = []
        elif t == "CTDA" and struct.unpack_from("<H", d, 8)[0] in (560, 69):   # HasKeyword / GetIsRace
            cur.append(n(u32(d, 12)))
        elif t == "EPF3":
            stat_types[n(u32(d))] = list(cur)
    full = {r["OMOD_EDID"]: (r.get("FULL") or "").strip() for r in rows("OMOD_Export_*.tsv", ch, ("Properties", "Refs", "Keywords", "Prop"))}
    works = defaultdict(lambda: {"weapon": set(), "armour": set()})
    for r in rows("OMOD_Export_*_Properties.tsv", ch):
        e = r["OMOD_EDID"]
        m = re.match(r"^mod_Legendary_(Weapon|Armor|PowerArmor)\d_", e)
        if not m or not full.get(e):
            continue
        v = (r.get("Value1") or "").split(" ")[0]
        if m.group(1) == "Weapon" and v in stat_types:
            works[full[e]]["weapon"].update(stat_types[v])
        elif m.group(1) != "Weapon" and r.get("PropertyName") == "Perk" and v in ids:
            c = [n(u32(d, 12)) for t, d in esm.get(ids[v]).subs if t == "CTDA" and struct.unpack_from("<H", d, 8)[0] == 560
                 and struct.unpack_from("<f", d, 4)[0] == 1.0]
            works[full[e]]["armour"].update(x for x in c if x.startswith("ActorType"))
    works = {k: v for k, v in works.items() if v["weapon"] or v["armour"]}

    # -- enemies ------------------------------------------------------------------
    got = []
    for e, f in sorted(ids.items()):
        if esm.sig_of(f) != "NPC_" or not e.startswith("HIDE_") or "Collectron" in e:
            continue
        rec = esm.get(f); race = rec.first("RNAM")
        k = set(kws(rec))
        if race and u32(race) in esm.index:
            k |= set(kws(esm.get(u32(race)))) | {n(u32(race))}
        at = {x[len("ActorType"):] for x in k if x.startswith("ActorType")}
        ty = next(((b, c) for a_, b, c in TYPES if a_ in at), None)
        if not ty:
            continue
        w = sorted(x for x, v in works.items() if v["weapon"] & k)
        ar = sorted(x for x, v in works.items() if v["armour"] & k)
        got.append(["%08X" % f, e, ty[0], ty[1], "|".join(w), "|".join(ar)])
    write(out(f"enemy_types_{ch}.tsv"), ["NPC_FormID", "NPC_EDID", "type", "kind", "weapon_effects", "armour_effects"], got)

    # -- per Hideout: wildlife + lore ----------------------------------------------
    cells = {}
    with open(out(f"caches_{ch}.tsv"), encoding="utf-8") as fh:
        for r in csv.DictReader(fh, delimiter="\t"):
            cells[int(r["cell"], 16)] = (r["hideout"], r["slug"])
    esm.world_record(next(iter(cells)))
    refs = [f for f, (s, o, c, w) in esm._world.items() if c in cells]
    esm.prefetch_world(refs)
    info_of = {}                       # DIAL -> its INFOs (they follow it in the file)
    order = sorted(((esm.index[f] if not isinstance(esm.index[f], tuple) else esm.index[f][-1], f) for f in esm.index
                    if esm.sig_of(f) in ("DIAL", "INFO")))
    last = None
    for _o, f in order:
        if esm.sig_of(f) == "DIAL":
            last = f; info_of[f] = []
        elif last:
            info_of[last].append(f)
    wild, lore, seen = Counter(), {}, set()
    for f in refs:
        s, rec, c, _w = esm.world_record(f)
        nm = rec.first("NAME")
        if not nm:
            continue
        b = u32(nm); e = n(b); sig = esm.sig_of(b); d = rec.first("DATA")
        m = re.match(r"^HIDEWildlife(\w+?)SpawnMarker$", e)
        if m:
            tok = m.group(1)
            hit = next((x for x in (f"HIDE_WL_{tok}", f"HIDE_WL_{re.sub(r'^(ForeverFarm|ImmortalityCenter|SkylineCaverns)', '', tok)}") if x in ids), None)
            if hit:
                wild[(cells[c], hit, "spawn")] += 1
        elif s == "ACHR" and e.startswith("HIDE_WL_"):
            wild[(cells[c], e, "placed")] += 1
        elif sig in ("BOOK", "NOTE", "TERM") and e.startswith("HIDE") and (c, b) not in seen:
            seen.add((c, b))
            br = esm.get(b)
            item = {"id": "%08X" % b, "edid": e, "name": text(br, "FULL"), "kind": {"BOOK": "Note", "NOTE": "Holotape", "TERM": "Terminal"}[sig],
                    "ref": "%08X" % f, "pos": [round(v, 1) for v in struct.unpack_from("<3f", d)], "parts": []}
            if sig == "BOOK":
                item["parts"] = [{"head": "", "text": clean(text(br, "DESC"))}]
            elif sig == "NOTE":
                sc = br.first("SNAM")
                lines = []
                if sc and u32(sc) in esm.index:
                    for _t, x in esm.get(u32(sc)).subs:
                        if len(x) == 4 and u32(x) in info_of:
                            for i in info_of[u32(x)]:
                                lines += [clean(esm.lstring(v)) for t, v in esm.get(i).subs if t == "NAM1" and len(v) == 4]
                item["parts"] = [{"head": "", "text": "\n".join(x for x in lines if x)}]
            else:
                item["parts"] = terminal(esm, n, b, text, set())
            item["parts"] = [p for p in item["parts"] if p["text"]]
            if item["parts"]:
                lore.setdefault(cells[c][1], []).append(item)
    write(out(f"wildlife_{ch}.tsv"), ["hideout", "slug", "NPC_EDID", "how", "count"],
          sorted([k[0][0], k[0][1], k[1], k[2], v] for k, v in wild.items()))
    for v in lore.values():
        v.sort(key=lambda i: (["Terminal", "Note", "Holotape"].index(i["kind"]), i["name"]))
    with open(out(f"lore_{ch}.json"), "w", encoding="utf-8", newline="\n") as fh:
        json.dump(lore, fh, indent=1, ensure_ascii=False)
    print("[hideout-files] effects:", {k: sorted(x[9:] for x in v["weapon"] | v["armour"]) for k, v in works.items()})
    print("[hideout-files]", len(got), "enemies;", sum(wild.values()), "wildlife spots;", {k: [(i["kind"], i["name"], sum(len(p["text"]) for p in i["parts"])) for i in v] for k, v in lore.items()})
    return 0


def terminal(esm, n, f, text, done, head=""):
    """Every page of a terminal: this record's entries, then the submenus it opens."""
    if f in done or f not in esm.index:
        return []
    done.add(f)
    out, label = [], ""
    for t, d in esm.get(f).subs:
        if t == "ITXT" and len(d) == 4:
            label = clean(esm.lstring(d) or "")
        elif t == "UNAM" and len(d) == 4:
            body = clean(esm.lstring(d) or "")
            if len(body) > 25 and "failed to retrieve" not in body:
                out.append({"head": label, "text": body})
        elif t == "TNAM" and len(d) == 4 and esm.sig_of(u32(d)) == "TERM":
            out += terminal(esm, n, u32(d), text, done, label)
    return out


def clean(t):
    t = re.sub(r"\r\n?", "\n", t or "")
    t = re.sub(r"<br\s*/?>", "\n", t, flags=re.I)
    t = re.sub(r"<[^>]+>|\[pagebreak\]", "", t)
    t = re.sub(r"^[=\-_]{6,}$", "", t, flags=re.M)
    return re.sub(r"\n{3,}", "\n\n", re.sub(r"[ \t]+\n", "\n", t)).strip()


def rows(pattern, ch, exclude=None):
    csv.field_size_limit(10 ** 9)
    with open(tsv_source.newest(pattern, channel=ch, exclude=exclude), encoding="utf-8", errors="replace") as fh:
        yield from csv.DictReader(fh, delimiter="\t")


def write(path, head, body):
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        w = csv.writer(fh, delimiter="\t", lineterminator="\n"); w.writerow(head); w.writerows(body)
    print(f"[hideout-files] {path}  {len(body)} rows")


if __name__ == "__main__":
    sys.exit(main())
