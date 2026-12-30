#!/usr/bin/env python3
r"""
render_hideout_point_maps.py - maps of the hidden buttons and the wildcard enemy
spawn in each Hideout, drawn from the game files (27 Dec 2026).

Nothing is typed per Hideout: what a button does is read
from its wiring in SeventySix.esm.
  trap     RedR_ButtonBox that a TrapCyclicElectricalArc listens to
  sentry   RedR_ButtonBox that HIDE03HazardSentryManagerActivator listens to
           (+ door: the sealed doors its ambush activators open)
  decon    ToggleButton_StartsOn that a DeconArch01 listens to
  bell     Bell_Free with DefaultActivateLinkedRefOnHit -> its linked enemy
  wildcard HIDEGangRoleWildcardSpawnMarker
Also mapped, from the links on each Hideout's trigger: the three spots the gang boss
can be in, the two lieutenant spots linked to each of those (30 Dec 2026), the three miniboss spots and the three spots The Drifter can appear.

Run render_hideout_cache_maps.py FIRST: this reads data/hideouts/caches_<channel>.tsv.
Usage (from dfbnb-data):
  python src\render_hideout_point_maps.py [--live] [--data <Data folder>] [--out <folder>]
Drawn on Mappalachia's pictures (hideout_cell_map.py). Default --out: Guides and
Stuff\.Hideouts , one folder per Hideout (01 Full Maps (4096) / 03 Region Tiles).
Upload both to /wp-content/uploads/guide-images/hideouts/<hideout>/
Also writes, read by build_hideouts_json.py:
  data/hideouts/points_<channel>.tsv    every point above
  data/hideouts/settings_<channel>.tsv  recommended level on each lead's "Begin ... Hideout?"
                                        message, and the numbers set on the Hideout quest's
                                        script (in no export)
"""
import argparse, csv, math, os, re, struct, sys
HERE = os.path.dirname(os.path.abspath(__file__)); REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE); sys.path.insert(0, os.path.join(REPO, "tools"))
import esm_reader as R
import hideout_cell_map as hm
import render_hideout_cache_maps as cm

DEFAULT_OUT = os.path.join(os.path.expanduser("~"), "OneDrive", "Guides and Stuff", ".Hideouts")
LABEL = {"trap": "Electric trap button", "sentry": "Sentry Bot button", "door": "Sentry Bot door",
         "decon": "Decontamination button", "bell": "Bell", "wildcard": "Wildcard enemy spawn"}
GAME_UNITS_PER_M = 70.0


def u32(d, i=0):
    return struct.unpack_from("<I", d, i)[0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--data", default=None)
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--only", default="", help="slugs to draw, comma separated (the TSV always has them all)")
    a = ap.parse_args()
    ch = "live" if a.live else "pts"
    cp = os.path.join(REPO, "data", "hideouts", f"caches_{ch}.tsv")
    if not os.path.exists(cp):
        print(f"[point-maps] {cp} is missing - run render_hideout_cache_maps.py first."); return 1
    cells = {}
    with open(cp, encoding="utf-8") as fh:
        for r in csv.DictReader(fh, delimiter="\t"):
            c = cells.setdefault(int(r["cell"], 16), {"name": r["hideout"], "slug": r["slug"], "caches": []})
            c["caches"].append((int(r["n"]), (float(r["X"]), float(r["Y"]), float(r["Z"]))))
    esm = R.Esm(a.data or cm.DATA[ch], cm.BASE_SIGS + ["KYWD", "NPC_", "LVLN", "MESG", "QUST"])
    esm.world_record(int(next(iter(cells))))            # builds the world index
    ids = [f for f, (s, o, cell, w) in esm._world.items() if cell in cells]
    esm.prefetch_world(ids)
    refs = {}
    for f in ids:
        _s, rec, cell, _w = esm.world_record(f)
        nm, d = rec.first("NAME"), rec.first("DATA")
        if nm and d:
            refs[f] = {"b": u32(nm), "e": esm.edid_of(u32(nm)) or "", "p": struct.unpack_from("<3f", d, 0), "c": cell, "r": rec}
    listeners = {}                                       # button -> what is wired to it
    for f, x in refs.items():
        for t, d in x["r"].subs:
            if t == "XAPR":
                listeners.setdefault(u32(d), []).append(f)

    def linked(f):
        return [(esm.edid_of(u32(d)) or "", u32(d, 4)) for t, d in refs[f]["r"].subs if t == "XLKR" and len(d) >= 8]

    pts, extra = {c: [] for c in cells}, {c: {"arc": {}} for c in cells}
    for f, x in refs.items():
        wired = [refs[w]["e"] for w in listeners.get(f, []) if w in refs]
        kind = target = ""
        if x["e"] == "RedR_ButtonBox":
            kind = "trap" if any(w.startswith("TrapCyclicElectricalArc") for w in wired) else \
                   "sentry" if "HIDE03HazardSentryManagerActivator" in wired else ""
            if kind == "trap":
                arcs = [refs[w]["p"] for w in listeners[f] if refs[w]["e"].startswith("TrapCyclic")]
                extra[x["c"]]["arc"][f] = tuple(sum(q[i] for q in arcs) / len(arcs) for i in range(3))
        elif x["e"] == "ToggleButton_StartsOn" and any(w.startswith("DeconArch") for w in wired):
            kind = "decon"
        elif x["e"] == "HIDE03HazardSentryAmbushActivator":
            for _k, t in linked(f):
                if t in refs and esm.sig_of(refs[t]["b"]) == "DOOR":
                    pts[x["c"]].append({"kind": "door", "f": t, "p": refs[t]["p"], "target": ""})
        elif x["e"] == "Bell_Free" and b"defaultactivatelinkedrefonhit" in (x["r"].first("VMAD") or b"").lower():
            for g, y in refs.items():
                if y["c"] == x["c"] and esm.sig_of(y["b"]) == "NPC_" and any(t == f for _k, t in linked(g)):
                    kind = "bell"; full = esm.get(y["b"]).first("FULL"); target = esm.lstring(full) if full else ""
        elif x["e"] == "HIDEGangRoleWildcardSpawnMarker":
            kind = "wildcard"
        if kind:
            pts[x["c"]].append({"kind": kind, "f": f, "p": x["p"], "target": target})
        for k, t in linked(f):
            m = re.match(r"^(HideLinkBossConfig|HIDEMinibossSpawn|HIDE_Drifter_Spawn)0?(\d)", k, re.I)
            if m and t in refs:
                grp = {"hidelinkbossconfig": "boss", "hideminibossspawn": "miniboss", "hide_drifter_spawn": "drifter"}[m.group(1).lower()]
                pts[x["c"]].append({"kind": grp, "f": t, "p": refs[t]["p"], "target": "", "n": int(m.group(2))})
                if grp == "boss":            # each boss spot links to its own two lieutenant spots
                    for k2, t2 in linked(t):
                        if re.match(r"^HIDELinkLieutenant[A-Z]Keyword$", k2) and t2 in refs:
                            pts[x["c"]].append({"kind": "lieutenant", "f": t2, "p": refs[t2]["p"], "target": "", "n": int(m.group(2))})

    os.makedirs(a.out, exist_ok=True)
    out = []
    order = {"decon": 1}          # red buttons / the bell first, lowest first, west to east
    for c, h in sorted(cells.items(), key=lambda kv: kv[1]["name"]):
        m, sl = hm.CellMap(c), h["slug"]
        if a.only and sl not in a.only.split(","):          # listed in the TSV, not redrawn
            m.full = m.close = lambda *_a, **_k: None
        big, tiles = hm.folders(a.out, h["name"])
        btn = sorted((q for q in pts[c] if q["kind"] in ("sentry", "trap", "bell", "decon")),
                     key=lambda q: (order.get(q["kind"], 0), round(q["p"][2] / 200), q["p"][0]))
        doors = sorted((q for q in pts[c] if q["kind"] == "door"), key=lambda q: (q["p"][2], q["p"][0]))
        wild = [q for q in pts[c] if q["kind"] == "wildcard"]
        spots = [q for q in pts[c] if q["kind"] in ("boss", "lieutenant", "miniboss", "wildcard", "drifter")]
        for lst in (btn, doors, wild):
            for i, q in enumerate(lst, 1):
                q["n"] = i
        # buttons: one full map (+ the doors and the trap they control), one close-up each
        marks = [m.mark(q["p"], hm.AMBER, text=str(q["n"])) for q in btn]
        legend = []
        for k in dict.fromkeys(q["kind"] for q in btn):
            ns = [str(q["n"]) for q in btn if q["kind"] == k]
            legend.append((f"{', '.join(ns)} = {LABEL[k]}{'s' if len(ns) > 1 else ''}", None))
        extra_l = []
        for q in doors:
            marks.append(m.mark(q["p"], hm.RED, "square"))
        if doors:
            extra_l.append((LABEL["door"] + ("s" if len(doors) > 1 else ""), None, hm.RED, "square"))
        for p in extra[c]["arc"].values():
            marks.append(m.mark(p, hm.CYAN, "diamond"))
            extra_l.append(("Electric trap", None, hm.CYAN, "diamond"))
        if btn:
            m.full(f"{h['name']} - Buttons", legend + extra_l, marks, os.path.join(big, f"{sl}-button-locations-map.jpg"))
        for q in btn:
            q["map"] = f"{sl}-button-{q['n']}-map.jpg"
            m.close(f"{h['name']} - Button {q['n']}", [(LABEL[q["kind"]], None)], q["p"], marks, os.path.join(tiles, q["map"]))
        boss = [m.mark(q["p"], hm.RED, "diamond") for q in spots if q["kind"] == "boss"]
        for q in wild:
            wm = [m.mark(q["p"], hm.AMBER)] + boss
            wl = [(LABEL["wildcard"], None), (f"Boss (spawns at 1 of these {len(boss)})", None, hm.RED, "diamond")]
            m.full(f"{h['name']} - Wildcard Enemy", wl, wm, os.path.join(big, f"{sl}-wildcard-spawn-map.jpg"))
            q["map"] = f"{sl}-wildcard-close-up-map.jpg"
            m.close(f"{h['name']} - Wildcard Enemy", [wl[0], ("Boss spot", None, hm.RED, "diamond")], q["p"], wm, os.path.join(tiles, q["map"]))
        shown = [q for q in spots if m.inside(q["p"])]      # one Vault 63 miniboss marker sits 130 m outside the building
        if shown:
            lt = any(q["kind"] == "lieutenant" for q in shown)      # then boss and lieutenants share a number
            col = {"boss": (hm.RED, "diamond", "Boss"), "lieutenant": (hm.BLUE, "circle", "Lieutenants"), "miniboss": (hm.AMBER, "circle", "Miniboss"), "wildcard": (hm.WHITE, "star", "Wildcard enemy"), "drifter": (hm.PURPLE, "square", "The Drifter")}
            m.full(f"{h['name']} - Boss Spots", [("Lieutenants (same number as their boss)" if k == "lieutenant" else col[k][2] if n == 1 else f"{col[k][2]} (spawns at 1 of these {n})", None, col[k][0], col[k][1])
                    for k in col for n in [sum(q["kind"] == k for q in shown)] if n],
                   [dict(m.mark(q["p"], *col[q["kind"]][:2]), num=q["n"] if lt and q["kind"] in ("boss", "lieutenant") else None) for q in shown],
                   os.path.join(big, f"{sl}-boss-spots-map.jpg"), crowded=True)
        for q in btn + doors + wild + [q for q in spots if q["kind"] != "wildcard"]:
            near = [n for n, p in h["caches"] if abs(p[2] - q["p"][2]) < 160]
            bs = [b["p"] for b in spots if b["kind"] == "boss"]
            bs = [b for b in bs if abs(b[2] - q["p"][2]) < 160] or bs      # one on the same floor if there is one
            out.append([h["name"], sl, q["kind"], q["n"], q["target"], q.get("map", ""), ",".join(map(str, near)),
                        round(min((math.dist(q["p"], b) for b in bs), default=0) / GAME_UNITS_PER_M), "%08X" % q["f"]] + ["%.1f" % v for v in q["p"]] + [hm.floor_name(c, q["p"][2]), int(m.inside(q["p"]))])
    tsv = os.path.join(REPO, "data", "hideouts", f"points_{ch}.tsv")
    with open(tsv, "w", encoding="utf-8", newline="\n") as fh:
        w = csv.writer(fh, delimiter="\t", lineterminator="\n")
        w.writerow(["hideout", "slug", "kind", "n", "target", "map", "same_floor_caches", "metres_to_boss_spot", "ref", "X", "Y", "Z", "floor", "on_map"])
        w.writerows(out)
    print(f"[point-maps] {tsv}  {len(out)} points")
    write_settings(esm, os.path.join(REPO, "data", "hideouts", f"settings_{ch}.tsv"))
    return 0


def write_settings(esm, path):
    out = []
    for f in esm.index:
        e = esm.edid_of(f) or ""
        if esm.sig_of(f) == "MESG" and e.startswith("HIDELeadUseMessage"):
            d = esm.get(f).first("DESC")
            m = re.search(r"Recommended level\D*(\d+)", (esm.lstring(d) if d else "") or "", re.I)
            if m:
                out.append(["recommended_" + e[len("HIDELeadUseMessage"):], m.group(1), e])
        elif e == "HIDEHideoutQuest":
            v = esm.get(f).first("VMAD") or b""
            for k in ("iMinibossChanceHard", "fPercentOfGangMutated", "fPercentOfBackfillMutated"):
                i = v.find(k.encode())
                if i > 0:                                 # name, type (3 int / 4 float), status, value
                    i += len(k)
                    out.append([k, "%g" % struct.unpack_from("<i" if v[i] == 3 else "<f", v, i + 2)[0], e])
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        w = csv.writer(fh, delimiter="\t", lineterminator="\n")
        w.writerow(["setting", "value", "record"]); w.writerows(sorted(out))
    print(f"[point-maps] {path}  {len(out)} settings")


if __name__ == "__main__":
    sys.exit(main())
