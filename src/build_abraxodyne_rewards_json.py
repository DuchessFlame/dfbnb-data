#!/usr/bin/env python3
r"""
build_abraxodyne_rewards_json.py - /df/collectables/abraxodyne-intel-briefcases/checklist/

Output: dist/abraxodyne_rewards.json (--pts: dist/pts/), mounted by
df-bnb-abraxodyne-locations.js. Replaces the reward list that was typed in that
file (Duchess, 24 Dec 2026).

From the game files:
  tiers         CHAL Burn_Challenge_Lifetime_Collect_AbraxodyneChemicalBriefcase_NN
                (count TNAM, reward name MNAM, challenge name FULL; zzz tiers are cut)
  recipe rows   COBJ whose GNAM (what teaches it) is that challenge
  weapons       Unique Weapons & Armour build, matched on its challenge source
                "<challenge> (<count>)": name, picture, base weapon, unique mod,
                and the vendor + count in the replacement note
  holotapes     QUST2 _ScriptProps RewardsList[i].HolotapeReward, names from NOTE
  quest reward  GMRW Burn_SQ04_QuestReward_Final (XP, caps, plan) + the plan's COBJ
By hand: data/abraxodyne_intel_briefcases/rewards.json (tick ids, pictures, notes).

Run AFTER build_unique_weapons_armour_json.py. If the challenge or quest export has
nothing for this set, or a reward weapon can't be matched, the dist is left as it is.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
import collectable_guide as cg  # noqa: E402
from shared_images import HOLOTAPE_IMAGE  # noqa: E402

QUEST = "Burn_SQ04_DirtyLaundry"
FINAL = "Burn_SQ04_QuestReward_Final"
CHAL = "Burn_Challenge_Lifetime_Collect_AbraxodyneChemicalBriefcase_"
HAND = ROOT / "data" / "abraxodyne_intel_briefcases" / "rewards.json"
IMG = "/wp-content/uploads/guide-images/collectables/Abraxodyne-Intel-Briefcase-Locations/reward-images/"
PLAN_ICON = "/wp-content/uploads/guide-images/plan-checklist/plan-item-image.avif"
OUT = "abraxodyne_rewards.json"
# record signature -> (export, FormID column, EditorID column, name column)
EXPORTS = {
    "BOOK": ("BOOK_Export_*.tsv", "FormID", "EDID", "FULL"),
    "ARMO": ("ARMO_Export_*_SLOTS.tsv", "ARMO_FormID", "ARMO_EDID", "ARMO_FULL"),
    "CONT": ("CONT_Export_*.tsv", "FormID", "EDID", "FULL"),
    "OMOD": ("OMOD_Export_*.tsv", "OMOD_FormID", "OMOD_EDID", "FULL"),
    "WEAP": ("WEAP_Export_*_Base.tsv", "WEAP_FormID", "WEAP_EDID", "WEAP_FULL"),
    "NOTE": ("NOTE_Export_*.tsv", "NOTE_FormID", "NOTE_EDID", "FULL"),
}


def clean(s):
    return re.sub(r"\s+", " ", (s or "").replace("\u00ac", "").replace('""', '"')).strip().strip('"')


class Files:
    def __init__(self, tsv):
        self.tsv, self._c = tsv, {}

    def by_edid(self, sig):
        if sig not in self._c:
            pat, fid, ed, full = EXPORTS[sig]
            out = {}
            for r in cg.rows(cg.newest(self.tsv, pat, skip=("_Locations.tsv", "_Refs.tsv", "_Properties.tsv"))):
                e = r.get(ed) or r.get(f"{sig}_EDID") or ""
                if e:
                    out.setdefault(e.lower(), (r.get(fid) or r.get(f"{sig}_FormID") or "", e, clean(r.get(full))))
            self._c[sig] = out
        return self._c[sig]

    def record(self, title, edid):
        m = re.search(r"\((\w{4})\)$", title)
        hit = self.by_edid(m.group(1) if m else "BOOK").get(edid.lower())
        if not hit:
            print(f"  note: {edid} is not in the exports any more, left off")
            return None
        return block(title, FormID=hit[0], EDID=hit[1], FULL=hit[2])


def block(title, **kv):
    return {"t": title, "r": [[k.replace("_", " "), str(v)] for k, v in kv.items() if v]}


def vendor_note(hand, uw):
    note = hand["weapon_note"]
    for rt in uw.get("obtainRoutes") or []:
        if rt.get("route") != "Caps" or not rt.get("populated"):
            continue
        src = next((re.match(r"Source: ([^(\u2014]+?)\s*[(\u2014]", l) for l in rt.get("lines", []) if l.startswith("Source: ")), None)
        cnt = next((re.search(r"\((\d+)\)\s*$", c) for c in rt.get("conditions", []) if re.search(r"\((\d+)\)\s*$", c)), None)
        if src and cnt:
            note += " " + (hand["weapon_vendor_note"].replace("{vendor}", src.group(1))
                           .replace("{weapon}", uw["name"]).replace("{count}", cnt.group(1)))
            break
    return note


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(ROOT / "tsv"))
    ap.add_argument("--dist", default=str(ROOT / "dist"))
    ap.add_argument("--pts", action="store_true", help="write to <dist>/pts")
    a = ap.parse_args()
    tsv, dist = a.data_dir, Path(a.dist) / ("pts" if a.pts else "")
    f = Files(tsv)
    hand = json.loads(HAND.read_text(encoding="utf-8"))

    tiers = []
    for r in cg.rows(cg.newest(tsv, "CHAL_Export_*.tsv")):
        ed, need = r.get("EDID") or "", cg._num(r.get("TNAM"))
        if ed.startswith(CHAL) and need and 0 < need < 9999999:
            tiers.append((need, ed, r))
    quest = cg.quest_info(tsv, QUEST) or {}
    if not tiers or not quest.get("name"):
        print(f"{OUT}: no challenge tiers or quest in {tsv}; dist left as is")
        return 0
    uwa_p = dist / "unique_weapons_armour" / "unique_weapons_armour.json"
    uwa = json.loads(uwa_p.read_text(encoding="utf-8")).get("items", []) if uwa_p.exists() else []
    taught = {}
    for r in cg.rows(cg.newest(tsv, "COBJ_Export_*.tsv", skip=("_Refs.tsv",))):
        if r.get("GNAM_FormID") and not (r.get("COBJ_EDID") or "").startswith("zzz"):
            taught.setdefault(r["GNAM_FormID"], []).append(r)

    def cobj(fid):
        return [block("Constructible (COBJ)", FormID=c.get("COBJ_FormID"), EDID=c.get("COBJ_EDID"),
                      Creates=" ".join(x for x in (c.get("CNAM_EDID"), f"[{c['CNAM_FormID']}]" if c.get("CNAM_FormID") else "") if x))
                for c in taught.get(fid, [])]

    miles = []
    for need, ed, r in sorted(tiers, key=lambda t: t[0]):
        h = hand["tiers"].get(ed[len(CHAL):], {})
        full, name = clean(r.get("FULL")), clean(r.get("MNAM"))
        chal = block("Lifetime Challenge", FormID=r.get("FormID"), EDID=ed,
                     Threshold=f"{need} briefcase{'' if need == 1 else 's'}", Reward_name=name)
        extra = [b for b in (f.record(t, e) for t, e in h.get("records", [])) if b]
        it = {"milestone": need, "challenge": full, "type": "CAMP item", "note": h.get("note", "")}
        if r.get("RNAM") == "IconCR_Weapon":
            uw = next((w for w in uwa if w.get("sourceRef") == f"{full} ({need})"), None)
            mod = next((m for m in (uw or {}).get("uniqueMods", []) if m.get("kind") == "unique"), None)
            if not mod:
                print(f"{OUT}: no Unique Weapons & Armour entry for {full} ({need}); dist left as is")
                return 0
            base = f.by_edid("WEAP").get((uw.get("edid") or "").lower(), ("", "", ""))[2] or uw.get("base")
            it.update(name=uw["name"], type="Weapon", image=uw.get("image") or "", note=vendor_note(hand, uw),
                      weaponMod={"edid": mod["edid"], "formId": mod["formId"]},
                      tech=[chal, block("Base Weapon (WEAP)", FormID=uw.get("formId"), EDID=uw.get("edid"), FULL=base),
                            block("Unique Mod (OMOD)", FormID=mod["formId"], EDID=mod["edid"], FULL=mod["name"])] + extra)
        else:
            if any(b["t"].startswith("Outfit") for b in extra) or re.search(r"\b(Outfit|Hat|Mask|Helmet)$", name):
                it["type"] = "Outfit"
            url = f"{IMG}{h['image']}.avif" if h.get("image") else ""
            it.update(name=name, image=url if url and cg.on_server(url) else PLAN_ICON,
                      tech=[chal] + extra + cobj(r.get("FormID")))
        it["id"] = h.get("id") or "rw-" + re.sub(r"[^a-z0-9]+", "-", it["name"].lower()).strip("-")
        miles.append(it)

    q_rec = {}
    tapes = {}
    for r in cg.rows(cg.newest(tsv, "QUST2_Export_*_ScriptProps.tsv")):
        if r.get("QuestEDID") != QUEST:
            continue
        q_rec = q_rec or block("Quest", FormID=next(iter(r.values())), EDID=QUEST, FULL=quest["name"])
        m = re.fullmatch(r"RewardsList\[(\d+)\]\.HolotapeReward", r.get("Property") or "")
        if m:
            tapes[int(m.group(1)) + 1] = (r.get("Value") or "").split(":")
    names = f.by_edid("NOTE")
    tape_items = []
    for n, v in sorted(tapes.items()):
        if len(v) < 2 or v[1].lower() not in names:
            continue
        fid, ed, full = names[v[1].lower()]
        tape_items.append({"id": f"rw-tape-{n:02d}", "name": full, "formId": fid, "type": "Holotape",
                           "source": f"{quest['name']} questline",
                           "tech": [block("Holotape (NOTE)", FormID=fid, EDID=ed, FULL=full, Type="Voice holotape"), q_rec]})

    rw, hq = cg.gmrw_reward(tsv, FINAL), hand["quest_reward"]
    plan = next((f.by_edid("BOOK")[e.lower()] for e in rw["items"] if e.lower() in f.by_edid("BOOK")), None)
    if not tape_items or rw["xp"] is None:
        print(f"{OUT}: holotapes or the final quest reward missing from {tsv}; dist left as is")
        return 0
    rewards = [["XP (base)", str(rw["xp"])], ["Caps (base)", str(rw["caps"] or 0)]]
    if rw["lists"]:
        rewards.append(["Also", hq["also"]])
    if plan:
        rewards.append(["Plan", re.sub(r"^Plan: ", "", plan[2])])
    quest_item = {"id": hq["id"], "name": hq["name"], "type": "Questline reward", "image": f"{IMG}{hq['image']}.avif",
                  "source": f"{quest['name']} questline", "obtain": f"Awarded for completing the {quest['name']} questline.",
                  "rewards": rewards,
                  "tech": [q_rec] + ([block("Plan (recipe)", FormID=plan[0], EDID=plan[1], FULL=plan[2])] + cobj(plan[0]) if plan else [])}

    doc = {"_meta": {"built_by": "src/build_abraxodyne_rewards_json.py", "channel": "pts" if a.pts else ""},
           "set": "abraxodyne-intel-briefcases", "quest": quest["name"], "quest_edid": QUEST,
           "holotape_image": HOLOTAPE_IMAGE,
           "groups": [{"label": "Lifetime Challenge Rewards", "items": miles},
                      {"label": f"{quest['name']} Questline", "loreKey": "tapes", "items": tape_items},
                      {"label": "Quest Reward", "isQuest": True, "items": [quest_item]}]}
    ids = [i["id"] for g in doc["groups"] for i in g["items"]]
    if len(ids) != len(set(ids)):
        raise SystemExit(f"{OUT}: two rewards share a tick id")
    dist.mkdir(parents=True, exist_ok=True)
    with open(dist / OUT, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(doc, fh, indent=1, ensure_ascii=False)
    print(f"{OUT}: {len(miles)} tiers, {len(tape_items)} tapes, quest reward -> {dist / OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
