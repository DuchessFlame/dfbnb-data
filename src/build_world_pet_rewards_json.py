#!/usr/bin/env python3
r"""
build_world_pet_rewards_json.py - World Pets - Leveling Rewards checklist data.

  PGTR export (tools/export_pgtr_from_esm.py)  -> the 4 level-up tracks, level by level
  GMRW export                                  -> what each reward record gives
  ENTM export                                  -> cosmetic / icon / title names + store icon
  ARMO export                                  -> pet buff item names
      -> dist/world_pet_rewards.json   (--pts: dist/pts/world_pet_rewards.json)
      -> df-bnb-world-pet-rewards.js   (/df/pets/world-pets/world-pets-leveling-rewards/)

Built 13 Nov 2026. Nothing on the page is typed in: names and descriptions are the
game's own Pet Progression text (PGTR NAM1 / NAM3), levels are PGTR NAM0.

PICTURES (Duchess's rule: transparent store icon for items)
  - Pet / player apparel: the transparent store icon from the ENTM (ETIP + ETDI),
    named <texture name>.avif, in the shared folder for that kind of item
    (Duchess, 16 Nov 2026 - one home per item type, see apparel_dir()):
      worldpets_reward_apparel_pet_*     -> camp-items/camp-pets/camp-pet-apparel/
      worldpets_reward_apparel_outfit_*  -> plan-checklist/apparel/   (Handler outfits)
      worldpets_reward_skin_backpack*    -> plan-checklist/backpack/  (backpacks + flair)
  - Player icons: the Atom Shop player-icon art already on the server
    (guide-images/atom-shop/player-icons/<texture>.avif) - no second copy.
  - Titles, buffs, Pet Carrier, Pet Prowess, currency: the game's own Pet
    Progression picture (textures/interface/petprogression/wpimg*.dds), named
    after the entry's WorldPets_Img_* keyword, in pets/world-pets/pet-leveling-images/.
  Every item also carries imageFallback = its wpimg picture.

"ALREADY OWN THIS?" CAPS LINE (Duchess, 30 Nov 2026 - Mia #1179)
  Pet levels are per species and account-wide, so you can't earn the same level reward
  twice. The alt reward (+N Caps, "... already claimed") only matters when the unlock
  can also come from somewhere else. other_sources() reads SeventySix.esm (esm_refs,
  xEdit's Referenced By) for every record that grants the ENTM, or the title / icon /
  recipe it unlocks, apart from its own WorldPets_LvReward_* record. alt.otherSources
  lists them; the page shows the Caps line only when that list isn't empty, so the line
  comes back by itself if a patch adds another source. No ESM found -> the previous
  build's otherSources are kept (pass --esm-data <...\Data> to point at the game).

LIVE vs PTS: when a channel has no PGTR export (World Pets not live yet) the JSON is
written with species = [] and the renderer falls back to the PTS file.
"""
from __future__ import annotations

import argparse
import csv
import datetime
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import tsv_source  # noqa: E402

SERVER = "https://theduchessflame.com/wp-content/uploads/guide-images/"
IMG_DIR = SERVER + "pets/world-pets/pet-leveling-images/"   # wpimg* Pet Progression pictures
PET_APPAREL_DIR = SERVER + "camp-items/camp-pets/camp-pet-apparel/"
OUTFIT_DIR = SERVER + "plan-checklist/apparel/"
BACKPACK_DIR = SERVER + "plan-checklist/backpack/"
ICON_DIR = SERVER + "atom-shop/player-icons/"
SPECIES = [("cat", "Cat"), ("dog", "Dog"), ("radhog", "Radhog"), ("deathclaw", "Deathclaw")]
SP_SHORT = {"deathclaw": "dc"}

# Page "Type" groups (filter bar + pill), from the game's own category text.
TYPE_OF = {
    "Pet Buff": ("buff", "Pet Buff"),
    "Pet Buff (upgrade)": ("buff", "Pet Buff"),
    "Carry Capacity": ("buff", "Pet Carrier"),
    "Carry Capacity (upgrade)": ("buff", "Pet Carrier"),
    "Combat Upgrade": ("buff", "Pet Prowess"),
    "Pet Apparel": ("apparel", "Pet Apparel"),
    "Player Apparel": ("apparel", "Player Apparel"),
    "Player Icon": ("icon", "Player Icon"),
    "Player Title": ("title", "Player Title"),
    "Currency": ("currency", "Currency"),
    "Items": ("currency", "Items"),
}



def currency_name(s):
    """"Caps (100)" / "+350 Caps" -> "100 Caps" / "350 Caps" (Duchess, 28 Nov 2026:
    one style on every reward page, as World Pet Challenges already shows)."""
    m = re.match(r"^\+?\s*([\d,]+)\s+(Caps|Atoms|Gold Bullion|Stamps|Treasury Notes)$", s or "")
    if m:
        return f"{m.group(1)} {m.group(2)}"
    m = re.match(r"^(Caps|Atoms|Gold Bullion|Stamps|Treasury Notes)\s*\(([\d,]+)\)$", s or "")
    return f"{m.group(2)} {m.group(1)}" if m else s

def apparel_dir(tex_name):
    """Server folder for a reward's store icon, by its texture name."""
    if tex_name.startswith("worldpets_reward_apparel_pet_"):
        return PET_APPAREL_DIR
    if tex_name.startswith("worldpets_reward_apparel_outfit_"):
        return OUTFIT_DIR
    if tex_name.startswith("worldpets_reward_skin_backpack"):
        return BACKPACK_DIR
    return IMG_DIR


def read_tsv(path):
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))


def clean(s):
    s = (s or "").replace("�", "★").strip()
    return re.sub(r"\s+", " ", s)


def wpimg_name(kw):
    """WorldPets_Img_Deathclaw_MeatLover01 -> wpimgdcmeatlover01 (the texture's file name)."""
    if not kw:
        return ""
    n = kw.lower().replace("worldpets_img_", "").replace("_", "").replace("deathclaw", "dc")
    if n.startswith("allpetcarrier"):
        n = n[3:]  # the carrier pictures have no "all" in the file name
    return "wpimg" + n


def esm_data_dir(pts, given=None):
    """The game's Data folder for this channel (SeventySix.esm), or None."""
    game = "Fallout 76 Playtest" if pts else "Fallout76"
    for d in (given, os.environ.get("DFBNB_ESM_DATA"),
              "D:/steamlibrary/steamapps/common/%s/Data" % game,
              os.path.expanduser("~/mnt/%s/Data" % game)):
        if d and os.path.isfile(os.path.join(d, "SeventySix.esm")):
            return d
    return None


# Records that point at an entitlement without giving it to you.
NOT_A_SOURCE = {"FLST"}            # e.g. Workshop_PTSEntitlementWhitelist
UNLOCKED_BY_ENTM = {"COBJ", "PLYT", "AVTR"}   # what the entitlement unlocks


def other_sources(data_dir, ent_reward):
    """{ENTM FormID (hex): ["SIG EDID", ...]} - every record that also gives the unlock.
    ent_reward: {ENTM FormID (hex): its own GMRW WorldPets_LvReward EDID}."""
    sys.path.insert(0, os.path.join(ROOT, "tools"))
    import esm_reader  # noqa: E402
    import esm_refs  # noqa: E402
    esm = esm_reader.Esm(data_dir, ["ENTM"])
    ents = {int(k, 16): v for k, v in ent_reward.items()}
    refs, info = esm_refs.referenced_by(esm, set(ents))
    unlocked = {f: [r for r in refs.get(f, []) if info[r][0] in UNLOCKED_BY_ENTM] for f in ents}
    all_unl = {r for v in unlocked.values() for r in v}
    refs2, info2 = esm_refs.referenced_by(esm, all_unl) if all_unl else ({}, {})
    out = {}
    for f, own in ents.items():
        found = []
        for r in refs.get(f, []):
            sig, edid = info[r][0], info[r][1]
            if sig in NOT_A_SOURCE or sig in UNLOCKED_BY_ENTM or edid == own:
                continue
            found.append("%s %s" % (sig, edid))
        mine = set(unlocked[f])
        for u in mine:
            for r in refs2.get(u, []):
                sig, edid = info2[r][0], info2[r][1]
                if r == f or r in mine or sig in NOT_A_SOURCE:
                    continue   # its own entitlement / its own sibling recipes
                found.append("%s %s (gives %s)" % (sig, edid, info[u][1]))
        out["%08X" % f] = sorted(set(found))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--pts", action="store_true")
    ap.add_argument("--esm-data", help="the game's Data folder (SeventySix.esm) for this channel")
    a = ap.parse_args(argv)
    ch = "pts" if a.pts else "live"
    out = os.path.join(ROOT, "dist", "pts" if a.pts else "", "world_pet_rewards.json")

    pgtr_p = tsv_source.newest("PGTR_Export_*.tsv", channel=ch, required=False)
    doc = {"title": "World Pets - Leveling Rewards", "channel": ch.upper(),
           "built": datetime.date.today().isoformat(), "imageBase": IMG_DIR, "species": []}
    if not pgtr_p:
        doc["note"] = "No World Pets progression tracks in this channel's game files."
        return write(out, doc)

    gmrw = {r["EDID"]: r for r in read_tsv(tsv_source.newest("GMRW_Export_*.tsv", channel=ch))}
    entm_rows = read_tsv(tsv_source.newest("ENTM_Export_*.tsv", channel=ch))
    entm = {r["EDID"]: r for r in entm_rows if r["EDID"].startswith("WorldPets_ENTM_")}
    armo_p = tsv_source.newest("ARMO_Export_*_ARMOUR.tsv", channel=ch)
    armo = {r["ARMO_FormID"]: r for r in read_tsv(armo_p)}
    pgtr = read_tsv(pgtr_p)
    doc["sources"] = [os.path.basename(p) for p in (pgtr_p, armo_p)] + [
        os.path.basename(tsv_source.newest(p, channel=ch)) for p in ("GMRW_Export_*.tsv", "ENTM_Export_*.tsv")]

    def entm_for(reward_edid, sp_name):
        """GMRW WorldPets_LvReward_<Sp>_<KIND>_<n>_<What> -> WorldPets_ENTM_<Sp>_<KIND>_<n>_<What>."""
        m = re.match(r"WorldPets_LvReward_(\w+?)_(COSM|ICON|TITL)_(.+)$", reward_edid or "")
        if not m:
            return None
        key = "WorldPets_ENTM_%s_%s_%s" % m.groups()
        if key in entm:
            return entm[key]
        if m.group(3).endswith("TamerOutfit"):  # ENTM names the outfit <Sp>Tamer / DCTamer
            pre = "WorldPets_ENTM_%s_COSM_01_" % m.group(1)
            hit = [e for k, e in entm.items() if k.startswith(pre) and k.endswith("Tamer")]
            return hit[0] if hit else None
        return None

    for key, name in SPECIES:
        rows = [r for r in pgtr if r["Track_EDID"].lower() == ("worldpets_progressiontrack_%s_new" % key)]
        if not rows:
            continue
        track = {"formid": rows[0]["Track_FormID"], "edid": rows[0]["Track_EDID"]}
        alts = {r["Level"]: r for r in rows if r["Slot"] == "alt"}
        items = []
        for r in [x for x in rows if x["Slot"] == "main"]:
            lvl = int(r["Level"])
            tkey, tlabel = TYPE_OF.get(r["Category"], ("currency", r["Category"] or "Reward"))
            wp = wpimg_name(r["Img_KYWD"])
            fallback = IMG_DIR + wp + ".avif" if wp else ""
            image = fallback
            records = [{"label": "Track entry (PGTR)", "formid": track["formid"], "edid": track["edid"] + " - Level %d" % lvl}]
            if r["Reward_EDID"]:
                records.append({"label": "Reward (GMRW)", "formid": r["Reward_FormID"], "edid": r["Reward_EDID"]})
            note = ""
            e = entm_for(r["Reward_EDID"], name)
            if e:
                records.append({"label": "Entitlement (ENTM)", "formid": e["FormID"], "edid": e["EDID"]})
                tex = (e.get("ETDI") or "").strip()
                if tkey == "apparel" and tex:
                    tname = os.path.basename(os.path.splitext(tex)[0]).lower()
                    image = apparel_dir(tname) + tname + ".avif"
                elif tkey == "icon" and tex:
                    image = ICON_DIR + os.path.splitext(tex)[0].lower() + ".avif"
            g = gmrw.get(r["Reward_EDID"]) or {}
            item = (g.get("RewardedItem") or "").split(":")
            if len(item) >= 3 and item[2] == "ARMO" and item[0] in armo:
                records.append({"label": "Pet buff (ARMO)", "formid": item[0], "edid": item[1]})
            # the game says one thing and gives another (Radhog level 75, PTS Oct 2026)
            if r["Reward_EDID"].endswith("LegendaryModules01") and "Lunchbox" in r["Name"] + r["Desc"]:
                note = ("The game's text says 10 Lunchboxes, but the reward record gives 100 Legendary "
                        "Modules. This looks like a mistake in the PTS files.")
            alt = alts.get(r["Level"])
            items.append({
                "id": "%s:%d" % (key, lvl),
                "level": lvl,
                "name": currency_name(clean(r["Name"]) or clean(r["Desc"])),
                "desc": clean(r["Desc"]),
                "category": r["Category"],
                "typeKey": tkey,
                "type": tlabel,
                "image": image,
                "imageFallback": fallback if fallback != image else "",
                "alt": {"name": clean(alt["Name"]), "desc": clean(alt["Desc"])} if alt else None,
                "note": note,
                "records": records,
            })
        items.sort(key=lambda x: x["level"])
        doc["species"].append({"key": key, "name": name, "track": track, "items": items})
    mark_other_sources(doc, out, esm_data_dir(a.pts, a.esm_data))
    return write(out, doc)


def mark_other_sources(doc, out, data_dir):
    """alt.otherSources on every item with an alt reward (see the header)."""
    with_alt = [it for s in doc["species"] for it in s["items"] if it.get("alt")]
    ent_reward = {}
    for it in with_alt:
        e = [r for r in it["records"] if r["label"].startswith("Entitlement")]
        g = [r for r in it["records"] if r["label"].startswith("Reward (GMRW)")]
        if e:
            ent_reward[e[0]["formid"]] = g[0]["edid"] if g else ""
    found = None
    if data_dir and ent_reward:
        try:
            found = other_sources(data_dir, ent_reward)
            print("[world_pet_rewards] other sources checked in %s" % data_dir)
        except Exception as ex:  # noqa: BLE001
            print("[world_pet_rewards] WARNING: ESM check failed (%s) - keeping the last build's otherSources" % ex)
    if found is None:
        old = {}
        try:
            for s in json.load(open(out, encoding="utf-8")).get("species", []):
                for it in s.get("items", []):
                    if it.get("alt") and "otherSources" in it["alt"]:
                        old[it["id"]] = it["alt"]["otherSources"]
        except (OSError, ValueError):
            pass
        if not data_dir:
            print("[world_pet_rewards] WARNING: no SeventySix.esm found - keeping the last build's otherSources")
    n = 0
    for it in with_alt:
        e = [r for r in it["records"] if r["label"].startswith("Entitlement")]
        if found is not None:
            it["alt"]["otherSources"] = found.get(e[0]["formid"], []) if e else []
        else:
            it["alt"]["otherSources"] = old.get(it["id"], [])
        n += bool(it["alt"]["otherSources"])
    print("[world_pet_rewards] %d of %d alt rewards have another source" % (n, len(with_alt)))


def write(path, doc):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
        f.write("\n")
    n = sum(len(s["items"]) for s in doc["species"])
    print("[world_pet_rewards] %d rewards, %d pets -> %s" % (n, len(doc["species"]), path))


if __name__ == "__main__":
    main()
