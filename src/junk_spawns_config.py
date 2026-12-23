#!/usr/bin/env python3
"""junk_spawns_config.py — DF "Farming - Junk" item spawn guides (22 Dec 2026).

Same set schema as farming_spawns_config; appended to its ALL_SETS, so the spawn
builder, build_farming_used_for and the map renderer pick these up with no extra code.
Drawn by df-bnb-farming-non-perishable-guide.js at TWO addresses each (JUNK_GUIDES in
the renderer and df-bnb-guide.js):
    /df/farming/junk/<item>/<item>-farming-guide/
    /df/score-challenges/junk/<item>-spawn-locations/

Which items: exactly the MISC records the live challenges test with GetIsID (CHAL
export). Nothing here is matched by keyword — these items carry no useful one.
  Pre-War Money  PrewarMoney
  Beer Bottles   BeerBottleEmpty01 ONLY. The branded empties (Blackwater Brew, New
                 River Red Ale, Oak Holler Lager, Old Possum, Pickaxe Pilsner,
                 Clarksburg Brew) are different records and do not count.
                 NB SCORE_Challenge_Daily_Collect_BeerBottle [00941A23] is really the
                 Abraxo Cleaner challenge; build_challenges matches on FormID so it
                 never lands on this page.
  Teapots        Teapot, House Teapot, Huffwarbler Teapot. Tea kettles do not count.
  Garden Gnomes  Blue, Red and Broken Garden Gnome (weekly Collect a Garden Gnome
                 [006E4739]). Score Challenges address only, 23 Dec 2026.

Knobs these sets use (spawns_configs/farming.py, build_farming_used_for.py):
  fixed_only      only direct + chance placements are resolved (a beer bottle can roll
                  in thousands of containers; those are the Containers rate list)
  compact_dense   over 250 spawns -> one photo/directions slot per location
  count_by_item   fixed_counts line per item ("90 Teapot")
  junk            Used For = "scraps into" + challenges, no cooking block
"""


# Reward list EDID -> (in-game name, type) for lists the shared detector can only name
# from their EDID. None = leave the row out (it is listed in another section).
EVENT_NAMES = {
    # QUST CBxx_Evictions [00002E0F], a side quest - NOT the public event Eviction Notice
    # (E08B_EvictionNotice).
    "CBxx_Eviction_LL_MinAccomplishmentReward": ("Evictions", "Quest"),
    "CBxx_Eviction_LL_DecentAccomplishmentReward": ("Evictions", "Quest"),
    "CBxx_Eviction_LL_GreatAccomplishmentReward": ("Evictions", "Quest"),
    "CB04_RewardContainerList": ("Mayor for a Day", "Quest"),                # QUST CB04_Mayor
    "ENz01_LL_QuestReward_OrbitalDrop":                                      # QUST ENz01_Above
        ("Enclave Activity: Dropped Connection", "Event"),
    "MTNL01_LL_ClaimTicketRewards_QuestReward":                              # Protectron bellhop
        ("Pleasant Valley Claim Tickets", "Activity"),
    "LL_PrewarMoney_Reward_Large": ("Room Service", "Quest"),                # QUST ENz09_Room
    "LL_PrewarMoney_Reward_Small": None,       # Government Aid Drop -> Containers
    "LL_Reward_RE_ScenePS03": None,            # Prize Bot -> Random Encounters
    "HTO_crLLS_Rewards_Bespoke_Boss": ("Infestation", "Event"),
    "HTO_crLLS_Rewards_Bespoke_Mob": ("Infestation", "Event"),
    "BountyHunt_LL_Junk_All": ("Bounty Hunting", "Bounty Hunt"),
}

# Names Mappalachia uses that the guides do not (same renames as DEATHCLAW_EGG in
# farming_spawns_config and CELL_DISPLAY_OVERRIDES in render_spawn_maps).
MARKER_RENAMES = {
    "Atrium Upper Level": "Dark Hollow Manor (Vault 63 > Atrium Upper Level)",
    "Enclave Research Facility": "Transmission Station 1AT-U03 (Enclave Research Facility)",
}


MAP_ROOT = "/wp-content/uploads/guide-images/farming-junk/"


def _set(slug, name, title, blurb, items, **extra):
    base = MAP_ROOT + slug[len("junk-"):] + "/"
    return dict({
        "slug": slug, "name": name, "page_title": title, "blurb": blurb,
        "items": [{"formid": f, "edid": e, "full": n, "sig": "MISC"} for f, e, n in items],
        "drop_rates": {"world_spawns": None, "containers": None, "vendors": None,
                       "resource_generators": None},
        "fixed_sources": ["direct"], "maps_expand": True, "map_ext": ".jpg",
        # The page checks each map file and hides its card until it is uploaded.
        "map_base": base, "full_map": base + slug + ".jpg",
        "creatures_per_type": True, "fixed_only": True, "compact_dense": True,
        "junk": True, "marker_renames": dict(MARKER_RENAMES),
    }, **extra)


PRE_WAR_MONEY = _set(
    "junk-pre-war-money", "Pre-War Money", "Pre-War Money Spawn Locations",
    "Every Pre-War Money spawn in Fallout 76, grouped by region.",
    [("00059B02", "PrewarMoney", "Pre-War Money")],
    # Her guide's own headings: the vault under Gauley Mine, and the barrels of money
    # north of Sugar Grove (nearest marker is Dagger's Den).
    marker_renames=dict(MARKER_RENAMES, **{
        "RobCo Auto-Cache #001": "Gauley Mine (RobCo Auto-Cache #001)",
        "Dagger's Den": "Sugar Grove (Breaking Bad Reference)"}),
    # LL_Reward_RE_ScenePS03 [003E1B54]: pick one of 8, two of them Pre-War Money.
    random_encounters=[
        {"name": "Prize Bot", "type": "Scene", "edid": "RE_ScenePS03",
         "note": "12.5% chance of x50 and 12.5% chance of x100."},
    ],
)

BEER_BOTTLE = _set(
    "junk-beer-bottle", "Beer Bottle", "Beer Bottle Spawn Locations",
    "Every Beer Bottle spawn in Fallout 76 that counts for the challenge, grouped by region.",
    [("000211DD", "BeerBottleEmpty01", "Beer Bottle")],
    challenge_notes=[
        "Only the plain Beer Bottle counts. Blackwater Brew, Clarksburg Brew, New River "
        "Red Ale, Oak Holler Lager, Old Possum and Pickaxe Pilsner bottles do not."],
)

TEAPOT = _set(
    "junk-teapot", "Teapot", "Teapot Spawn Locations",
    "Every Teapot, House Teapot and Huffwarbler Teapot spawn in Fallout 76, grouped by region.",
    [("00192697", "Teapot", "Teapot"),
     ("0020C2BA", "Helv_Deco_Teapot01", "House Teapot"),
     ("0009A30F", "ENz09_Item_Teapot", "Huffwarbler Teapot")],
    per_marker_breakdown=True, count_by_item=True,
    challenge_notes=["The Teapot, House Teapot and Huffwarbler Teapot all count. Tea Kettles do not."],
)

GARDEN_GNOME = _set(
    "junk-garden-gnome", "Garden Gnome", "Garden Gnome Spawn Locations",
    "Every Blue, Red and Broken Garden Gnome spawn in Fallout 76, grouped by region.",
    [("00110B35", "DLC03_GardenGnome01", "Blue Garden Gnome"),
     ("00110B37", "DLC03_GardenGnome02", "Red Garden Gnome"),
     ("00110B36", "DLC03_GardenGnomeDestroyed", "Broken Garden Gnome")],
    per_marker_breakdown=True, count_by_item=True,
    challenge_notes=["The Blue, Red and Broken Garden Gnome all count."],
    marker_renames=dict(MARKER_RENAMES, **{"Mezzanine Level": "Top of the World (Mezzanine Level)"}),
    # All five of its doors are beside the Vault-Tec Agricultural Research Center marker.
    region_overrides={"Vault-Tec Ag Research Center": "Forest"},
    challenge_locked_safes=(
        "While you have the weekly \u201cCollect a Garden Gnome\u201d challenge, safes you have to "
        "unlock can hold a Garden Gnome. Safes that are already unlocked do not. If another junk "
        "collecting challenge is active too, you may get that item instead."),
)

JUNK_SETS = [PRE_WAR_MONEY, BEER_BOTTLE, TEAPOT, GARDEN_GNOME]
