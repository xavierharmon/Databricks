> Source document for a Genie Code bulk import into the domain "Baseball Operations". 3 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Batting average

Synonyms: AVG, BA
Description: Hits divided by at bats, always computed from summed hits and summed at bats.
Owner: baseball_ops
Related assets: view `pipeline_mlb_dev.semantic.mv_fbl_batting`

## Definition
Batting average is total hits divided by total at bats.

## How it is calculated here
The metric view sums hits and at bats for the group you are looking at, then divides. It never averages players' individual averages, because a player with 4 at bats would count as much as one with 400.

## Watch out
Walks and sacrifices are not at bats. A group with no at bats returns no value rather than zero.

# FBL team

Synonyms: none
Description: A franchise in the Fictional Baseball League, also the home or away side of a baseball event in the ticketing domain.
Owner: baseball_ops
Related assets: table `pipeline_mlb_dev.gold.fbl_dim_team`, table `pipeline_mlb_dev.silver.tix_event_participant`

## Definition
A team is one franchise with a stable team id (T01 to T08 are the valid ones in the sample data). League is North or South.

## Shared reference
Ticketed baseball events use the same team ids as participants, so ticket sales can be sliced by the team that actually plays.

# OPS (approx)

Synonyms: OPS
Description: On-base percentage plus slugging percentage, approximated because the league data lacks hit-by-pitch and sacrifice flies.
Owner: baseball_ops
Related assets: view `pipeline_mlb_dev.semantic.mv_fbl_batting`

## Definition
OPS is on-base percentage plus slugging percentage.

## Why it says approx
The fictional league records hits, walks and at bats but not hit-by-pitch or sacrifice flies, so on-base percentage is an approximation. Compare OPS only between groups computed the same way.
