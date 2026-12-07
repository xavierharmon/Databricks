-- FBL roster metrics for consumers. Governed by contract fbl.semantic.mv_fbl_roster.
CREATE OR REPLACE VIEW {{catalog}}.semantic.mv_fbl_roster
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "FBL roster metrics. Source grain is one row per player."
source: {{catalog}}.gold.fbl_dim_player

joins:
  - name: team
    source: {{catalog}}.gold.fbl_dim_team
    'on': source.team_id = team.team_id
    rely:
      at_most_one_match: true

fields:
  - name: team_name
    expr: team.team_name
    display_name: "Team"
    comment: "Full name of the team."
  - name: league
    expr: team.league
    display_name: "League"
    comment: "League: North or South."
  - name: position
    expr: source.position
    display_name: "Position"
    comment: "Position code: P, C, 1B, 2B, 3B, SS, LF, CF, RF or DH."
  - name: batting_hand
    expr: source.bats
    display_name: "Bats"
    comment: "Batting side: L, R or B (switch hitter)."
  - name: throwing_hand
    expr: source.throws
    display_name: "Throws"
    comment: "Throwing hand: L or R."

measures:
  - name: players
    expr: COUNT(1)
    display_name: "Players"
    synonyms: ["headcount", "roster size"]
    comment: "Number of players. Count of rows in the player dimension."
  - name: avg_height_in
    expr: AVG(height_in)
    display_name: "Average Height (in)"
    comment: "Average player height in inches, a simple average over players."
  - name: avg_weight_lb
    expr: AVG(weight_lb)
    display_name: "Average Weight (lb)"
    comment: "Average player weight in pounds, a simple average over players."
  - name: switch_hitters
    expr: COUNT(1) FILTER (WHERE source.bats = 'B')
    display_name: "Switch Hitters"
    comment: "Number of players who bat from both sides (bats = B)."
  - name: teams
    expr: COUNT(DISTINCT source.team_id)
    display_name: "Distinct Teams"
    comment: "Number of distinct teams in the group. Non-additive."
$$;
