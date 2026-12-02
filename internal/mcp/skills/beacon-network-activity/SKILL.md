---
name: beacon-network-activity
description: Measure how busy a MeshCore mesh area is, how that changes over time, and who the most active nodes and observers are.
---

# Network activity

- Snapshot: `beacon_get_network_overview` covers the last 24 rolled hours.
- Trend: `beacon_get_stats_series` with `since` and `until`. Hours are whole and history goes back about 90 days. Ask for days, not months, to keep the answer small.
- Top lists: `beacon_get_rankings` with `metric` `nodes`, `observers`, `talkers`, `advertisers_flood` or `advertisers_direct`.
- Splits: `beacon_get_network_breakdown` by payload type, node type, radio preset or scope.

## Cautions

- **Packets** are distinct transmissions. **Observations** count every hearing, so they grow with the number of observers. Do not compare areas by observations alone.
- An area with more observers looks busier even when traffic is the same.
- Rolled hours lag the present by up to about two hours.
