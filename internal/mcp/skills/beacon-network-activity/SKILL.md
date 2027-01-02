---
name: beacon-network-activity
description: Measure how busy a MeshCore mesh area is, how that changes over time, and who the most active nodes and observers are.
---

# Network activity

- Snapshot: `beacon_get_network_overview` covers a fixed window of 24 hours. `scope` has the exact bounds and `quality.missingHours` the hours in it that are not counted.
- Trend: `beacon_get_network_stats` with `kind` `series`, `since` and `until`. Hours are whole and history goes back about 90 days. Ask for up to ten days at a time. A longer answer can be too large; the error then has `tryInstead` with the first part. Keep the other arguments, go on with its end as the next `since`, and stop where the error says. Hourly counts add up across such calls, but active observers do not: the same one can be in both.
- Top lists: `beacon_get_rankings` with `metric` `nodes`, `observers`, `talkers`, `advertisers_flood` or `advertisers_direct`.
- Splits: `beacon_get_network_stats` with `kind` `payload_types`, `node_types`, `radio_presets` or `scopes`.

## Cautions

- `quality.coverage` is `complete`, `partial` or `none`. `partial` with `reason` `clipped_by_retention` means the start of the period is no longer kept: nothing is known about `unknownSince` to `unknownUntil`, so call only the rest quiet or busy. With `none` nothing was counted, which is not zero traffic: `quality.reason` says why and `quality.tryInstead` gives a window to use when one is known. It can be another period, which says nothing about the one asked for.
- **Packets** are distinct within each hour, so one heard in two hours counts twice. **Observations** count every hearing, so they grow with the number of observers. Do not compare areas by observations alone.
- An area with more observers looks busier even when traffic is the same.
- `quality.payloadTypes.matchesTotal` false means the payload types do not add up to the total. Say so; the cause is not known. A true value does not prove that both cover the same hours.
- Rolled hours lag the present by up to about two hours.
