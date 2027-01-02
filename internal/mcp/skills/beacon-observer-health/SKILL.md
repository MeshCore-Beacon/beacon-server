---
name: beacon-observer-health
description: Check whether a MeshCore observer station is reporting, and spot outages in what it hears.
---

# Observer health

1. `beacon_get_observer` gives status, latest received packet, hearing gaps, telemetry and radio settings in one call. Gaps in an otherwise busy day point to an outage.
2. `beacon_get_observer_history` with `kind` `activity` shows hearing in finer buckets or over longer.
3. With `kind` `telemetry` it shows battery, uptime and noise floor over time. A drop in uptime marks a reboot. `statistics` covers the whole period even when `points` is cut.

## Cautions

- `activity` with status `unknown` means records are missing for part of the period. That is not an outage.
- `status` is what the observer last reported. An observer that lost power still shows its last status until it ages out.
- Observer telemetry comes from the device and can be partial or replayed. Treat single odd values with suspicion.
- To compare two observers' coverage use `beacon_compare` with `kind` `observers`. There an area limits the packets compared, not which observers are meant. A packet one missed does not say why.
- `beacon_search_packets` with `observer` shows which nodes a station hears. `beacon_search_observers` with `traffic` ranks observers by traffic.
