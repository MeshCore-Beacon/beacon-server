---
name: beacon-observer-health
description: Check whether a MeshCore observer station is reporting, and spot outages in what it hears.
---

# Observer health

1. `beacon_get_observer` for status, last seen, radio settings, firmware and brokers.
2. `beacon_get_observer_activity` with `range` `24h` and `interval` `1h`. Empty buckets in an otherwise busy day point to an outage.
3. `beacon_get_observer_telemetry` for battery, uptime and noise floor. A drop in uptime marks a reboot.

## Cautions

- `status` is what the observer last reported. An observer that lost power still shows its last status until it ages out.
- Observer telemetry comes from the device and can be partial or replayed. Treat single odd values with suspicion.
- To compare two observers' coverage use `beacon_compare_observers`. A packet one missed does not say why.
- `beacon_list_observer_adverts` shows which nodes a station hears. `beacon_list_observer_directory` ranks observers by traffic.
