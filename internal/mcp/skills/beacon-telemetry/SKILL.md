---
name: beacon-telemetry
description: Read battery, temperature, uptime and sensor readings of polled MeshCore nodes, and find low batteries in an area.
---

# Telemetry

- One node over time: `beacon_get_node_telemetry` with `range` `24h`, `72h`, `168h` or `720h`. Add `metric` (for example `humidityPct`) or `sensorChannel` to get just that.
- Every polled node in an area, newest reading only: `beacon_list_latest_telemetry`.

## Reading it

- Battery is in millivolts. Judge it against the node's own history; chemistry and wiring differ between builds.
- A reading has an age. Report it. A healthy value from two days ago says little about today.
- Sensor readings are per channel. Keep channels apart; do not average across them.
- By default only readings from observers with advert evidence for the node are shown. `includeUntrusted` adds the rest.
- A missing value was not reported. It is not zero.
