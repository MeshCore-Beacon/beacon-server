---
name: beacon-telemetry
description: Read battery, temperature, uptime and sensor readings of polled MeshCore nodes, and find low batteries in an area.
---

# Telemetry

- One node over time: `beacon_get_node_history` with `kind` `telemetry` and `range` `24h`, `72h`, `168h` or `720h`. Add `field` (for example `humidityPct`) or `sensorChannel` to get just that. With a channel, the node's own battery and temperature are left out.
- Every polled node in an area, newest reading only: `beacon_list_latest_telemetry`. For the lowest batteries set `sort` to `batteryMv`; the ranking covers every node, and nodes that reported no value are counted apart.

## Reading it

- Battery is in millivolts. Judge it against the node's own history; chemistry and wiring differ between builds.
- A reading has an age. Report it. A healthy value from two days ago says little about today.
- Sensor readings are per channel. Keep channels apart; do not average across them.
- By default only readings from observers with advert evidence for the node are shown. `untrustedReadings` counts the rest, and `includeUntrusted` adds them. An empty answer with such a count is not a node without readings.
- A missing value was not reported. It is not zero.
