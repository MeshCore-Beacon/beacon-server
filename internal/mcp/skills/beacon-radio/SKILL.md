---
name: beacon-radio
description: Assess MeshCore radio reception in an area with SNR and RSSI distributions, hop counts, radio presets and clock drift.
---

# Radio and reception

- Signal: `beacon_get_reception_stats` with `kind` `signal` gives SNR and RSSI distributions and hourly trends.
- Paths: `kind` `paths` gives hop-count and path hash-width distributions.
- Presets: `beacon_get_network_breakdown` with `by` `radio_preset` shows which frequency, bandwidth and spreading factor sets are in use.
- Clocks: `beacon_get_rankings` with `metric` `clock_drift`.

## Cautions

- Signal values describe packets that were received. Packets too weak to decode are absent, so the distribution looks better than reality.
- A preset string is frequency in MHz, bandwidth in kHz and spreading factor. Nodes on different presets cannot hear each other.
- SNR depends on the receiving station's antenna and noise as much as on the sender.
