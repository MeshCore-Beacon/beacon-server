---
name: beacon-packets
description: Find MeshCore packets and explain one packet's type, timing, and which observers heard it with what signal.
---

# Packets

1. Find: `beacon_search_packets` with an area and filters. With only the start of a hash, use `hashPrefix`.
2. Explain: `beacon_get_packet` with the full hash.

## Reading a packet

- `payloadTypeName` says what it is: advert, grp_txt (channel message), txt_msg (direct message), trace and others.
- `routeTypeName` says how it travelled: flood or direct, with or without a transport scope.
- `firstHeardAt` and `lastHeardAt` are server times. Each observation also has the observer's own time, which can be off.
- Each observation lists SNR, RSSI and the path of hop hashes that packet took to reach that observer.
- `brokers` are the MQTT servers the reports arrived through. They are not radio hops.

Hop hashes are short prefixes. Several nodes can share one, so a resolved hop is a best match.
