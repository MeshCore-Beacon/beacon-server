---
name: beacon-polling
description: Explain which observer polls a MeshCore repeater for telemetry, who the standbys are, and whether readings are arriving.
---

# Polling

Some observers ask repeaters for telemetry over the radio. The server assigns one poller per node and keeps standbys.

1. `beacon_get_polling_status` for a node shows `polledBy` (assigned poller, standbys, foreign pollers, latest reading time) and `polls` (what the node itself polls, if it is a poller).
2. `beacon_get_node_telemetry` with `range` `24h` shows whether readings arrive regularly.

## Cautions

- `polled: true` means at least one reading was ever stored. It does not mean polling works now.
- An assigned poller is the server's choice. A live claim is what an observer says it is doing. They can differ.
- `evidenceCount` is how many of the node's adverts the observer heard directly. `evidenceSnr` is null when none of those carried an SNR; that is not "no adverts heard". Such an observer is only picked when no healthy observer with SNR exists.
- `polls.signalMissing` true means every broker delivering that observer's packets strips RSSI and SNR. `polls.strippingBrokers` names them, and each broker of an observer has `stripsSignal`.
- Foreign pollers report to another server. Their readings are marked and are not a trust signal either way.
- These tools only read. They never trigger a poll.
