<!-- Copyright 2026 Beacon Contributors -->
<!-- SPDX-License-Identifier: AGPL-3.0-or-later -->

# Advanced statistics v1

A jobs process can publish reusable statistics inside the installation's PostgreSQL database. No external service, account, network connection, additional extension or Redis instance is needed. Local consumers use `advanced.Engine.ListRange` and `ReadPage`. The optional HTTP reader uses the same pages. Basic historical statistics continue to use their own tables.

## Enable only the measurements you need

```yaml
analytics:
  advanced:
    enabled: true
    retention: 720h
    staging: 96h
    jobs_per_pass: 6
    budget: 5m
    packets: true
    paths: true
    requests: true
    comparisons: true
    missing_request_ms: 0
    rules:
      - {id: station, channel_id: 7, prefix: "station/"}
    export: false
    public_labels: false
```

All flags default to false. The durations, job count and estimate above are defaults. Rules default to empty. A rule matches a decoded message on one local integer channel ID and a case-sensitive literal prefix. First match wins. Choose up to 16 unique alphanumeric, underscore or hyphen IDs of 1–40 characters and nonblank prefixes of at most 64 bytes. No message search, SQL, identities or rule definitions are accepted over HTTP. Only the ID leaves the server. Keep the installation secret and staging tables private, including in backups.

- A fresh disabled installation has no new recurring task, ingest hooks or readers. Startup checks one metadata row. After use, disabling removes access and leaves bounded expiration running. Leave the configured retention in place until expiration completes. Restart the jobs and API processes with matching settings. Schema migrations 102 and 103 run at startup. For rollback, disable first and keep the additive tables in place. Older binaries do not expire them.
- Retention is by exclusive batch end, 1h–8784h. Staging retains UTC hours for 1h–744h. Packet windows require both settings at least 80h. Increase staging to cover longer intact packet backfills and interruption time. Independent packet, telemetry and core retention settings remain authoritative. No cleanup waits for this worker.
- One advisory-locked job runs at a time. A pass starts every minute, attempts 1–120 jobs and shares a 1s–1h time budget across them. Expiration runs first in its own transaction. Each repeatable-read job uses 32 MiB work memory per sort or hash node, disables parallel gather and can spill to temporary disk. Allow space for intermediate joins, sorts, indexes, WAL and vacuum. A timeout rolls the job back. Watch the advanced_statistics task duration, failures, backlog warnings and capabilities watermarks. A single window must fit the budget. Increase it or disable expensive families if a job repeatedly times out.
- The core hour must be complete, at least 95 minutes past its start and clear of dirty entries. Capture additionally requires the start strictly after the raw deletion watermark plus 30 minutes. The worker prioritizes oldest eligible captures. Packet staging keeps hashes, times, packet dimensions, classifications and per-hearing path inputs through correction, without message bodies or observer credentials. Valid path bytes are retained only for paths or comparisons. Expiration limits each pass to 1,000,000 hearings, 250,000 packets and 5,000 batches.
- Hourly capture uses hearing time for receptions and server first-heard time for packets. A later hearing hour can contribute to an earlier cohort. Closing a window requires every input hour including warm-up and the hour containing any observation tail. Core re-roll timestamps invalidate affected staging and dependent windows, including subsequent gaps and matches. Post-seal manual edits outside the normal ingest contract require a core re-roll before raw expiry. Previously published batches remain visible until replaced or expired. Missing history cannot be reconstructed by summing hourly distinct counts.
- Changes to data families, rules, cadence, labels or estimate change the definition fingerprint. Readers see only the active definition. Plan for backfill and warm-up again after changes. Export credentials and resource limits do not affect the fingerprint.

## Pull API

Set `export: true` and supply a dedicated random `BEACON_STATISTICS_KEY` of at least 32 characters different from the admin key. Send exactly one `Authorization: Bearer <key>` header over HTTPS. The key only reads aggregates. Keep it server-side. With collection or export off, a missing key or an unsafe key, routes are absent. Invalid credentials return 401. Public advertiser names and candidate lists require the additional `public_labels` flag. Observer and node aliases use SHA-256 with a persistent installation secret. Never interpret a prefix match as authorship.

| GET under /api/v1/advanced | Result |
|---|---|
| /capabilities | Installation UUID, schema, definition, UTC clock, retention, rule IDs, estimate, span edges and family status, dimensions, counts, earliest start and last sealed end |
| /changes?after=0 | Up to 100 current revisions ordered by exclusive cursor. Follow next_cursor until empty |
| /changes?from=…&until=…&after=0 | Reconcile batch ends in an RFC3339 half-open interval of at most seven days |
| /batches/{cursor}?page=0 | One zero-based page of at most 200 rows from that revision |

A batch key is installation, definition, family, start, end, basis and region. Time intervals are UTC [start,end). The manifest includes revision, cursor, checksum, state, quality, rows and pages. Persist the cursor only after durably replacing all pages. Cursors can skip. SHA-256 covers the concatenated lowercase hex SHA-256 hashes of PostgreSQL JSONB row text in C sort order. Use it as an opaque comparison value. Unchanged output retains its cursor and revision. Changed or removed regional output replaces the previous revision atomically, including explicit empty replacements.

HTTP 410 means expired history, a superseded cursor or unavailable page. Discard incomplete pages and reload the manifest. If the cursor is older than expired_through, reconcile retained ranges with their own pagination, then resume from the highest reconciled cursor or expired_through, whichever is larger. Invalid bounds return 400. Retry 503, including during initial setup. No rows in an unsealed window means unavailable. Check family status and individual world batches before filling zeros. A partial family has gaps between sealed windows. A warming family has no sealed window yet. Disabled families are omitted from collection.

## Measures and reuse limits

Hourly bins are additive for counts and sums within the indicated basis. Windows close at UTC midnight. Never add overlapping windows or sum regional distincts for a world count. Region is uppercase trimmed hearing IATA, with an empty string for unknown. World rows also use an empty region. Inferred origin and assigned request are separate bases. Aliases let consumers compute overlap across hours without joining observer load to multiple sites.

| Family | Window and source | Rows |
|---|---|---|
| core | 1h retained core | receptions, payload, identity, load, paths, packet_hours, advert_hours, advert_hearings, scope_hours, scope_observer, scope_node |
| capture | 1h intact raw | activity, depth and, with packets on, first |
| telemetry | 1h stored reports, 1h lookback | coverage |
| adverts | 168h retained core | advertisers |
| geography | 24h + 5 min | matrix, snapshot_load, cohort_depth, placement, reach, edge, matched |
| paths | 24h + 10 min | size, diversity, local_path, cost_quality, cost, relays, advert_reach |
| load | 48h + 5 min | matrix, snapshot_load, cohort_depth |
| modes | 69h | matrix, snapshot_load, cohort_depth |
| traffic | 68h | channel, span, snapshot_span, first_advert, advert_gap and optional pair |
| direct | 48h | earlier_direct |
| pairs | 65h | pair, cadence, pair_hearing, pair_reach |
| candidates | 65h plus 168h core advert coverage | pair measures and candidates |
| timing | 72h plus 2h lookback | pair, timing |
| comparison | 48h + 10 min | channel, classified_cost, relays, cost_quality, control, discovery and traffic distributions |

Packets enable geography, load, modes and traffic. Paths, requests (direct, pairs, candidates, timing and traffic pairs) and comparisons are independently selectable with packets. Core, capture, telemetry and adverts need only collection. All tails extend the window end once. Hearing times before the start are excluded. Warm-up packets participate in predecessor lookup only.

### Counting

- pt and rt are the stored payload and route numbers. Routes 0 and 1 are scoped and plain flood, 2 and 3 direct and transport direct. Keep other values distinct. Core payload excludes null type and load uses -1 for unknown. Receptions count stored packet/observer rows. Timed counts and airtime_ms use measured rows only. Divide by 3,600,000 for hours. New sums use double precision, excluding negative and nonfinite inputs. Core load preserves original real precision. Solar offsets round local IATA longitude divided by 15, with null for missing coordinates.
- Core packet and advert sets count a hash once per hearing hour under its entire site set. Scope rows require a known scope. Core category 0 is valid routed, 1 zero, 2 TRACE, 3 invalid. Advertisers count distinct flood-active UTC hours and sum packet-hours by full origin key. Dominant site uses all advert receptions. Node type and permitted name are snapshots at build time.
- Activity splits observer, hearing site, type and route before aggregation. Coverage includes reporting-only and active-only observers. Active is null without an intact core hour. Slots are cadence intervals from the UTC hour start. Missing slots count unoccupied intervals, not proven downtime. Resets flag a fall in uptime or either airtime counter versus the previous stored sample. Field counts, intervals and maximum gap expose incomplete measurements. Collection before the earliest stored sample cannot be inferred.
- Matrix counts unique hashes by first-heard cohort, retaining observed packet count separately. Use observed for joined-only denominators. Hearing membership counts each hash once per site with local receptions and airtime. Snapshot rows use the stored packet counter and server last-heard value when its first hour was captured. These snapshots can differ from the final counter or bounded observation totals. Span uses last included reception minus server first-heard. Snapshot_span uses the server timestamps. Bin 0 is negative, bins 1–7 start at 0, 1, 2, 5, 10, 30 and 60 seconds. Null means unavailable. Preserve singleton and payload filters explicitly.
- Valid ordinary paths require a length byte 0–191, width 1 + (byte >> 6), depth byte & 63, at most 64 path bytes and exactly width × depth bytes. Null bytes count as zero only for a zero-length path. TRACE is separate. Depth rows preserve invalid reasons. Repeated identifiers are flagged without rejecting long paths. Diversity sums distinct non-null valid paths per nonblank site. Null and empty path counts stay separate. Sizes are header + 1 + payload bytes. Short adverts have payload under 100 bytes. Keep them separate for legacy size and advert reach filters.
- Relay cost uses one sender plus the union of distinct fixed-width relay byte strings per packet, times mean measured valid-path reception milliseconds divided by 1,000. It estimates transmission seconds, not occupancy. Shared prefixes and incomplete reception limit interpretation. Costs exclude short adverts and untimed packets. Bands are 0, 1–2, 3–5, 6–10, 11–20, 21+. Grouping levels 0, 5, 13 and 15 mean detailed, type × band, band and overall. Never sum levels. Percentiles use percentile_cont.
- Flood placement requires a unique nonblank minimum valid hop of 0 or 1. Missing, tied and deep remain separate. Reach includes the origin. Outside excludes unknowns. Edges count one hit per packet per other site. Divide by all placed packets of the origin including isolated ones. Matched strata require at least three packets of each mode per origin, UTC hour and type. Weight each mode mean by the smaller count before calculating relative changes.
- Requests use two lowercase hex digits per ordered ID. Choose the nonblank site with the lowest valid hop (nulls last), then most hearings, then lexical order. Preserve unassigned packets separately. Pair counts use distinct UTC active hours. Worldwide cadence orders across sites. Local gaps partition by assigned site and ordered pair, breaking timestamp ties by hash. Timing rows count all floods by UTC arrival minute. Missing IDs or site give missing, no observed predecessor gives censored, 3,660 seconds or more gives 61+, otherwise elapsed_minute is floor(seconds/60). Short gaps are strictly below 60 seconds. Rounded seconds are nearest 10 through 3,900 seconds inclusive. Earlier direct searches exclude equal timestamps and reset at window start. The three kinds are local ordered, worldwide ordered and worldwide unordered among assigned pairs. Bins are none, at most 10 min, over 10 through 60 min and longer.
- Pair hearing rows cover the ten busiest worldwide ordered pairs by receptions. Pair reach counts each packet once in its assigned site. Candidate counts deduplicate full advertised keys across the four busiest hearing sites per pair over seven days. A match to the first byte conveys no proof of identity.
- Classified group traffic separates channel byte, decoded state, rule ID and route. Direct route 2 CONTROL rows include all subtypes. Discovery groups only tagged discovery request/response packets. A tag with multiple requests is flagged as a possible collision. Measured seconds sum one mean reception time per timed packet. Grouping levels 0, 1 and 3 give detail, measured-request split and overall. Estimate 0 always denotes measured data. A positive configured estimate adds one transmission and that many milliseconds to timed groups lacking a measured request, then recomputes percentiles. It never changes the measured series. Divide totals by timed_tags for means. Receptions, transmissions, packets and tags have different denominators.

## Sizing and verification

On a local PostgreSQL 16 development instance, a synthetic hour with 500,000 receptions, 62,500 hashes, 4,000 observers, 100 sites and eight-byte paths took 1.60 s to capture. The two staging relations occupied 57,065,472 bytes and published capture pages plus batch metadata occupied 1,212,416 bytes. At that density, 96h staging is roughly 5.5 GB and 720h of capture pages roughly 0.87 GB. Other families, indexes outside these relations, churn, temporary files, backups and WAL require additional capacity. High-cardinality pair and path distributions can cost substantially more.

Closing 24h over 1.5 million synthetic packets and 12 million hearings took 23.23 s for geography and 29.61 s for paths. This fixture reuses each packet's path eight times across two sites. Many distinct paths increase relay work. These are single samples, not capacity guarantees. The small fixtures took 20 ms for 1,000 receptions and 64/71 ms for geography/paths over 3,000 packets. Measure on local hardware before enabling every family.

Run on an isolated PostgreSQL test database with BEACON_TEST_POSTGRES_DSN set.

```sh
go test -count=1 ./internal/advanced
go test -run '^$' -bench . -benchtime=1x -timeout 20m ./internal/advanced
```

The integration tests use isolated schemas and migrations. They exercise raw comparisons, regional overlap, ties, malformed and long paths, timing, response-only groups, publication, authentication, revision replacement, interruption and retention. The larger benchmark writes millions of temporary fixture rows. Avoid running it alongside concurrent index migrations.
