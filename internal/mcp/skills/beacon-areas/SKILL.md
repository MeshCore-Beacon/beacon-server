---
name: beacon-areas
description: Work with MeshCore Beacon areas, the IATA codes and regions that scope every query, and compare two areas fairly.
---

# Areas

Observers are tagged with an IATA airport code. A region is a named group of codes.

1. `beacon_list_areas` returns the codes and regions on this server with their display names. `search` matches the codes and the names set up on this server. If a place is not found, list the areas without `search`: the server may use another name for it, or none.
2. Pass one as `iata` (several separated by commas) or `region` (slug). Give one, not both.
3. With no area, most tools cover every area on the server.

- An unknown code or region gives `not_found` with `unknownAreas`. A known area without traffic gives `ok` with zeros.
- Given with one node or observer, an area only decides which one is meant. `outside_requested_area` means it exists elsewhere. In `beacon_compare` of two observers it limits which packets are compared instead. `scope.areaLimits` says which.

## Comparing areas

Call `beacon_compare` with `kind` `areas` and the two codes or region slugs. `quality.comparable` says whether both sides cover the same hours. When it is false, `quality.reason` says why. `no_coverage` means a side has no finished hours, so there is nothing to compare. Otherwise give each side its own period and do not read small differences as real. Compare packets, not observations, and mention how many observers each area has: coverage differs.

## Cautions

- A node belongs to the areas whose observers heard it, so it can appear in several.
- Routes are stored per IATA code and do not take a region.
- IATA codes are matched in upper case. Scope names are case-sensitive.
