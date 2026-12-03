---
name: beacon-areas
description: Work with MeshCore Beacon areas, the IATA codes and regions that scope every query, and compare two areas fairly.
---

# Areas

Observers are tagged with an IATA airport code. A region is a named group of codes.

1. `beacon_list_areas` returns the codes and regions on this server, each code with its country and continent. Pass `country` (for example `CA`) or `search` to keep the list short.
2. Pass one as `iata` (several separated by commas) or `region` (slug). Give one, not both.
3. With no area, most tools cover every area on the server.

## Comparing areas

Call `beacon_compare_areas` with the two codes or region slugs. Compare packets, not observations, and mention how many observers each area has: coverage differs.

## Cautions

- A node belongs to the areas whose observers heard it, so it can appear in several.
- Routes are stored per IATA code and do not take a region.
- IATA codes are matched in upper case. Scope names are case-sensitive.
