-- name: FindEntities :many
-- Nodes and observers that an identifier could mean, best match first: an ID or whole public key (0), the exact
-- name (1), part of a name (2), the start of a public key (3). Names compare without case, outer spaces or repeated
-- spaces; @name must arrive with its spaces already collapsed. strpos, not ILIKE, so % and _ stay literal.
-- Empty @name, @key_prefix and NULL @id, @pubkey match nothing. Ranking before the limit is the point: an exact
-- name is found however many partial ones were heard more recently.
WITH candidates AS (
  SELECT 'node'::text AS kind, n.id, n.public_key, COALESCE(n.name, '')::text AS name, n.node_type,
         ''::text AS observer_type, n.last_seen
  FROM nodes n
  WHERE @nodes::bool
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR n.id IN (SELECT node_id FROM node_iatas WHERE iata = ANY(@iatas::bpchar[])))
  UNION ALL
  SELECT 'observer'::text, o.id, o.public_key, COALESCE(o.display_name, '')::text, 0::smallint,
         COALESCE(o.observer_type, '')::text, o.last_seen
  FROM observers o
  WHERE @observers::bool
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR o.last_iata = ANY(@iatas::bpchar[]))
), ranked AS (
  SELECT c.*, (CASE
      WHEN c.id = sqlc.narg(id)::uuid OR c.public_key = sqlc.narg(pubkey)::bytea THEN 0
      WHEN @name::text = '' THEN NULL
      WHEN lower(regexp_replace(btrim(c.name), '\s+', ' ', 'g')) = lower(@name::text) THEN 1
      WHEN strpos(lower(regexp_replace(c.name, '\s+', ' ', 'g')), lower(@name::text)) > 0 THEN 2
      WHEN @key_prefix::text <> '' AND starts_with(encode(c.public_key, 'hex'), @key_prefix::text) THEN 3
    END)::int AS rank
  FROM candidates c
), page AS (
  SELECT * FROM ranked WHERE rank IS NOT NULL
  ORDER BY rank, last_seen DESC NULLS LAST, id
  LIMIT @row_limit
)
SELECT p.kind, p.id, p.public_key, p.name, p.node_type, p.observer_type, p.last_seen, p.rank::int AS rank,
  (CASE WHEN p.kind = 'node'
    THEN ARRAY(SELECT ni.iata::text FROM node_iatas ni WHERE ni.node_id = p.id ORDER BY ni.last_heard DESC, ni.iata)
    ELSE ARRAY(SELECT o.last_iata::text FROM observers o WHERE o.id = p.id AND o.last_iata IS NOT NULL)
  END)::text[] AS iatas
FROM page p
ORDER BY p.rank, p.last_seen DESC NULLS LAST, p.id;
