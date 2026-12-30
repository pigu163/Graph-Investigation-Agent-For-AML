"""Database-side alert grouping and pagination."""

# Rank complete account windows before pagination. Only IDs for the selected
# page are returned to Python, where the normal evidence formatter is reused.
PAGE_QUERY = """
WITH source AS (
    SELECT a.*, a.payload->>'bank_id' AS bank_id,
           a.payload->>'account_id' AS account_id, a.payload->>'currency' AS currency,
           COALESCE(NULLIF(a.payload->>'window_start', '')::timestamp,
                    date_trunc('hour', a.event_time)) AS window_start,
           COALESCE(NULLIF(a.payload->>'window_end', '')::timestamp,
                    date_trunc('hour', a.event_time) + interval '1 hour') AS window_end,
           CASE WHEN strpos(a.payload->>'rule_version', '-settings-') > 0
                THEN a.payload->>'rule_version' ELSE '' END AS revision
    FROM risk_alerts a
), grouped AS (
    SELECT source_dataset, bank_id, account_id, currency, window_start, window_end, revision,
           array_agg(alert_id) AS alert_ids,
           array_agg(DISTINCT payload->>'alert_type') AS types,
           (array_agg(payload ORDER BY event_time DESC, detected_at DESC, alert_id DESC))[1] AS anchor,
           (array_agg(detected_at ORDER BY event_time DESC, detected_at DESC, alert_id DESC))[1] AS detected_at
    FROM source GROUP BY source_dataset, bank_id, account_id, currency, window_start, window_end, revision
), identified AS (
    SELECT g.*, array_to_string(ARRAY(
        SELECT length(part)::text || ':' || part
        FROM unnest(ARRAY[g.source_dataset, g.bank_id, g.account_id, g.currency,
            to_char(g.window_start, 'YYYY-MM-DD"T"HH24:MI:SS') ||
              CASE WHEN extract(microseconds FROM g.window_start)::bigint %% 1000000 = 0 THEN ''
                   ELSE '.' || to_char(g.window_start, 'US') END]
            || CASE WHEN g.window_end - g.window_start = interval '1 hour' THEN ARRAY[]::text[]
                    ELSE ARRAY[to_char(g.window_end, 'YYYY-MM-DD"T"HH24:MI:SS') ||
                      CASE WHEN extract(microseconds FROM g.window_end)::bigint %% 1000000 = 0 THEN ''
                           ELSE '.' || to_char(g.window_end, 'US') END] END
            || CASE WHEN g.revision = '' THEN ARRAY[]::text[] ELSE ARRAY[g.revision] END
        ) WITH ORDINALITY AS parts(part, ordinal) ORDER BY ordinal
    ), '|') AS group_id,
    CASE WHEN (g.bank_id, g.account_id) =
        (g.anchor->'transaction'->>'source_bank', g.anchor->'transaction'->>'source_account')
        THEN 'sender' ELSE 'recipient' END AS party
    FROM grouped g
), ranked AS (
    SELECT i.*, CASE rank WHEN 2 THEN 'high' WHEN 1 THEN 'medium' ELSE 'low' END AS priority,
           COALESCE(q.status, fallback.status, 'not_queued') AS investigation_status
    FROM identified i
    CROSS JOIN LATERAL (SELECT max(CASE p.value->>'priority' WHEN 'high' THEN 2
                         WHEN 'medium' THEN 1 ELSE 0 END) AS rank
        FROM jsonb_each(%(policies)s::jsonb) p
        WHERE (p.value->>'enabled')::boolean AND CASE p.key
          WHEN 'concentration' THEN i.types @> ARRAY['fan_in','high_inflow']
          WHEN 'distribution' THEN i.types @> ARRAY['fan_out','high_outflow']
          WHEN 'gather_scatter' THEN 'gather_scatter_candidate' = ANY(i.types) OR i.types @> ARRAY['fan_in','fan_out']
          WHEN 'high_turnover' THEN ('gather_scatter_candidate' = ANY(i.types) OR i.types @> ARRAY['fan_in','fan_out']) AND 'high_turnover' = ANY(i.types)
          WHEN 'large_transaction' THEN 'large_transaction' = ANY(i.types)
          ELSE FALSE END) ranking
    LEFT JOIN investigation_queue q ON q.group_id = i.group_id
    LEFT JOIN investigation_queue fallback ON fallback.alert_id = i.anchor->>'alert_id' AND fallback.party = i.party
), filtered AS (
    SELECT * FROM ranked r
    WHERE (%(search)s = '' OR strpos(lower(concat_ws(' ', r.source_dataset, r.bank_id,
          r.account_id, r.currency, r.anchor->>'alert_id', r.anchor->'transaction'->>'transaction_id',
          r.anchor->>'rule_version')), %(search)s) > 0)
      AND (%(priority)s::text IS NULL OR r.priority = %(priority)s)
      AND (%(status)s::text IS NULL OR r.investigation_status = %(status)s)
      AND (%(rule)s::text IS NULL OR %(rule)s = ANY(r.types))
      AND (%(start)s::timestamp IS NULL OR (r.anchor->>'event_time')::timestamp >= %(start)s::timestamp)
      AND (%(end)s::timestamp IS NULL OR (r.anchor->>'event_time')::timestamp < %(end)s::timestamp)
), page AS (
    SELECT alert_ids, group_id, investigation_status, priority, detected_at
    FROM filtered
    ORDER BY CASE priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END,
             detected_at DESC, group_id
    LIMIT %(limit)s OFFSET %(offset)s
)
SELECT (SELECT count(*) FROM filtered) AS total,
       COALESCE((SELECT jsonb_agg(to_jsonb(page) ORDER BY
           CASE priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END,
           detected_at DESC, group_id) FROM page), '[]'::jsonb) AS groups
"""
