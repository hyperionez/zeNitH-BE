CREATE VIEW metrics_stream_heads AS
WITH streams (stream) AS (
  VALUES (0::smallint), (1::smallint), (2::smallint)
),
watermarks AS (
  SELECT streams.stream, COALESCE(confirmed.to_seq, 0) AS to_seq
  FROM streams
  LEFT JOIN LATERAL (
    SELECT anchors.chain_id, anchors.contract
    FROM anchors
    WHERE anchors.stream = streams.stream
    ORDER BY anchors.created_at DESC, anchors.batch_id DESC, anchors.chain_id DESC, anchors.contract DESC
    LIMIT 1
  ) AS target ON TRUE
  LEFT JOIN LATERAL (
    SELECT max(anchors.to_seq) AS to_seq
    FROM anchors
    WHERE anchors.chain_id = target.chain_id
      AND anchors.contract = target.contract
      AND anchors.stream = streams.stream
      AND anchors.status = 'CONFIRMED'
  ) AS confirmed ON TRUE
)
SELECT
  watermarks.stream,
  COALESCE((SELECT max(seq) FROM events), 0)::bigint AS head_seq,
  pending.unanchored_count,
  pending.oldest_unanchored_at
FROM watermarks
CROSS JOIN LATERAL (
  SELECT count(*)::bigint AS unanchored_count, min(events.recorded_at) AS oldest_unanchored_at
  FROM events
  WHERE events.seq > watermarks.to_seq
) AS pending
WHERE watermarks.stream = 0
UNION ALL
SELECT
  watermarks.stream,
  COALESCE((SELECT max(seq) FROM forecasts), 0)::bigint,
  pending.unanchored_count,
  pending.oldest_unanchored_at
FROM watermarks
CROSS JOIN LATERAL (
  SELECT count(*)::bigint AS unanchored_count, min(forecasts.created_at) AS oldest_unanchored_at
  FROM forecasts
  WHERE forecasts.seq > watermarks.to_seq
) AS pending
WHERE watermarks.stream = 1
UNION ALL
SELECT
  watermarks.stream,
  COALESCE((SELECT max(seq) FROM experiment_records), 0)::bigint,
  pending.unanchored_count,
  pending.oldest_unanchored_at
FROM watermarks
CROSS JOIN LATERAL (
  SELECT count(*)::bigint AS unanchored_count, min(experiment_records.created_at) AS oldest_unanchored_at
  FROM experiment_records
  WHERE experiment_records.seq > watermarks.to_seq
) AS pending
WHERE watermarks.stream = 2;
