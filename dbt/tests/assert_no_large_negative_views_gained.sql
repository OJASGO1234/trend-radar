-- Singular test: it FAILS if this query returns any row.
-- A video's view count should only go up. YouTube does make small downward corrections
-- (it removes spam/bot views), so we tolerate a drop of up to 100 views OR 0.5% of the
-- previous snapshot's views PER DAY since that snapshot, whichever is larger. A bigger drop
-- means bad data (a collector bug, wrong video_id, a half-written snapshot) and should stop
-- the pipeline.
-- Why per day: when the collector misses days, views_gained covers the whole gap, and several
-- days of normal corrections add up. A 6-day outage made a 0.53% drop fail a flat 0.5% limit.
-- With daily snapshots (days_since_prev = 1) the check is as strict as before.
select
    video_id,
    snapshot_date,
    views,
    views_gained
from {{ ref('mart_gta_video_daily') }}
where views_gained < -greatest(100, 0.005 * days_since_prev * (views - views_gained))   -- views - views_gained = previous views
