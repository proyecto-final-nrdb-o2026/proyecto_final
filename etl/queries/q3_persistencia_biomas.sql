-- Q3 (resumen). Duración media y máxima de las rachas de actividad por bioma.
WITH active_days AS (
    SELECT cell_id, acq_date, FIRST(biome_name) AS biome_name
    FROM daily_cell_activity
    GROUP BY cell_id, acq_date
),
islands AS (
    SELECT *, date_sub(acq_date, CAST(ROW_NUMBER() OVER (PARTITION BY cell_id ORDER BY acq_date) AS INT)) AS island
    FROM active_days
),
streaks AS (
    SELECT cell_id, island, FIRST(biome_name) AS biome_name, COUNT(*) AS streak_days
    FROM islands
    GROUP BY cell_id, island
)
SELECT COALESCE(biome_name, 'Sin bioma') AS biome_name,
       COUNT(*) AS streaks,
       ROUND(AVG(streak_days), 2) AS mean_streak_days,
       percentile_approx(streak_days, 0.9) AS p90_streak_days,
       MAX(streak_days) AS max_streak_days,
       ROUND(100 * AVG(CAST(streak_days >= 5 AS INT)), 2) AS pct_streaks_5d_or_more
FROM streaks
GROUP BY COALESCE(biome_name, 'Sin bioma')
ORDER BY mean_streak_days DESC
