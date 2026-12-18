-- Q4. Perfil diurno vs. nocturno por bioma: volumen, proporción nocturna y
-- percentiles 50/90/99 de FRP; razón de medianas noche/día.
WITH by_period AS (
    SELECT biome_name, daynight,
           COUNT(*) AS detections,
           percentile_approx(frp, array(0.5, 0.9, 0.99), 10000) AS pct
    FROM detections_enriched
    WHERE is_vegetation_fire AND biome_name IS NOT NULL AND frp IS NOT NULL AND daynight IN ('D', 'N')
    GROUP BY biome_name, daynight
)
SELECT biome_name,
       SUM(detections) AS detections,
       ROUND(100 * SUM(IF(daynight = 'N', detections, 0)) / SUM(detections), 2) AS night_share_pct,
       MAX(IF(daynight = 'D', pct[0], NULL)) AS day_frp_p50,
       MAX(IF(daynight = 'D', pct[1], NULL)) AS day_frp_p90,
       MAX(IF(daynight = 'D', pct[2], NULL)) AS day_frp_p99,
       MAX(IF(daynight = 'N', pct[0], NULL)) AS night_frp_p50,
       MAX(IF(daynight = 'N', pct[1], NULL)) AS night_frp_p90,
       MAX(IF(daynight = 'N', pct[2], NULL)) AS night_frp_p99,
       ROUND(MAX(IF(daynight = 'N', pct[0], NULL)) / MAX(IF(daynight = 'D', pct[0], NULL)), 3) AS night_day_median_ratio
FROM by_period
GROUP BY biome_name
HAVING COUNT(DISTINCT daynight) = 2
ORDER BY detections DESC
