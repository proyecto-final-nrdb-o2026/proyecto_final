-- Q3. Persistencia de focos: rachas de días consecutivos con detecciones de
-- vegetación por celda de 0.1° (gaps-and-islands). Las 25 rachas más largas.
WITH active_days AS (
    SELECT cell_id, acq_date,
           FIRST(region_label) AS region_label, FIRST(admin1_name) AS admin1_name,
           FIRST(biome_name) AS biome_name, FIRST(cell_lat) AS cell_lat, FIRST(cell_lon) AS cell_lon,
           SUM(frp_sum_mw) AS frp_sum_mw
    FROM daily_cell_activity
    GROUP BY cell_id, acq_date
),
islands AS (
    SELECT *, date_sub(acq_date, CAST(ROW_NUMBER() OVER (PARTITION BY cell_id ORDER BY acq_date) AS INT)) AS island
    FROM active_days
),
streaks AS (
    SELECT cell_id, island,
           FIRST(region_label) AS region_label, FIRST(admin1_name) AS admin1_name,
           FIRST(biome_name) AS biome_name, FIRST(cell_lat) AS cell_lat, FIRST(cell_lon) AS cell_lon,
           MIN(acq_date) AS start_date, MAX(acq_date) AS end_date, COUNT(*) AS streak_days,
           ROUND(SUM(frp_sum_mw), 1) AS frp_cumulative_mw
    FROM islands
    GROUP BY cell_id, island
)
SELECT ROW_NUMBER() OVER (ORDER BY streak_days DESC, frp_cumulative_mw DESC, cell_id) AS rank,
       cell_id, cell_lat, cell_lon, region_label, admin1_name, biome_name,
       start_date, end_date, streak_days, frp_cumulative_mw
FROM streaks
ORDER BY rank
LIMIT 25
