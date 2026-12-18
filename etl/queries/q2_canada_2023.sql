-- Q2. Temporada de incendios de Canadá 2023 (1 de marzo-16 de julio, semanas completas con datos): serie semanal por
-- provincia/territorio con semanas sin actividad en cero, media móvil de 4
-- semanas, FRP acumulado y semana pico (mayor FRP total).
WITH weeks AS (
    SELECT explode(sequence(DATE'2023-02-27', DATE'2023-07-10', INTERVAL 1 WEEK)) AS week_start
),
provinces AS (
    SELECT DISTINCT admin1_name
    FROM daily_cell_activity
    WHERE country_iso3 = 'CAN' AND acq_date BETWEEN DATE'2023-03-01' AND DATE'2023-07-16'
),
weekly AS (
    SELECT admin1_name, CAST(date_trunc('week', acq_date) AS DATE) AS week_start,
           SUM(detections) AS detections, SUM(frp_sum_mw) AS frp_total_mw,
           COUNT(DISTINCT cell_id) AS active_cells
    FROM daily_cell_activity
    WHERE country_iso3 = 'CAN' AND acq_date BETWEEN DATE'2023-03-01' AND DATE'2023-07-16'
    GROUP BY admin1_name, CAST(date_trunc('week', acq_date) AS DATE)
),
filled AS (
    SELECT p.admin1_name, w.week_start,
           COALESCE(k.detections, 0) AS detections,
           ROUND(COALESCE(k.frp_total_mw, 0), 1) AS frp_total_mw,
           COALESCE(k.active_cells, 0) AS active_cells
    FROM provinces p CROSS JOIN weeks w
    LEFT JOIN weekly k ON k.admin1_name <=> p.admin1_name AND k.week_start = w.week_start
)
SELECT admin1_name, week_start, detections, frp_total_mw, active_cells,
       ROUND(AVG(frp_total_mw) OVER (PARTITION BY admin1_name ORDER BY week_start
                                     ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 1) AS frp_moving_avg_4w,
       ROUND(SUM(frp_total_mw) OVER (PARTITION BY admin1_name ORDER BY week_start
                                     ROWS UNBOUNDED PRECEDING), 1) AS frp_cumulative_mw,
       ROW_NUMBER() OVER (PARTITION BY admin1_name ORDER BY frp_total_mw DESC, week_start) = 1
           AND SUM(frp_total_mw) OVER (PARTITION BY admin1_name) > 0 AS is_peak_week
FROM filled
ORDER BY admin1_name, week_start
