-- Q5. Días anómalos por país: z-score del FRP total diario frente a los 14
-- días previos con datos del mismo año (evita mezclar 2018 con 2023). Se exige
-- un mínimo de 7 días de historia y z >= 3.
WITH daily AS (
    SELECT country_iso3, country_name, acq_date,
           SUM(detections) AS detections, SUM(frp_sum_mw) AS frp_total_mw
    FROM daily_country_activity
    WHERE country_iso3 IS NOT NULL
    GROUP BY country_iso3, country_name, acq_date
),
scored AS (
    SELECT *,
           AVG(frp_total_mw)         OVER w AS baseline_mean_mw,
           STDDEV_SAMP(frp_total_mw) OVER w AS baseline_std_mw,
           COUNT(*)                  OVER w AS history_days
    FROM daily
    WINDOW w AS (PARTITION BY country_iso3, YEAR(acq_date) ORDER BY acq_date
                 ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING)
)
SELECT country_iso3, country_name, acq_date, detections,
       ROUND(frp_total_mw, 1) AS frp_total_mw,
       ROUND(baseline_mean_mw, 1) AS baseline_mean_mw,
       ROUND(baseline_std_mw, 1) AS baseline_std_mw,
       history_days,
       ROUND((frp_total_mw - baseline_mean_mw) / baseline_std_mw, 2) AS z_score,
       ROUND(frp_total_mw / NULLIF(baseline_mean_mw, 0), 2) AS ratio_vs_baseline
FROM scored
WHERE history_days >= 7 AND baseline_std_mw > 0
  AND (frp_total_mw - baseline_mean_mw) / baseline_std_mw >= 3
ORDER BY z_score DESC
