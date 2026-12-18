-- Q1. Ranking mensual de países por detecciones de vegetación y FRP total.
-- Participación sobre el total mundial del mes (incluye océano) y rango en el
-- mes anterior con datos. Top 10 por mes.
WITH monthly AS (
    SELECT acq_month, country_iso3, country_name, continent,
           SUM(detections)            AS detections,
           ROUND(SUM(frp_sum_mw), 1)  AS frp_total_mw
    FROM daily_country_activity
    GROUP BY acq_month, country_iso3, country_name, continent
),
shares AS (
    SELECT *,
           ROUND(100 * detections   / SUM(detections)   OVER (PARTITION BY acq_month), 2) AS share_detections_pct,
           ROUND(100 * frp_total_mw / SUM(frp_total_mw) OVER (PARTITION BY acq_month), 2) AS share_frp_pct
    FROM monthly
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY acq_month ORDER BY detections DESC, frp_total_mw DESC, country_iso3) AS rank_detections,
           ROW_NUMBER() OVER (PARTITION BY acq_month ORDER BY frp_total_mw DESC, detections DESC, country_iso3) AS rank_frp
    FROM shares
    WHERE country_iso3 IS NOT NULL
),
months AS (
    SELECT acq_month, LAG(acq_month) OVER (ORDER BY acq_month) AS previous_month
    FROM (SELECT DISTINCT acq_month FROM monthly)
)
SELECT r.acq_month, r.rank_detections, r.country_iso3, r.country_name, r.continent,
       r.detections, r.share_detections_pct, r.frp_total_mw, r.share_frp_pct, r.rank_frp,
       m.previous_month, p.rank_detections AS previous_rank_detections,
       p.rank_detections - r.rank_detections AS rank_change
FROM ranked r
JOIN months m ON r.acq_month = m.acq_month
LEFT JOIN ranked p ON p.acq_month = m.previous_month AND p.country_iso3 = r.country_iso3
WHERE r.rank_detections <= 10
ORDER BY r.acq_month, r.rank_detections, r.country_iso3
