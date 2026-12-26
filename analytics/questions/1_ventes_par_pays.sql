-- Combien vendons-nous dans chaque pays, en euros ?
SELECT
    c.country_name                                                      AS pays,
    COUNT(DISTINCT f.order_id)                                          AS commandes,
    SUM(f.sales_eur)                                                    AS ventes_eur,
    ROUND(100 * SUM(f.sales_eur) / SUM(SUM(f.sales_eur)) OVER (), 1)    AS part_pourcent
FROM fact_order_lines f
JOIN dim_customer c ON c.customer_id = f.customer_id
WHERE f.status <> 'cancelled'
GROUP BY c.country_name
ORDER BY ventes_eur DESC
