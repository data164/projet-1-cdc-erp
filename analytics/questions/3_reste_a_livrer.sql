-- Combien d'euros de commandes reste-t-il à livrer, par année de commande et par pays ?
SELECT
    d.year                                                                  AS annee,
    c.country_name                                                          AS pays,
    COUNT(DISTINCT f.order_id)                                              AS commandes,
    SUM(CASE WHEN f.status = 'open' THEN f.sales_eur ELSE 0 END)            AS a_expedier_eur,
    SUM(CASE WHEN f.status = 'shipped' THEN f.sales_eur ELSE 0 END)         AS en_route_eur,
    SUM(f.sales_eur)                                                        AS total_eur
FROM fact_order_lines f
JOIN dim_date d ON d.date_key = f.date_key
JOIN dim_customer c ON c.customer_id = f.customer_id
WHERE f.status IN ('open', 'shipped')
GROUP BY d.year, c.country_name
ORDER BY annee, total_eur DESC
