-- Quels sont les cinq produits qui rapportent le plus ?
SELECT
    p.product_name      AS produit,
    p.family            AS famille,
    SUM(f.quantity)     AS quantite,
    SUM(f.sales_eur)    AS ventes_eur
FROM fact_order_lines f
JOIN dim_product p ON p.product_id = f.product_id
WHERE f.status <> 'cancelled'
GROUP BY p.product_name, p.family
ORDER BY ventes_eur DESC
LIMIT 5
