# Une page Power BI

`docker compose run --rm spark python3 -m analytics` écrit un fichier Parquet par table dans `data/export/powerbi/`. Le Parquet garde les types (dates, montants) : pas de problème de virgule ou de point selon la langue de Windows.

## Importer
1. Power BI Desktop, **Obtenir des données**, puis **Parquet**.
2. Donner le chemin complet d'un fichier, par exemple `...\data\export\powerbi\fact_order_lines.parquet`, puis **Charger**.
3. Recommencer pour `dim_date`, `dim_customer`, `dim_product` et `method_comparison`.

## Relier les tables (vue Modèle)
| Table de faits | Dimension | Relation |
|---|---|---|
| `fact_order_lines[date_key]` | `dim_date[date_key]` | plusieurs à un |
| `fact_order_lines[customer_id]` | `dim_customer[customer_id]` | plusieurs à un |
| `fact_order_lines[product_id]` | `dim_product[product_id]` | plusieurs à un |

`method_comparison` reste seule : c'est un résultat de mesure, pas une dimension.

## La page
| Visuel | Champs |
|---|---|
| Carte | somme de `sales_eur` |
| Barres : ventes par pays | `dim_customer[country_name]`, somme de `sales_eur` |
| Barres : meilleurs produits | `dim_product[product_name]`, somme de `sales_eur` |
| Courbe : ventes par mois | `dim_date[year_month]`, somme de `sales_eur` |
| Barres groupées : erreur des méthodes | `method_comparison[country_name]`, `method`, somme de `error_eur`, avec un filtre sur **une seule** valeur de `measure` |

- Utiliser `sales_eur` et non `amount_eur` : les commandes annulées y valent déjà zéro.
- `method_comparison` date de la comparaison batch contre CDC. Les autres tables montrent l'état actuel des ERP : les totaux des deux ne sont donc pas égaux.
