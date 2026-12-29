# Zéro commande perdue

Une extraction batch d'ERP peut rater des suppressions et des modifications. Ce projet mesure cette perte, puis la corrige avec du CDC. Inspiré des retours publics de Schneider Electric, avec des données synthétiques.

L'entreprise, Disjonova, est fictive, et toutes les données sont générées.

> Projet en cours de construction.

## Lancer les trois ERP et les remplir

Il faut Docker et Python 3.12. Copier d'abord `.env.example` vers `.env` et y choisir un mot de passe. Sous Windows, avec un environnement virtuel activé :

```
docker compose up -d --build --wait
pip install -r requirements-dev.txt
python -m generator load                          # remplissage initial, graine 42
python -m generator run                           # changements en continu, Ctrl+C pour arrêter
python -m generator run --operations 500 --rate 0 # 500 opérations par ERP, sans pause
python -m generator show                          # contenu et empreinte de chaque ERP
python -m pytest                                  # tests, dans des bases temporaires
```

La même graine et le même nombre d'opérations donnent les mêmes données, même après un arrêt et une reprise. `python -m generator reset --yes` vide les trois ERP.

## Mesurer la perte de l'extraction batch

```
python -m batch experiment            # copie complète, puis 10 jours de 96 opérations avec une extraction par jour
python -m batch loss                  # comparer à nouveau les ERP et leur copie, générateur arrêté
python -m batch order erp_fr CMD-001225   # chercher une commande dans l'ERP, dans la copie et dans le registre
```

Mesuré avec la graine 42, après 500 opérations, sur des données synthétiques :

| | erp_fr | erp_de | erp_us |
|---|---|---|---|
| Lignes comparées | 10 960 | 10 952 | 10 966 |
| Lignes fausses à cause des suppressions | 321 | 348 | 361 |
| Lignes fausses à cause des mises à jour en masse | 272 | 344 | 271 |
| **Part de lignes fausses dans la copie** | **5,41 %** | **6,32 %** | **5,76 %** |

Ces pourcentages dépendent des réglages du générateur : 10 % de suppressions, 5 % de mises à jour en masse (3 à 10 commandes chacune), 10 jours simulés et environ 10 600 lignes par ERP. Ils montrent le mécanisme de la perte, pas un taux valable pour une vraie entreprise.

## Remplacer le batch par du CDC

Le lecteur CDC suit le journal des changements de PostgreSQL (réplication logique, wal2json) et écrit chaque changement dans des fichiers bruts, rangés par source et par date.

```
python -m cdc setup                      # compte du lecteur : réplication et lecture seulement
python -m cdc read                       # suivre les trois journaux, Ctrl+C pour arrêter
python -m cdc status                     # retard de lecture et place restante avant de perdre le slot
python -m experiments.compare --yes      # batch et CDC sur les mêmes opérations (vide puis remplit les ERP)
```

Mesuré avec la graine 42, sur les mêmes ERP et les mêmes 960 opérations par ERP. Le lecteur a été coupé deux fois pendant l'expérience :

| | erp_fr | erp_de | erp_us |
|---|---|---|---|
| Lignes fausses avec le batch | 5,41 % | 6,32 % | 5,76 % |
| **Lignes fausses avec le CDC** | **0 %** | **0 %** | **0 %** |
| Commandes supprimées encore présentes, batch | 84 / 86 | 90 / 92 | 94 / 95 |
| Commandes supprimées encore présentes, CDC | 0 / 86 | 0 / 92 | 0 / 95 |
| Changements reçus deux fois après les coupures, puis retirés | 112 | 118 | 52 |

La livraison est « au moins une fois » : une coupure peut créer des doublons dans les fichiers bruts, jamais un trou. Chaque changement porte un identifiant (source, position du commit, numéro d'ordre) qui permet de les retirer.

Si le lecteur reste arrêté trop longtemps, PostgreSQL abandonne son journal au-delà de 1 Go. Au redémarrage, le lecteur refait alors une copie complète. `python -m experiments.lost_slot` le démontre sur `erp_fr` avec une limite de 64 Mo, puis remet la limite normale.

## Unifier les trois ERP

PySpark tourne dans Docker, avec Java 17. Il transforme les fichiers bruts en un modèle commun, au format Parquet, dans `data/lake/unified/`.

```
python -m generator defects                              # quelques commandes volontairement fausses
python -m cdc read --once                                # lire ce qui manque, puis s'arrêter
docker compose run --rm spark                            # reconstruire la couche unifiée
docker compose run --rm spark python3 -m unify.show      # avant / après, et changements rejetés
docker compose run --rm spark python3 -m pytest tests_spark
```

La même information, un disjoncteur 16A, avant et après :

| | erp_fr | erp_de | erp_us | Unifié |
|---|---|---|---|---|
| Produit | `DJ-DISJ-16A` | `4711-016` | `BRK-16A` | `PRD-002` |
| Date | `05/01/2026` | `2026-01-02` | `06/06/2026` | une vraie date |
| Statut « expédiée » | `EXPEDIEE` | `V` | `shipped` | `shipped` |
| Prix | `11.25` EUR | `11,25` EUR | `13.50` USD | montant exact en EUR |

- Les règles (formats, statuts, taux de change) sont dans `config/unification.json`, et la correspondance des produits dans `config/product_mapping.csv`.
- **Le taux de change est fixe et fictif : 1 EUR = 1,08 USD.** Les mêmes données donnent ainsi toujours le même résultat. En production, il faudrait le taux du jour de chaque commande. Le montant et la devise d'origine sont conservés.
- Un changement inutilisable n'est jamais ignoré : il va dans `rejected_changes`, avec sa raison et la valeur trouvée. La dernière version valide de la ligne est conservée.
- Limite : la couche unifiée est entièrement recalculée à chaque fois.

## Répondre à la direction

Un modèle en étoile est construit à partir de la couche unifiée : une table de faits (`fact_order_lines`, une ligne par ligne de commande) et trois dimensions (`dim_date`, `dim_customer`, `dim_product`).

```
docker compose run --rm spark python3 -m analytics   # construire, contrôler, répondre, exporter
python -m experiments.euro_error                     # erreur en euros du batch et du CDC
```

Les questions sont en SQL dans `analytics/questions/`. Les contrôles sont bloquants : une clé en double, une ligne sans sa dimension ou un total qui change empêche la publication. L'export pour Power BI est décrit dans [docs/power-bi.md](docs/power-bi.md).

### Ce que coûte l'erreur du batch

Même moment et mêmes opérations que la comparaison ci-dessus, données synthétiques, total des trois ERP :

| | Vrai total | Batch | Erreur du batch | Erreur du CDC |
|---|---|---|---|---|
| Ventes (hors commandes annulées) | 55 082 413,68 € | 56 707 157,59 € | **+1 624 743,91 €** (+2,95 %) | 0 € |
| Déjà livré | 32 325 996,75 € | 26 743 111,30 € | **−5 582 885,45 €** (−17,27 %) | 0 € |
| Reste à livrer | 22 756 416,93 € | 29 964 046,29 € | **+7 207 629,36 €** (+31,67 %) | 0 € |

Les commandes supprimées gonflent les ventes. Les mises à jour en masse ne changent pas le total des ventes, mais faussent la répartition entre livré et à livrer. Ces montants dépendent des réglages du générateur.

## Orchestrer avec Airflow

```
docker compose --profile pipeline up -d --build   # lecteur CDC permanent, Airflow et sa base
```

L'interface est sur http://localhost:8080, accessible seulement depuis ce PC, sans mot de passe. Le pipeline `disjonova_pipeline` est en pause au départ : l'activer le lance toutes les 5 minutes.

```
check_journal  >>  unify  >>  quality_check  >>  publish
```

| Tâche | Rôle | Si elle échoue |
|---|---|---|
| `check_journal` | lecteurs connectés, journaux loin de la limite | deux nouvelles tentatives, puis alerte |
| `unify` | reconstruit la couche unifiée | deux nouvelles tentatives, puis alerte |
| `quality_check` | **bloque la suite** si les données sont suspectes | pas de nouvelle tentative, alerte |
| `publish` | modèle en étoile et export Power BI | deux nouvelles tentatives, puis alerte |

- Airflow ne lance **pas** le lecteur CDC : c'est un service permanent, qui n'a pas de fin. Airflow vérifie seulement qu'il est vivant.
- Limites du contrôle qualité, dans `config/unification.json` : au plus 1 % de commandes rejetées par ERP, et une baisse d'au plus 10 % des commandes entre deux passages.
- Démonstration : `python -m experiments.quality_incident break` casse la devise de 300 commandes françaises. Le contrôle mesure 11,54 % de rejets et bloque la publication. `repair` les répare, et le passage suivant publie à nouveau.
- Les alertes sont écrites dans `data/lake/reports/alerts.jsonl`, avec la vraie cause (`common/failure.py`). Exemple : `erp_fr: at most 1.0 % of rejected orders (302 orders, 11.54 %)`. Il n'y a pas encore d'envoi par e-mail.
- Avant `python -m cdc read` ou `experiments.compare` sur le PC, arrêter le service : `docker compose stop cdc_reader`. Un journal n'accepte qu'un lecteur à la fois.

## Mesurer le retard et la reprise après une panne

```
python -m experiments.lag      # environ 40 minutes, avec les services du profil pipeline
```

Retard = heure de publication − heure de validation dans l'ERP, calculé pour chaque transaction. Mesuré sur un PC portable **sur batterie**, avec 0,2 opération par seconde et par ERP, un passage Airflow toutes les 5 minutes et des données synthétiques.

| Situation | Transactions | Médiane | 95 % sous | Maximum |
|---|---|---|---|---|
| Fonctionnement normal | 778 | 4 min 42 s | 7 min 13 s | **7 min 36 s** |
| Retardées par une panne de 5 minutes du lecteur CDC | 272 | 8 min 54 s | 12 min 18 s | 12 min 46 s |

- **Objectif de 10 minutes : atteint en fonctionnement normal, pas pendant une panne de 5 minutes.**
- Après le redémarrage du lecteur, tous les changements de la panne sont reçus en 1,5 s et publiés en **5 min 03 s**.
- Aucune perte : 24 650 lignes de commande dans les ERP, 24 636 publiées à l'identique. Les 14 autres sont dans la table des rejets, avec leur raison.

## Tests automatiques

À chaque push, GitHub Actions lance deux jobs sur des machines Linux neuves (`.github/workflows/tests.yml`) :

| Job | Ce qu'il vérifie | Tests |
|---|---|---|
| `postgresql` | générateur, batch et CDC, sur trois vrais PostgreSQL ; envoi vers AWS, sans connexion | 100 |
| `spark` | unification, contrôle qualité et modèle en étoile, avec PySpark | 15 |

Aucun mot de passe n'est enregistré dans GitHub : ils sont tirés au hasard à chaque lancement et disparaissent avec la machine. Le pipeline Airflow complet n'est pas lancé par GitHub Actions : il est testé en local.

## Publier dans S3 et interroger avec Athena

Lancé le 29/12/2026 sur un compte AWS en plan gratuit, à Stockholm (`eu-north-1`) :

| Mesure | Résultat |
|---|---|
| Fichiers envoyés | 413 (16 Mo), en 1 min 55 s |
| Tables interrogeables avec Athena | 9 |
| Réponses d'Athena et de Spark | identiques : nombre de lignes des 9 tables et 3 questions de la direction |
| Durée d'une requête | environ 1 s |
| Données lues par requête | 0,30 Mo au plus |
| Accès au bucket sans être connecté | refusé (erreur 403) |
| Facturé | 0 € |

Les ventes par pays demandées à Athena, dans la console AWS (version courte de `analytics/questions/1_ventes_par_pays.sql`, sans la colonne des pourcentages). Les montants sont ceux de Spark, au centime près :

![Requête SQL dans l'éditeur Athena](docs/captures/athena-requete.png)

![Résultat : trois pays, 896 ms, 279,62 Ko lus](docs/captures/athena-resultat.png)

Le blocage de tous les accès publics est activé sur le bucket :

![Autorisations du bucket S3](docs/captures/s3-bucket-prive.png)

```
python -m cloud plan           # fichiers à envoyer et coût estimé, sans connexion à AWS
python -m cloud status         # plan du compte et crédits restants
python -m cloud create --yes   # un bucket S3 privé et un groupe de travail Athena
python -m cloud publish        # envoyer les trois couches, puis mettre à jour les tables
python -m cloud check          # mêmes questions à Athena et à Spark, réponses comparées
python -m cloud delete --yes   # tout supprimer
```

- **Protection du budget :** avant chaque action, le programme demande à AWS le plan du compte. Si ce n'est pas un plan gratuit actif, ou si AWS ne répond pas, il s'arrête. Athena annule aussi toute requête qui lit plus de 10 Mo.
- **Bucket privé :** l'accès public est bloqué, et le programme relit ce réglage dans AWS avant chaque envoi.
- **Pas de table à moitié envoyée :** les fichiers vont dans un nouveau dossier (`version=...`), puis les tables sont redirigées vers lui, et l'ancien est supprimé. Limite : les neuf tables changent l'une après l'autre, pas toutes au même instant.
- **Pas de robot Glue (crawler), qui est payant :** les colonnes sont écrites dans `cloud/tables.py`, et un test vérifie que ce sont bien celles que Spark produit.
- Aucune clé AWS dans le projet : la connexion passe par `aws login`, avec des identifiants temporaires.
- Athena crée aussi une base vide nommée `default` à la première commande. Elle est gratuite, et `delete` ne la supprime pas.
- L'envoi se lance à la main, pipeline en pause, et non toutes les 5 minutes, pour économiser les crédits.
