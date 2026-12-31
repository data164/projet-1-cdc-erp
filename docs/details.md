# Détails techniques

Cette page contient les commandes, les mesures complètes et mes choix pour chaque partie. Le résumé du projet est dans le [README](../README.md), et le code du schéma d'architecture dans [architecture.mmd](architecture.mmd).

Toutes les données sont synthétiques. Les mesures ne datent pas toutes du même moment, car les ERP ont continué à changer entre elles. Il ne faut donc pas comparer les totaux de deux tableaux différents.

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

La perte a été mesurée avec la graine 42, après 500 opérations.

| | erp_fr | erp_de | erp_us |
|---|---|---|---|
| Lignes comparées | 10 960 | 10 952 | 10 966 |
| Lignes fausses à cause des suppressions | 321 | 348 | 361 |
| Lignes fausses à cause des mises à jour en masse | 272 | 344 | 271 |
| Part de lignes fausses dans la copie | 5,41 % | 6,32 % | 5,76 % |

Sur les trois ERP, cela fait 5,83 % de lignes fausses. Ces pourcentages dépendent des réglages du générateur, avec 10 % de suppressions, 5 % de mises à jour en masse (3 à 10 commandes chacune), 10 jours simulés et environ 10 600 lignes par ERP. Ils montrent comment la perte arrive, pas le taux d'une vraie entreprise.

## Remplacer le batch par du CDC

Le lecteur CDC est un programme Python fait pour ce projet. Il suit le journal des changements de PostgreSQL (réplication logique, wal2json) et écrit chaque changement dans des fichiers bruts, rangés par source et par date.

```
python -m cdc setup                      # compte du lecteur : réplication et lecture seulement
python -m cdc read                       # suivre les trois journaux, Ctrl+C pour arrêter
python -m cdc status                     # retard de lecture et place restante avant de perdre le slot
python -m experiments.compare --yes      # batch et CDC sur les mêmes opérations (vide puis remplit les ERP)
```

Les deux méthodes ont été comparées avec la graine 42, sur les mêmes ERP et les mêmes 960 opérations par ERP. Le lecteur a été coupé deux fois pendant l'expérience.

| | erp_fr | erp_de | erp_us |
|---|---|---|---|
| Lignes fausses avec le batch | 5,41 % | 6,32 % | 5,76 % |
| Lignes fausses avec le CDC | 0 % | 0 % | 0 % |
| Commandes supprimées encore présentes, batch | 84 / 86 | 90 / 92 | 94 / 95 |
| Commandes supprimées encore présentes, CDC | 0 / 86 | 0 / 92 | 0 / 95 |
| Changements reçus deux fois après les coupures, puis retirés | 112 | 118 | 52 |

Après une coupure, le lecteur peut recevoir deux fois le même changement, mais il n'en perd pas. C'est ce qu'on appelle une livraison « au moins une fois ». Chaque changement porte un identifiant (source, position du commit, numéro d'ordre) qui permet de retirer les doublons.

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

Voici la même information, pour un disjoncteur 16A, avant et après l'unification.

| | erp_fr | erp_de | erp_us | Unifié |
|---|---|---|---|---|
| Produit | `DJ-DISJ-16A` | `4711-016` | `BRK-16A` | `PRD-002` |
| Date | `05/01/2026` | `2026-01-02` | `06/06/2026` | une vraie date |
| Statut « expédiée » | `EXPEDIEE` | `V` | `shipped` | `shipped` |
| Prix | `11.25` EUR | `11,25` EUR | `13.50` USD | montant exact en EUR |

Les règles (formats, statuts, taux de change) sont dans `config/unification.json`, et la correspondance des produits dans `config/product_mapping.csv`.

J'ai choisi un taux de change fixe et fictif, 1 EUR = 1,08 USD, parce que les mêmes données donnent ainsi toujours le même résultat. En production, il faudrait le taux du jour de chaque commande. Le montant et la devise d'origine sont conservés.

Un changement inutilisable va dans `rejected_changes`, avec sa raison et la valeur trouvée. La dernière version valide de la ligne est conservée.

La principale limite est que la couche unifiée est entièrement recalculée à chaque fois.

Des commandes volontairement fausses ont été ajoutées le 26/12/2026 avec `python -m generator defects`. Voici les lignes rejetées.

| Raison | Lignes rejetées |
|---|---|
| `order_rejected` (ligne dont la commande est rejetée) | 10 |
| `unknown_product` (produit inconnu) | 6 |
| `unreadable_date` (date illisible) | 4 |
| `unknown_currency` (devise inconnue) | 3 |
| `unreadable_price` (prix illisible) | 2 |
| `negative_price` (prix négatif) | 2 |
| Total | 27 |

## Répondre à la direction

À partir de la couche unifiée, Spark construit un modèle en étoile. Il contient une table de faits, `fact_order_lines`, avec une ligne par ligne de commande, et trois dimensions, `dim_date`, `dim_customer` et `dim_product`.

```
docker compose run --rm spark python3 -m analytics   # construire, contrôler, répondre, exporter
python -m experiments.euro_error                     # erreur en euros du batch et du CDC
```

Les questions sont en SQL dans `analytics/questions/`. Une clé en double, une ligne sans sa dimension ou un total qui change empêche la publication. L'export pour Power BI est décrit dans [power-bi.md](power-bi.md).

### Ce que coûte l'erreur du batch

La perte a aussi été convertie en euros, au même moment et sur les mêmes opérations que la comparaison du batch et du CDC. Le tableau donne le total des trois ERP.

| | Vrai total | Batch | Erreur du batch | Erreur du CDC |
|---|---|---|---|---|
| Ventes (hors commandes annulées) | 55 082 413,68 € | 56 707 157,59 € | +1 624 743,91 € (+2,95 %) | 0 € |
| Déjà livré | 32 325 996,75 € | 26 743 111,30 € | −5 582 885,45 € (−17,27 %) | 0 € |
| Reste à livrer | 22 756 416,93 € | 29 964 046,29 € | +7 207 629,36 € (+31,67 %) | 0 € |

L'erreur sur les ventes vient uniquement des commandes supprimées que le batch garde. Les mises à jour en masse ne changent pas le total des ventes, mais elles faussent la répartition entre livré et à livrer. Ces montants dépendent des réglages du générateur.

## Orchestrer avec Airflow

```
docker compose --profile pipeline up -d --build   # lecteur CDC permanent, Airflow et sa base
```

L'interface est sur http://localhost:8080, accessible seulement depuis ce PC, sans mot de passe. Le pipeline `disjonova_pipeline` est en pause au départ. Une fois activé, il se lance toutes les 5 minutes.

```
check_journal  >>  unify  >>  quality_check  >>  publish
```

| Tâche | Rôle | Si elle échoue |
|---|---|---|
| `check_journal` | lecteurs connectés, journaux loin de la limite | deux nouvelles tentatives, puis alerte |
| `unify` | reconstruit la couche unifiée | deux nouvelles tentatives, puis alerte |
| `quality_check` | bloque la suite si les données sont suspectes | pas de nouvelle tentative, alerte |
| `publish` | modèle en étoile et export Power BI | deux nouvelles tentatives, puis alerte |

Airflow ne lance pas le lecteur CDC, parce que c'est un service permanent, qui n'a pas de fin. Il vérifie seulement que le lecteur est vivant.

Pour le contrôle qualité, j'ai fixé deux limites dans `config/unification.json`. Il accepte au plus 1 % de commandes rejetées par ERP, et une baisse d'au plus 10 % des commandes entre deux passages. Pour le voir bloquer, `python -m experiments.quality_incident break` casse la devise de 300 commandes françaises. Le contrôle mesure alors 11,54 % de rejets et bloque la publication. La commande `repair` les répare, et le passage suivant publie à nouveau.

Les alertes sont écrites dans `data/lake/reports/alerts.jsonl`, avec la vraie cause (`common/failure.py`), par exemple `erp_fr: at most 1.0 % of rejected orders (302 orders, 11.54 %)`. Il n'y a pas encore d'envoi par e-mail.

Avant de lancer `python -m cdc read` ou `experiments.compare` sur le PC, il faut arrêter le service avec `docker compose stop cdc_reader`, car un journal n'accepte qu'un lecteur à la fois.

## Mesurer le retard et la reprise après une panne

```
python -m experiments.lag      # environ 40 minutes, avec les services du profil pipeline
```

Le retard est le temps entre la validation d'une transaction dans l'ERP et sa publication. Il a été calculé pour chaque transaction, sur un PC portable sur batterie, avec 0,2 opération par seconde et par ERP et un passage Airflow toutes les 5 minutes.

| Situation | Transactions | Médiane | 95 % sous | Maximum |
|---|---|---|---|---|
| Fonctionnement normal | 778 | 4 min 42 s | 7 min 13 s | 7 min 36 s |
| Retardées par une panne de 5 minutes du lecteur CDC | 272 | 8 min 54 s | 12 min 18 s | 12 min 46 s |

L'objectif de 10 minutes est atteint en fonctionnement normal, mais pas pendant une panne de 5 minutes. Après le redémarrage du lecteur, tous les changements de la panne sont reçus en 1,5 s et publiés en 5 min 03 s.

Il n'y a aucune perte. Sur 24 650 lignes de commande dans les ERP, 24 636 sont publiées à l'identique, et les 14 autres sont dans la table des rejets avec leur raison.

## Tests automatiques

À chaque push, GitHub Actions lance 118 tests, répartis en deux jobs sur des machines Linux neuves (`.github/workflows/tests.yml`).

| Job | Ce qu'il vérifie | Tests |
|---|---|---|
| `postgresql` | générateur, batch et CDC sur trois vrais PostgreSQL, et envoi vers AWS sans connexion | 102 |
| `spark` | unification, contrôle qualité et modèle en étoile, avec PySpark | 16 |

Aucun mot de passe n'est enregistré dans GitHub. Ils sont tirés au hasard à chaque lancement et disparaissent avec la machine. Le pipeline Airflow complet n'est pas lancé par GitHub Actions, mais il a été testé en local.

## Publier dans S3 et interroger avec Athena

L'envoi a été fait le 29/12/2026, sur un compte AWS en plan gratuit, à Stockholm (`eu-north-1`).

| Mesure | Résultat |
|---|---|
| Fichiers envoyés | 413 (16 Mo), en 1 min 55 s |
| Tables interrogeables avec Athena | 9 |
| Réponses d'Athena et de Spark | identiques pour le nombre de lignes des 9 tables et 3 questions de la direction |
| Durée d'une requête | environ 1 s |
| Données lues par requête | 0,30 Mo au plus |
| Accès au bucket sans être connecté | refusé (erreur 403) |
| Facturé | 0 € |

Les captures sont dans le [README](../README.md#dans-aws). La requête affichée est une version courte de `analytics/questions/1_ventes_par_pays.sql`, sans la colonne des pourcentages. Ses montants sont ceux de Spark, au centime près. Ils montrent l'état des ERP au moment de l'envoi, après de nouvelles commandes, donc ils ne se comparent pas avec l'erreur du batch en euros, mesurée plus tôt.

```
python -m cloud plan           # fichiers à envoyer et coût estimé, sans connexion à AWS
python -m cloud status         # plan du compte et crédits restants
python -m cloud create --yes   # un bucket S3 privé et un groupe de travail Athena
python -m cloud publish        # envoyer les trois couches, puis mettre à jour les tables
python -m cloud check          # mêmes questions à Athena et à Spark, réponses comparées
python -m cloud delete --yes   # tout supprimer, sauf si le bucket contient autre chose
```

Pour ne rien payer, le programme demande à AWS le plan du compte avant chaque action. Si ce n'est pas un plan gratuit actif, ou si AWS ne répond pas, il s'arrête. Athena annule aussi toute requête qui lit plus de 10 Mo.

L'accès public au bucket est bloqué, et le programme relit ce réglage dans AWS avant chaque envoi. Il n'y a aucune clé AWS dans le projet, car la connexion passe par `aws login`, avec des identifiants temporaires.

À chaque envoi, les fichiers vont dans un nouveau dossier (`version=...`), puis les tables sont redirigées vers lui et l'ancien est supprimé. Une table n'est donc jamais lue à moitié envoyée. Par contre, les neuf tables changent l'une après l'autre, pas toutes au même instant.

Les colonnes des tables sont définies dans `cloud/tables.py`. J'ai choisi de ne pas utiliser de robot Glue (crawler), parce qu'il est payant. Un test vérifie que ce sont bien les colonnes que Spark produit.

J'ai aussi choisi de lancer l'envoi à la main, pipeline en pause, et non toutes les 5 minutes, pour économiser les crédits.

Avant de supprimer, `delete` vérifie que le bucket contient seulement les dossiers de ce projet (`raw`, `unified` et `analytics`). Sinon, la commande s'arrête sans rien supprimer, y compris dans Athena, et donne le nom des autres dossiers.

Athena crée une base vide nommée `default` à la première commande. Elle est gratuite, et `delete` ne la supprime pas.
