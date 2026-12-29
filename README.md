# Synchronisation fiable de 3 ERP vers un data lake AWS (CDC)

*Zéro commande perdue*

Une extraction batch d'ERP peut rater des suppressions et des modifications. Ce projet mesure cette perte, puis la corrige avec du CDC (capture des changements). Il est inspiré des [retours publics de Schneider Electric](https://www.lemagit.fr/etude/Schneider-Electric-accelere-son-time-to-data), avec des données synthétiques.

En bref, la copie quotidienne des ERP annonçait **1,62 M€** de ventes en trop, parce qu'elle gardait des commandes supprimées. En lisant le journal des changements des bases, l'écart tombe à **0 €**.

Disjonova, le fabricant de matériel électrique de ce projet, est une entreprise fictive.

## Problème

Disjonova a trois ERP, en France, en Allemagne et aux États-Unis. Chaque soir, une extraction copie les lignes dont la date de modification a changé.

Elle ne voit pas les suppressions. Une commande supprimée n'est plus dans la table, donc rien n'indique qu'il faut la retirer de la copie. Elle ne voit pas non plus les mises à jour en masse qui ne changent pas la date de modification. Des commandes déjà livrées restent alors affichées « à livrer ».

Aucune erreur ne s'affiche, et la direction travaille avec des chiffres faux.

## Objectif

Je voulais 0 % de perte entre les ERP et les données d'analyse, avec moins de 10 minutes de retard.

## Architecture

<img src="docs/captures/architecture.png" width="600" alt="Schéma du pipeline. Le lecteur CDC en Python tourne en continu, en dehors d'Airflow. Il lit le journal des changements des 3 ERP PostgreSQL (France, Allemagne, États-Unis) et écrit chaque changement dans la couche brute. Toutes les 5 minutes, Airflow lance trois étapes. L'unification produit la couche unifiée, avec des formats et une devise communs, et garde les changements rejetés avec leur raison. Le contrôle qualité vérifie ensuite les données. S'il est bon, la publication produit la couche analytique, avec ses faits et ses dimensions. S'il est mauvais, la publication est bloquée et une alerte est écrite dans un fichier. Les trois couches sont envoyées à la main vers S3 et Athena.">

Le lecteur CDC tourne en permanence. Toutes les 5 minutes, Airflow lance PySpark pour unifier les données, les contrôler, puis les publier.

J'ai choisi de lire le journal de PostgreSQL au lieu des tables, parce qu'il contient tous les changements, y compris les suppressions. En contrepartie, si personne ne le lit, il grossit sur le disque de l'ERP. Je l'ai donc limité à 1 Go, et au-delà le lecteur refait une copie complète.

J'ai aussi choisi de tout recalculer à chaque passage, parce que c'est simple et que relancer donne le même résultat. Ce serait trop lourd avec de gros volumes.

Pour le SQL dans le cloud, j'ai pris Athena plutôt que Redshift, parce qu'il interroge directement les fichiers, sans serveur, et qu'il est dans l'offre gratuite d'AWS. Il est moins adapté quand beaucoup de personnes l'utilisent en même temps.

## Fiabilité

Le lecteur écrit chaque changement sur le disque avant de le confirmer à PostgreSQL. S'il s'arrête entre les deux, il peut recevoir un changement deux fois, mais il n'en perd pas. Les doublons sont retirés ensuite. Ce comportement a été testé avec deux coupures.

Les changements inutilisables, par exemple avec une devise inconnue, vont dans une table de rejets avec la raison. S'il y en a trop, la publication est bloquée et la direction garde les derniers chiffres valides. Ce blocage a été testé en cassant la devise de 300 commandes.

GitHub Actions lance 116 tests à chaque push.

Voici dix passages du pipeline dans Airflow. Le passage en rouge est une panne volontaire, avec le lecteur CDC arrêté. La première tâche a échoué, donc rien n'a été publié, et le passage suivant a fonctionné normalement.

![Grille Airflow avec neuf passages réussis et un échec volontaire](docs/captures/airflow-grille.png)

## Résultats

| Mesure | Extraction quotidienne | CDC |
|---|---|---|
| Lignes fausses dans la copie | 5,83 % | 0 % |
| Erreur sur les ventes | +1 624 743,91 € (+2,95 %) | 0 € |

En fonctionnement normal, le retard ne dépasse pas **7 min 36 s**, donc l'objectif de 10 minutes est atteint. Après une panne de 5 minutes du lecteur, les changements en attente sont publiés en 5 min 03 s, mais le retard monte à 12 min 46 s et dépasse l'objectif.

Les deux méthodes du tableau ont été comparées au même moment et sur les mêmes opérations, après 10 jours simulés. Le vrai total des ventes était alors de 55,08 M€. Le retard et la reprise viennent d'un autre essai, sur un PC portable sur batterie.

Ces chiffres dépendent des réglages du générateur de données (10 % de suppressions, 5 % de mises à jour en masse). Ils montrent comment la perte arrive, pas le taux d'une vraie entreprise.

### Dans AWS

Les trois couches (brute, unifiée, analytique) ont été envoyées dans S3, soit 413 fichiers et 16 Mo, en 1 min 55 s.

![Les dossiers raw, unified et analytics dans S3](docs/captures/s3-trois-couches.png)

Athena donne les mêmes réponses que Spark, sur 24 636 lignes de commande. Voici les ventes par pays.

![Requête SQL des ventes par pays dans l'éditeur Athena](docs/captures/athena-requete.png)

![Résultat de la requête avec trois pays, 896 ms et 279,62 Ko lus](docs/captures/athena-resultat.png)

Ces ventes montrent l'état des ERP au moment de l'envoi. Elles ne se comparent pas avec l'erreur de 1,62 M€, mesurée plus tôt, sur un autre état des ERP.

Le stockage est privé, et un accès sans connexion est refusé.

![Blocage de tous les accès publics activé sur le bucket S3](docs/captures/s3-bucket-prive.png)

Le projet a coûté 0 €. Tout tourne en local, sauf S3 et Athena, utilisés avec les crédits du plan gratuit d'AWS. Chaque requête Athena est limitée à 10 Mo lus, et le programme refuse d'agir si le compte n'est plus en plan gratuit.

## Limites

- Les données sont synthétiques et les volumes petits, avec environ 8 200 commandes.
- Les trois ERP sont simulés avec PostgreSQL. Un vrai ERP a beaucoup plus de tables et de règles.
- Le lecteur CDC est un programme Python fait pour ce projet, pour comprendre le mécanisme. En production, j'utiliserais un outil comme Debezium ou Qlik Replicate.
- Spark et Airflow tournent sur un seul PC.
- Le taux de change est fixe et fictif (1 EUR = 1,08 USD).
- L'envoi vers AWS se fait à la main. Le retard mesuré concerne donc le résultat local, pas Athena.
- Une seule panne a été chronométrée.

## Améliorations

- Ne recalculer que les commandes modifiées.
- Utiliser le taux de change du jour de chaque commande.
- Envoyer vers S3 depuis Airflow, avec un rôle AWS limité à ce stockage et à ces tables.
- Envoyer les alertes par e-mail ou par messagerie, au lieu de les écrire dans un fichier.

## Lancer le projet

Il faut Docker et Python 3.12. Copier `.env.example` vers `.env` et y choisir les deux mots de passe, puis :

```
pip install -r requirements-dev.txt
docker compose up -d --build --wait               # les trois ERP
python -m generator load                          # les remplir
python -m cdc setup                               # créer le compte du lecteur CDC
docker compose --profile pipeline up -d --build   # lecteur CDC et Airflow
python -m generator run                           # simuler l'activité, Ctrl+C pour arrêter
```

Ouvrir ensuite http://localhost:8080 et activer `disjonova_pipeline`. Les fois suivantes, les deux dernières commandes suffisent.

Toutes les commandes et les mesures complètes sont dans [docs/details.md](docs/details.md).

## Technologies

Python, SQL, PostgreSQL (réplication logique, wal2json), PySpark, Airflow, Docker, S3, Athena, GitHub Actions.
