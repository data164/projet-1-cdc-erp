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
