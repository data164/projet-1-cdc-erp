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
