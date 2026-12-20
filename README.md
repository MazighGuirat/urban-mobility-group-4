# Urban Mobility Intelligence — Analyse des flux de taxis

Projet Big Data avec PySpark | Master 2 ISIL | Groupe 4

**Membres :** Guirat Mazigh, Mekid Aissa, Halouane Hicham

## Sujet

Analyse des trajets Yellow Taxi de New York (NYC Taxi and Limousine Commission, Trip Record Data) pour comprendre les flux entre zones, les périodes de forte demande, les revenus et la qualité des données.

- Période : janvier à mars 2024
- Source : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Volume traité : 9 554 778 trajets avant nettoyage, 9 087 396 après nettoyage (4,89 % exclus)
- Outils : Python, PySpark 4.0.4 (mode local), Spark SQL, exécution sur Kaggle Notebooks

## Contenu du dépôt

```
.
├── README.md
├── Rapport_Urban_Mobility_Groupe4.pdf   # rapport complet
├── notebooks/
│   └── Urban_Mobility_Group4.ipynb      # notebook exécuté (9 tâches)
├── output/
│   ├── figures/                         # graphiques du rapport
│   ├── perf_results.csv                 # mesures de performance (Task 8)
│   ├── explain_smj.txt                  # plan physique, jointure sort-merge
│   └── explain_broadcast.txt            # plan physique, jointure Broadcast
└── .gitignore                           # exclut les données brutes
```

## Tâches traitées

1. Chargement, exploration et qualité des données
2. Filtrage et exploration avancés
3. Agrégations multidimensionnelles
4. Jointures avec le référentiel des zones
5. Spark SQL
6. Analyse temporelle et visualisations
7. Fonctions de fenêtre
8. Expérimentation des performances (parallélisme, cache, partitionnement, jointure Broadcast)
9. Analyse des flux de mobilité (matrice origine-destination, corridors, pointe et heures creuses)

## Exécution

1. Télécharger les fichiers `yellow_tripdata_2024-01.parquet`, `yellow_tripdata_2024-02.parquet`, `yellow_tripdata_2024-03.parquet` et `taxi_zone_lookup.csv` depuis la page de la TLC.
2. Ouvrir le notebook dans Kaggle. Soit activer Internet (le notebook télécharge les fichiers), soit ajouter les quatre fichiers comme Dataset Kaggle et lire les chemins sous `/kaggle/input`.
3. Exécuter les cellules de haut en bas. La Task 8 redémarre Spark plusieurs fois et prend du temps.

## Données

Les données brutes ne sont pas versionnées dans ce dépôt (dossier `data/` exclu par `.gitignore`).

## Principaux résultats

- 4,89 % des trajets sont exclus par les règles de qualité (distance, tarif, durée, zones, vitesse, dates).
- Les flux les plus fréquents relient des zones voisines de Manhattan (Upper East Side en tête) ; JFK Airport est 4e par le nombre de trajets mais 1er par le revenu.
- Une jointure Broadcast avec le référentiel des zones est environ 3,2 fois plus rapide qu'une jointure sort-merge (1,22 s contre 3,88 s en moyenne sur trois exécutions).

Le détail, les limites et la discussion figurent dans le rapport PDF.
