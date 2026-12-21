# Urban Mobility Intelligence — Analyse des flux de taxis

**Projet Big Data avec PySpark | Master 2 ISIL | Groupe 4**

**Membres :** Guirat Mazigh, Mekid Aissa, Halouane Hicham

## 1. Présentation du projet

Ce projet analyse les trajets des **Yellow Taxis de New York** à partir des données officielles de la NYC Taxi and Limousine Commission (TLC).

L'objectif est de comprendre :
- les flux de déplacements entre les zones de New York ;
- les périodes de forte et de faible demande ;
- la répartition des revenus selon les zones et les modes de paiement ;
- la qualité des données ;
- les possibilités d'amélioration des performances avec Apache Spark.

### Périmètre et environnement

| Élément | Description |
|---|---|
| Période étudiée | Janvier à mars 2024 |
| Source | [NYC TLC — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) |
| Données brutes | 9 554 778 trajets |
| Données après nettoyage | 9 087 396 trajets |
| Lignes exclues | 4,89 % |
| Technologies | Python, PySpark 4.0.4, Spark SQL |
| Environnement d'exécution | Kaggle Notebooks, mode local |

## 2. Structure du dépôt

```text
urban-mobility-intelligence/
├── README.md
├── Rapport_Urban_Mobility_Groupe4.pdf
├── notebooks/
│   └── urban-mobility-group4.ipynb
├── src/
│   └── interpretations_tasks.py
└── output/
    ├── explain_smj.txt
    ├── explain_broadcast.txt
    ├── logs/
    │   └── perf_results.csv
    └── figures/
        ├── volume_mensuel.png
        ├── temporel_journalier.png
        ├── revenu_par_arrondissement.png
        ├── profil_horaire_semaine_weekend.png
        └── matrice_od.png
```

Les données brutes ne sont pas incluses dans le dépôt. Les fichiers de données doivent être téléchargés séparément depuis le site de la TLC ou ajoutés comme Dataset Kaggle.

## 3. Tâches réalisées

Le notebook contient neuf tâches principales :

1. **Chargement, exploration et qualité des données** : lecture des fichiers Parquet, inspection des colonnes, analyse des valeurs manquantes et nettoyage.
2. **Filtrage et exploration avancés** : étude de sous-ensembles de trajets et examen des valeurs extrêmes.
3. **Agrégations multidimensionnelles** : analyse des trajets, distances et revenus selon plusieurs dimensions.
4. **Jointures avec le référentiel des zones** : enrichissement des trajets avec les noms et les informations géographiques des zones.
5. **Spark SQL** : requêtes analytiques et comparaison avec l'API DataFrame.
6. **Analyse temporelle et visualisations** : évolution des volumes, profils horaires et représentations graphiques.
7. **Fonctions de fenêtre** : classements, comparaisons avec la période précédente et calculs cumulés ou mobiles.
8. **Expérimentation des performances** : comparaison du parallélisme, du cache, du partitionnement et des stratégies de jointure.
9. **Analyse des flux de mobilité** : matrice origine-destination, principaux corridors et comparaison des heures de pointe et des heures creuses.

## 4. Résultats principaux

- **Qualité des données :** 9 087 396 trajets sont conservés après nettoyage, soit 4,89 % de lignes exclues.
- **Flux de mobilité :** les flux les plus fréquents relient principalement des zones voisines de Manhattan, notamment les secteurs de l'Upper East Side.
- **Aéroports :** JFK occupe la quatrième place en nombre de trajets, mais la première en revenu total.
- **Demande temporelle :** l'activité varie selon le jour de la semaine et l'heure ; le volume horaire le plus élevé est observé à 18 h.
- **Performance Spark :** la jointure Broadcast du petit référentiel des zones est environ 3,2 fois plus rapide que la jointure sort-merge dans les mesures du projet (1,22 s contre 3,88 s en moyenne).

Ces résultats décrivent les trajets Yellow Taxi observés pendant le premier trimestre 2024. Ils ne doivent pas être généralisés automatiquement à tous les moyens de transport ou à toutes les périodes de l'année.

## 5. Exécution du projet

### Prérequis

- Python compatible avec l'environnement PySpark utilisé ;
- PySpark 4.0.4 ;
- Jupyter Notebook ou Kaggle Notebooks ;
- les trois fichiers Parquet mensuels et le référentiel des zones.

### Télécharger les données

Télécharger depuis la [page officielle TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) les fichiers suivants :

- `yellow_tripdata_2024-01.parquet`
- `yellow_tripdata_2024-02.parquet`
- `yellow_tripdata_2024-03.parquet`
- `taxi_zone_lookup.csv`

### Lancer le notebook

1. Ouvrir `notebooks/urban-mobility-group4.ipynb` dans Kaggle ou dans un environnement Jupyter.
2. Dans Kaggle, activer Internet pour permettre au notebook de télécharger les données, ou ajouter les quatre fichiers comme Dataset.
3. Si les fichiers sont ajoutés manuellement, vérifier et adapter les chemins d'accès dans le notebook.
4. Exécuter les cellules dans l'ordre, du début à la fin.

La tâche 8 redémarre Spark pour comparer plusieurs configurations ; son exécution peut donc prendre plus de temps.

### Afficher les interprétations des tâches

Le fichier `src/interpretations_tasks.py` contient les interprétations rédigées des neuf tâches, ainsi que les limites et la conclusion générale.

Depuis la racine du projet, exécuter :

```bash
python src/interpretations_tasks.py
```

Pour afficher uniquement une tâche, par exemple la tâche 9 :

```bash
python src/interpretations_tasks.py --task 9
```

## 6. Fichiers de sortie

- `output/figures/` : graphiques produits par l'analyse.
- `output/logs/perf_results.csv` : résultats des mesures de performance (Task 8).
- `output/explain_smj.txt` : plan physique de la jointure sort-merge.
- `output/explain_broadcast.txt` : plan physique de la jointure Broadcast.

Les fichiers de sortie sont produits par l'exécution du notebook. Leur présence dépend des cellules exécutées et de la configuration utilisée.

## 7. Limites de l'étude

L'étude porte uniquement sur les Yellow Taxis et sur trois mois de données. Les résultats dépendent des règles de nettoyage, des valeurs manquantes et des définitions retenues pour les périodes de pointe. Les pourboires en espèces ne sont pas observés de manière fiable dans les données. Enfin, les zones de départ et d'arrivée représentent des secteurs géographiques et non les itinéraires exacts empruntés.

Les mesures de performance ont été effectuées dans un environnement Kaggle partagé et sur un nombre limité d'exécutions. Les écarts de faible amplitude doivent être interprétés avec prudence.

## 8. Conclusion

Ce projet met en pratique les principaux mécanismes de traitement distribué avec PySpark : chargement de données volumineuses, nettoyage, agrégations, jointures, Spark SQL, fonctions de fenêtre, analyse temporelle et expérimentation des performances.

L'analyse révèle une forte concentration des flux dans Manhattan, un rôle important des aéroports dans les revenus et des variations marquées de la demande selon l'heure et le jour. L'expérimentation montre également l'intérêt de la jointure Broadcast lorsque le référentiel joint est de petite taille.

---

**Projet réalisé dans le cadre du Master 2 ISIL — Groupe 4.**
