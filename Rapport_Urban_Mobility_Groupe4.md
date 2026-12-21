# Urban Mobility Intelligence

## Analyse des flux de taxis de New York

**Projet Big Data avec PySpark — Master 2 ISIL — Groupe 4**

Guirat Mazigh · Mekid Aissa · Halouane Hicham

Données : NYC Taxi and Limousine Commission, janvier à mars 2024

---

## Sommaire

1. Résumé exécutif
2. Description des données
3. Task 1 — Qualité des données
4. Task 2 — Filtrage et exploration
5. Task 3 — Agrégations
6. Task 4 — Jointures
7. Task 5 — Spark SQL
8. Task 6 — Visualisations
9. Task 7 — Window Functions
10. Task 8 — Performance
11. Task 9 — Analyse spécialisée : Mobility Flow Analysis
12. Limites et menaces à la validité
13. Contributions individuelles
14. Conclusion générale

---

## 1. Résumé exécutif

Ce rapport analyse 9 554 778 trajets Yellow Taxi de New York (janvier à mars 2024, données NYC TLC) avec PySpark 4.0.4 ; 9 087 396 trajets (95,11 %) subsistent après application des règles de qualité. La demande est concentrée dans Manhattan : les dix flux origine-destination les plus fréquents (4,03 % des trajets) relient des zones voisines de l'Upper East Side, de l'Upper West Side et de Midtown, sur environ un mile. Les aéroports se distinguent par le revenu : JFK Airport est 4e par le nombre de trajets mais 1er par le revenu (12,61 % du revenu pour 4,26 % des trajets), car ses trajets sont longs (médiane 17,5 miles) et coûteux (80,37 $ par trajet). À l'échelle de toutes les zones, les classements par volume et par revenu sont presque identiques (Spearman 0,996). En semaine, les trajets de pointe ont la même durée moyenne que ceux des heures creuses (15,9 min) mais sont 11,2 % plus courts et plus lents (vitesse médiane 8,9 contre 9,6 mph). Une jointure Broadcast avec le référentiel des zones réduit le temps d'exécution de 3,88 s à 1,22 s (3,2 fois plus rapide). Les résultats décrivent uniquement les Yellow Taxis sur trois mois.

## 2. Description des données

| Élément | Valeur |
|---|---|
| Source / URL | NYC Taxi and Limousine Commission — Trip Record Data (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) |
| Date de téléchargement | 20 décembre 2026 (fichiers téléchargés puis chargés dans le notebook via un Dataset Kaggle) |
| Période couverte | Janvier à mars 2024 (3 mois consécutifs, 91 jours, 13 semaines complètes) |
| Fichiers utilisés | `yellow_tripdata_2024-01.parquet`, `yellow_tripdata_2024-02.parquet`, `yellow_tripdata_2024-03.parquet`, `taxi_zone_lookup.csv` |
| Format source | Parquet (trajets), CSV (référentiel des zones, 265 lignes) |
| Taille totale sur disque | 160,4 Mo (50,0 + 50,3 + 60,1 Mo pour les trois fichiers Parquet ; le CSV est de quelques Ko) |
| Nombre de lignes avant nettoyage | 9 554 778 |
| Nombre de lignes après nettoyage | 9 087 396 |
| Principales colonnes | `VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`, `trip_distance`, `RatecodeID`, `PULocationID`, `DOLocationID`, `payment_type`, `fare_amount`, `tip_amount`, `tolls_amount`, `total_amount` |

Treize des colonnes sources ont été retenues, celles nécessaires aux analyses demandées. Les frais annexes (par exemple surcharge de congestion, frais d'aéroport) n'ont pas été conservés. Les colonnes `passenger_count`, `RatecodeID` et `payment_type` sont de type `bigint` dans les trois fichiers ; l'harmonisation du schéma (conversion en `int`, `double` et `timestamp`) uniformise donc les types et protège contre des écarts entre mois, sans corriger d'incohérence observée.

## 3. Task 1 — Qualité des données

| Contrôle | Résultat |
|---|---|
| Lignes avant nettoyage | 9 554 778 |
| Lignes après nettoyage | 9 087 396 (467 382 exclues, soit 4,89 %) |
| Doublons détectés | 1 doublon exact |
| Valeurs nulles principales | `passenger_count` et `RatecodeID` : 751 962 chacune (7,87 %), sur les mêmes lignes |
| Valeurs incohérentes détectées | 215 764 distances ≤ 0 ; 139 596 tarifs ≤ 0 ; 2 801 arrivées ≤ départ ; 161 montants totaux > 500 $ ; 36 760 zones de départ et 84 879 zones d'arrivée hors de 1 à 263 |
| Règles de nettoyage appliquées | Voir le tableau ci-dessous |

**Valeurs nulles.** Les deux colonnes concernées sont nulles sur exactement les mêmes trajets. Le taux est proche entre les deux principaux fournisseurs (VendorID 1 : 8,96 % de 2 334 226 trajets ; VendorID 2 : 7,51 % de 7 219 832 trajets), tandis que les 720 trajets du VendorID 6 sont tous nuls. Ces lignes sont conservées, car aucune règle de nettoyage n'utilise ces colonnes ; toute analyse sur le nombre de passagers exclut ces lignes. Des valeurs `passenger_count = 0` existent également.

**Montants non positifs.** Parmi les 139 596 tarifs ≤ 0, 50,6 % sont des litiges (`payment_type` 4) et 13,4 % des trajets sans frais (3) ; 20,2 % sont payés en espèces (2), 15,4 % ont le type 0 et 0,4 % sont payés par carte (1). Ces lignes correspondent pour l'essentiel à des remboursements ou ajustements, non à de la demande réelle.

**Règles et impact.** Chaque règle a été mesurée séparément ; un trajet peut en enfreindre plusieurs, donc la somme des violations (606 700) dépasse le nombre de lignes exclues (467 382, union des règles).

| Règle | Violations | % du brut |
|---|---:|---:|
| Distance entre 0,1 et 100 miles | 246 913 | 2,58 |
| Tarif > 0 et total entre 0,01 et 500 $ | 139 757 | 1,46 |
| Durée entre 1 et 180 min | 115 627 | 1,21 |
| Zones de départ et d'arrivée entre 1 et 263 | 95 875 | 1,00 |
| Vitesse ≤ 100 mph | 5 706 | 0,06 |
| Dates dans le trimestre et arrivée après départ | 2 822 | 0,03 |
| **Lignes exclues (union)** | **467 382** | **4,89** |

**Choix et informations perdues.** Les seuils sont des choix analytiques. Les trajets de distance nulle (215 764) sont probablement des courses annulées ou des erreurs de compteur, mais certains peuvent être de vrais trajets au compteur défaillant. Les zones 264 et 265 (« Unknown » et « N/A » dans le référentiel) sont exclues, ce qui sous-estime légèrement l'activité. La règle sur les dates retire environ 21 trajets dont le départ est hors du trimestre, en plus des arrivées ≤ départ. Après nettoyage, quelques montants implausibles subsistent (voir Task 2 et section 12).

## 4. Task 2 — Filtrage et exploration

Dénominateur : 9 087 396 trajets nettoyés.

| Filtre | Trajets | % |
|---|---:|---:|
| Trajets de nuit (0 h à 5 h) | 709 137 | 7,80 |
| Distance > 30 miles | 2 201 | 0,02 |
| Durée > 90 min | 12 910 | 0,14 |
| Pourboire > 50 % du tarif | 97 564 | 1,07 |
| Même zone de départ et d'arrivée | 354 357 | 3,90 |
| Passagers ≥ 5 | 159 820 | 1,76 |

Le pourcentage des passagers ≥ 5 inclut au dénominateur les trajets dont `passenger_count` est nul. Les pourboires ne sont enregistrés de façon fiable que pour les paiements par carte : le ratio décrit surtout ces trajets, et les trajets très courts gonflent le ratio.

### Cas extrêmes

| Cas | Observation | Interprétation |
|---|---|---|
| 80,0 mi, 137 min, 318,25 $ (Times Sq/Theatre District → Penn Station/Madison Sq West) | Deux zones voisines de Manhattan | Aberrant : 80 miles n'est pas un trajet direct plausible entre ces zones |
| 77,99 mi, 151 min, 486,45 $ (JFK Airport → JFK Airport) | Départ et arrivée dans la même zone | Aller-retour depuis l'aéroport possible, mais inhabituel |
| 64,1 mi, 94 min, 27,77 $ (zone 246 → zone 167) | Montant très faible pour la distance | Aberrant : tarif incohérent avec la distance |
| 0,84 mi, 5,0 min, 451,00 $ | Montant très élevé pour un trajet court | Aberrant : erreur de saisie ou frais particuliers probable |
| 4,21 mi, 20,6 min, 453,55 $ | Même profil | Aberrant |
| 0,10 mi, 1,28 min, 351,00 $ | Distance minimale autorisée, montant élevé | Aberrant |

Les plus longues distances sont en général cohérentes avec leurs montants (plusieurs centaines de dollars pour 60 à 80 miles) et partent souvent de la zone JFK. Les montants les plus élevés incluent en revanche des trajets courts facturés plus de 400 $ : le plafond de 500 $ est permissif.

**Contrôle des montants implausibles restants.** Un ratio brut montant/distance > 50 $/mile signale 34 507 trajets (0,38 %), mais il est dominé par le tarif de base des très courts trajets. Avec une distance minimale, le résultat devient négligeable :

| Contrôle | Trajets | % |
|---|---:|---:|
| Distance ≥ 1 mile et montant > 50 $/mile | 1 063 | 0,012 |
| Distance < 0,5 mile et montant > 100 $ | 284 | 0,003 |

Ces trajets sont conservés ; leur effet est négligeable et les indicateurs de revenu s'appuient sur des médianes.

## 5. Task 3 — Agrégations

Dénominateurs : 9 087 396 trajets et 246,6 M$ de revenu (`total_amount`). Seuil minimal : 100 trajets par zone pour interpréter une moyenne ou une médiane (non limitant pour les dix premières zones, toutes au-dessus de 270 000 trajets).

### Par type de paiement

| Type de paiement | Trajets | % trajets | Distance médiane (mi) | Montant médian ($) | Revenu (M$) | % revenu |
|---|---:|---:|---:|---:|---:|---:|
| 1 (carte) | 7 114 918 | 78,3 | 1,72 | 21,00 | 199,4 | 80,9 |
| 2 (espèces) | 1 248 459 | 13,7 | 1,60 | 17,10 | 29,3 | 11,9 |
| 0 (non spécifié ; à confirmer avec le dictionnaire TLC) | 625 243 | 6,9 | 2,40 | 21,59 | 15,5 | 6,3 |
| 4 (litige) | 68 643 | 0,8 | 1,58 | 17,10 | 1,7 | 0,7 |
| 3 (sans frais) | 30 133 | 0,3 | 1,32 | 15,80 | 0,7 | 0,3 |

### Par mois

| Mois | Trajets | Trajets par jour | Distance médiane (mi) | Durée moyenne (min) | Revenu (M$) | Revenu par trajet ($) |
|---|---:|---:|---:|---:|---:|---:|
| 2024-01 | 2 829 566 | 91 276 | 1,70 | 14,9 | 76,3 | 26,96 |
| 2024-02 | 2 863 811 | 98 752 | 1,72 | 15,3 | 77,0 | 26,90 |
| 2024-03 | 3 394 019 | 109 485 | 1,80 | 16,1 | 93,3 | 27,49 |

### Dix premières zones de départ par revenu

| Zone | Rang volume | Rang revenu | Trajets | Revenu (M$) | % revenu | Revenu par trajet ($) | Distance médiane (mi) |
|---|---:|---:|---:|---:|---:|---:|---:|
| JFK Airport | 4 | 1 | 386 828 | 31,09 | 12,61 | 80,37 | 17,50 |
| LaGuardia Airport | 9 | 2 | 272 981 | 18,00 | 7,30 | 65,92 | 9,47 |
| Midtown Center | 1 | 3 | 439 114 | 10,64 | 4,32 | 24,24 | 1,56 |
| Upper East Side South | 2 | 4 | 427 499 | 8,61 | 3,49 | 20,13 | 1,26 |
| Times Sq/Theatre District | 6 | 5 | 316 663 | 8,58 | 3,48 | 27,10 | 1,63 |
| Upper East Side North | 3 | 6 | 404 617 | 8,35 | 3,39 | 20,64 | 1,44 |
| Midtown East | 5 | 7 | 325 888 | 7,71 | 3,13 | 23,65 | 1,54 |
| Penn Station/Madison Sq West | 7 | 8 | 309 005 | 7,54 | 3,06 | 24,41 | 1,55 |
| Lincoln Square East | 8 | 9 | 306 285 | 6,59 | 2,67 | 21,51 | 1,62 |
| Midtown North | 11 | 10 | 267 101 | 6,38 | 2,59 | 23,88 | non calculée |

**Interprétation.** Le paiement par carte représente 78,3 % des trajets et 80,9 % du revenu. Les trajets en espèces paraissent moins chers (médiane 17,10 $ contre 21,00 $), mais les pourboires en espèces ne sont pas enregistrés : le revenu en espèces est sous-estimé et on ne peut pas conclure qu'ils sont moins chers. La distance moyenne (3,25 mi) vaut environ le double de la médiane (1,72 mi) : la distribution est très asymétrique, ce qui justifie l'usage des médianes. Le volume mensuel augmente de janvier à mars (+20 % par jour, 91 276 à 109 485 trajets), avec un revenu par trajet presque constant (environ 27 $) : la hausse du revenu vient du volume. Trois mois ne permettent pas de distinguer un effet saisonnier d'une tendance de fond. Les zones les plus fréquentées sont Midtown Center (439 114 trajets), Upper East Side South (427 499) et Upper East Side North (404 617). JFK Airport est 4e par le volume mais 1re par le revenu, avec 12,61 % du revenu pour 4,26 % des trajets, et LaGuardia Airport 9e puis 2e : leurs trajets sont longs et leur revenu par trajet (80,37 $ et 65,92 $) vaut trois à quatre fois celui des zones de Manhattan (environ 20 à 27 $). Les dix premières zones par revenu produisent 46,04 % du revenu ; les dix premières par volume concentrent 38,09 % des trajets.

## 6. Task 4 — Jointures

| Jointure | Type | Lignes en entrée | Lignes en sortie | Non-appariées |
|---|---|---:|---:|---:|
| Trajets ⨝ zones (départ, `PULocationID`) | left, broadcast | 9 087 396 | 9 087 396 | 0 |
| … ⨝ zones (arrivée, `DOLocationID`) | left, broadcast | 9 087 396 | 9 087 396 | 0 |

**Clés et cardinalités.** Les clés sont `PULocationID` et `DOLocationID` (entiers) contre `LocationID` du référentiel (265 lignes). La jointure est de type plusieurs-à-un : le référentiel ne contient aucun doublon de `LocationID` (0 doublon), donc le nombre de lignes est préservé (9 087 396 en entrée comme en sortie). Le référentiel est joint deux fois, avec des colonnes renommées (préfixes `PU_` et `DO_`).

**Contrôles.** Aucun trajet n'est non apparié, car les règles de qualité ont déjà retiré les zones 264 et 265 (« Unknown » et « N/A »), qui n'ont pas de sens géographique ; le contrôle des zones inconnues renvoie donc 0, conséquence de la règle de nettoyage et non de la jointure. Une jointure `left` a été choisie pour que d'éventuels trajets non appariés soient conservés et comptés ; ici elle se comporte comme une jointure interne. Le référentiel est diffusé (Broadcast) car il est minuscule ; l'effet est mesuré en Task 8.

## 7. Task 5 — Spark SQL

### Requête 1 — flux origine-destination les plus fréquents

```sql
SELECT PU_Zone, DO_Zone, COUNT(*) AS nb_trajets, ROUND(AVG(trip_distance),2) AS dist_moy
FROM trips GROUP BY PU_Zone, DO_Zone ORDER BY nb_trajets DESC LIMIT 10
```

| Départ | Arrivée | Trajets | Distance moy. (mi) |
|---|---|---:|---:|
| Upper East Side South | Upper East Side North | 63 480 | 1,06 |
| Upper East Side North | Upper East Side South | 56 261 | 1,05 |
| Upper East Side North | Upper East Side North | 44 107 | 0,65 |
| Upper East Side South | Upper East Side South | 40 985 | 0,66 |
| Midtown Center | Upper East Side South | 30 667 | 1,07 |
| Lincoln Square East | Upper West Side South | 26 542 | 1,00 |
| Upper East Side South | Midtown Center | 26 373 | 1,06 |
| Upper West Side South | Lincoln Square East | 26 324 | 0,89 |
| Midtown Center | Upper East Side North | 26 149 | 1,95 |
| Upper West Side South | Upper West Side North | 25 229 | 0,84 |

Les dix flux totalisent 366 117 trajets (4,03 %). Ils sont tous internes à Manhattan, d'environ un mile, et deux sont des trajets intra-zone. Les aéroports n'y figurent pas : leurs trajets sont dispersés sur de nombreuses destinations. Pour JFK Airport, le plus gros flux (vers Times Sq/Theatre District, 18 813 trajets) ne représente que 4,86 % de ses départs, et les dix premières destinations 22,9 %. Les 6 890 trajets JFK → JFK (1,78 % des départs de JFK) ont une distance médiane de 2,54 miles et une durée moyenne de 11,6 minutes, ce qui est cohérent avec des déplacements dans l'aéroport ou à proximité plutôt qu'avec des trajets vers d'autres lieux.

### Requête 2 — volume et revenu par zone de départ (fonction de fenêtre `RANK`)

```sql
SELECT PU_Zone, COUNT(*) AS nb_trajets, ROUND(SUM(total_amount),0) AS revenu,
       ROUND(AVG(total_amount),2) AS revenu_moy,
       RANK() OVER (ORDER BY COUNT(*) DESC) AS rang_volume,
       RANK() OVER (ORDER BY SUM(total_amount) DESC) AS rang_revenu
FROM trips GROUP BY PU_Zone HAVING COUNT(*) >= 100 ORDER BY nb_trajets DESC LIMIT 15
```

| Zone | Trajets | Revenu ($) | Revenu moy. ($) | Rang volume | Rang revenu |
|---|---:|---:|---:|---:|---:|
| Midtown Center | 439 114 | 10 642 466 | 24,24 | 1 | 3 |
| Upper East Side South | 427 499 | 8 607 383 | 20,13 | 2 | 4 |
| Upper East Side North | 404 617 | 8 350 955 | 20,64 | 3 | 6 |
| JFK Airport | 386 828 | 31 089 601 | 80,37 | 4 | 1 |
| Midtown East | 325 888 | 7 708 449 | 23,65 | 5 | 7 |
| Times Sq/Theatre District | 316 663 | 8 582 372 | 27,10 | 6 | 5 |
| Penn Station/Madison Sq West | 309 005 | 7 541 279 | 24,41 | 7 | 8 |
| Lincoln Square East | 306 285 | 6 589 589 | 21,51 | 8 | 9 |
| LaGuardia Airport | 272 981 | 17 996 042 | 65,92 | 9 | 2 |
| Upper West Side South | 272 346 | 5 850 227 | 21,48 | 10 | 13 |
| Midtown North | 267 101 | 6 378 309 | 23,88 | 11 | 10 |
| Murray Hill | 262 526 | 6 133 515 | 23,36 | 12 | 11 |
| Union Sq | 249 201 | 5 505 905 | 22,09 | 13 | 14 |
| East Chelsea | 242 922 | 6 042 189 | 24,87 | 14 | 12 |
| Clinton East | 235 906 | 5 436 345 | 23,04 | 15 | 15 |

Neuf des dix zones les plus fréquentées figurent aussi parmi les dix premières par revenu ; l'ordre diffère surtout pour JFK Airport et LaGuardia Airport. L'avertissement `WindowExec: No Partition Defined` est sans conséquence : la fenêtre s'applique après l'agrégation, sur environ 260 lignes.

### Requête 3 — pourboire moyen par arrondissement et type de paiement

```sql
SELECT PU_Borough, payment_type, COUNT(*) AS nb_trajets, ROUND(AVG(tip_amount),2) AS pourboire_moy
FROM trips WHERE PU_Borough NOT IN ('Unknown','N/A') GROUP BY PU_Borough, payment_type
ORDER BY PU_Borough, nb_trajets DESC
```

Extrait (15 premières lignes de la sortie) :

| Arrondissement de départ | Type de paiement | Trajets | Pourboire moy. ($) |
|---|---:|---:|---:|
| Bronx | 1 | 13 996 | 0,22 |
| Bronx | 0 | 5 556 | 0,20 |
| Bronx | 2 | 1 172 | 0,00 |
| Brooklyn | 1 | 50 703 | 1,65 |
| Brooklyn | 0 | 28 458 | 1,17 |
| Brooklyn | 2 | 5 933 | 0,00 |
| EWR | 1 | 42 | 13,11 |
| Manhattan | 1 | 6 459 560 | 3,56 |
| Manhattan | 2 | 1 104 257 | 0,00 |

Le pourboire moyen en espèces est de 0,00 $ partout, ce qui confirme que les pourboires en espèces ne sont pas enregistrés. Pour les paiements par carte, le pourboire moyen est de 3,56 $ pour les départs de Manhattan, 1,65 $ pour Brooklyn et 0,22 $ pour le Bronx ; l'écart est descriptif, les données ne permettent pas de l'expliquer. La ligne EWR ne porte que sur 42 trajets.

### Comparaison SQL et DataFrame (requête 1)

| | SQL (`spark.sql`) | API DataFrame |
|---|---|---|
| Temps | 3,09 s | 2,93 s |
| Plan physique | identique | identique |

Les deux plans ont la même séquence : `InMemoryTableScan` de la table en cache, `HashAggregate` partiel, `Exchange hashpartitioning(PU_Zone, DO_Zone, 16)`, `HashAggregate` final, puis `TakeOrderedAndProject(limit=10)`. L'optimiseur Catalyst produit donc le même plan, et l'écart de 5 % entre les deux temps relève de la variabilité d'une seule exécution : aucune des deux API n'est plus rapide. Les mesures portent sur les données en cache (lecture Parquet et jointures exclues) et sur une seule exécution.

## 8. Task 6 — Visualisations

![Trajets par heure (barres) et durée moyenne (courbe rouge) ; trajets par jour de semaine](figures/rapport_figure_1_heures_jours.jpg)

*Trajets par heure (barres) et durée moyenne (courbe rouge) ; trajets par jour de semaine.*

![Trajets par mois](figures/rapport_figure_2_mois.jpg)

*Trajets par mois.*

### Indicateurs par heure

| Indicateur | Valeur |
|---|---|
| Heure de plus faible volume | 4 h : 51 654 trajets (0,57 %) |
| Heure de plus fort volume | 18 h : 659 298 trajets (7,26 %) ; 17 h : 624 874 |
| Durée moyenne la plus courte | 2 h : 11,84 min |
| Durée moyenne la plus longue | 15 h : 17,87 min (16 h : 17,78 min) |
| Montant moyen le plus élevé | 5 h : 36,41 $ (4 h : 31,27 $) |
| Montant moyen le plus faible | 2 h : 23,55 $ |

### Par jour de semaine

| Jour | Trajets | Montant moyen ($) |
|---|---:|---:|
| Lundi | 1 077 195 | 28,52 |
| Mardi | 1 239 110 | 27,24 |
| Mercredi | 1 364 589 | 27,32 |
| Jeudi | 1 472 113 | 27,61 |
| Vendredi | 1 367 871 | 27,18 |
| Samedi | 1 416 212 | 25,07 |
| Dimanche | 1 150 306 | 27,42 |

**Interprétation.** La demande est la plus faible à 4 h et culmine à 18 h, avec un large plateau de 10 h à 22 h. La durée moyenne culmine à 15 h, avant le pic de volume : l'heure la plus chargée n'est donc pas la plus lente. Le jeudi est le jour le plus chargé (1 472 113 trajets) et le lundi le moins chargé (1 077 195). La période couvre exactement 13 semaines (91 jours), donc chaque jour de la semaine apparaît 13 fois et les effectifs sont directement comparables.

Entre 4 h et 6 h, la distance, la durée et le montant moyens sont les plus élevés, alors que le volume est au plus bas. La part des départs dans les zones classées « Airports » passe de 3,0 % à 4 h à 10,0 % à 5 h, tandis que la distance moyenne passe de 4,82 à 6,02 miles :

| Heure | Trajets | Départs « Airports » (%) | Distance moy. (mi) |
|---:|---:|---:|---:|
| 3 | 74 869 | 2,3 | 3,35 |
| 4 | 51 654 | 3,0 | 4,82 |
| 5 | 54 133 | 10,0 | 6,02 |
| 6 | 122 770 | 9,9 | 4,78 |
| 7 | 250 372 | 6,4 | 3,54 |

Ce profil est cohérent avec des trajets d'aéroport matinaux qui relèvent les moyennes, mais la hausse de distance déjà visible à 4 h montre que ce n'est pas le seul facteur. Ce sont des observations descriptives sur trois mois, qui ne permettent pas de séparer saisonnalité et tendance.

## 9. Task 7 — Window Functions

| Analyse | Fonction(s) utilisée(s) | Résultat principal |
|---|---|---|
| Classement par groupe | `dense_rank()` sur `Window.partitionBy(PU_Zone).orderBy(nb DESC)` | Trois principales destinations par zone de départ. JFK Airport : Times Sq/Theatre District (18 813), Midtown South (10 100), Clinton East (10 076). Midtown Center : Upper East Side South (30 667), Upper East Side North (26 149), Union Sq (17 033). Upper East Side South : Upper East Side North (63 480), elle-même (40 985), Midtown Center (26 373) |
| Variation entre périodes | `lag()` sur `Window.orderBy(pickup_hour)` | Variation horaire du nombre de trajets : +126,8 % à 6 h et +103,9 % à 7 h (plus fortes hausses), −34,5 % à 2 h (plus forte baisse), −11,3 % après le pic de 18 h |
| Cumul ou moyenne mobile | `avg()` sur `rowsBetween(-6, 0)` ; `sum()` sur `rowsBetween(unboundedPreceding, 0)` | Moyenne mobile 7 jours du nombre de trajets quotidiens et revenu cumulé ; au 15 janvier, revenu cumulé d'environ 35,6 M$ et moyenne mobile d'environ 92 000 trajets par jour |

### Variation horaire (extraits)

| Heure | Trajets | Variation vs heure précédente (%) |
|---:|---:|---:|
| 4 | 51 654 | −31,0 |
| 5 | 54 133 | +4,8 |
| 6 | 122 770 | +126,8 |
| 7 | 250 372 | +103,9 |
| 8 | 353 733 | +41,3 |
| 18 | 659 298 | +5,5 |
| 19 | 584 506 | −11,3 |
| 20 | 525 162 | −10,2 |
| 22 | 473 597 | −9,7 |
| 23 | 361 175 | −23,7 |

### Série quotidienne (7 premiers jours)

| Date | Trajets | Revenu ($) | Moyenne mobile 7 j | Revenu cumulé ($) |
|---|---:|---:|---:|---:|
| 2024-01-01 | 73 978 | 2 237 403 | 73 978 | 2 237 403 |
| 2024-01-02 | 71 775 | 2 178 094 | 72 877 | 4 415 498 |
| 2024-01-03 | 78 697 | 2 263 263 | 74 817 | 6 678 761 |
| 2024-01-04 | 98 816 | 2 708 967 | 80 817 | 9 387 728 |
| 2024-01-05 | 98 731 | 2 630 061 | 84 399 | 12 017 789 |
| 2024-01-06 | 92 405 | 2 330 966 | 85 734 | 14 348 755 |
| 2024-01-07 | 64 148 | 1 805 026 | 82 650 | 16 153 781 |

**Définition des fenêtres et intérêt.** Les fonctions de fenêtre sont appliquées à des données déjà agrégées. `dense_rank` partitionné par zone de départ classe les destinations de chaque zone en une seule opération, ce qui un simple `groupBy` ne permet pas ; les égalités gardent le même rang. `lag` compare chaque heure à la précédente : la demande double entre 5 h et 7 h, puis décroît plus progressivement après 18 h. La moyenne mobile sur 7 lignes lisse le rythme hebdomadaire (jours les plus bas le dimanche et le lundi, plus hauts du jeudi au samedi) ; la série contient 91 lignes, une par jour calendaire sans trou, donc la fenêtre de 7 lignes correspond bien à 7 jours consécutifs. Les six premières valeurs de la moyenne mobile utilisent moins de sept jours. Les fenêtres des analyses horaire et quotidienne n'ont pas de `partitionBy` (avertissement Spark), sans conséquence car elles portent sur 24 et 91 lignes.

## 10. Task 8 — Performance

**Conditions de mesure.** Opération mesurée : agrégation origine-destination (comptage par zone de départ et d'arrivée), écrite dans un puits `noop` (force le calcul sans sauvegarder de résultat). Volume : 9 554 778 lignes pour les fichiers bruts, 9 087 396 pour les données nettoyées. Machine : Kaggle, 4 CPU, 31 Go de RAM. Versions : Spark 4.0.4, Python 3.13.18, Java OpenJDK 21.0.12. Paramètres : mémoire du driver 12 Go, `spark.sql.shuffle.partitions = 16` (sauf dans le dernier bloc), `local[*]` sauf indication contraire. Chaque configuration a été exécutée trois fois.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) |
|---|---:|---:|---:|---:|
| `local[1]`, Parquet source brute | 1,77 | 1,09 | 1,22 | 1,36 |
| `local[*]`, Parquet source brute | 1,10 | 0,96 | 0,69 | 0,92 |
| `local[*]`, Parquet nettoyé | 1,05 | 0,71 | 0,89 | 0,88 |
| Sans cache | 1,38 | 0,87 | 0,83 | 1,03 |
| Avec cache | 1,16 | 0,87 | 0,82 | 0,95 |
| Partitionnement A (`pickup_date`) | 1,48 | 1,02 | 0,95 | 1,15 |
| Partitionnement B (`pickup_month`) | 0,68 | 0,37 | 0,34 | 0,46 |
| `shuffle.partitions = 4` | 1,14 | 0,98 | 0,88 | 1,00 |
| `shuffle.partitions = 16` | 0,85 | 0,91 | 0,90 | 0,89 |
| `shuffle.partitions = 200` | 1,03 | 1,01 | 1,21 | 1,08 |
| Jointure classique (SortMergeJoin) | 4,32 | 3,61 | 3,70 | 3,88 |
| Jointure Broadcast | 1,47 | 1,04 | 1,14 | 1,22 |

Les lignes « source brute » et « nettoyé » comparent deux jeux Parquet (9,55 M et 9,09 M de lignes), et non un format CSV à un format Parquet.

**Parallélisme.** `local[*]` est 1,48 fois plus rapide que `local[1]` (0,92 s contre 1,36 s, −32 %), mais bien en deçà du facteur 4 théorique, vraisemblablement parce que chaque exécution dure environ une seconde et que l'entrée ne compte que trois fichiers (hypothèse non testée).

**Cache, format et partitions de shuffle.** Le cache (−8 %), le choix entre source brute et nettoyée (−4 %) et le nombre de partitions de shuffle (4, 16 ou 200 : 0,89 à 1,08 s) produisent des écarts compris dans la variabilité d'une exécution à l'autre : nous ne concluons pas qu'une configuration est plus rapide. La requête ne lit que deux à quatre colonnes d'un Parquet colonnaire, ce qui limite le gain du cache. La première exécution est presque toujours la plus lente (démarrage et lecture des fichiers) et relève les moyennes.

**Partitionnement.** Les deux dispositions stockent le même volume (205,6 Mo en 176 fichiers pour la partition par date ; 203,4 Mo en 12 fichiers pour la partition par mois). Pour une requête sur une semaine, `explain("formatted")` montre que la partition par date élague les partitions (`PartitionFilters` sur `pickup_date`, 7 répertoires lus sur 91), alors que la partition par mois ne peut que pousser le filtre vers le lecteur Parquet (`PushedFilters`) et revérifie les lignes. Pourtant, la partition par mois est plus rapide (0,46 s contre 1,15 s). Nous l'attribuons, de façon probable mais non prouvée, au coût fixe de découverte et de lecture de nombreux petits fichiers, qui dépasse l'économie de l'élagage sur un jeu d'environ 200 Mo ; l'ordre d'exécution (A avant B) est une limite supplémentaire. Sur un jeu plus volumineux, la partition par date serait vraisemblablement avantageuse.

### Jointure classique et jointure Broadcast avec le référentiel des zones

| | Classique (sort-merge) | Broadcast |
|---|---|---|
| Opérateur de jointure | `SortMergeJoin Inner` | `BroadcastHashJoin Inner BuildRight` |
| Redistribution (shuffle) des trajets | `Exchange hashpartitioning(PULocationID, 16)` | aucune |
| Redistribution des zones | `Exchange hashpartitioning(PULocationID, 16)` | aucune |
| Tri | `Sort` des deux côtés | aucun |
| Diffusion du référentiel | non | `BroadcastExchange` |
| Temps moyen (3 exécutions) | 3,88 s | 1,22 s |

La jointure Broadcast réduit le temps de 68,6 % (3,2 fois plus rapide). Les trois exécutions Broadcast (1,04 à 1,47 s) sont toutes plus rapides que les trois exécutions classiques (3,61 à 4,32 s) : l'écart n'est pas du bruit. Avec la jointure classique, les deux tables sont redistribuées selon la clé puis triées, ce qui déplace et trie environ 9 millions de trajets de 19 colonnes, et applique le même traitement inutile au référentiel de 265 lignes. Avec la jointure Broadcast, seul le petit référentiel est envoyé à chaque exécuteur et chaque partition des trajets est jointe localement par recherche dans une table de hachage, sans redistribution ni tri de la grande table. Les plans complets sont fournis dans `output/explain_smj.txt` et `output/explain_broadcast.txt`.

**Conclusion de performance.** Sur ce jeu de données de taille modeste et ces exécutions d'environ une seconde, seuls deux effets sont nets : le parallélisme (1,48 fois) et la jointure Broadcast (3,2 fois). Les autres écarts sont dans la variabilité mesurée. Limites et conditions de validité : trois exécutions par configuration, première exécution plus lente, machine Kaggle partagée, écriture `noop` qui exclut le coût de sauvegarde, jointure classique mesurée avant la jointure Broadcast, mesure portant sur une seule jointure alors que le notebook en effectue deux. L'interface Spark UI n'est pas accessible depuis le navigateur sur Kaggle : nous fournissons à la place les sorties `explain("formatted")` et le fichier `output/perf_results.csv`, et nous n'avons pas pu mesurer les volumes de données échangés en octets.

## 11. Task 9 — Analyse spécialisée : Mobility Flow Analysis

**Méthode.** Les trajets nettoyés et enrichis des zones sont agrégés par couple (zone de départ, zone d'arrivée) pour construire la matrice origine-destination (nombre de trajets, distance et durée moyennes, revenu). Les heures de pointe sont définies comme les jours ouvrés (lundi à vendredi) de 7 h à 9 h 59 et de 16 h à 19 h 59 ; tout le reste (nuits, week-ends, creux de journée) forme les heures creuses. Ce choix de seuils est une hypothèse de travail.

**Matrice origine-destination.** Les quinze plus gros flux totalisent 475 194 trajets (5,23 % des trajets), tous internes à Manhattan et d'environ un mile. Les dix premiers sont ceux de la Task 5 ; les cinq suivants sont :

| Flux | Trajets | Distance moy. (mi) | Durée moy. (min) |
|---|---:|---:|---:|
| Upper East Side South → Midtown East | 23 618 | 0,99 | 8,4 |
| Lenox Hill West → Upper East Side North | 22 768 | 1,09 | 7,6 |
| Upper East Side North → Midtown Center | 21 261 | 1,93 | 14,0 |
| Upper West Side North → Upper West Side South | 20 733 | 0,79 | 5,1 |
| Penn Station/Madison Sq West → Times Sq/Theatre District | 20 697 | 1,07 | 13,4 |

![Matrice origine-destination des 15 zones de départ les plus actives](figures/rapport_figure_3_matrice_od.jpg)

*Matrice origine-destination des 15 zones de départ les plus actives.*

Les cellules les plus claires sont les deux sens entre Upper East Side South et Upper East Side North (environ 56 000 à 63 000 trajets), puis Midtown Center ↔ Upper East Side et Lincoln Square East → Upper West Side South. Les lignes de JFK Airport et de LaGuardia Airport sont sombres : leurs trajets se répartissent sur de nombreuses destinations. La matrice ne retient que les flux entre les 15 zones de départ les plus actives et ne montre donc qu'une partie du flux total.

### Heures de pointe et heures creuses

Comparaison en semaine uniquement, pour séparer l'heure de la journée du jour de la semaine.

| Jours ouvrés | Heures creuses | Pointe | Écart |
|---|---:|---:|---|
| Trajets | 3 881 827 | 2 639 051 | |
| Durée moyenne (min) | 15,9 | 15,9 | nul |
| Distance moyenne (mi) | 3,40 | 3,02 | −0,38 (−11,2 %) |
| Vitesse médiane (mph) | 9,6 | 8,9 | −0,7 (−7,3 %) |

La pointe représente 29,0 % des trajets (2 639 051 sur 9 087 396) pour 20,8 % des heures de la semaine (35 sur 168), soit environ 5 800 trajets par heure contre 3 700 en heures creuses (1,55 fois). En semaine, les trajets de pointe ont la même durée moyenne que ceux des heures creuses mais sont 11,2 % plus courts, donc plus lents. Comparer la pointe à l'ensemble des heures creuses (nuits et week-ends compris : 6 448 345 trajets, durée 15,3 min, distance 3,34 mi, vitesse médiane 9,9 mph, montant moyen 27,00 $ contre 27,48 $ en pointe) surestimerait l'écart de durée (+0,6 min), car les trajets de week-end et de nuit sont plus courts. Les données n'identifient pas la cause de ces différences.

### Corridors en pointe et en heures creuses

Les principaux corridors sont les mêmes couples de zones dans les deux périodes, mais leur part de pointe diffère de la moyenne de 29,0 % :

| Corridor | Trajets de pointe | Trajets totaux | Part de pointe |
|---|---:|---:|---:|
| Upper East Side North → Midtown Center | 9 905 | 21 261 | 46,6 % |
| Upper East Side South → Midtown Center | 10 098 | 26 373 | 38,3 % |
| Midtown Center → Upper East Side South | 11 254 | 30 667 | 36,7 % |
| Upper East Side South → Upper East Side South | 13 020 | 40 985 | 31,8 % |

Le top 8 de pointe ne comporte que des zones de l'Upper East Side et de Midtown Center ; celui des heures creuses inclut aussi des corridors de l'Upper West Side (Lincoln Square East ↔ Upper West Side South, Upper West Side South → Upper West Side North). Ces listes contiennent des trajets intra-zone (3,90 % de tous les trajets, sur la diagonale de la matrice), qui ne décrivent pas un déplacement entre deux lieux.

### Réponses aux questions métier

1. **Quels couples de zones concentrent les trajets ?** Upper East Side South → Upper East Side North (63 480 trajets) et son sens inverse (56 261), puis les trajets internes à l'Upper East Side North et South, Midtown Center → Upper East Side South (30 667) et Lincoln Square East → Upper West Side South (26 542). Les dix premiers flux représentent 4,03 % des trajets.
2. **Les zones les plus fréquentées sont-elles celles qui génèrent le plus de revenus ?** En grande partie : neuf des dix zones les plus fréquentées figurent parmi les dix premières par revenu, et la corrélation de Spearman entre rang de volume et rang de revenu, calculée sur toutes les zones de départ, vaut 0,996. L'exception notable est celle des aéroports : JFK Airport est 4e par les trajets et 1er par le revenu (80,37 $ par trajet), LaGuardia Airport 9e et 2e (65,92 $), car leurs trajets sont plus longs. Il s'agit d'une association, non d'une relation causale.
3. **Comment durées et distances changent-elles entre pointe et heures creuses ?** En semaine, la durée moyenne est identique (15,9 min), la distance moyenne baisse de 11,2 % en pointe (3,02 contre 3,40 miles) et la vitesse médiane de 7,3 % (8,9 contre 9,6 mph).
4. **Quelle proportion de trajets est exclue par les règles de qualité ?** 467 382 trajets sur 9 554 778, soit 4,89 % (voir Task 1).
5. **Quel est l'effet d'une jointure Broadcast avec le référentiel de zones ?** Elle supprime la redistribution et le tri des 9 087 396 trajets : temps moyen de 3,88 s à 1,22 s (3,2 fois plus rapide), plan physique passant de `SortMergeJoin` avec deux `Exchange` et deux `Sort` à `BroadcastHashJoin` avec un seul `BroadcastExchange` (voir Task 8).

**Limites des données pour décrire la mobilité réelle.** Seuls les Yellow Taxis sont observés (ni VTC, ni Green Taxis, ni autres modes de transport) : les trajets enregistrés ne représentent pas l'ensemble des déplacements urbains. Les zones de départ et d'arrivée sont des zones géographiques grossières, non des itinéraires. Le revenu correspond à `total_amount`, qui inclut taxes, surcharges et pourboires par carte, mais pas les pourboires en espèces.

## 12. Limites et menaces à la validité

- **Qualité et couverture des données.** Seuls les Yellow Taxis sont couverts, sur trois mois (janvier à mars 2024) ; les résultats ne se généralisent ni aux autres modes, ni aux autres saisons. Trois mois ne permettent pas de séparer saisonnalité et tendance.
- **Valeurs manquantes et biais possibles.** 7,87 % des trajets n'ont ni nombre de passagers ni code tarifaire (taux proche entre les deux principaux fournisseurs, mais 100 % pour le fournisseur 6, soit 720 trajets). Les pourboires en espèces ne sont pas enregistrés, ce qui sous-estime le revenu de ces trajets.
- **Choix des périodes et des seuils.** Les seuils de nettoyage (1 à 180 min, 0,1 à 100 miles, 500 $, 100 mph) et la définition de la pointe (jours ouvrés, 7 h à 10 h et 16 h à 20 h) sont des choix. Les trajets de distance nulle et ceux des zones « Unknown » sont exclus alors que certains peuvent être réels. Les week-ends et jours fériés ne sont pas traités séparément ; la comparaison pointe et creux a été refaite en semaine seulement, mais les heures creuses de semaine contiennent encore les trajets d'aéroport du petit matin.
- **Limites des indicateurs.** Après nettoyage, 1 063 trajets (0,012 %) de plus d'un mile sont facturés plus de 50 $ par mile et 284 trajets (0,003 %) de moins de 0,5 mile plus de 100 $ : montants implausibles, négligeables en nombre ; les indicateurs de revenu utilisent des médianes. Les moyennes sont tirées par une distribution asymétrique. Les trajets intra-zone (3,90 %) ne sont pas des flux entre lieux. La matrice 15 × 15 ne montre qu'une partie des flux.
- **Limites de l'environnement d'exécution.** Machine Kaggle partagée (4 CPU, 31 Go), trois exécutions par configuration, première exécution plus lente, jeu de données de taille modeste et exécutions d'environ une seconde : les écarts de performance faibles sont dans le bruit. Spark UI non accessible sur Kaggle (captures d'écran remplacées par les plans `explain("formatted")`). Mesures du cache faites sur une requête qui ne lit que quelques colonnes.
- **Ce que les données ne permettent pas de conclure.** Aucune relation causale (par exemple entre distance et revenu, ou … *[la phrase est coupée à la fin de la page 12 du PDF d'origine]*

## 13. Contributions individuelles

Groupe 4 — Master 2 ISIL : Guirat Mazigh, Mekid Aissa, Halouane Hicham. Les neuf tâches sont réparties à parts égales (trois tâches par membre) ; tous les membres participent à la relecture du notebook et du rapport et sont en mesure d'expliquer l'ensemble du pipeline.

| Membre | Tâches | Contribution précise |
|---|---|---|
| Guirat Mazigh | 1–3 | Chargement et harmonisation des schémas, contrôle de la qualité et règles de nettoyage (Task 1) ; filtrages et cas extrêmes (Task 2) ; agrégations par type de paiement, mois et zone (Task 3) |
| Mekid Aissa | 4–6 | Jointures avec le référentiel des zones et contrôles de cardinalité (Task 4) ; requêtes Spark SQL et comparaison avec l'API DataFrame (Task 5) ; analyse temporelle et visualisations (Task 6) |
| Halouane Hicham | 7–9 | Fonctions de fenêtre (Task 7) ; expérimentation des performances et comparaison des jointures classique et Broadcast (Task 8) ; analyse des flux de mobilité (Task 9) |

## 14. Conclusion générale

**Réponse à la question centrale.** Les principaux flux de déplacements se concentrent dans Manhattan, entre zones voisines de l'Upper East Side, de l'Upper West Side et de Midtown, sur des trajets d'environ un mile ; les aéroports JFK et LaGuardia génèrent en revanche la plus grande part du revenu grâce à des trajets longs et coûteux. La demande est la plus faible à 4 h et culmine à 18 h ; la durée moyenne culmine à 15 h ; le revenu par trajet varie surtout avec la distance et le type de zone, peu avec le mois.

**Les trois résultats les plus importants.**

1. 4,89 % des trajets bruts (467 382 sur 9 554 778) sont exclus par les règles de qualité, surtout pour distance nulle ou hors bornes (2,58 %), tarif non positif (1,46 %) et durée hors bornes (1,21 %).
2. Le revenu est dominé par les aéroports : JFK Airport produit 12,61 % du revenu avec 4,26 % des trajets (80,37 $ par trajet), alors que partout ailleurs les classements par volume et par revenu coïncident presque (Spearman 0,996).
3. La jointure Broadcast avec le référentiel des zones est 3,2 fois plus rapide que la jointure classique (1,22 s contre 3,88 s), car elle supprime la redistribution et le tri des trajets ; c'est avec le parallélisme (1,48 fois) l'un des deux seuls effets de performance nets observés.

**Piste d'amélioration.** Étendre l'analyse à douze mois pour séparer saisonnalité et tendance, ajouter une règle de nettoyage sur le rapport montant/distance et traiter les jours fériés et week-ends séparément, puis refaire les mesures de performance sur un volume plus grand où les effets du cache, du partitionnement et du nombre de partitions seraient mesurables.
