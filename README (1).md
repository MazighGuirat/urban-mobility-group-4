# Urban Mobility Intelligence — Analyse des flux de taxis jaunes de New York

**Master 2 ISIL — Module Big Data avec PySpark — Groupe 4**
Dépôt : `urban-mobility-group-4` · Notebook : `notebooks/Urban_Mobility_Group4.ipynb`

> Tous les chiffres de ce rapport proviennent des sorties du notebook exécuté (Spark 4.0.4, Kaggle). Ce qui n'est pas dans le notebook est laissé en `[À COMPLÉTER]`.

## Équipe

| Membre | Nom | Identifiant étudiant | GitHub | Tâches (d'après les `# Auteur` du notebook) |
|---|---|---|---|---|
| A | Guirat Mazigh | [À COMPLÉTER] | MazighGuirat | Section 0, Tasks 1–3 |
| B | Mekid Aissa | [À COMPLÉTER] | [À COMPLÉTER] | Tasks 4–6 |
| C | Halouane Hicham | [À COMPLÉTER] | [À COMPLÉTER] | Tasks 7–9 |

Groupe de trois : Halouane Hicham prend en charge les Tasks 7, 8 et 9. Responsable de groupe : [À COMPLÉTER].

## Scénario

Nous sommes l'équipe Data d'un opérateur de mobilité urbaine. **Question centrale :** quelles zones génèrent les principaux flux de déplacements, et comment la demande, la durée et les revenus varient-ils selon le temps et l'espace ?

## 1. Résumé exécutif

Nous avons analysé 9 554 778 courses de taxi jaune de New York (janvier à mars 2024). Les règles de qualité en excluent 467 383 (4,89 %), il reste 9 087 395 courses. Les flux sont très concentrés dans Manhattan, qui représente 90,5 % des départs et 76,7 % du revenu. Les couples dominants sont des trajets courts entre Upper East Side South et North (63 480 et 56 261 courses). Les zones les plus fréquentées sont aussi celles qui rapportent le plus au total (corrélation de rangs de 0,994), mais les aéroports se distinguent : JFK rapporte 80,37 $ par course et LaGuardia 65,92 $, contre 20 à 27 $ pour les zones centrales. En semaine, les heures de pointe (29,0 % des courses pour 20,8 % des heures de la semaine) sont plus lentes (vitesse médiane 8,9 mph contre 9,6 mph) et plus courtes (3,02 miles contre 3,40). Un Broadcast Join avec le référentiel des zones est environ 3,5 fois plus rapide qu'un Sort-Merge Join sur notre machine (1,02 s contre 3,58 s en moyenne).

## 2. Description des données

| Élément | Valeur |
|---|---|
| Source / URL | NYC TLC Trip Record Data — https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page |
| Date de téléchargement | 2026-12-21 (date affichée par le notebook) |
| Période couverte | Janvier à mars 2024 (91 jours) |
| Fichiers utilisés | `yellow_tripdata_2024-01.parquet` (50,0 Mo), `yellow_tripdata_2024-02.parquet` (50,3 Mo), `yellow_tripdata_2024-03.parquet` (60,1 Mo), `taxi_zone_lookup.csv` |
| Format source | Parquet (trajets) et CSV (référentiel de 265 zones) |
| Taille totale sur disque | 160,4 Mo |
| Lignes avant nettoyage | 9 554 778 |
| Lignes après nettoyage | 9 087 395 |
| Colonnes | 14 après sélection (13 colonnes utiles + `source_file`) ; 19 dans le Parquet nettoyé (ajout de `duration_min`, `pickup_date`, `pickup_hour`, `dow`, `pickup_month`) ; 25 après enrichissement par les zones |
| Principales colonnes | `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_distance`, `passenger_count`, `payment_type`, `fare_amount`, `tip_amount`, `total_amount` |

Les données brutes ne sont pas dans le dépôt (`.gitignore` : `data/`, `*.parquet`).

**Environnement.** Kaggle : 4 CPU, 34 Go de RAM, Spark 4.0.4, Python 3.13.18, `local[*]`, mémoire du driver 12 Go, `spark.sql.shuffle.partitions = 16`. Version de Java : [À COMPLÉTER]. Le sujet recommandait PySpark 3.5 ; nous avons travaillé avec Spark 4.0.4 (mode ANSI actif, d'où l'usage d'une division protégée pour la vitesse).

## 3. Task 1 — Qualité des données

| Contrôle | Résultat |
|---|---|
| Lignes avant nettoyage | 9 554 778 |
| Lignes après nettoyage | 9 087 395 (exclues : 467 383, soit 4,89 %) |
| Doublons détectés | 1, selon la clé (`VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `total_amount`) |
| Valeurs nulles principales | `passenger_count` et `RatecodeID` : 751 962 lignes chacune (7,87 %), les mêmes lignes |
| Valeurs incohérentes | voir tableau ci-dessous |
| Règles de nettoyage | voir tableau des règles |

**Nulls.** Les 751 962 nulls touchent les mêmes lignes pour les deux colonnes. Ils concernent 8,96 % des courses du fournisseur 1, 7,51 % de celles du fournisseur 2 et 100 % des 720 courses du fournisseur 6. Ces colonnes ne servent pas à nos indicateurs principaux : ces lignes sont conservées.

**Incohérences détectées dans les données brutes (les pourcentages se chevauchent) :**

| Incohérence | Nombre | % du brut |
|---|---:|---:|
| Arrivée avant ou égale au départ | 2 801 | 0,029 |
| Distance ≤ 0 | 215 764 | 2,258 |
| Tarif ≤ 0 | 139 596 | 1,461 |
| Montant total > 500 $ | 161 | 0,002 |
| Passagers = 0 | 105 931 | 1,109 |
| Départ avant la période | 19 | 0,000 |
| Zone de départ hors 1–263 | 36 760 | 0,385 |
| Zone d'arrivée hors 1–263 | 84 879 | 0,888 |

Valeurs extrêmes : distance maximale 312 722,3 miles, montant minimal −1 000 $, montant maximal 9 792 $ (99e centile du montant total : 103,34 $).

**Règles de nettoyage et impact** (chaque règle est un drapeau ; seule l'union donne la part réellement exclue) :

| Règle | Condition conservée | Violations | % du brut |
|---|---|---:|---:|
| `r_dates` | départ dans la période et arrivée après départ | 2 822 | 0,03 |
| `r_duree` | durée de 1 à 180 min | 115 627 | 1,21 |
| `r_distance` | distance de 0,1 à 100 miles | 246 913 | 2,58 |
| `r_tarif` | `fare_amount` > 0 et `total_amount` de 0,01 à 500 $ | 139 757 | 1,46 |
| `r_zones` | zones de départ et d'arrivée entre 1 et 263 | 95 875 | 1,00 |
| `r_vitesse` | vitesse ≤ 100 mph | 5 886 | 0,06 |
| **Union** | | **467 382** | **4,89** |

Après l'union, un doublon supplémentaire est supprimé : 467 382 + 1 = 467 383 lignes exclues. Les zones 264 et 265 (inconnues) sont exclues par `r_zones`. Parmi les courses à tarif ≤ 0, le type de paiement 4 (litige) domine (70 624), puis 2 (28 247), 0 (21 509), 3 (18 697) et 1 (519).

**Ce qui est perdu.** Des courses réelles à compteur défectueux ou à très courte distance peuvent être exclues. Les seuils (1–180 min, 0,1–100 miles, 500 $, 100 mph) sont des choix d'analyse : [À COMPLÉTER : justification de chaque seuil par le groupe]. La version préparée est écrite en Parquet (`data/processed/yellow_clean`).

## 4. Task 2 — Filtrage et exploration

Six filtres métier sur les 9 087 395 courses nettoyées :

| Filtre | Courses | % |
|---|---:|---:|
| F1 Courses de nuit (0h–5h) de plus de 10 miles | 54 655 | 0,60 |
| F2 Semaine du 5 au 11 février et durée > 60 min | 6 973 | 0,08 |
| F3 Carte et pourboire > 50 % du tarif | 96 264 | 1,06 |
| F4 Même zone de départ et d'arrivée et durée > 30 min | 3 655 | 0,04 |
| F5 Week-end et au moins 5 passagers | 44 986 | 0,50 |
| F6 Espèces et montant total > 100 $ | 4 930 | 0,05 |

**Valeurs atypiques (règle de Tukey, Q3 + 1,5 × IQR).**

| Variable | Q1 | Q3 | Borne | Atypiques | 99,9e centile |
|---|---:|---:|---:|---:|---:|
| `trip_distance` | 1,05 | 3,22 | 6,47 | 1 139 927 (12,54 %) | 80,00 |
| `total_amount` | 15,70 | 28,93 | 48,77 | 958 120 (10,54 %) | 486,45 |
| `duration_min` | 7,53 | 19,37 | 37,12 | 524 397 (5,77 %) | 179,72 |

La règle de Tukey signale 12,5 % des distances et 10,5 % des montants. Sur des distributions très asymétriques, elle est trop agressive : la majorité de ces courses sont légitimes (longs trajets, aéroports). Nous utilisons donc aussi le 99,9e centile.

**Cas extrêmes** (extrait des 20 plus longues distances ; le notebook affiche aussi les 20 montants les plus élevés) :

| Départ | Zone départ → arrivée | Distance (mi) | Durée (min) | Montant ($) | Lecture |
|---|---|---:|---:|---:|---|
| 2024-01-03 16:17 | 230 → 186 | 80,0 | 136,9 | 318,25 | suspect : deux zones voisines de Midtown pour 80 miles |
| 2024-03-28 17:19 | 138 → 48 | 79,47 | 83,2 | 148,49 | à vérifier : aéroport LaGuardia vers Manhattan, mais 79 miles en 83 min |
| 2024-01-14 07:58 | 132 → 132 | 77,99 | 150,8 | 486,45 | plausible ou boucle depuis JFK : montant cohérent avec la distance |
| 2024-01-11 02:51 | 246 → 167 | 64,1 | 93,6 | 27,77 | probablement aberrant : montant trop faible pour 64 miles |
| 2024-01-30 15:01 | 132 → 41 | 67,61 | 147,6 | 420,09 | plausible : montant cohérent avec la distance et la durée |

Un cas extrême n'est pas forcément une erreur : une longue course depuis un aéroport est plausible quand distance, durée et montant sont cohérents entre eux. Une distance très longue pour un montant dérisoire, ou entre deux zones voisines, est suspecte. [À COMPLÉTER : le groupe confirme ce classement après relecture des 20 lignes.]

## 5. Task 3 — Agrégations

Seuil minimal d'interprétation : 100 courses par groupe.

**Par type de paiement** (« longs trajets » = distance > 10 miles, en % des courses du groupe) :

| Type | Courses | % | Dist. moy. (mi) | Dist. méd. | Durée moy. (min) | Montant méd. ($) | Revenu (M$) | Longs trajets (%) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 Carte | 7 114 917 | 78,29 | 3,25 | 1,72 | 15,5 | 21,00 | 199,43 | 7,63 |
| 2 Espèces | 1 248 459 | 13,74 | 3,21 | 1,60 | 15,2 | 17,10 | 29,29 | 8,07 |
| 0 Non spécifié (à confirmer dans le dictionnaire TLC) | 625 243 | 6,88 | 3,31 | 2,40 | 16,4 | 21,59 | 15,49 | 3,51 |
| 4 Litige | 68 643 | 0,76 | 3,55 | 1,58 | 14,9 | 17,10 | 1,72 | 10,06 |
| 3 Sans frais | 30 133 | 0,33 | 2,99 | 1,32 | 13,9 | 15,80 | 0,68 | 7,75 |

**Par mois :**

| Mois | Courses | Dist. moy. | Durée moy. | Montant méd. | Revenu (M$) | Courses par jour |
|---|---:|---:|---:|---:|---:|---:|
| 2024-01 | 2 829 566 | 3,24 | 14,9 | 20,16 | 76,27 | 91 276 |
| 2024-02 | 2 863 810 | 3,18 | 15,3 | 20,35 | 77,02 | 98 752 |
| 2024-03 | 3 394 019 | 3,32 | 16,1 | 20,64 | 93,31 | 109 484 |

Février compte 29 jours : on compare donc les volumes par jour.

**Tranche horaire × type de jour** (extrait) : la nuit en semaine a la distance moyenne la plus élevée (4,63 miles) et la plus forte part de longs trajets (13,59 %), contre 3,02 miles et 3,91 % la nuit en week-end. Le tableau complet (mois × type de jour et tranche × type de jour) figure dans le notebook.

**Indicateur conditionnel avec numérateur et dénominateur.** Taux de pourboire des courses payées par carte = somme des pourboires par carte ÷ somme des tarifs des courses par carte (les pourboires en espèces ne sont pas enregistrés) :

| Mois | Numérateur : pourboires carte ($) | Dénominateur : tarifs carte ($) | Taux |
|---|---:|---:|---:|
| 2024-01 | 9 338 333 | 40 987 861 | 22,78 % |
| 2024-02 | 9 415 719 | 41 415 153 | 22,73 % |
| 2024-03 | 10 790 116 | 47 864 161 | 22,54 % |

**Zones de départ (≥ 100 courses).** Revenu par course le plus élevé : zone 132 JFK 80,37 $, zone 93 Flushing Meadows-Corona Park 73,27 $, zone 10 Baisley Park 69,84 $, zone 138 LaGuardia 65,92 $. Le plus faible : zone 237 Upper East Side South 20,13 $, zone 141 20,48 $, zone 236 Upper East Side North 20,64 $. Les plus fréquentées : Midtown Center (439 114), Upper East Side South (427 499), Upper East Side North (404 617), JFK (386 828).

**Interprétation.** La carte pèse 78,3 % des courses et 80,9 % du revenu total (199,43 M$ sur environ 246,6 M$). Médiane et moyenne s'écartent (distance 1,72 contre 3,25 miles pour la carte) : la distribution est très asymétrique, quelques longues courses tirent la moyenne. Mars est le mois le plus chargé (109 484 courses par jour contre 91 276 en janvier). Le taux de pourboire par carte est stable, autour de 22,5 à 22,8 %. Le montant médian est plus bas le week-end (19,20 $ à 20,02 $) qu'en semaine (20,50 $ à 21,00 $).

## 6. Task 4 — Jointures

**Clés.** `PULocationID` et `DOLocationID` (trajets) correspondent à `LocationID` (référentiel : `Borough`, `Zone`, `service_zone`). La relation est plusieurs-à-un : 265 zones dans le référentiel, aucun `LocationID` en double.

| Jointure | Type | Lignes en entrée | Lignes en sortie | Non appariées |
|---|---|---:|---:|---:|
| trajets × zones de départ | inner (broadcast) | 9 087 395 | 9 087 395 | 0 |
| trajets × zones de départ | left (broadcast) | 9 087 395 | 9 087 395 | 0 |
| … × zones d'arrivée | left (broadcast) | 9 087 395 | 9 087 395 | 0 |
| trajets sans zone de départ | left_anti | 9 087 395 | 0 | — |
| trajets sans zone d'arrivée | left_anti | 9 087 395 | 0 | — |
| zones utilisées au départ | left_semi | 265 | 258 | — |
| zones jamais utilisées au départ | left_anti | 265 | 7 | — |

Contrôle : **aucune multiplication de lignes** (sortie = entrée). Aucun trajet nettoyé n'est sans zone, car les zones inconnues 264 et 265 ont été exclues au nettoyage. Les 7 zones jamais utilisées au départ ont pour ID 5, 99, 103, 104, 110, 264 et 265 [À COMPLÉTER : noms de ces zones dans le référentiel avant de les citer]. La base enrichie compte 9 087 395 lignes et 25 colonnes.

**Stratégie.** Un Broadcast Join est pertinent ici : le référentiel est minuscule (265 lignes) face à 9 millions de trajets, et la grande table n'est pas mélangée (voir Task 8). Il serait déconseillé pour deux grandes tables, car chaque exécuteur devrait recevoir une copie de la table diffusée.

## 7. Task 5 — Spark SQL

Vue temporaire `trips` (base enrichie). Quatre requêtes ; le code complet est dans le notebook.

**Q1 — Les 10 couples origine-destination les plus fréquents** (`GROUP BY`, `ORDER BY`)

| Départ | Arrivée | Courses | Distance moy. (mi) |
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

**Q2 — Volume contre revenu par zone de départ** (`GROUP BY`, `HAVING COUNT(*) >= 100`, `RANK() OVER`). Extrait :

| Zone | Courses | Revenu par course ($) | Rang volume | Rang revenu |
|---|---:|---:|---:|---:|
| Midtown Center | 439 114 | 24,24 | 1 | 3 |
| Upper East Side South | 427 499 | 20,13 | 2 | 4 |
| Upper East Side North | 404 617 | 20,64 | 3 | 6 |
| JFK Airport | 386 828 | 80,37 | 4 | 1 |
| LaGuardia Airport | 272 981 | 65,92 | 9 | 2 |

**Q3 — CTE et sous-requête : zones dont le revenu par course dépasse la moyenne générale.** La CTE `zone_stats` calcule courses et revenu par zone (≥ 100 courses) ; la sous-requête `(SELECT AVG(total_amount) FROM trips)` donne la moyenne. Résultat : JFK 80,37 $, Flushing Meadows-Corona Park 73,27 $ (1 298 courses), Baisley Park 69,84 $, Randalls Island 69,63 $ (275 courses), LaGuardia 65,92 $, etc.

**Q4 — Pourboire moyen par arrondissement et type de paiement** (`HAVING COUNT(*) >= 100`). Pour la carte : Queens 10,97 $, Manhattan 3,56 $, Brooklyn 1,65 $, Bronx 0,22 $. Pour les espèces, le pourboire vaut 0,00 $ partout.

**SQL contre DataFrame (Q1).** Les deux versions donnent **0 ligne différente** sur 35 533 couples (`exceptAll` dans les deux sens). Temps moyen sur 3 exécutions : SQL 2,12 s (écart-type 0,05), DataFrame 2,11 s (écart-type 0,08). Les plans physiques sont équivalents : Spark compile les deux de la même façon.

**Interprétation.** Les couples dominants sont des trajets courts (autour de 1 mile) à l'intérieur ou entre l'Upper East Side, Midtown et l'Upper West Side. Q2 montre que fréquentation et revenu par course ne vont pas de pair : JFK est 4e en volume mais 1er en revenu. Le pourboire de 0 $ en espèces reflète une limite des données (les pourboires en espèces ne sont pas enregistrés). Le pourboire moyen par carte élevé dans le Queens (10,97 $) est descriptif ; il coïncide avec la présence de JFK et LaGuardia dans cet arrondissement, sans que nous puissions l'établir comme cause.

## 8. Task 6 — Visualisations

Figures exportées dans `output/figures/`. La granularité est le jour pour la tendance, l'heure pour le profil semaine contre week-end, le mois pour la comparaison globale (les mois sont ramenés à une moyenne par jour).

**Figure 1 — Courses par jour (91 jours) et moyenne mobile sur 7 jours**
![Courses par jour](output/figures/temporel_journalier.png)

**Figure 2 — Profil horaire des prises en charge : semaine contre week-end**
![Profil horaire](output/figures/profil_horaire_semaine_weekend.png)

**Figure 3 — Courses par jour, par mois**
![Volume mensuel](output/figures/volume_mensuel.png)

**Figure 4 — Revenu total par arrondissement de départ**
![Revenu par arrondissement](output/figures/revenu_par_arrondissement.png)

| Arrondissement | Courses | Revenu (M$) | Part du revenu | Part des courses |
|---|---:|---:|---:|---:|
| Manhattan | 8 221 669 | 189,15 | 76,70 % | 90,47 % |
| Queens | 758 826 | 53,94 | 21,87 % | 8,35 % |
| Brooklyn | 85 859 | 2,78 | 1,13 % | 0,94 % |
| Bronx | 20 847 | 0,73 | 0,30 % | 0,23 % |
| Staten Island | 142 | 0,007 | 0,00 % | 0,00 % |
| EWR | 52 | 0,005 | 0,00 % | 0,00 % |

**Interprétation.** La série quotidienne a un rythme hebdomadaire net, que la moyenne mobile sur 7 jours lisse : elle monte de janvier à mars (91 276, 98 752 puis 109 484 courses par jour en moyenne). En semaine, la demande atteint son minimum vers 3h (333 courses par heure en moyenne) et son maximum à 18h (7 647). Le week-end, le profil est décalé : 5 484 courses par heure en moyenne à minuit contre 1 665 en semaine, et la montée du matin est plus tardive. Manhattan concentre 90,5 % des courses et 76,7 % du revenu ; le Queens a une part de revenu (21,9 %) bien supérieure à sa part de courses (8,4 %), ce qui reflète le revenu élevé par course des aéroports. [À COMPLÉTER : le groupe reformule en ses propres mots, 5 à 8 lignes.]

## 9. Task 7 — Window Functions

| Analyse | Fonction(s) | Partition / ordre / cadre | Résultat principal |
|---|---|---|---|
| Classement par groupe | `dense_rank` | partition par zone de départ, ordre par nombre de courses décroissant | Pour Midtown Center, Upper East Side North et Upper East Side South, le top 3 des destinations est dominé par l'Upper East Side et Midtown Center (ex. Upper East Side South → Upper East Side North : 63 480) |
| Variation entre périodes | `lag` | pas de partition, ordre par heure (0 à 23), ligne précédente | Plus fortes hausses : +126,8 % à 6h et +103,9 % à 7h ; plus fortes baisses : −34,5 % à 2h, −33,1 % à 1h, −31,8 % à 3h et −31,0 % à 4h ; −23,7 % à 23h |
| Moyenne mobile et cumul | `avg` et `sum` avec `rowsBetween` | ordre par jour (91 lignes, une par jour) ; 7 dernières lignes pour la moyenne ; depuis le début pour le cumul | Moyenne mobile 7 jours, par ex. 92 487 courses le 14 janvier ; le cumul du revenu atteint environ 246,6 M$ sur le trimestre (76,27 + 77,02 + 93,31 M$ d'après la Task 6) |

Les comptes horaires du `lag` agrègent les 91 jours : le pic est à 18h (659 297 courses) et le creux à 4h (51 654).

**Fenêtre contre `groupBy`.** Un `groupBy` réduit chaque groupe à une seule ligne. Une fonction de fenêtre garde toutes les lignes et calcule, pour chacune, une valeur sur un cadre défini par la partition (`partitionBy`), l'ordre (`orderBy`) et le cadre de lignes (`rowsBetween`). La fenêtre est donc adaptée aux classements par groupe, aux comparaisons avec la période précédente et aux indicateurs glissants. La fenêtre de 7 lignes de la moyenne mobile couvre bien 7 jours, car la série a une ligne par jour calendaire (91 jours).

## 10. Task 8 — Performance

**Protocole.** Opération représentative : une agrégation origine-destination (nombre de courses par couple de zones) et une agrégation par heure et zone pour le cache. Une exécution de chauffe puis **trois exécutions chronométrées** par configuration, sur une action Spark (écriture ou `count`). Machine : 4 CPU, 34 Go de RAM, Spark 4.0.4, Python 3.13.18, driver 12 Go. Pour chaque paire, la colonne `signature` (nombre de lignes, somme de contrôle) est identique : les deux configurations donnent le même résultat.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) | Écart-type |
|---|---:|---:|---:|---:|---:|
| `local[1]`, Parquet nettoyé | 1,14 | 1,16 | 1,33 | 1,21 | 0,11 |
| `local[*]`, Parquet nettoyé | 0,85 | 0,69 | 0,67 | 0,74 | 0,10 |
| Janvier, source CSV | 4,38 | 4,98 | 4,81 | 4,72 | 0,31 |
| Janvier, Parquet | 0,85 | 0,53 | 0,38 | 0,59 | 0,24 |
| Sans cache | 1,47 | 1,22 | 1,22 | 1,30 | 0,14 |
| Avec cache | 1,78 | 1,94 | 1,93 | 1,88 | 0,09 |
| Partitionnement A (`pickup_date`) | 0,81 | 0,81 | 0,81 | 0,81 | 0,00 |
| Partitionnement B (`pickup_month`) | 0,32 | 0,24 | 0,28 | 0,28 | 0,04 |
| `shuffle.partitions` = 4 | 0,87 | 0,69 | 0,73 | 0,76 | 0,10 |
| `shuffle.partitions` = 16 | 0,75 | 0,96 | 0,70 | 0,80 | 0,13 |
| `shuffle.partitions` = 200 | 0,76 | 0,75 | 0,81 | 0,77 | 0,03 |
| Jointure classique (Sort-Merge) | 3,52 | 3,91 | 3,31 | 3,58 | 0,31 |
| Jointure Broadcast | 1,09 | 0,94 | 1,03 | 1,02 | 0,08 |

Le notebook a été exécuté deux fois ; ce tableau reprend la **dernière exécution**, celle dont les sorties sont dans le notebook. Le fichier `perf_results.csv` contient les deux exécutions à la suite (26 lignes).

**Comparaisons :**

| Comparaison | Résultat |
|---|---|
| `local[1]` contre `local[*]` | 1,21 s contre 0,74 s, soit environ 1,6 fois plus rapide (3 partitions de lecture contre 4) ; gain inférieur au nombre de cœurs (4) |
| CSV contre Parquet (janvier) | 4,72 s contre 0,59 s, environ 8 fois plus rapide ; 460,8 Mo contre 74,6 Mo sur disque |
| Sans cache contre avec cache | 1,30 s contre 1,88 s : pas de gain ; lors de la première exécution du notebook, 1,26 s contre 1,17 s, soit un écart dans le bruit |
| Partitionnement par jour contre par mois | 0,81 s (364 fichiers, 251,6 Mo) contre 0,28 s (12 fichiers, 239,5 Mo), environ 2,9 fois plus rapide pour le mois |
| Partitions de shuffle (4, 16, 200) | 0,76 s, 0,80 s, 0,77 s : écarts inférieurs à la dispersion |
| Sort-Merge contre Broadcast | 3,58 s contre 1,02 s, environ 3,5 fois plus rapide (71,5 % de temps en moins) |

**Plans d'exécution** (`output/explain_smj.txt` et `output/explain_broadcast.txt`). Le plan Sort-Merge contient, pour chaque côté, un `Exchange hashpartitioning(PULocationID, 16)` puis un `Sort`, avant `SortMergeJoin Inner` : la grande table de trajets est mélangée sur le réseau (shuffle) et triée. Le plan Broadcast remplace tout cela par un `BroadcastExchange` du seul référentiel (265 lignes) et un `BroadcastHashJoin Inner BuildRight` : la table de trajets n'est ni mélangée ni triée. C'est l'explication de l'écart de temps. Pour le partitionnement par jour, le plan montre `PartitionFilters` sur `pickup_date` (élagage des partitions) : le filtrage fonctionne, mais 364 petits fichiers coûtent plus cher à ouvrir que 12 fichiers mensuels.

**Captures Spark UI.** Sur Kaggle, l'interface (port 4040) n'est pas accessible depuis le navigateur. Captures dans `output/screenshots/` : [À COMPLÉTER : captures à réaliser en local, ou mentionner leur absence à l'oral].

**Conclusion de performance.** Les gains les plus nets, bien au-delà de la dispersion entre exécutions, sont Parquet contre CSV (environ 8 fois), Broadcast contre Sort-Merge (environ 3,5 fois) et le partitionnement mensuel contre journalier (environ 2,9 fois). Le gain de `local[*]` (environ 1,6 fois) est réel mais limité. Le cache n'apporte rien dans cette expérience : le calcul mesuré dure environ une seconde et la mise en cache a un coût, qui ne se rentabilise que si le résultat est réutilisé plusieurs fois. Les nombres de partitions de shuffle donnent des temps indiscernables. **Limites :** une seule machine partagée (Kaggle), charges d'environ une seconde donc bruit relatif important, trois exécutions seulement, ordre des tests non randomisé, pas de captures Spark UI. Ces résultats ne permettent pas de conclure qu'une configuration est toujours meilleure.

## 11. Task 9 — Mobility Flow Analysis

**Méthode.** Matrice origine-destination agrégée (nombre de courses par couple de zones). Heures de pointe = jours ouvrés (lundi à vendredi), 7h–9h59 et 16h–19h59, soit 35 heures sur 168 (20,8 % de la semaine) ; tout le reste est « creux ». C'est un choix d'analyse, pas une définition officielle. Les courses d'une zone vers elle-même (diagonale) sont comptées à part.

**Corridors dominants.** 354 357 courses vont d'une zone vers elle-même (3,90 %). Entre zones différentes, les 15 premiers corridors représentent 430 633 courses (4,74 %) : le flux est très dispersé (35 533 couples observés). Les corridors dominants sont Upper East Side South ↔ Upper East Side North (63 480 et 56 261), puis Midtown Center → Upper East Side South (30 667).

![Matrice OD](output/figures/matrice_od.png)

La carte de chaleur ne montre que les flux entre les 15 zones les plus actives, soit une partie seulement de l'ensemble des flux. La zone la plus chaude est Upper East Side South → Upper East Side North.

**Pointe contre creux.**

| Période | Courses | Durée moy. (min) | Distance moy. (mi) | Vitesse médiane (mph) | Montant moy. ($) |
|---|---:|---:|---:|---:|---:|
| Tous jours : creux | 6 448 345 | 15,3 | 3,34 | 9,9 | 27,00 |
| Tous jours : pointe | 2 639 050 | 15,9 | 3,02 | 8,9 | 27,48 |
| Jours ouvrés : creux | 3 881 827 | 15,9 | 3,40 | 9,6 | 27,58 |
| Jours ouvrés : pointe | 2 639 050 | 15,9 | 3,02 | 8,9 | 27,48 |

La comparaison « tous jours » mélange nuits et week-ends dans le creux ; la comparaison **sur les jours ouvrés** est la plus propre. La pointe regroupe 29,0 % des courses pour 20,8 % des heures de la semaine. Chaque jour de la semaine apparaît exactement 13 fois sur 91 jours : les effectifs sont comparables. En pointe, la durée moyenne est identique (15,9 min), mais les courses sont plus courtes (3,02 contre 3,40 miles) et plus lentes (8,9 contre 9,6 mph de vitesse médiane) : la congestion ralentit sans allonger la durée moyenne, car les trajets sont plus courts.

**Corridors en pointe.** En pointe, le top est Upper East Side South → North (20 910), puis North → South (19 744), puis Midtown Center → Upper East Side South (11 254). Les corridors les plus sur-représentés en pointe (≥ 4 543 courses, part de pointe de l'ensemble = 29,0 %) vont de l'Upper East Side vers Midtown : Yorkville East → Midtown East (47,8 %), Lenox Hill East → Midtown Center (46,9 %), Upper East Side North → Midtown Center (46,6 %). Ils correspondent à des déplacements domicile-travail. Les moins représentés sont des trajets de loisirs au sud de Manhattan : Lower East Side → East Village (10,4 %), West Village → Clinton East (11,1 %).

**Fréquentation contre revenu.** La corrélation de Spearman entre rang de volume et rang de revenu est de **0,994** (221 zones de départ avec au moins 100 courses) : les zones les plus fréquentées sont globalement celles qui génèrent le plus de revenu total. Les exceptions sont des zones à fort revenu par course malgré un faible volume : Randalls Island (275 courses, 69,63 $), Flushing Meadows-Corona Park (1 298 courses, 73,27 $), Springfield Gardens South (1 082 courses, 65,63 $, distance médiane 14,17 miles). Les aéroports ont un volume élevé et un revenu par course très supérieur (JFK 80,37 $, LaGuardia 65,92 $). La corrélation entre distance médiane et revenu par course entre zones est de 0,916 : c'est une association entre zones, pas une causalité.

**Réponses aux questions métier :**

| Question | Réponse |
|---|---|
| Quels couples de zones concentrent les trajets ? | Upper East Side South ↔ North (63 480 et 56 261) ; entre zones différentes, les 15 premiers couples ne font que 4,74 % des courses |
| Zones fréquentées = zones rentables ? | Globalement oui (Spearman 0,994) ; les aéroports rapportent 3 à 4 fois plus par course (80,37 $ et 65,92 $ contre 20 à 27 $) |
| Durées et distances en pointe et en creux ? | Jours ouvrés : durée 15,9 min dans les deux cas, distance 3,02 contre 3,40 miles, vitesse médiane 8,9 contre 9,6 mph |
| Proportion de courses exclues ? | 4,89 % (467 383 sur 9 554 778) |
| Effet du Broadcast Join ? | 1,02 s contre 3,58 s, environ 3,5 fois plus rapide ; plus de shuffle de la grande table |

## 12. Limites et menaces à la validité

- **Représentativité.** Seuls les taxis jaunes sont observés (pas les VTC ni les autres modes) ; les courses enregistrées ne sont pas tous les déplacements urbains. Trois mois ne séparent pas saisonnalité et tendance : la hausse de janvier à mars peut être saisonnière.
- **Qualité et seuils.** Les seuils de nettoyage (1–180 min, 0,1–100 miles, montant jusqu'à 500 $, vitesse jusqu'à 100 mph) sont des choix : des courses réelles ont pu être exclues, et des montants élevés pour de courtes distances peuvent subsister dans les données nettoyées.
- **Valeurs manquantes.** `passenger_count` et `RatecodeID` sont nuls pour 7,87 % des courses (tous les enregistrements du fournisseur 6) ; ces lignes sont conservées car ces colonnes ne servent pas à nos indicateurs.
- **Définitions.** La pointe est un choix d'analyse. Les zones sont des surfaces, pas des itinéraires : une course d'une zone vers elle-même n'est pas un déplacement entre deux lieux. Le type de paiement 0 est à confirmer dans le dictionnaire TLC.
- **Revenus.** `total_amount` inclut taxes, suppléments et pourboires par carte, mais pas les pourboires en espèces (enregistrés à 0 $).
- **Causalité.** Aucune conclusion causale entre distance et revenu (corrélation de 0,916 entre zones) ni entre heure et vitesse. La règle de Tukey est trop large pour des distributions asymétriques.
- **Performance.** Une seule machine partagée, charges d'environ une seconde, trois exécutions, effet d'ordre, pas de captures Spark UI. Spark 4.0.4 au lieu de la version 3.5 recommandée.
- **Ce que les données ne permettent pas de conclure.** Les raisons des déplacements, les itinéraires réels, la demande non satisfaite et la concurrence des autres modes.

[À COMPLÉTER : le groupe relit et reformule cette section.]

## 13. Contributions individuelles

| Membre | Tâches | Commits | Pull Requests | Contribution précise |
|---|---|---:|---:|---|
| Guirat Mazigh | Section 0, 1–3 | [À COMPLÉTER] | [À COMPLÉTER] | Environnement Spark, chargement et nettoyage, filtres, agrégations |
| Mekid Aissa | 4–6 | [À COMPLÉTER] | [À COMPLÉTER] | Jointures, Spark SQL, visualisations |
| Halouane Hicham | 7–9 | [À COMPLÉTER] | [À COMPLÉTER] | Fenêtres, expérimentation de performance, analyse des flux |

Les nombres de commits et de Pull Requests doivent être relevés dans l'historique GitHub.

## 14. Conclusion générale

Les flux de taxis jaunes se concentrent à Manhattan (90,5 % des courses, 76,7 % du revenu), autour de trajets courts entre l'Upper East Side, Midtown et l'Upper West Side ; la demande monte de janvier à mars et suit un profil horaire différent en semaine (pic à 18h) et le week-end (activité nocturne élevée). Les trois résultats les plus importants sont : (1) les zones les plus fréquentées sont aussi les plus rentables au total (Spearman 0,994), mais les aéroports rapportent 3 à 4 fois plus par course ; (2) en semaine, la pointe (29,0 % des courses) est plus lente (8,9 contre 9,6 mph) et plus courte (3,02 contre 3,40 miles) que le creux ; (3) sur le plan technique, Parquet (environ 8 fois plus rapide que le CSV) et Broadcast Join (environ 3,5 fois plus rapide que Sort-Merge) donnent les gains les plus nets. Piste d'amélioration : étendre la période à six ou douze mois pour séparer saisonnalité et tendance, et ajouter les données des VTC pour mieux décrire la mobilité réelle.

## 15. Reproductibilité

```text
urban-mobility-group-4/
├── README.md
├── notebooks/Urban_Mobility_Group4.ipynb
├── src/
├── output/
│   ├── figures/            # temporel_journalier, profil_horaire_semaine_weekend, volume_mensuel,
│   │                       # revenu_par_arrondissement, matrice_od
│   ├── explain_smj.txt
│   ├── explain_broadcast.txt
│   ├── perf_results.csv
│   └── screenshots/        # Spark UI : [À COMPLÉTER]
├── data/                   # local uniquement, ignoré par Git
└── .gitignore
```

Exécution : importer le notebook dans Kaggle, ajouter les fichiers Parquet et `taxi_zone_lookup.csv` en entrée (ou activer Internet), puis « Run All ». La Task 8 est la plus longue. Les cellules de chaque section reconstruisent leurs données depuis le Parquet nettoyé, ce qui permet de reprendre après un redémarrage de la session.

## 16. Checklist avant remise

- [x] Le notebook s'exécute de haut en bas (60 cellules, aucune erreur).
- [x] Les neuf tâches sont traitées.
- [x] Les résultats du rapport correspondent au notebook.
- [x] Les graphiques sont dans `output/figures/`.
- [ ] Captures Spark UI dans `output/screenshots/`.
- [x] Les données brutes ne sont pas dans Git.
- [ ] Commits et Pull Requests de chaque membre visibles dans l'historique.
- [ ] Enseignant ajouté comme collaborateur.
- [ ] Chaque membre sait expliquer le pipeline.
