"""
Interprétations des tâches — Projet Urban Mobility Intelligence
Master 2 ISIL | Groupe 4

Ce module rassemble les interprétations rédigées à partir des sorties du
notebook urban-mobility-group4.ipynb (Spark 4.0.4, Kaggle) et du rapport
Rapport_Urban_Mobility_Groupe4.md. Tous les chiffres proviennent du notebook
exécuté.

Utilisation :
    python interpretations_tasks.py
    python interpretations_tasks.py --task 3
"""

import argparse

INTERPRETATIONS = {
    1: {
        "titre": "Qualité des données",
        "texte": """
Le jeu initial contient 9 554 778 trajets. Après application des règles de
qualité et suppression d'un doublon, 9 087 395 trajets sont conservés :
467 383 lignes, soit 4,89 %, sont exclues (467 382 par les règles de
qualité, plus 1 doublon). Les valeurs nulles concernent passenger_count et
RatecodeID : 751 962 trajets (7,87 %) pour chacune de ces colonnes, sur les
mêmes lignes. Le taux est de 8,96 % chez le fournisseur 1 et de 7,51 % chez
le fournisseur 2 ; les 720 trajets du VendorID 6 ont tous ces deux valeurs
nulles. Le doublon a été cherché selon la clé (VendorID, heures de départ et
d'arrivée, zones de départ et d'arrivée, total_amount) : un seul est trouvé.

Les incohérences les plus fréquentes concernent les distances nulles ou
négatives (215 764, soit 2,26 % du brut) et les tarifs nuls ou négatifs
(139 596, soit 1,46 %), suivis des passagers à zéro (105 931) et des zones
hors de l'intervalle 1–263 (36 760 au départ, 84 879 à l'arrivée). Parmi les
tarifs non positifs, le type de paiement 4 (litige) domine (70 624 trajets).
Les six règles de nettoyage se chevauchent : la plus lourde est la distance
(246 913 violations, 2,58 %), puis le tarif (139 757), la durée (115 627),
les zones (95 875), la vitesse (5 886) et les dates (2 822). Seule leur union
donne la part réellement exclue. Les valeurs nulles de passagers et de code
tarifaire sont conservées, car aucune règle ne les utilise ; les analyses qui
en ont besoin doivent les traiter séparément.
""".strip(),
    },
    2: {
        "titre": "Filtrage et exploration",
        "texte": """
Les filtres sont calculés sur les 9 087 395 trajets nettoyés. Les courses de
nuit (0 h à 5 h) de plus de 10 miles sont 54 655 (0,60 %). La semaine du 5 au
11 février compte 6 973 trajets de plus de 60 minutes (0,08 %). Les courses
payées par carte avec un pourboire supérieur à 50 % du tarif sont 96 264
(1,06 %). Les trajets dont le départ et l'arrivée sont dans la même zone et
qui durent plus de 30 minutes sont 3 655 (0,04 %). Le week-end, 44 986 trajets
(0,50 %) comptent au moins cinq passagers. Enfin, 4 930 trajets payés en
espèces dépassent 100 $ (0,05 %).

La règle de Tukey signale 12,54 % des distances (borne 6,47 miles), 10,54 %
des montants (borne 48,77 $) et 5,77 % des durées (borne 37,12 minutes). Sur
des distributions aussi asymétriques, cette règle est trop agressive : une
grande partie de ces courses sont légitimes. Le 99,9e centile (80 miles,
486,45 $, 179,72 minutes) est un repère plus prudent.

Un cas extrême n'est pas automatiquement une erreur : une longue course au
départ de JFK peut être plausible si la distance, la durée et le montant sont
cohérents. Par exemple, 67,61 miles en 147,6 minutes pour 420,09 $ depuis la
zone JFK est cohérent. En revanche, 80 miles en 137 minutes entre deux zones
voisines de Midtown (zones 230 et 186) sont suspects, et 64,1 miles pour
27,77 $ (zones 246 vers 167) est incohérent avec le tarif. Le trajet JFK vers
JFK de 77,99 miles et 151 minutes pour 486,45 $ peut correspondre à un
aller-retour, mais reste inhabituel.
""".strip(),
    },
    3: {
        "titre": "Agrégations multidimensionnelles",
        "texte": """
Les agrégations portent sur 9 087 395 trajets nettoyés et environ
246,6 millions de dollars de total_amount. Le paiement par carte représente
7 114 917 trajets (78,29 %) et 199,43 M$ (80,9 % du revenu). Les espèces
représentent 13,74 % des trajets et 29,29 M$ (11,9 % du revenu). Leur montant
médian est inférieur à celui des cartes (17,10 $ contre 21,00 $), mais cela ne
permet pas de conclure que les courses en espèces sont moins chères : les
pourboires en espèces ne sont pas enregistrés. Le type de paiement 0
représente 6,88 % des trajets ; son libellé doit être vérifié dans le
dictionnaire TLC avant de lui attribuer un nom.

La distance moyenne (3,25 miles pour la carte) est nettement supérieure à la
médiane (1,72 mile) : la distribution est asymétrique, ce qui justifie
l'usage des médianes. Le volume quotidien augmente de janvier à mars, de
91 276 à 109 484 trajets par jour, tandis que le revenu par trajet reste
proche de 27 $. La nuit en semaine, les courses sont plus longues (4,63 miles
en moyenne, 13,59 % de plus de 10 miles) que la nuit en week-end (3,02 miles,
3,91 %). Le taux de pourboire des courses par carte (pourboires divisés par
tarifs des courses par carte) est stable : 22,78 %, 22,73 % puis 22,54 %.

Les zones de départ les plus fréquentées sont Midtown Center, Upper East Side
South et Upper East Side North. JFK est quatrième en volume mais premier en
revenu : il génère environ 12,6 % du revenu pour 4,26 % des trajets, avec
80,37 $ par trajet. LaGuardia est neuvième en volume et deuxième en revenu
(65,92 $ par trajet). Les aéroports se distinguent donc par des courses plus
rémunératrices. Ces résultats décrivent des associations et non des relations
de causalité.
""".strip(),
    },
    4: {
        "titre": "Jointures et enrichissement",
        "texte": """
Les trajets sont enrichis à l'aide du référentiel taxi_zone_lookup.csv
(265 zones). Les clés PULocationID et DOLocationID correspondent à
LocationID dans le référentiel. Comme LocationID est unique (0 doublon),
chaque jointure est de type plusieurs-à-un : plusieurs trajets peuvent être
associés à une même zone, mais une zone ne correspond qu'à une ligne du
référentiel. Le référentiel est joint deux fois, une fois pour la zone de
départ et une fois pour la zone d'arrivée, avec des colonnes renommées pour
éviter les ambiguïtés.

Quatre types de jointures sont réalisés. Les jointures inner et left (en
broadcast) conservent les 9 087 395 lignes en entrée et en sortie, sans ligne
non appariée. Les deux jointures left_anti (trajets sans zone de départ ou
sans zone d'arrivée) renvoient 0 ligne. Ce résultat s'explique par le
nettoyage préalable, qui a exclu les zones 264 et 265. Côté référentiel,
left_semi donne 258 zones utilisées au départ et left_anti 7 zones jamais
utilisées (identifiants 5, 99, 103, 104, 110, 264 et 265). Le contrôle
« aucune multiplication de lignes » est vrai. Le Broadcast est adapté, car le
référentiel ne contient que 265 lignes ; il serait déconseillé pour deux
grandes tables.
""".strip(),
    },
    5: {
        "titre": "Spark SQL",
        "texte": """
La première requête identifie les couples origine-destination les plus
fréquents. Les dix premiers flux totalisent 366 117 trajets (4,03 % du
total), tous dans Manhattan, avec des distances moyennes de 0,65 à 1,95 mile.
Le flux dominant va de Upper East Side South vers Upper East Side North
(63 480 trajets), suivi du sens inverse (56 261). Deux des dix flux sont des
trajets d'une zone vers elle-même.

La deuxième requête classe les zones selon le volume et le revenu au moyen de
RANK (avec HAVING, au moins 100 trajets). Neuf des dix zones les plus
fréquentes figurent aussi parmi les dix premières par revenu ; Upper West Side
South est 10e en volume mais 13e en revenu. Les aéroports se distinguent : JFK
est quatrième en volume mais premier en revenu, et LaGuardia neuvième en
volume mais deuxième en revenu. La troisième requête utilise une CTE et une
sous-requête : elle liste les zones dont le revenu par trajet dépasse la
moyenne générale, avec JFK (80,37 $) en tête, puis des zones peu fréquentées
(Flushing Meadows-Corona Park, 73,27 $ pour 1 298 trajets ; Baisley Park,
69,84 $) et LaGuardia (65,92 $). La quatrième requête montre que les
pourboires moyens en espèces sont nuls, ce qui confirme qu'ils ne sont pas
enregistrés. Pour les paiements par carte, le pourboire moyen est de 10,97 $
dans le Queens, 3,56 $ à Manhattan, 1,65 $ à Brooklyn et 0,22 $ dans le Bronx.
Ces différences sont descriptives ; la présence de JFK et LaGuardia dans le
Queens ne suffit pas à les expliquer.

La comparaison de la requête SQL et de l'API DataFrame donne 0 ligne
différente sur 35 533 couples. Les temps moyens (trois exécutions) sont de
1,86 s pour SQL et de 1,82 s pour DataFrame : aucune API n'est plus rapide.
""".strip(),
    },
    6: {
        "titre": "Analyse temporelle et visualisations",
        "texte": """
La série quotidienne (91 jours) montre un rythme hebdomadaire net que la
moyenne mobile sur sept jours lisse, ainsi qu'une hausse de janvier à mars :
91 276, 98 752 puis 109 484 trajets par jour en moyenne. Trois mois ne
suffisent pas à distinguer une tendance durable d'un effet saisonnier.

À l'échelle horaire, la semaine et le week-end ont des profils différents. En
semaine, la demande est minimale vers 3 h (environ 333 trajets par heure en
moyenne) et maximale à 18 h (environ 7 647), avec un pic secondaire en début
de matinée. Le week-end, l'activité de nuit est bien plus forte (environ
5 484 trajets par heure à minuit contre 1 665 en semaine) et la montée du
matin est plus tardive. En semaine, la durée moyenne est la plus élevée à 15 h
(18,40 minutes), avant le pic de volume : l'heure la plus chargée n'est donc
pas la plus lente.

Par arrondissement de départ, Manhattan concentre 90,47 % des trajets et
76,70 % du revenu (189,15 M$). Le Queens représente 8,35 % des trajets mais
21,87 % du revenu (53,94 M$), ce qui reflète le revenu élevé par course des
aéroports. Les graphiques sont enregistrés dans output/figures/.
""".strip(),
    },
    7: {
        "titre": "Fonctions de fenêtre",
        "texte": """
Une fonction de fenêtre garde toutes les lignes et calcule, pour chacune, une
valeur à partir d'un cadre défini par une partition, un ordre et un cadre de
lignes ; un groupBy réduit au contraire chaque groupe à une seule ligne.
Ici, les fonctions de fenêtre sont appliquées à des données déjà agrégées.

Pour classer les destinations par zone de départ, dense_rank() utilise une
partition par PU_Zone et un ordre décroissant sur le nombre de trajets. Par
exemple, pour Midtown Center, les trois premières destinations sont Upper East
Side South (30 667), Upper East Side North (26 149) et Union Sq (17 033).

La fonction lag() compare le volume d'une heure à celui de l'heure précédente
(ordre par heure, sans partition). Les hausses les plus fortes apparaissent à
6 h (+126,8 %) et à 7 h (+103,9 %) ; la plus forte baisse est de 34,5 % à 2 h.
Le volume culmine à 18 h (659 297 trajets) et baisse de 11,3 % à 19 h.

La moyenne mobile sur sept jours utilise un cadre rowsBetween(-6, 0), et le
revenu cumulé un cadre allant du début de la série à la ligne courante. Les
six premières moyennes mobiles utilisent moins de sept jours, car le début de
la série ne contient pas encore sept observations. La série a 91 lignes, une
par jour calendaire : la fenêtre de 7 lignes couvre bien 7 jours.

Les fenêtres horaires et quotidiennes n'ont pas de partitionBy, mais elles
portent sur des tables déjà agrégées de 24 et 91 lignes : elles ne traitent
donc pas directement les millions de trajets.
""".strip(),
    },
    8: {
        "titre": "Étude expérimentale des performances",
        "texte": """
Les mesures ont été réalisées sur Kaggle avec 4 CPU, 34 Go de RAM, Spark
4.0.4, une exécution de chauffe puis trois exécutions chronométrées par
configuration. Pour chaque comparaison, les deux configurations donnent le
même résultat (colonne signature du fichier perf_results.csv).

local[*] est plus rapide que local[1] : 0,83 s contre 1,18 s en moyenne, soit
environ 1,4 fois, un gain inférieur aux 4 cœurs disponibles. La lecture du
CSV de janvier prend 2,84 s contre 0,38 s pour le Parquet (environ 7,5 fois
plus vite), pour 460,8 Mo contre 74,6 Mo sur disque. Le cache n'apporte pas de
gain dans cette expérience : 0,74 s sans cache contre 0,75 s avec cache. Le
nombre de partitions de shuffle (4, 16 ou 200 : 0,74 s, 0,69 s et 0,81 s)
donne des écarts du même ordre que la dispersion.

Le partitionnement par mois obtient 0,28 s contre 0,79 s pour le
partitionnement par jour (environ 2,8 fois plus vite). Le plan montre que le
partitionnement par jour élague bien les partitions (PartitionFilters), mais
364 petits fichiers coûtent plus cher à lire que 12 fichiers mensuels. Cette
observation ne prouve pas qu'un partitionnement mensuel sera toujours
préférable, notamment sur des volumes plus importants.

L'effet le plus net concerne la jointure Broadcast : 0,92 s en moyenne, contre
3,07 s pour la jointure classique sort-merge, soit environ 3,3 fois plus vite
(70,0 % de temps en moins). La jointure classique redistribue (Exchange) et
trie (Sort) les deux tables, alors que Broadcast diffuse le référentiel de 265
zones et évite le shuffle de la grande table de trajets.

Les métriques lues par l'API de Spark UI le confirment. La jointure classique
écrit 20,1 Mo de shuffle dans son premier stage (97) et les relit dans le
stage 101, le plus long (6 300 ms de temps exécuteur). La jointure Broadcast
n'a ni shuffle lu ni shuffle écrit visible (0,0 Mo) et son stage de lecture
(107) dure 2 885 ms. Le temps exécuteur total est de 9 738 ms contre 2 898 ms,
soit environ 3,4 fois. Ce temps est la somme des durées des tâches et non la
durée réelle de la requête. Les mesures restent limitées par le faible nombre
d'exécutions, l'environnement Kaggle partagé, la durée très courte des
opérations (moins d'une seconde pour la plupart) et le fait que les métriques
viennent de l'API et non d'une capture de la page web.
""".strip(),
    },
    9: {
        "titre": "Mobility Flow Analysis",
        "texte": """
Les courses d'une zone vers elle-même représentent 354 357 trajets (3,90 %) ;
elles sont comptées à part. Entre zones différentes, les quinze corridors les
plus importants représentent 430 633 trajets (4,74 %), ce qui montre un flux
très dispersé. Les deux sens entre Upper East Side South et Upper East Side
North dominent (63 480 et 56 261 trajets). Les trajets des aéroports sont
moins concentrés : ceux de JFK et de LaGuardia se répartissent entre de
nombreuses destinations.

La comparaison des périodes de pointe et creuses est effectuée sur les jours
ouvrés afin de ne pas mélanger l'effet de l'heure et celui du week-end. La
pointe est définie comme 7 h–9 h 59 et 16 h–19 h 59, du lundi au vendredi. Elle
regroupe 2 639 050 trajets, soit 29,0 % des trajets pour 20,8 % des heures de
la semaine. En semaine, les durées moyennes sont identiques (15,9 minutes),
mais les distances moyennes sont plus courtes en pointe (3,02 contre 3,40
miles) et la vitesse médiane est plus faible (8,9 contre 9,6 mph). Comparer la
pointe à l'ensemble des heures creuses, week-ends compris, donnerait une
image moins propre (creux : 15,3 minutes et 9,9 mph). Les corridors les plus
sur-représentés en pointe vont de l'Upper East Side vers Midtown (par exemple
Yorkville East vers Midtown East, 47,8 % de trajets de pointe, contre 29,0 %
en moyenne) ; les moins représentés sont au sud de Manhattan (par exemple
Lower East Side vers East Village, 10,4 %).

Le classement du volume et celui du revenu sont très proches : la corrélation
de Spearman vaut 0,994 sur les 221 zones de départ ayant au moins 100 trajets.
Les aéroports constituent une exception notable, car leurs trajets plus longs
produisent un revenu par trajet supérieur : 80,37 $ à JFK et 65,92 $ à
LaGuardia. La corrélation entre la distance médiane et le revenu par trajet
entre zones est de 0,916 : c'est une association, pas une causalité. Les
résultats dépendent de la définition choisie pour les heures de pointe et ne
décrivent que les Yellow Taxis ; les zones géographiques ne représentent pas
des itinéraires précis.
""".strip(),
    },
}

LIMITES = """
L'étude porte uniquement sur les Yellow Taxis de New York pendant trois mois,
de janvier à mars 2024. Elle ne représente donc ni l'ensemble des modes de
transport ni toutes les saisons, et trois mois ne séparent pas saisonnalité et
tendance. Les valeurs manquantes (7,87 % de passagers et de codes tarifaires
nuls), l'absence de pourboires en espèces, les seuils de nettoyage choisis
(1 à 180 minutes, 0,1 à 100 miles, 500 $, 100 mph) et la définition
conventionnelle des heures de pointe peuvent influencer les résultats. La
règle de Tukey est trop large pour des distributions asymétriques. Les zones
de départ et d'arrivée sont des secteurs géographiques et non des itinéraires
exacts, et les corrélations observées ne prouvent aucune causalité. Enfin, les
mesures de performance ont été réalisées sur une machine Kaggle partagée, avec
trois exécutions par configuration et des opérations d'environ une seconde ;
les petits écarts doivent être interprétés avec prudence. Les métriques Spark
UI ont été lues par l'API REST de Spark et non par la page web, et Spark 4.0.4 a été utilisé à la place de la version 3.5
recommandée.
""".strip()

CONCLUSION = """
L'analyse de 9 554 778 trajets bruts montre que 4,89 % des lignes (467 383)
sont exclues par les règles de qualité, ce qui laisse 9 087 395 trajets. Les
flux les plus fréquents se concentrent dans Manhattan, notamment entre les
zones de l'Upper East Side, tandis que JFK et LaGuardia génèrent des revenus
élevés grâce à des trajets plus longs (80,37 $ et 65,92 $ par trajet). Les
zones les plus fréquentées sont aussi celles qui rapportent le plus au total
(Spearman 0,994). En semaine, les trajets de pointe ont une durée moyenne
identique à celle des heures creuses, mais sont plus courts et leur vitesse
médiane est plus faible (8,9 contre 9,6 mph). Sur le plan technique, le Parquet
est environ 7,5 fois plus rapide que le CSV et la jointure Broadcast réduit le
temps moyen de 3,07 s à 0,92 s, soit environ 3,3 fois. Ces conclusions restent
limitées aux Yellow Taxis observés pendant le premier trimestre 2024.
""".strip()


def afficher(task=None):
    """Affiche une interprétation particulière ou toutes les interprétations."""
    numeros = [task] if task is not None else sorted(INTERPRETATIONS)
    for numero in numeros:
        element = INTERPRETATIONS.get(numero)
        if element is None:
            raise ValueError(f"Task inconnue : {numero}. Choisir entre 1 et 9.")
        print(f"\nTASK {numero} — {element['titre'].upper()}")
        print("=" * (len(element["titre"]) + 10))
        print(element["texte"])

    if task is None:
        print("\nLIMITES ET MENACES À LA VALIDITÉ")
        print("===============================")
        print(LIMITES)
        print("\nCONCLUSION GÉNÉRALE")
        print("==================")
        print(CONCLUSION)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Afficher les interprétations des tâches du projet Urban Mobility."
    )
    parser.add_argument(
        "--task",
        type=int,
        choices=range(1, 10),
        help="Numéro de la tâche à afficher (1 à 9). Sans option, tout est affiché.",
    )
    args = parser.parse_args()
    afficher(args.task)
