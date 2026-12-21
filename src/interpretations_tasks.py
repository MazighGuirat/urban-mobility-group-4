"""
Interprétations des tâches — Projet Urban Mobility Intelligence
Master 2 ISIL | Groupe 4

Ce module rassemble les interprétations rédigées à partir du rapport
Rapport_Urban_Mobility_Groupe4.pdf et du notebook urban-mobility-group4.ipynb.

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
qualité, 9 087 396 trajets sont conservés : 467 382 lignes, soit 4,89 %,
sont exclues. Les valeurs nulles concernent principalement passenger_count
et RatecodeID : 751 962 trajets (7,87 %) pour chacune de ces colonnes, et
les deux colonnes sont nulles sur les mêmes lignes. Le taux est proche chez
les deux principaux fournisseurs ; les 720 trajets du VendorID 6 ont tous
ces deux valeurs nulles. Un doublon exact a été détecté. Les incohérences
les plus fréquentes concernent les distances non positives (215 764) et
les tarifs non positifs (139 596), puis les zones hors de l'intervalle
1–263. Parmi les tarifs non positifs, 50,6 % sont associés au type de
paiement 4 (litige) et 13,4 % au type 3 (sans frais). Les valeurs nulles
de passagers et de code tarifaire sont conservées, car elles ne sont pas
utilisées par les règles de nettoyage ; les analyses qui nécessitent ces
informations doivent les traiter séparément.
""".strip(),
    },
    2: {
        "titre": "Filtrage et exploration",
        "texte": """
Les filtres sont calculés sur les 9 087 396 trajets nettoyés. Les trajets
entre 0 h et 5 h représentent 709 137 courses (7,80 %). Les trajets de
plus de 30 miles sont rares (2 201, soit 0,02 %), tout comme ceux de plus
de 90 minutes (12 910, soit 0,14 %). Les pourboires supérieurs à 50 % du
tarif concernent 97 564 trajets (1,07 %), mais cet indicateur est surtout
pertinent pour les paiements par carte, car les pourboires en espèces ne
sont pas enregistrés de manière fiable. Les trajets dont le départ et
l'arrivée sont dans la même zone représentent 354 357 courses (3,90 %).
Enfin, 159 820 trajets (1,76 %) indiquent au moins cinq passagers ; le
dénominateur inclut aussi les trajets dont le nombre de passagers est nul.

Un cas extrême n'est pas automatiquement une erreur : une longue course
au départ de JFK peut être plausible si la distance, la durée et le montant
sont cohérents. En revanche, 80 miles entre deux zones voisines de
Manhattan sont aberrants ; un montant de 451 $ pour 0,84 mile ou de
351 $ pour 0,10 mile est également suspect. Le trajet JFK–JFK de
77,99 miles et 151 minutes peut correspondre à un aller-retour, mais reste
inhabituel. Les seuils statistiques comme les bornes de Tukey ou les
centiles doivent donc être interprétés avec prudence : les distributions
de distance et de montant sont asymétriques et les courses d'aéroport
peuvent être naturellement éloignées de la majorité.
""".strip(),
    },
    3: {
        "titre": "Agrégations multidimensionnelles",
        "texte": """
Les agrégations portent sur 9 087 396 trajets nettoyés et environ
246,6 millions de dollars de total_amount. Le paiement par carte représente
7 114 918 trajets (78,3 %) et 80,9 % du revenu. Les espèces représentent
13,7 % des trajets et 11,9 % du revenu. Leur montant médian est inférieur
à celui des cartes (17,10 $ contre 21,00 $), mais cela ne permet pas de
conclure que les courses en espèces sont moins chères : les pourboires en
espèces ne sont pas enregistrés. Le type de paiement 0 représente 6,9 %
des trajets ; son libellé doit être vérifié dans le dictionnaire TLC avant
de lui attribuer un nom.

La distance moyenne (3,25 miles) est nettement supérieure à la médiane
(1,72 mile), ce qui révèle une distribution asymétrique et justifie
l'utilisation des médianes. Le volume quotidien augmente de janvier à mars,
de 91 276 à 109 485 trajets par jour, tandis que le revenu par trajet reste
proche de 27 dollars. Les zones de départ les plus fréquentées sont
Midtown Center, Upper East Side South et Upper East Side North. JFK est
quatrième en volume mais premier en revenu : il génère 12,61 % du revenu
pour 4,26 % des trajets, avec 80,37 $ par trajet en moyenne. LaGuardia est
neuvième en volume et deuxième en revenu. Les aéroports se distinguent
donc par des courses plus longues et plus rémunératrices. Ces résultats
décrivent des associations et non des relations de causalité.
""".strip(),
    },
    4: {
        "titre": "Jointures et enrichissement",
        "texte": """
Les trajets sont enrichis à l'aide du référentiel taxi_zone_lookup.csv.
Les clés PULocationID et DOLocationID correspondent à LocationID dans le
référentiel. Comme LocationID est unique, chaque jointure est de type
plusieurs-à-un : plusieurs trajets peuvent être associés à une même zone,
mais une zone ne correspond qu'à une ligne du référentiel. Le référentiel
est joint deux fois, une fois pour la zone de départ et une fois pour la
zone d'arrivée, avec des colonnes renommées pour éviter les ambiguïtés.

Les deux jointures sont de type left et broadcast. Chacune conserve les
9 087 396 lignes en entrée et en sortie, et aucune ligne n'est non
appariée. Ce résultat s'explique par le nettoyage préalable, qui a exclu
les identifiants de zones 264 et 265 (« Unknown » et « N/A »). Le choix
d'une jointure left permet néanmoins de conserver et de repérer
d'éventuelles lignes non appariées si le jeu de données évolue. Le
Broadcast est adapté, car le référentiel ne contient que 265 lignes.
""".strip(),
    },
    5: {
        "titre": "Spark SQL",
        "texte": """
La première requête identifie les couples origine-destination les plus
fréquents. Les dix premiers flux totalisent 366 117 trajets (4,03 % du
total) et relient tous des zones de Manhattan, généralement distantes
d'environ un mile. Le flux dominant va de Upper East Side South vers
Upper East Side North (63 480 trajets), suivi du sens inverse
(56 261 trajets).

La deuxième requête classe les zones selon le volume et le revenu au moyen
de RANK. Neuf des dix zones les plus fréquentées figurent aussi parmi les
dix premières par revenu. Les aéroports se distinguent : JFK est quatrième
en volume mais premier en revenu, et LaGuardia neuvième en volume mais
deuxième en revenu. La troisième requête montre que les pourboires moyens
enregistrés pour les paiements en espèces sont nuls ; cela confirme que
ces pourboires ne sont pas capturés dans les données. Pour les paiements
par carte, le pourboire moyen est de 3,56 $ à Manhattan, 1,65 $ à Brooklyn
et 0,22 $ dans le Bronx. Ces différences sont descriptives et ne permettent
pas d'identifier une cause.

La comparaison de la requête SQL et de l'API DataFrame donne des résultats
identiques et des plans physiques identiques. Les temps mesurés sont de
3,09 s et 2,93 s ; cet écart de 5 % est compatible avec la variabilité
d'une exécution et ne démontre pas la supériorité d'une API.
""".strip(),
    },
    6: {
        "titre": "Analyse temporelle et visualisations",
        "texte": """
L'analyse temporelle montre un rythme hebdomadaire : le jeudi est le jour
le plus chargé avec 1 472 113 trajets, tandis que le lundi est le moins
chargé avec 1 077 195 trajets. La période couvre 13 semaines complètes,
ce qui rend les effectifs des jours de semaine comparables. À l'échelle
horaire, le volume est minimal à 4 h (51 654 trajets) et maximal à 18 h
(659 298 trajets). La durée moyenne la plus élevée est observée à 15 h
(17,87 minutes), avant le pic de volume ; l'heure la plus chargée n'est
donc pas celle où la durée moyenne est maximale.

Le volume quotidien augmente de janvier à mars, mais trois mois de données
ne suffisent pas à distinguer une tendance durable d'un effet saisonnier.
Entre 4 h et 6 h, les distances, durées et montants moyens sont élevés,
en partie parce que la proportion de départs depuis les aéroports augmente.
La moyenne mobile aide à lisser les variations quotidiennes et à rendre
plus visible le rythme hebdomadaire. Les graphiques correspondants sont
enregistrés dans output/figures/.
""".strip(),
    },
    7: {
        "titre": "Fonctions de fenêtre",
        "texte": """
Les fonctions de fenêtre sont appliquées à des données déjà agrégées.
Pour classer les destinations par zone de départ, dense_rank() utilise
une partition par PU_Zone et un ordre décroissant sur le nombre de trajets.
Cette méthode permet d'obtenir les destinations les plus fréquentes de
chaque zone tout en conservant les lignes du résultat agrégé. Par exemple,
pour JFK Airport, les principales destinations comprennent Times
Sq/Theatre District, Midtown South et Clinton East.

La fonction lag() compare le volume d'une heure à celui de l'heure
précédente. Les hausses les plus fortes apparaissent à 6 h (+126,8 %) et
à 7 h (+103,9 %) ; la plus forte baisse indiquée est de 34,5 % à 2 h.
La moyenne mobile sur sept jours lisse les variations quotidiennes, tandis
que sum() avec un cadre allant du début de la série à la ligne courante
calcule le revenu cumulé. Les six premières moyennes mobiles utilisent
moins de sept jours, car le début de la série ne contient pas encore
sept observations.

Les fenêtres horaires et quotidiennes n'ont pas de partitionBy, mais
elles sont appliquées à des tables déjà agrégées de 24 et 91 lignes.
Elles ne traitent donc pas directement les millions de trajets, ce qui
explique pourquoi cette configuration reste maîtrisée.
""".strip(),
    },
    8: {
        "titre": "Étude expérimentale des performances",
        "texte": """
Les mesures ont été réalisées sur Kaggle avec 4 CPU, 31 Go de RAM,
Spark 4.0.4 et trois exécutions par configuration. Les résultats montrent
que local[*] est plus rapide que local[1] : 0,92 s contre 1,36 s en
moyenne, soit un facteur de 1,48. En revanche, les différences observées
pour le cache, le choix entre données brutes et nettoyées, ou le nombre
de partitions de shuffle restent proches de la variabilité des mesures.

Le partitionnement par mois obtient 0,46 s contre 1,15 s pour le
partitionnement par date dans le test réalisé. Cette observation est
probablement liée au coût fixe de découverte et de lecture des nombreux
petits fichiers dans le partitionnement journalier ; elle n'est pas une
preuve qu'un partitionnement mensuel sera toujours préférable, notamment
sur des volumes plus importants.

L'effet le plus net concerne la jointure Broadcast : son temps moyen est
de 1,22 s, contre 3,88 s pour la jointure classique sort-merge, soit une
accélération d'environ 3,2 fois (réduction de 68,6 %). La jointure
classique redistribue et trie les deux tables, alors que Broadcast diffuse
le petit référentiel de 265 zones aux exécuteurs et évite le shuffle de la
grande table de trajets. Les mesures restent limitées par le faible nombre
d'exécutions, l'environnement Kaggle partagé et la durée très courte des
opérations.
""".strip(),
    },
    9: {
        "titre": "Mobility Flow Analysis",
        "texte": """
Les quinze flux origine-destination les plus importants représentent
475 194 trajets (5,23 %) et sont tous internes à Manhattan, sur des
distances moyennes proches d'un mile. Les deux directions entre Upper
East Side South et Upper East Side North dominent. Les flux des aéroports
sont moins concentrés : les trajets de JFK et de LaGuardia se répartissent
entre de nombreuses destinations.

La comparaison des périodes de pointe et creuses est effectuée d'abord
sur les jours ouvrés afin de ne pas mélanger l'effet de l'heure et celui
du week-end. La pointe est définie comme 7 h–9 h 59 et 16 h–19 h 59,
du lundi au vendredi. En semaine, les durées moyennes sont identiques
(15,9 minutes), mais les distances moyennes sont plus courtes en pointe
(3,02 contre 3,40 miles, soit -11,2 %) et la vitesse médiane est plus
faible (8,9 contre 9,6 mph, soit -7,3 %). Les corridors les plus
sur-représentés en pointe relient principalement l'Upper East Side et
Midtown Center.

Le classement du volume et celui du revenu sont très proches à l'échelle
des zones : la corrélation de Spearman vaut 0,996. Les aéroports constituent
l'exception notable, car leurs trajets plus longs produisent un revenu par
trajet supérieur : 80,37 $ à JFK et 65,92 $ à LaGuardia. Cette corrélation
ne prouve pas une causalité. Les résultats dépendent aussi de la définition
choisie pour les heures de pointe et ne décrivent que les Yellow Taxis ;
les zones géographiques ne représentent pas des itinéraires précis.
""".strip(),
    },
}

LIMITES = """
L'étude porte uniquement sur les Yellow Taxis de New York pendant trois
mois, de janvier à mars 2024. Elle ne représente donc ni l'ensemble des
modes de transport ni toutes les saisons. Les valeurs manquantes,
l'absence de pourboires en espèces, les seuils de nettoyage choisis et la
définition conventionnelle des heures de pointe peuvent influencer les
résultats. Les zones de départ et d'arrivée sont des secteurs géographiques
et non des itinéraires exacts. Enfin, les mesures de performance ont été
réalisées sur une machine Kaggle partagée, avec trois exécutions par
configuration ; les petits écarts doivent être interprétés avec prudence.
""".strip()

CONCLUSION = """
L'analyse de 9 554 778 trajets bruts montre que 4,89 % des lignes sont
exclues par les règles de qualité. Les flux les plus fréquents se
concentrent dans Manhattan, notamment entre les zones de l'Upper East
Side, tandis que JFK et LaGuardia génèrent des revenus élevés grâce à des
trajets plus longs. La demande est minimale à 4 h et atteint son maximum
à 18 h. En semaine, les trajets de pointe ont une durée moyenne identique
à celle des heures creuses, mais sont plus courts et leur vitesse médiane
est plus faible. Enfin, la jointure Broadcast réduit le temps moyen de
3,88 s à 1,22 s, soit une accélération d'environ 3,2 fois. Ces conclusions
restent limitées aux Yellow Taxis observés pendant le premier trimestre
2024.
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
