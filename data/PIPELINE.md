# Pipeline Silver et Gold du BAAC 2024

`Bronze CSV -> Silver Parquet (PySpark) -> Gold Parquet (Spark SQL)`
`Bronze CSV -> DuckDB SQL -> comparaison avec le Gold`

## Lancer le pipeline

On part des quatre CSV Bronze préparés comme décrit dans [BAAC_2024.md](BAAC_2024.md) : 7 000 accidents tirés avec la graine 42. Il faut Python 3.13, Java 17 et les versions de [requirements.txt](../requirements.txt). Sous Linux, depuis la racine du projet :

```bash
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python src/03_pipeline.py
.venv/bin/python src/test_pipeline.py -v
.venv/bin/python src/04_verify_duckdb.py
.venv/bin/python src/05_benchmark.py
```

Sous Windows, nous passons par WSL avec [run_wsl.sh](../src/run_wsl.sh) : `wsl --exec sh src/run_wsl.sh src/03_pipeline.py`, puis la même commande pour les trois autres scripts. On a dû faire ce détour parce que le lanceur PySpark de Windows plantait au démarrage de la passerelle Java, notre chemin de projet contenant des espaces.

`03_pipeline.py --stage silver` refait seulement le Silver et l'audit, `--stage gold` refait seulement le Gold à partir d'un Silver complet. Si une écriture est coupée, on relance la même étape, qui écrase la sortie précédente, et on attend qu'elle réussisse avant de lire les résultats. Les scripts DuckDB acceptent `--bronze` et `--gold` pour vérifier des copies récupérées ailleurs, c'est ce que fait `src/onyxia.sh verify`.

Sur Onyxia, `src/onyxia.sh` renseigne `BAAC_BRONZE`, `BAAC_SILVER`, `BAAC_GOLD` et `BAAC_QUALITY` avec quatre préfixes `s3a://` distincts et charge le connecteur `hadoop-aws` 3.4.1, qui correspond au Hadoop fourni avec PySpark 4.0.1. On utilise les identifiants S3 temporaires injectés par le service, ils ne sont écrits nulle part dans le dépôt. Le détail est dans [ONYXIA.md](../ONYXIA.md).

Nous avons fait tourner toute la chaîne sur Onyxia le 11 décembre (run `gr05-01`, namespace `user-f-baourir-ece`, service `vscode-pyspark` avec Python 3.13.15 et Java 21), les captures sont dans [evidence/](../evidence/). Il a fallu trois réglages. Sur notre instance, l'endpoint S3 est dans `AWS_ENDPOINT_URL` et aucun bucket n'est fourni par défaut, donc on exporte `BAAC_S3_ENDPOINT=$AWS_ENDPOINT_URL` et `BAAC_BUCKET=$KUBERNETES_NAMESPACE`. Il faut aussi mettre `TMPDIR` sur le disque persistant (`~/work`) avant d'installer les dépendances : sinon le téléchargement de PySpark remplit le disque temporaire du nœud et le pod est évincé. Enfin, le conteneur est limité à 2000 Mi de mémoire, dont environ 1,2 Go déjà pris par VS Code, et Spark se faisait tuer (OOMKilled) avec le driver par défaut. On l'a lancé avec `SPARK_DRIVER_MEMORY=512m` et `JAVA_TOOL_OPTIONS='-XX:+UseSerialGC -XX:ReservedCodeCacheSize=64m -XX:MaxMetaspaceSize=256m -Xss512k'`.

## Silver

Chaque CSV est lu avec un schéma explicite, colonnes et ordre compris, défini dans [baac_schema.py](../src/baac_schema.py). Les identifiants restent du texte, y compris les espaces qu'on trouve dans certains identifiants de véhicule et d'usager. Chaque code est comparé au [dictionnaire ONISR](https://static.data.gouv.fr/resources/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025/20261030-133723/description-des-bases-de-donnees-annuelles.pdf) (pages 3 à 13) et passe à NULL s'il sort du domaine. Les marqueurs de non-renseignement (case vide, `.`, `N/A`, `-1`) passent aussi à NULL. Le zéro dépend du champ : pour `trajet` il veut dire non renseigné, alors que pour `catv`, `obs`, `secu1` ou `infra` c'est un vrai code. Les coordonnées et les largeurs sont converties en nombres en remplaçant la virgule décimale. Pour l'âge, on n'a que l'année de naissance, donc on calcule 2024 moins cette année et on garde seulement les âges de 0 à 120 ans, une borne qu'on a choisie nous-mêmes.

On compte puis on retire les doublons exacts avant le typage. Une clé manquante, une clé en double ou une ligne orpheline bloque la suite : le script écrit d'abord l'audit pour qu'on voie le problème, puis il s'arrête. Le lien usager-véhicule passe par `(Num_Acc, id_vehicule)`. Les véhicules sans usager sont seulement comptés, car d'après le dictionnaire il peut s'agir d'un conducteur en fuite. On garde toutes les lignes de Lieux et c'est le Gold qui décide comment ranger un accident qui a plusieurs lieux.

Les tables Silver sont écrites en Parquet Snappy. L'audit, dans `data/quality/silver/`, donne pour chaque champ le nombre de valeurs manquantes et invalides, les effectifs avant et après nettoyage, les doublons, les clés manquantes et les contrôles de relations. Une même ligne peut être comptée dans plusieurs champs.

## Gold

Le Parquet `data/gold/gravite/` donne la gravité pour sept dimensions : météo (`atm`), heure (24 tranches), luminosité (`lum`), catégorie de route (`catr`), agglomération (`agg`), catégorie de véhicule (`catv`) et tranche d'âge. Les codes suivent le dictionnaire BAAC. Pour nous, un accident est grave quand au moins un usager est tué ou hospitalisé, c'est-à-dire de gravité 2 ou 3.

| Champ | Ce qu'il contient |
|---|---|
| `effectif` | Accidents distincts de la modalité, ou usagers pour l'âge |
| `graves` | Accidents avec au moins un usager de gravité 2 ou 3, ou usagers de gravité 2 ou 3 pour l'âge |
| `gravite_connue` | Unités dont on sait si elles sont graves ou non |
| `gravite_inconnue` | Unités exclues du dénominateur |
| `taux_gravite` | `graves / gravite_connue`, NULL si le dénominateur vaut zéro |
| `proportion_population` | Effectif divisé par 7 000 accidents ou 15 967 usagers |
| `faible_effectif` | Moins de 30 unités de gravité connue, un seuil qu'on a fixé pour signaler les taux fragiles |

Pour la route, plusieurs lignes Lieux de même catégorie ne comptent qu'une fois. Un accident avec plusieurs catégories valides va dans `multiple`, un accident sans catégorie dans `inconnu`. De la même façon, une modalité manquante reste visible sous `inconnu` dans toutes les dimensions. Un accident avec plusieurs catégories de véhicules compte une fois dans chacune, donc les proportions de cette dimension dépassent 100 % au total. La gravité porte sur tout l'accident, elle peut donc venir d'un usager d'un autre véhicule. Enfin, un accident où un usager a une gravité inconnue reste inconnu, sauf si un autre usager est déjà grave. Pour l'âge, la table donne aussi les effectifs `indemnes`, `tues`, `hospitalises` et `blesses_legers`, dont la somme fait le nombre d'usagers de gravité connue.

## Résultats sur l'échantillon

| Dimension | Modalité | Graves / gravité connue | Taux |
|---|---|---:|---:|
| Tous les accidents | | 2 424 / 7 000 | 34,63 % |
| Météo | Normale | 1 865 / 5 338 | 34,94 % |
| Heure | 17 h à 17 h 59 | 203 / 580 | 35,00 % |
| Luminosité | Nuit sans éclairage public | 407 / 800 | 50,88 % |
| Route | Départementale | 1 261 / 2 601 | 48,48 % |
| Agglomération | Hors agglomération | 1 316 / 2 629 | 50,06 % |
| Agglomération | En agglomération | 1 108 / 4 371 | 25,35 % |
| Véhicule | Véhicule léger (code 7) | 1 732 / 5 271 | 32,86 % |
| Tous les usagers | | 2 754 / 15 967 | 17,25 % |
| Âge | 75 ans et plus | 271 / 894 | 30,31 % |

On obtient 86 modalités, dont 13 marquées en faible effectif, et 10 116 couples accident-catégorie de véhicule. La tranche d'âge inconnue contient 378 usagers. Ces taux décrivent la gravité parmi les accidents corporels enregistrés, ce n'est pas un risque d'accident : on n'a aucune mesure du trafic, l'échantillon n'est pas stratifié, et le codage des hospitalisations comme l'année de naissance seule limitent aussi l'interprétation. [Source des données](https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025)

## Vérification indépendante

Pour vérifier le Gold sans dépendre de Spark, on le recalcule avec DuckDB directement depuis les CSV Bronze (`duckdb_gold.sql`). Ce script refait en SQL sa propre validation des codes, sans passer par notre Silver. `04_verify_duckdb.py` contrôle d'abord des invariants sur les deux résultats : graves inférieurs ou égaux à la gravité connue, elle-même inférieure ou égale à l'effectif, taux égal à graves divisé par gravité connue, chaque accident présent une fois dans chaque dimension accident, chaque usager dans une tranche d'âge. Il compare ensuite les 86 modalités sur les 12 métriques, avec une tolérance de 1e-12 sur les taux. Les deux calculs concordent et le résultat est écrit dans `data/quality/verification.json`.

L'échantillon réel ne contient ni accident sur plusieurs catégories de route ni gravité inconnue, donc la comparaison sur les vraies données ne passe jamais par ces deux règles. `test_pipeline.py` les teste sur un petit jeu fait à la main : le même cas est calculé par DuckDB depuis le Bronze et par `gold.sql` sous Spark depuis son équivalent Silver, et on vérifie que les deux résultats sont identiques. Nous avons contrôlé que ce test échoue bien quand on casse volontairement la règle `multiple` ou celle de la gravité inconnue dans `gold.sql`. Un autre test vérifie que les quatre CSV Bronze ont toujours les SHA-256 du manifeste.

## Benchmark CSV contre Parquet

On chronomètre la même agrégation, le nombre d'usagers par code de gravité et le nombre d'usagers graves, sur les 15 967 lignes d'usagers lues soit depuis le CSV, soit depuis une conversion Parquet Snappy du même contenu. Le Parquet garde les colonnes en texte, pour ne mesurer que le format de stockage et pas le typage du Silver. Spark tourne en `local[1]` et DuckDB sur un seul thread. Chaque configuration a un échauffement puis cinq mesures, de l'ouverture du fichier jusqu'à la récupération du résultat. Le démarrage de la JVM et la conversion en Parquet ne sont pas chronométrés, et aucun cache de DataFrame n'est activé. Les quatre configurations trouvent les mêmes effectifs, dont 420 tués et 2 334 blessés hospitalisés.

Nous avons fait trois séries avec Spark 4.0.1 et DuckDB 1.4.3. La première, le 10 décembre, sur un PC Windows (i7-13700H, 20 processeurs logiques, 16,9 Go de RAM) dans Ubuntu WSL2, avec Python 3.13.18, Java 17.0.21.1 et les données sur le disque Windows monté dans WSL. La deuxième, le 11 décembre, sur une machine virtuelle Ubuntu 24.04 avec 2 processeurs logiques, les mêmes versions et les données sur son disque local. La troisième, le 11 décembre aussi, dans notre pod Onyxia limité à 2 processeurs et 2000 Mi de mémoire, avec Python 3.13.15, Java 21.0.12 et les réglages mémoire de la JVM décrits plus haut. Là, `onyxia.sh benchmark` copie d'abord le Bronze depuis S3 sur le disque du pod, donc la latence S3 n'est pas comptée. Le script affiche 24 processeurs logiques, mais c'est le nombre du nœud, pas la limite du conteneur. Les temps sont des médianes en millisecondes, avec le minimum et le maximum entre parenthèses.

| Environnement | Moteur | CSV | Parquet |
|---|---|---:|---:|
| WSL2 | DuckDB | 89,0 (82,9 à 94,8) | 54,5 (50,0 à 61,4) |
| WSL2 | Spark SQL | 833,2 (741,4 à 938,3) | 829,0 (623,8 à 1 649,0) |
| VM Linux | DuckDB | 39,1 (37,3 à 42,6) | 3,1 (3,0 à 3,1) |
| VM Linux | Spark SQL | 376,6 (349,5 à 458,5) | 333,6 (310,6 à 450,6) |
| Onyxia | DuckDB | 159,5 (138,4 à 160,6) | 5,9 (5,8 à 6,0) |
| Onyxia | Spark SQL | 888,5 (825,7 à 1 153,5) | 819,6 (733,6 à 1 050,0) |

Le CSV des usagers pèse 1 766 433 octets et le Parquet Snappy 271 900 octets, soit 84,6 % de moins. Avec DuckDB, le Parquet est toujours plus rapide : la médiane baisse de 39 % sous WSL2, elle est plus de 10 fois plus petite sur la VM Linux et environ 27 fois plus petite sur Onyxia. On pense que l'écart entre les séries vient surtout de la lecture des fichiers, à travers le disque Windows monté dans WSL ou le disque réseau du pod, mais on ne l'a pas mesuré à part. Avec Spark, l'écart entre CSV et Parquet reste petit devant la dispersion des mesures : sur un fichier aussi petit, le temps de Spark est surtout celui de la planification et du lancement des tâches, pas celui de la lecture. Ces mesures concernent une agrégation sur un petit fichier en local et ne disent rien du comportement sur un gros volume.

## Et avec 100 fois plus de données ?

À composition égale, cent fois le Bronze ferait 700 000 accidents, environ 1,6 million d'usagers et 435 Mo de CSV. Les compteurs seraient environ cent fois plus grands et les taux proches, à condition que la composition et la qualité des données restent comparables. Une population vraiment différente pourrait changer les résultats. Le nombre de modalités du Gold ne bougerait presque pas, mais les lectures, les déduplications et les jointures porteraient sur beaucoup plus de lignes. Comme on lit les CSV avec l'option `multiLine`, Spark ne peut pas découper un même fichier en plusieurs partitions : il faudrait donc répartir le Bronze en plusieurs fichiers, viser des Parquet de taille équilibrée et surveiller les octets lus, les échanges réseau, le déséquilibre entre clés et les débordements sur disque. DuckDB pourrait sans doute encore traiter ce volume sur une seule machine en lisant du Parquet, mais il faudrait refaire le benchmark. Spark devient intéressant avec plusieurs exécuteurs, en tenant compte de la latence de S3 et du coût des échanges entre eux. Nos mesures sur 4,35 Mo ne permettent pas d'estimer un temps à 100 fois le volume.

## Ce que donne la dernière exécution

| Table Silver | Lignes | Octets des fichiers Parquet |
|---|---:|---:|
| Caractéristiques | 7 000 | 364 247 |
| Lieux | 9 047 | 218 557 |
| Véhicules | 12 001 | 198 883 |
| Usagers | 15 967 | 368 273 |
| Total | 44 015 | 1 149 960 |

Le Gold occupe 21 313 octets pour 86 modalités. Ces tailles comptent seulement les fichiers Parquet, sans les marqueurs et sommes de contrôle de Spark.

Dans Lieux, 5 valeurs de `pr` et 72 de `pr1` contenaient un espace de milliers, par exemple `1 328` ou `1 000`, et on a gardé leur valeur numérique. Deux valeurs de `pr1`, `-410` et `-87`, passent à NULL parce que cette distance à la borne amont ne peut pas être négative. `nbv` contient 4 fois `#VALEURMULTI`. `actp` contient les codes 7 (5 fois) et 8 (2 fois), qui ne sont pas dans le dictionnaire. Toutes ces cellules passent à NULL. Parmi les valeurs manquantes, on trouve 9 045 `lartpc`, 4 943 `trajet` et 378 années de naissance. La gravité est connue pour tous les accidents et tous les usagers de l'échantillon.

Les quatre tables gardent leurs effectifs Bronze. L'audit ne trouve aucune clé manquante ou en double et aucune ligne orpheline. Il relève 4 véhicules sans usager et 2 024 accidents avec plusieurs lignes Lieux, sans conflit de catégorie de route.

Le 11 décembre, nous avons relancé toute la chaîne sous Linux depuis un clone neuf du dépôt, avec les sources téléchargées sur data.gouv.fr : on retrouve les mêmes SHA-256 Bronze, les mêmes tailles Silver et Gold et exactement les mêmes indicateurs. Le même jour sur Onyxia, avec S3, la chaîne complète donne les mêmes effectifs Silver, un Gold de 21 313 octets et l'accord DuckDB-Spark sur les 86 modalités et les 12 métriques.
