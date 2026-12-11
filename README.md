# Framework Big Data — Gr05 - projet road accidents

## Auteurs
VILLANOVA Paul · BAOURIR Fayssal

## Prérequis
Service Onyxia `vscode-pyspark`, Bash, accès S3, Python 3.13 et Java 17 ou 21. [Versions et installation](ONYXIA.md)

## Jeu de données
BNous utilisons les données BAAC 2024 sur les accidents corporels de la route en France, publiées par l'ONISR.
- Source : [Data.gouv.fr](https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025)
- Licence : Licence Ouverte
- Date de téléchargement : 10 décembre 2026
- Taille initiale : 33,82 Mo
- Taille des données Bronze : 4 346 057 octets
Nous avons sélectionné 7 000 accidents avec une graine aléatoire fixée à 42 afin de respecter la limite de 5 Mo.
Les données sont réparties dans quatre fichiers CSV : caractéristiques, lieux, véhicules et usagers.
Les liens de téléchargement et les empreintes des fichiers
sont disponibles dans le [manifeste](data/BAAC_2024_manifest.json).

## Problématique
Quels facteurs sont associés à la gravité des accidents corporels de la route enregistrés en France en 2024 ? Les écarts décrivent des associations statistiques.
Nous étudions notamment la météo, les horaires, la luminosité, le type de route, les véhicules et l'âge des usagers.

## Chemins S3
Bucket `BAAC_BUCKET` ou `AWS_BUCKET_NAME`. Run du 11/12/2026 : bucket `user-f-baourir-ece`, préfixe `bigdata-road-accidents/user-f-baourir-ece/` ; Bronze `bronze/`, Silver, Gold et audit `runs/gr05-01/{silver,gold,quality}/`. Pour reproduire, utiliser son propre bucket et namespace.

## Reproduction et reprise
1. Créer `.venv-onyxia` et installer `requirements-onyxia.txt`. Renseigner le bucket et l’identifiant d’exécution selon le [guide Onyxia](ONYXIA.md).
2. Lancer `bash src/onyxia.sh preflight`. Dans un clone neuf, exécuter `python src/06_fetch_baac.py source`, `python src/01_prepare_data.py` et `python src/06_fetch_baac.py bronze` avec le Python de la venv.
3. Lancer `bash src/onyxia.sh` avec successivement `ingest`, `silver`, `gold`, `storage`, `verify` et `benchmark`.
4. Après interruption, réutiliser le même identifiant et relancer l’étape interrompue. Après relance de Silver, relancer Gold et la vérification.
## Documentation

- [Fonctionnement du pipeline et résultats](data/PIPELINE.md)
- [Préparation des données](data/BAAC_2024.md)
- [Guide Onyxia](ONYXIA.md)
- [Preuves d'exécution](evidence/)
