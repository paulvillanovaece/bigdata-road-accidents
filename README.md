# Framework Big Data — Gr05 - projet road accidents

## Auteurs
VILLANOVA Paul · BAOURIR Fayssal

## Prérequis
Service Onyxia `vscode-pyspark`, Bash, accès S3, Python 3.13 et Java 17 ou 21. [Versions et installation](ONYXIA.md)

## Jeu de données
BAAC 2024, ONISR / ministère de l’Intérieur, téléchargé le 10 décembre 2026 sous Licence Ouverte. Bronze de **7 000 accidents**, **4 346 057 octets**, graine 42. [Source officielle](https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025) · [SHA-256 et URL des CSV](data/BAAC_2024_manifest.json)

## Problématique
Quels facteurs sont associés à la gravité des accidents corporels de la route enregistrés en France en 2024 ? Les écarts décrivent des associations statistiques.

## Chemins S3
Bucket `BAAC_BUCKET` ou `AWS_BUCKET_NAME`. Run du 11/12/2026 : bucket `user-f-baourir-ece`, préfixe `bigdata-road-accidents/user-f-baourir-ece/` ; Bronze `bronze/`, Silver, Gold et audit `runs/gr05-01/{silver,gold,quality}/`. Pour reproduire, utiliser son propre bucket et namespace.

## Reproduction et reprise
1. Créer `.venv-onyxia` et installer `requirements-onyxia.txt`. Renseigner le bucket et l’identifiant d’exécution selon le [guide Onyxia](ONYXIA.md).
2. Lancer `bash src/onyxia.sh preflight`. Dans un clone neuf, exécuter `python src/06_fetch_baac.py source`, `python src/01_prepare_data.py` et `python src/06_fetch_baac.py bronze` avec le Python de la venv.
3. Lancer `bash src/onyxia.sh` avec successivement `ingest`, `silver`, `gold`, `storage`, `verify` et `benchmark`.
4. Après interruption, réutiliser le même identifiant et relancer l’étape interrompue. Après relance de Silver, relancer Gold et la vérification.

[Pipeline et exécution locale](data/PIPELINE.md) · [Captures](evidence/CHECKLIST.md) · [Historique Git](https://github.com/paulvillanovaece/bigdata-road-accidents/commits/main/)
