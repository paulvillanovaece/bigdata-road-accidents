# Kubernetes

Aucun manifeste Kubernetes spécifique n’a été écrit pour ce projet. Le service `vscode-pyspark` est provisionné par Onyxia sur Kubernetes ; Spark s’exécute dans son pod en mode `local[2]` (et `local[1]` pour le benchmark). Le stockage S3 est externe au pod. Voir le [guide Onyxia](../ONYXIA.md) et les [preuves d’exécution](../evidence/).
