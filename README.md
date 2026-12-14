# TP Spark — Pages vues de Wikipédia FR

Le job PySpark analyse les 24 fichiers horaires du 1er novembre 2026. Il affiche le nombre de pages distinctes, le total des vues, le top 10 des articles et les vues regroupées par nombre de mots dans le titre.

## Prérequis

- Docker Desktop en cours d’exécution
- Python 3.8 ou version ultérieure

## Exécution

Exécuter les commandes suivantes depuis la racine du projet.

```powershell
python telecharger.py 20261101
docker compose up -d spark-master spark-worker-1 spark-worker-2 spark-worker-3 spark-worker-4
docker exec crunch-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

## Interfaces Spark

| Interface | Disponibilité | Adresse |
| --- | --- | --- |
| Spark Master | État du cluster et des workers | [localhost:8080](http://localhost:8080/) |
| Spark UI | Détails du job pendant son exécution | [localhost:4040](http://localhost:4040/) |
| Spark History | Détails des jobs terminés avec journalisation activée | [localhost:18080](http://localhost:18080/) |

Pour utiliser Spark History, créer le dossier `data/spark-events` et lancer `docker compose up -d spark-history`. Ajouter `--conf spark.eventLog.enabled=true` et `--conf spark.eventLog.dir=file:/work/data/spark-events` à `spark-submit`, avant le chemin du script.

## Arrêt du cluster

```powershell
docker compose down
```
