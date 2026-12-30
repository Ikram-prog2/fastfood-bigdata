# Pipeline temps réel Spark et Kafka : FastFood.ma

Projet Écosystème Big Data 2, 5ème année EMSI, 2026-2027.

## Architecture

`producer.py` → Kafka (topic `orders`, 3 partitions) → Spark Structured Streaming → MinIO (Bronze → Silver → Gold)

## Versions et dépendances

| Composant | Version |
|---|---|
| Spark (image `quay.io/jupyter/pyspark-notebook`) | 3.5.3 |
| Kafka (mode KRaft) | 3.7.0 |
| MinIO | latest |
| hadoop-aws / aws-java-sdk-bundle | 3.3.4 / 1.12.262 |
| spark-sql-kafka-0-10_2.12 | 3.5.3 |
| delta-spark_2.12 | 3.2.0 |
| graphframes | 0.8.3-spark3.5-s_2.12 |

Les paquets Spark sont téléchargés au démarrage de la session (connexion Internet nécessaire).
Python : `kafka-python` pour le producteur ; `pandas`, `networkx` et `matplotlib` pour la visualisation.

## Lancement

Prérequis : Docker Desktop et Python 3.

1. Démarrer les services :
   ```bash
   docker compose up -d
   ```
2. Créer le topic :
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --partitions 3 --bootstrap-server kafka:9092
   ```
3. Ouvrir MinIO (http://localhost:9001, `minioadmin` / `minioadmin`) et créer le bucket `lake`.
4. Générer l'historique :
   ```bash
   python producer.py --mode file --n 50000
   ```
5. Dans MinIO, envoyer `orders_history.jsonl` dans `lake/bronze/history/` et `data/restaurants.json` dans `lake/bronze/`.
6. Ouvrir Jupyter (http://localhost:8888, token `bigdata`) et exécuter les notebooks du dossier `work`, dans l'ordre. Arrêter le noyau d'un notebook avant de passer au suivant.
7. Pour le streaming (parties 4 et 5), lancer le producteur dans un terminal :
   ```bash
   pip install kafka-python
   python producer.py --mode kafka --rate 20
   ```

Interfaces : Spark Master http://localhost:8080, Spark UI http://localhost:4040.

## Contenu

| Fichier | Contenu |
|---|---|
| `notebooks/partie1.ipynb` | Connexion au cluster |
| `notebooks/partie2.ipynb` | Traitement batch avec RDD |
| `notebooks/partie3.ipynb` | DataFrames et Spark SQL |
| `notebooks/partie4.ipynb` | Structured Streaming depuis Kafka |
| `notebooks/partie5.ipynb` | Pipeline Silver et Gold (Delta Lake) |
| `notebooks/partie6.ipynb` | Analyse de graphe avec GraphFrames |
| `notebooks/partie6_viz.ipynb` | Visualisation du graphe |
| `captures/` | Captures d'écran |

## Limite connue

La partie GraphX en Scala, et donc la comparaison GraphX / GraphFrames, n'ont pas été réalisées.
