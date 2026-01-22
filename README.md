# DOCKER COMPOSE BIG DATA — Step 4 (HDFS CSV)

## Contenu
Ajout HDFS + sauvegarde en CSV dans HDFS via InsecureClient.

## Lancer
- `docker compose up --build`
- `spark-submit --master spark://spark-master:7077 /opt/spark-apps/weather_spark.py`

## Notes
- Spark (à partir de l'étape 3) est lancé en mode cluster: `spark://spark-master:7077` (pas de `local[*]`).
