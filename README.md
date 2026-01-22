# DOCKER COMPOSE BIG DATA — Step 3 (Spark Streaming)

## Contenu
Spark Master/Worker + job Spark Streaming (fenêtre 1 minute).

## Lancer
- `docker compose up --build`
- `docker exec -it <spark-master-container> bash`
- `spark-submit --master spark://spark-master:7077 /opt/spark-apps/weather_spark.py`

## Notes
- Spark (à partir de l'étape 3) est lancé en mode cluster: `spark://spark-master:7077` (pas de `local[*]`).
