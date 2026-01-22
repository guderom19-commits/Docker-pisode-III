# DOCKER COMPOSE BIG DATA — Step 5 (Airflow DAG)

## Contenu
Ajout Airflow + DAG (Kafka -> HDFS alerts JSON).

## Lancer
- `docker compose up --build`
- `Airflow UI: http://localhost:8088 (trigger DAG manually)`

## Notes
- Spark (à partir de l'étape 3) est lancé en mode cluster: `spark://spark-master:7077` (pas de `local[*]`).
