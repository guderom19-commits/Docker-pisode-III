# Dépendance Python 'hdfs' (étape 4)

Le script utilise `from hdfs import InsecureClient`.
Si votre image Spark n'a pas le paquet, construisez une image Spark custom
ou lancez le job depuis un environnement où `pip install hdfs` est disponible.
