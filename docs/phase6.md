# Phase 6 — Airflow et MLflow

## Démarrage local

Depuis la racine du projet, avec Docker Desktop démarré

```powershell
docker compose -f infra/docker-compose.yml up -d --build
```

Airflow est disponible sur http://localhost:8081 et MLflow sur http://localhost:5000.
Airflow standalone crée un compte local. Les informations de connexion apparaissent dans les journaux
du conteneur avec `docker compose -f infra/docker-compose.yml logs airflow`.
Les métadonnées SQLite et les artefacts MLflow sont conservés dans des volumes Docker.

Si le Lakehouse existant a été créé par Spark en tant que `root` et qu’Airflow reçoit
une erreur `Permission denied`, ajuster une fois les droits du dossier partagé

```powershell
docker compose -f infra/docker-compose.yml exec -T spark chmod -R g+rwX /app/data/lakehouse
```

## Exécuter le pipeline

Publier d’abord les événements de démonstration depuis l’environnement Python local

```powershell
.\.venv\Scripts\python.exe ingestion/kafka_producer.py --from-jsonl vision/outputs/sample_events.jsonl
```

Dans Airflow, ouvrir `smarttraffic_phase6` et déclencher un DAG run. Les tâches sont exécutées dans cet ordre

1. `kafka_to_bronze` consomme les messages disponibles puis termine grâce à `--once`.
2. `build_medallion` construit les tables historiques et les agrégats du flux.
3. `great_expectations` valide les données et bloque la suite en cas d’échec.
4. `spark_sql_analysis` génère le rapport descriptif.
5. `train_mllib_mlflow` entraîne et journalise les modèles.

Le checkpoint Kafka est réutilisé aux exécutions suivantes. Les événements publiés après la fin
de la première tâche seront traités au prochain déclenchement. Éviter de lancer simultanément
une autre ingestion sur le même checkpoint.

## Comparer les expériences

Dans MLflow, ouvrir `SmartTraffic-Congestion` et sélectionner les runs
`RandomForestWeighted` et `RandomForestUnweighted`. Les deux forêts utilisent les mêmes
hyperparamètres et la même séparation chronologique. Comparer `f1_high`, `f1_heavy`,
`f1_macro`, `f1_weighted` et `accuracy`. Chaque run contient un fichier `evaluation.json`.
Les modèles LogisticRegression et DecisionTree sont également journalisés.

Le rapport global et le meilleur pipeline restent dans `data/lakehouse/gold/`.
Le script sélectionne le meilleur modèle selon le F1 macro sur le jeu de test existant.
Pour une estimation finale indépendante, prévoir un jeu de validation distinct avant la phase 8.

## Périmètre

Le DAG utilise Spark en mode local dans le conteneur Airflow et les mêmes fichiers et volumes
que les jobs Spark. Le serveur MLflow reçoit les métriques par HTTP. La phase 7 et la phase 8
restent à réaliser. Le démarrage initial nécessite le téléchargement des images et dépendances.
