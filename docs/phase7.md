# Phase 7 — Tableaux de bord

## Architecture

Spark lit les tables Delta et publie un instantané transactionnel dans PostgreSQL.
Superset consulte les données décisionnelles. Grafana affiche les volumes du flux,
les publications et leur durée, ainsi que les métriques des modèles.
Les données de travail restent dans Delta Lake.

## Démarrage

Depuis la racine du projet, avec Docker Desktop

```powershell
docker compose -f infra/docker-compose.yml up -d --build
```

Les interfaces locales sont disponibles sur

- [Superset](http://localhost:8088) avec le compte `admin` et le mot de passe local `smarttraffic`.
- [Grafana](http://localhost:3000) avec le compte `admin` et le mot de passe local `smarttraffic`.
- [Airflow](http://localhost:8081) pour déclencher `smarttraffic_phase6`, désormais suivi de la tâche de publication.

Dans Superset, ouvrir le tableau **SmartTraffic — Décisionnel**.
Dans Grafana, ouvrir **SmartTraffic — Publications**.

## Données et actualisation

Déclencher le DAG après avoir publié les événements Kafka. La tâche
`publish_dashboard_data` remplace les tables de consultation dans une transaction
et ajoute une ligne de suivi à `pipeline_publications`. Elle s’exécute après
l’entraînement. Une nouvelle publication est nécessaire pour afficher de nouvelles données.

Les données historiques utilisent des horodatages reconstruits à partir du CSV.
Les prédictions affichées proviennent du jeu de test historique à horizon 15 minutes.
Les caméras servent de zones logiques. Le projet ne dispose pas encore de coordonnées
géographiques permettant une carte. Le tableau des publications suit les instantanés
réussis. Les erreurs détaillées des tâches restent consultables dans Airflow.

## Fichiers utiles

- `spark_jobs/monitoring/publish_dashboard_data.py` publie les données.
- `monitoring/superset/init.py` initialise les objets Superset.
- `monitoring/grafana/dashboards/` contient les tableaux Grafana.
- `monitoring/grafana/generate_dashboards.py` permet de régénérer ces fichiers.

Les identifiants ci-dessus sont réservés à cette démonstration locale.
Les étapes d’intégration finale et de démonstration complète restent prévues en phase 8.
