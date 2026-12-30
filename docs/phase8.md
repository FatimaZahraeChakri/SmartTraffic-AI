# Phase 8 — Application SmartTraffic AI

## Démarrage local sous Windows

Depuis la racine du projet, démarrer Docker Desktop puis les services

```powershell
docker compose -f infra/docker-compose.yml up -d --build
.\.venv\Scripts\python.exe -m pip install -r requirements-app.txt
.\.venv\Scripts\python.exe -m app.server
```

Ouvrir [SmartTraffic AI](http://127.0.0.1:8000). Le serveur reste actif dans le terminal.
Le virtualenv doit également contenir les dépendances de vision et Kafka des phases précédentes.
Le modèle attendu se trouve dans `vision/models/yolov8n.pt`.

## Espaces

- **Vue générale** affiche les passages publiés, les catégories, les zones classées par volume,
  l’évolution historique et les prédictions du test. Le filtre de période s’applique aux
  passages récents et à l’historique relatif à sa dernière observation.
- **Vision artificielle** importe une vidéo, exécute YOLO et ByteTrack, compte les passages
  de la ligne virtuelle et propose la lecture de la vidéo source et annotée. Le fichier
  annoté est converti en H.264 pour le navigateur.
- **Big Data** consulte les derniers messages Kafka, les versions des tables Delta,
  les analyses publiées et les métriques des modèles.

## Parcours d’une vidéo

1. Choisir une vidéo et un identifiant de caméra dans l’espace Vision.
2. Lancer l’analyse. Chaque passage est envoyé au topic Kafka `traffic-events`.
3. Le worker appelle les jobs Spark existants pour ingérer les messages disponibles,
   reconstruire Silver et Gold, puis publier les données dans PostgreSQL.
4. Les vues générales, Superset et Grafana consultent cet instantané partagé.

Les fichiers et états des analyses sont conservés dans `data/app_jobs/`.
Une publication échouée après une détection terminée peut être relancée sans réexécuter YOLO.
Une nouvelle analyse de la même vidéo crée de nouveaux événements et augmente les volumes.
Le bouton de démonstration utilise `data/raw_videos/vehicles.mp4`.

## Limites et exploitation locale

- Les prédictions affichées proviennent du test historique existant. Aucune inférence
  de congestion en temps réel par caméra n’est encore intégrée.
- Les dates historiques sont reconstruites à partir du CSV. Les zones correspondent
  aux identifiants caméra, sans coordonnées géographiques.
- Les résultats des tableaux sont actualisés après la publication du pipeline.
  Le flux Kafka affiché peut être plus récent que l’instantané PostgreSQL.
- Le worker traite une vidéo à la fois. Éviter de déclencher simultanément le DAG
  Airflow ou un autre job utilisant le même checkpoint Kafka et les mêmes tables Delta.
- Si le serveur s’arrête pendant une analyse, son état devient « interrompu » au redémarrage.
  Les événements déjà envoyés restent dans Kafka.
- Cette interface est destinée à une démonstration locale. Elle écoute sur la boucle locale.

## Services existants

Superset, Grafana, Airflow et MLflow restent accessibles depuis la barre latérale.
Leur fonctionnement et les scripts de phases précédentes sont conservés.
