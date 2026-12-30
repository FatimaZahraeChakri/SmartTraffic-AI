# Comptage adaptatif

Dans l’espace Vision, sélectionner le mode automatique, manuel ou historique. Les nouvelles analyses utilisent le mode automatique par défaut. Les appels existants du générateur et du producteur Kafka conservent le mode historique par défaut.

## Fonctionnement

Une estimation compare les détections sur quatre orientations de l’image avant l’inférence. Une rotation est retenue lorsque le gain de confiance est suffisant. Les coordonnées des boîtes sont ensuite ramenées dans le repère original. La calibration examine jusqu’à trois séquences de 120 images. YOLO et ByteTrack produisent des trajectoires normalisées dans le repère de l’image. La cohérence des axes de déplacement et le nombre de trajectoires traversant une ligne candidate déterminent si une ligne est proposée. Des régions peuvent recevoir des lignes distinctes.

Si les observations sont insuffisantes ou ambiguës, l’analyse continue en mode `automatic_fallback`. Chaque piste doit présenter un déplacement continu et suffisamment cohérent avant de produire un événement. Les événements portent `counting_mode: automatic_fallback` et `counting_gate_id: trajectory_fallback`. Ce mode estime les passages de véhicules mobiles observés, sans garantir le franchissement d’une ligne physique commune. Il peut compter un véhicule qui se déplace ailleurs dans l’image. L’absence de mouvement fiable produit zéro passage. L’éditeur manuel reste disponible en sélectionnant explicitement le mode manuel.

Le compteur confirme la présence de chaque côté d’un segment fini avant d’émettre un passage. Pour une zone, il exige une entrée puis une sortie. Il impose une durée minimale d’observation et un déplacement minimal. Une absence prolongée réinitialise la trajectoire en cours. Une réassociation prudente peut relier deux IDs proches dans le temps et dans l’espace. Elle ne garantit pas la résolution de toutes les occultations ou de tous les changements d’ID.

Les directions sont exprimées dans l’image, avec l’origine en haut à gauche. Les directions historiques restent acceptées. Une direction diagonale est utilisée lorsqu’aucun axe ne domine suffisamment. Les coordonnées ne représentent pas des orientations géographiques.

Un passage est compté au plus une fois par piste logique pour l’ensemble des lignes et zones. Un véhicule qui revient plus tard dans l’image peut recevoir un nouvel ID. Une validation manuelle reste nécessaire pour mesurer les erreurs physiques.

## Configuration

Les points utilisent des coordonnées normalisées entre 0 et 1. Une ligne contient deux points, une zone au moins trois. L’éditeur permet d’importer et d’exporter la configuration JSON.

```json
{
  "gates": [
    {"id": "voie_1", "type": "line", "points": [[0.5, 0.1], [0.5, 0.9]]}
  ],
  "settings": {
    "min_observations": 6,
    "side_confirmations": 2,
    "max_gap": 2,
    "margin": 0.012,
    "min_displacement": 0.035,
    "reassociate_gap": 8,
    "reassociate_radius": 0.025
  }
}
```

`max_gap` et `reassociate_gap` sont exprimés en images. Les distances sont normalisées par rapport aux dimensions de l’image. Le réglage dépend de la perspective et de la fréquence vidéo. Une ligne doit traverser les trajectoires attendues. Une zone doit être suffisamment étroite pour que l’entrée et la sortie soient visibles.

## Exécution et vérification

```powershell
python -m vision.traffic_detector --video chemin/video.mp4 --counting-mode auto --stats-json data/stats.json
python -m vision.traffic_detector --video chemin/video.mp4 --counting-mode manual --counting-config data/config.json
python -m ingestion.kafka_producer --video chemin/video.mp4 --counting-mode manual --counting-config data/config.json
python -m unittest discover -s tests -v
python tools/evaluate_adaptive_counting.py chemin/video.mp4 --frames 240 --axis x
```

L’évaluateur compare le mode historique, une ligne manuelle et la proposition automatique sur les mêmes sorties de suivi. `--rotate 90 --axis y` permet de tester une orientation transformée. Les propositions sont calibrées sur les images évaluées. Sans annotations de référence, les doublons physiques et les passages manqués ne sont pas mesurables. Les tests unitaires couvrent les franchissements connus, les interruptions, les zones et les changements d’ID.

Ajouter `--correct-orientation` pour tester la correction avant inférence. Pour examiner les passages, utiliser `python tools/counting_review_sheet.py video_annotee.mp4 evenements.jsonl planche.png`. Les deux fichiers doivent provenir de la même analyse.

## Données

Les nouveaux événements ajoutent `schema_version`, `counting_mode`, `counting_gate_id` et `direction_vector`. Les événements restent publiés dans Kafka, puis dans Delta et PostgreSQL. Les champs sont facultatifs pour les anciens événements. Le diagnostic distingue les détections YOLO, les boîtes suivies, les IDs uniques et les passages comptabilisés. Ces nombres ne sont pas interchangeables.
