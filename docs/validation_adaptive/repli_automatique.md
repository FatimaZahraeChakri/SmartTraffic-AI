# Validation du repli automatique

Sur les 120 premières images de `vehicles.mp4`, la calibration a jugé les trajectoires insuffisantes pour une ligne commune. L’analyse a continué et produit 5 événements à partir de 476 détections YOLO, 450 boîtes suivies et 17 IDs ByteTrack.

Les 5 événements ont été envoyés vers un topic Kafka de validation isolé puis relus. Chaque événement portait `counting_mode: automatic_fallback`.

Les tests unitaires vérifient les mouvements confirmés, les oscillations, les absences et la réassociation. Le repli mesure le déplacement d’une piste et peut compter un véhicule mobile hors d’une ligne de passage habituelle. Une scène sans mouvement suffisamment fiable peut produire zéro événement. Des annotations de référence sont nécessaires pour mesurer les erreurs physiques.
