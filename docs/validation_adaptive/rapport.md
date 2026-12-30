# Validation du comptage adaptatif

Les comparaisons ci-dessous portent sur les 240 premières images. Les détections YOLO sont des boîtes par image. Les IDs sont des identifiants ByteTrack distincts. Les passages résultent de critères de franchissement différents.

| Vidéo | Détections | Boîtes suivies | IDs | Historique | Manuel | Automatique |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3691658, orientation originale | 2 230 | 2 004 | 68 | 9 | 14 | 13 |
| 3691658, rotation de 90° corrigée avant YOLO | 2 230 | 2 004 | 68 | 15 | 14 | 13 |
| vehicles.mp4, orientation originale | 797 | 759 | 20 | 7 | 3 | Configuration requise |

Pour la vidéo dense, la ligne manuelle est verticale dans l’image originale et horizontale dans l’image tournée. Le comptage automatique utilise les mêmes trajectoires pour proposer sa ligne durant cette comparaison. Le second fichier présente trop peu de trajectoires mobiles fiables pour la calibration automatique sur cet extrait.

Sans correction d’orientation, la vidéo tournée a produit une seule détection et aucun ID sur cet extrait. La correction a sélectionné 270° pour cette vidéo et 0° pour l’originale. Les deux orientations proviennent de la même scène et ne constituent pas deux vidéos indépendantes.

Une exécution réelle du mode automatique sur les 120 premières images de la vidéo dense a produit 7 passages, avec 1 189 détections, 1 089 boîtes suivies et 42 IDs. Deux réassociations ont été effectuées. L’exécution manuelle sur ce même extrait a également produit 7 passages.

Sept événements issus de l’analyse réelle ont été envoyés dans un topic Kafka de validation isolé. Spark a produit 7 lignes Bronze, 7 lignes Silver et 3 agrégats Gold. La publication dans des tables PostgreSQL temporaires a conservé les sept métadonnées de ligne et de déplacement.

Les tests unitaires couvrent les quatre directions, les zones, les interruptions, les changements d’ID et les scènes ambiguës. Aucun doublon d’ID compté n’a été observé dans les comparaisons. Une vérité terrain annotée reste nécessaire pour quantifier les véhicules réellement manqués et les doublons physiques.

Une planche de contrôle a été examinée autour des sept passages de l’extrait manuel. Les boîtes se chevauchent fréquemment dans cette scène dense, ce qui limite la vérification visuelle des identités et des catégories. La planche seule ne permet pas de mesurer un taux de rappel fiable.

Les rapports détaillés sont disponibles dans les fichiers JSON de ce dossier.
