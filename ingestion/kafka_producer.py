"""
Producteur Apache Kafka pour SmartTraffic AI (Phase 3).

Deux modes de fonctionnement :
1. Mode vidéo (par défaut) : réutilise `iter_vehicle_events()` de
   `vision/traffic_detector.py` pour analyser une vidéo en continu et publier
   chaque passage de véhicule sous forme d'événement JSON anonymisé (RGPD).
2. Mode replay JSONL (`--from-jsonl`) : rejoue rapidement un fichier JSONL
   d'événements déjà extraits (idéal pour tester Kafka et Spark instantanément).

La clé Kafka est `camera_id` afin de garantir que tous les événements d'une
même caméra arrivent dans la même partition et restent dans l'ordre chronologique.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time
from typing import Iterator

from kafka import KafkaProducer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    """Crée un producteur Kafka configuré pour la fiabilité et le format JSON."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
    )


def iter_events_from_jsonl(
    jsonl_path: Path,
    refresh_timestamp: bool = True,
) -> Iterator[dict]:
    """Lit des événements JSON depuis un fichier JSONL."""
    if not jsonl_path.exists():
        raise FileNotFoundError(f"Fichier JSONL introuvable : {jsonl_path}")

    with jsonl_path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            line = raw_line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"JSON invalide à la ligne {line_no} de {jsonl_path}: {exc}"
                ) from exc

            if refresh_timestamp:
                event["timestamp_utc"] = (
                    datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
                )
            yield event


def publish_events(
    producer: KafkaProducer,
    topic: str,
    events: Iterator[dict],
    delay: float = 0.0,
) -> int:
    """Publie un flux d'événements dans le topic Kafka et retourne le total envoyé."""
    sent = 0
    for event in events:
        key = str(event.get("camera_id", "unknown"))
        future = producer.send(topic, key=key, value=event)
        metadata = future.get(timeout=10)
        sent += 1
        print(
            f"[{sent}] topic={metadata.topic} partition={metadata.partition} "
            f"offset={metadata.offset} key={key} "
            f"class={event.get('vehicle_class')} dir={event.get('direction')}"
        )
        if delay > 0:
            time.sleep(delay)
    producer.flush()
    return sent


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SmartTraffic AI - Producteur Kafka (streaming JSON)"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Adresse du broker Kafka (ex: localhost:9092).",
    )
    parser.add_argument(
        "--topic",
        default="traffic-events",
        help="Nom du topic Kafka cible.",
    )
    parser.add_argument(
        "--from-jsonl",
        default=None,
        help="Rejouer les événements depuis un fichier JSONL au lieu d'analyser une vidéo.",
    )
    parser.add_argument(
        "--video",
        default="data/raw_videos/vehicles.mp4",
        help="Vidéo source à analyser (mode vidéo).",
    )
    parser.add_argument(
        "--model",
        default="vision/models/yolov8n.pt",
        help="Modèle YOLOv8 (.pt) utilisé en mode vidéo.",
    )
    parser.add_argument("--camera-id", default="cam_01", help="Identifiant caméra.")
    parser.add_argument("--conf", type=float, default=0.30, help="Seuil de confiance YOLO.")
    parser.add_argument("--imgsz", type=int, default=640, help="Taille d'inférence YOLO.")
    parser.add_argument("--counting-mode", choices=("legacy", "auto", "manual"), default="legacy")
    parser.add_argument("--counting-config", help="Fichier JSON de configuration manuelle.")
    parser.add_argument(
        "--line-ratio",
        type=float,
        default=0.60,
        help="Position verticale relative de la ligne de comptage.",
    )
    parser.add_argument(
        "--max-frames",
        type=int,
        default=None,
        help="Limiter le nombre d'images traitées par passage (mode vidéo).",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Rejouer la source en boucle pour simuler un flux continu.",
    )
    parser.add_argument(
        "--max-loops",
        type=int,
        default=None,
        help="Nombre maximum de boucles (utile pour les tests avec --loop).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Pause (en secondes) entre deux événements envoyés.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    producer = create_producer(args.bootstrap_servers)
    total_sent = 0
    loop_index = 0

    try:
        while True:
            loop_index += 1
            if args.from_jsonl:
                print(
                    f"Replay JSONL '{args.from_jsonl}' -> Kafka '{args.topic}' "
                    f"(cycle {loop_index})..."
                )
                events = iter_events_from_jsonl(Path(args.from_jsonl))
            else:
                # Import différé pour éviter de charger PyTorch/OpenCV en mode JSONL
                from vision.traffic_detector import iter_vehicle_events
                from vision.counting_config import load_config

                print(
                    f"Streaming vidéo '{args.video}' -> Kafka '{args.topic}' "
                    f"(cycle {loop_index})..."
                )
                events = iter_vehicle_events(
                    video_path=args.video,
                    model_path=args.model,
                    camera_id=args.camera_id,
                    conf=args.conf,
                    imgsz=args.imgsz,
                    line_ratio=args.line_ratio,
                    max_frames=args.max_frames,
                    counting_mode=args.counting_mode,
                    counting_config=load_config(args.counting_config) if args.counting_config else None,
                )

            total_sent += publish_events(
                producer=producer,
                topic=args.topic,
                events=events,
                delay=args.delay,
            )

            if not args.loop:
                break
            if args.max_loops is not None and loop_index >= args.max_loops:
                break
    except KeyboardInterrupt:
        print("\nArrêt demandé par l'utilisateur.")
    finally:
        producer.close()

    print(f"\n=== Terminé : {total_sent} événement(s) publié(s) dans '{args.topic}' ===")


if __name__ == "__main__":
    main()
