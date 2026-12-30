"""
Module de vision artificielle pour SmartTraffic AI (Phase 2).

Fonctionnalités :
- Lecture d'une vidéo de circulation routière avec OpenCV.
- Détection et classification des véhicules (car, motorcycle, bus, truck) avec YOLOv8.
- Suivi multi-objets (Object Tracking) avec ByteTrack pour attribuer un track_id temporaire.
- Comptage unique par franchissement d'une ligne virtuelle.
- Émission d'événements JSON structurés et anonymisés (conformité RGPD :
  aucune image, plaque d'immatriculation ou visage n'est conservé).

Le générateur `iter_vehicle_events()` est conçu pour être réutilisé directement
par le producteur Kafka lors de la Phase 3.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Callable, Dict, Generator, Optional, Tuple

import cv2
from ultralytics import YOLO
from vision.adaptive_counting import AdaptiveCounter, TrajectoryFallbackCounter
from vision.counting_config import load_config, validate_config
from vision.scene_calibration import calibrate_video
from vision.orientation import estimate_orientation, restore_box, rotate_frame

# Mapping des identifiants de classes COCO vers nos 4 catégories de véhicules.
# Ces 4 classes s'alignent avec CarCount, BikeCount, BusCount et TruckCount
# du dataset historique TrafficTwoMonth.csv.
VEHICLE_CLASSES: Dict[int, str] = {
    2: "car",
    3: "motorcycle",
    5: "bus",
    7: "truck",
}

CLASS_COLORS: Dict[str, Tuple[int, int, int]] = {
    "car": (0, 200, 0),
    "motorcycle": (255, 165, 0),
    "bus": (255, 0, 128),
    "truck": (0, 128, 255),
}


def build_event(
    camera_id: str,
    video_source: str,
    frame_index: int,
    fps: float,
    track_id: int,
    vehicle_class: str,
    confidence: float,
    direction: str,
) -> dict:
    """Construit un événement JSON structuré et anonymisé (RGPD)."""
    video_time_sec = round(frame_index / fps, 2) if fps > 0 else 0.0
    return {
        "event_id": f"{camera_id}_f{frame_index}_t{track_id}",
        "camera_id": camera_id,
        "video_source": video_source,
        "frame_index": frame_index,
        "video_time_sec": video_time_sec,
        "timestamp_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "track_id": track_id,
        "vehicle_class": vehicle_class,
        "confidence": round(confidence, 3),
        "direction": direction,
    }


def _draw_overlay(
    frame,
    line_y: int,
    counts: Counter,
    frame_index: int,
) -> None:
    """Dessine la ligne virtuelle de comptage et le panneau de compteurs."""
    height, width = frame.shape[:2]
    if line_y is not None:
        cv2.line(frame, (0, line_y), (width, line_y), (0, 0, 255), 3)
        cv2.putText(
        frame,
        "Ligne de comptage",
        (12, max(24, line_y - 10)),
        cv2.FONT_HERSHEY_SIMPLEX,
        0.6,
        (0, 0, 255),
        2,
    )

    total = sum(counts.values())
    hud_lines = [
        f"Frame: {frame_index} | Total: {total}",
        f"car: {counts['car']} | motorcycle: {counts['motorcycle']}",
        f"bus: {counts['bus']} | truck: {counts['truck']}",
    ]
    cv2.rectangle(frame, (10, 10), (360, 100), (20, 20, 20), -1)
    for idx, text in enumerate(hud_lines):
        cv2.putText(
            frame,
            text,
            (20, 35 + idx * 25),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.65,
            (255, 255, 255),
            2,
        )


def iter_vehicle_events(
    video_path: str | Path,
    model_path: str | Path = "vision/models/yolov8n.pt",
    camera_id: str = "cam_01",
    conf: float = 0.30,
    imgsz: int = 640,
    line_ratio: float = 0.60,
    resize_to: Optional[Tuple[int, int]] = (1280, 720),
    max_frames: Optional[int] = None,
    save_video_path: Optional[str | Path] = None,
    tracker: str = "bytetrack.yaml",
    progress_callback: Optional[Callable[[int, int], None]] = None,
    counting_mode: str = "legacy",
    counting_config: Optional[dict] = None,
    stats_callback: Optional[Callable[[dict], None]] = None,
) -> Generator[dict, None, None]:
    """
    Analyse une vidéo et émet un événement JSON par véhicule franchissant la ligne.

    Chaque véhicule est suivi via son `track_id` et compté une seule fois.
    """
    video_path = Path(video_path)
    if not video_path.exists():
        raise FileNotFoundError(f"Vidéo introuvable : {video_path}")

    if counting_mode not in ("legacy", "auto", "manual"):
        raise ValueError("Mode de comptage invalide.")
    calibration = None
    effective_mode = counting_mode
    rotation, orientation_scores = 0, {}
    if counting_mode != "legacy":
        rotation, orientation_scores = estimate_orientation(video_path, model_path, conf, imgsz)
    if counting_mode == "auto":
        calibration = calibrate_video(video_path, model_path, conf, imgsz, rotation=rotation)
        counting_config = calibration["config"]
        if counting_config is None:
            effective_mode = "automatic_fallback"
    elif counting_mode == "manual":
        counting_config = validate_config(counting_config)
    counter = (TrajectoryFallbackCounter() if effective_mode == "automatic_fallback" else
               AdaptiveCounter(counting_config) if counting_mode != "legacy" else None)
    model_file = Path(model_path)
    model_file.parent.mkdir(parents=True, exist_ok=True)
    model = YOLO(str(model_file))
    stats = {"yolo_detections": 0, "tracked_boxes": 0, "unique_track_ids": 0,
             "counted_passages": 0, "counting_mode": effective_mode,
             "inference_rotation": rotation, "orientation_scores": orientation_scores}
    seen_ids = set()

    def capture_detections(predictor):
        for result in predictor.results:
            if result.boxes is not None:
                stats["yolo_detections"] += len(result.boxes)

    model.add_callback("on_predict_postprocess_end", capture_detections)

    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        raise RuntimeError(f"Impossible d'ouvrir la vidéo : {video_path}")

    fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
    raw_w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
    raw_h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
    out_w, out_h = resize_to if resize_to else (raw_w, raw_h)
    line_y = int(out_h * line_ratio)

    writer = None
    if save_video_path is not None:
        save_video = Path(save_video_path)
        save_video.parent.mkdir(parents=True, exist_ok=True)
        fourcc = cv2.VideoWriter_fourcc(*"mp4v")
        writer = cv2.VideoWriter(str(save_video), fourcc, fps, (out_w, out_h))

    previous_cy: Dict[int, float] = {}
    counted_ids = set()
    counts: Counter = Counter()
    target_classes = list(VEHICLE_CLASSES.keys())
    frame_index = 0
    total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)

    try:
        while True:
            ret, frame = cap.read()
            if not ret:
                break
            frame_index += 1
            if max_frames is not None and frame_index > max_frames:
                break

            inference_frame = rotate_frame(frame, rotation) if counter else None
            if resize_to is not None:
                frame = cv2.resize(frame, (out_w, out_h))

            results = model.track(
                source=inference_frame if counter else frame,
                persist=True,
                tracker=tracker,
                classes=target_classes,
                conf=conf,
                imgsz=imgsz,
                verbose=False,
            )

            result = results[0]
            boxes = result.boxes
            if boxes is not None and boxes.id is not None:
                xyxy_list = boxes.xyxy.cpu().tolist()
                track_ids = boxes.id.int().cpu().tolist()
                class_ids = boxes.cls.int().cpu().tolist()
                confidences = boxes.conf.cpu().tolist()
                stats["tracked_boxes"] += len(track_ids)
                seen_ids.update(track_ids)

                for xyxy, track_id, cls_id, score in zip(
                    xyxy_list, track_ids, class_ids, confidences
                ):
                    vehicle_class = VEHICLE_CLASSES.get(cls_id)
                    if vehicle_class is None:
                        continue

                    if counter:
                        ih, iw = inference_frame.shape[:2]
                        x1,y1,x2,y2 = restore_box((xyxy[0]/iw, xyxy[1]/ih, xyxy[2]/iw, xyxy[3]/ih), rotation)
                        x1,y1,x2,y2 = int(x1*out_w),int(y1*out_h),int(x2*out_w),int(y2*out_h)
                    else:
                        x1, y1, x2, y2 = map(int, xyxy)
                    cx = (x1 + x2) // 2
                    cy = (y1 + y2) // 2

                    prev_y = previous_cy.get(track_id)
                    previous_cy[track_id] = cy

                    direction = None
                    adaptive_event = None
                    if counter is not None:
                        adaptive_event = counter.update(track_id, frame_index, (cx/out_w, cy/out_h),
                                                        vehicle_class, float(score))
                        if adaptive_event:
                            direction = adaptive_event["direction"]
                            vehicle_class = adaptive_event["vehicle_class"]
                            score = adaptive_event["confidence"]
                    elif prev_y is not None and track_id not in counted_ids:
                        if prev_y < line_y <= cy:
                            direction = "southbound"
                        elif prev_y > line_y >= cy:
                            direction = "northbound"

                    if direction is not None:
                        counted_ids.add(track_id)
                        counts[vehicle_class] += 1
                        event = build_event(
                            camera_id=camera_id,
                            video_source=video_path.name,
                            frame_index=frame_index,
                            fps=fps,
                            track_id=track_id,
                            vehicle_class=vehicle_class,
                            confidence=float(score),
                            direction=direction,
                        )
                        if adaptive_event:
                            event.update(adaptive_event, schema_version=2, counting_mode=effective_mode)
                        stats["counted_passages"] += 1
                        yield event

                    if writer is not None:
                        color = CLASS_COLORS.get(vehicle_class, (255, 255, 255))
                        cv2.rectangle(frame, (x1, y1), (x2, y2), color, 2)
                        cv2.circle(frame, (cx, cy), 4, color, -1)
                        label = f"#{track_id} {vehicle_class} {score:.2f}"
                        cv2.putText(
                            frame,
                            label,
                            (x1, max(18, y1 - 6)),
                            cv2.FONT_HERSHEY_SIMPLEX,
                            0.5,
                            color,
                            2,
                        )

            if writer is not None:
                if counter:
                    import numpy as np
                    for gate in counter.config["gates"]:
                        pts = np.array([(round(x*out_w), round(y*out_h)) for x,y in gate["points"]], dtype=np.int32)
                        cv2.polylines(frame, [pts], gate["type"] == "zone", (0, 0, 255), 2)
                _draw_overlay(frame, None if counter else line_y, counts, frame_index)
                if effective_mode == "automatic_fallback":
                    cv2.putText(frame, "Automatic fallback", (12, 125), cv2.FONT_HERSHEY_SIMPLEX,
                                .6, (0, 220, 255), 2)
                writer.write(frame)
            if progress_callback is not None and frame_index % 10 == 0:
                progress_callback(frame_index, total_frames)
    finally:
        cap.release()
        if writer is not None:
            writer.release()
        if stats_callback:
            stats.update(unique_track_ids=len(seen_ids), rejected_gaps=counter.rejected_gaps if counter else 0,
                         reassociations=counter.reassociations if counter else 0)
            if counter and effective_mode != "automatic_fallback":
                stats["counting_config"] = counter.config
            if calibration:
                stats["calibration"] = calibration.get("regions")
                if effective_mode == "automatic_fallback":
                    stats["fallback_reason"] = "Trajectoires insuffisantes ou ambiguës pour une ligne commune."
            stats_callback(stats)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SmartTraffic AI - Détection, suivi et comptage de véhicules"
    )
    parser.add_argument(
        "--video",
        default="data/raw_videos/vehicles.mp4",
        help="Chemin de la vidéo source.",
    )
    parser.add_argument(
        "--model",
        default="vision/models/yolov8n.pt",
        help="Chemin du modèle YOLOv8 (.pt).",
    )
    parser.add_argument("--camera-id", default="cam_01", help="Identifiant caméra.")
    parser.add_argument("--conf", type=float, default=0.30, help="Seuil de confiance.")
    parser.add_argument("--imgsz", type=int, default=640, help="Taille d'inférence YOLO.")
    parser.add_argument("--counting-mode", choices=("legacy", "auto", "manual"), default="legacy")
    parser.add_argument("--counting-config", help="Configuration JSON des lignes ou zones en mode manual.")
    parser.add_argument("--stats-json", help="Enregistrer les diagnostics de comptage.")
    parser.add_argument(
        "--line-ratio",
        type=float,
        default=0.60,
        help="Position verticale relative de la ligne de comptage (0 à 1).",
    )
    parser.add_argument(
        "--max-frames",
        type=int,
        default=None,
        help="Limiter le nombre d'images traitées (pratique pour tester sur CPU).",
    )
    parser.add_argument(
        "--save-json",
        default=None,
        help="Fichier de sortie JSONL pour enregistrer les événements comptés.",
    )
    parser.add_argument(
        "--save-video",
        default=None,
        help="Chemin optionnel pour sauvegarder la vidéo annotée.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    counts: Counter = Counter()
    directions: Counter = Counter()
    json_file = None

    try:
        if args.save_json:
            out_json = Path(args.save_json)
            out_json.parent.mkdir(parents=True, exist_ok=True)
            json_file = out_json.open("w", encoding="utf-8")

        print(f"Analyse de {args.video} (conf={args.conf}, imgsz={args.imgsz})...")
        for event in iter_vehicle_events(
            video_path=args.video,
            model_path=args.model,
            camera_id=args.camera_id,
            conf=args.conf,
            imgsz=args.imgsz,
            line_ratio=args.line_ratio,
            max_frames=args.max_frames,
            save_video_path=args.save_video,
            counting_mode=args.counting_mode,
            counting_config=load_config(args.counting_config) if args.counting_config else None,
            stats_callback=(lambda stats: Path(args.stats_json).write_text(
                json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")) if args.stats_json else None,
        ):
            counts[event["vehicle_class"]] += 1
            directions[event["direction"]] += 1
            line = json.dumps(event, ensure_ascii=False)
            print(line)
            if json_file is not None:
                json_file.write(line + "\n")
    finally:
        if json_file is not None:
            json_file.close()

    total = sum(counts.values())
    print("\n=== Résumé du comptage ===")
    print(f"Total véhicules comptés : {total}")
    print(f"Par classe              : {dict(counts)}")
    print(f"Par direction           : {dict(directions)}")
    if args.save_json:
        print(f"Événements enregistrés  : {args.save_json}")
    if args.save_video:
        print(f"Vidéo annotée générée   : {args.save_video}")


if __name__ == "__main__":
    main()
