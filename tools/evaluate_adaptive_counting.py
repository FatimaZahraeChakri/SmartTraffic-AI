"""Compare les compteurs sur les mêmes sorties YOLO/ByteTrack, sans publier dans Kafka."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cv2
from ultralytics import YOLO
from vision.adaptive_counting import AdaptiveCounter
from vision.scene_calibration import propose_from_tracks
from vision.trajectory import Trajectory, distance
from vision.orientation import estimate_frames_orientation, restore_box, rotate_frame


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("video")
    parser.add_argument("--model", default="vision/models/yolov8n.pt")
    parser.add_argument("--frames", type=int, default=240)
    parser.add_argument("--rotate", type=int, choices=(0, 90, 180, 270), default=0)
    parser.add_argument("--flip", action="store_true")
    parser.add_argument("--correct-orientation", action="store_true")
    parser.add_argument("--axis", choices=("x", "y"), default="x")
    parser.add_argument("--output")
    args = parser.parse_args()
    cap = cv2.VideoCapture(args.video)
    if not cap.isOpened():
        raise RuntimeError("Vidéo illisible.")
    model = YOLO(args.model)
    raw = [0]

    def capture(predictor):
        raw[0] += sum(len(r.boxes) for r in predictor.results if r.boxes is not None)

    model.add_callback("on_predict_postprocess_end", capture)
    observations = []
    tracks = {}
    tracked_boxes = 0
    rotation = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}
    classes = {2:"car", 3:"motorcycle", 5:"bus", 7:"truck"}
    correction, scores = 0, {}
    if args.correct_orientation:
        samples = []
        for i in range(4):
            cap.set(cv2.CAP_PROP_POS_FRAMES, int(max(0, cap.get(cv2.CAP_PROP_FRAME_COUNT)-1)*(.1,.35,.6,.85)[i]))
            ok, frame = cap.read()
            if ok:
                if args.rotate:
                    frame = cv2.rotate(frame, rotation[args.rotate])
                if args.flip:
                    frame = cv2.flip(frame, 1)
                samples.append(frame)
        if samples:
            correction, scores = estimate_frames_orientation(samples, model)
        cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
    try:
        for frame_no in range(1, args.frames+1):
            ok, frame = cap.read()
            if not ok:
                break
            if args.rotate:
                frame = cv2.rotate(frame, rotation[args.rotate])
            if args.flip:
                frame = cv2.flip(frame, 1)
            frame = rotate_frame(frame, correction)
            h, w = frame.shape[:2]
            result = model.track(frame, persist=True, tracker="bytetrack.yaml", classes=list(classes),
                                 conf=.30, imgsz=640, verbose=False, save=False)[0]
            boxes = result.boxes
            if boxes is None or boxes.id is None:
                continue
            for box, tid, cls, conf in zip(boxes.xyxy.cpu().tolist(), boxes.id.int().cpu().tolist(),
                                           boxes.cls.int().cpu().tolist(), boxes.conf.cpu().tolist()):
                if cls not in classes:
                    continue
                x1,y1,x2,y2 = restore_box((box[0]/w,box[1]/h,box[2]/w,box[3]/h), correction)
                point = ((x1+x2)/2, (y1+y2)/2)
                observations.append((tid, frame_no, point, classes[cls], conf))
                tracks.setdefault(tid, Trajectory()).add(frame_no, point, classes[cls], conf)
                tracked_boxes += 1
    finally:
        cap.release()
    moving = []
    for track in tracks.values():
        pts = list(track.points)
        if track.observations >= 8 and distance(pts[0][1], pts[-1][1]) >= .06:
            moving.append((pts[0][1], pts[-1][1], pts[len(pts)//2][1]))
    proposal = propose_from_tracks(moving)
    manual = {"gates":[{"id":"manual_center", "type":"line",
                         "points": [[.5,0],[.5,1]] if args.axis=="x" else [[0,.5],[1,.5]]}]}
    configs = {"manual": manual}
    if proposal["config"]:
        configs["automatic"] = proposal["config"]
    counters = {name: AdaptiveCounter(cfg) for name,cfg in configs.items()}
    results = {name: {"passages":0, "classes":Counter(), "directions":Counter(), "ids":set(),
                      "duplicate_ids":0} for name in ["legacy", *counters]}
    prev = {}
    for tid, frame, point, cls, conf in observations:
        direction = None
        if tid in prev and tid not in results["legacy"]["ids"]:
            if prev[tid] < .6 <= point[1]:
                direction = "southbound"
            elif prev[tid] > .6 >= point[1]:
                direction = "northbound"
        prev[tid] = point[1]
        events = {"legacy": {"vehicle_class":cls, "direction":direction} if direction else None}
        events.update({name: counter.update(tid, frame, point, cls, conf) for name,counter in counters.items()})
        for name, event in events.items():
            if not event:
                continue
            row = results[name]
            row["duplicate_ids"] += int(tid in row["ids"])
            row["ids"].add(tid)
            row["passages"] += 1
            row["classes"][event["vehicle_class"]] += 1
            row["directions"][event["direction"]] += 1
    for row in results.values():
        row["unique_counted_ids"] = len(row.pop("ids"))
    report = {"video":args.video, "rotation":args.rotate, "flip":args.flip, "frames_requested":args.frames,
              "yolo_detections":raw[0], "tracked_boxes":tracked_boxes, "unique_track_ids":len(tracks),
              "inference_rotation":correction, "orientation_scores":scores,
              "moving_tracks":len(moving), "automatic_available":bool(proposal["config"]),
              "results":results, "note":"Calibration sur les mêmes images. Sans annotations, les passages manqués et doublons physiques restent inconnus."}
    output = json.dumps(report, indent=2, ensure_ascii=False)
    print(output)
    if args.output:
        Path(args.output).write_text(output, encoding="utf-8")


if __name__ == "__main__":
    main()
