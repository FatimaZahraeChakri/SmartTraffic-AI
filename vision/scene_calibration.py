"""Propose des lignes à partir de séquences contiguës d'une vidéo fixe."""

import math
from statistics import median

from vision.adaptive_counting import intersects
from vision.counting_config import validate_config
from vision.trajectory import Trajectory, distance
from vision.orientation import rotate_frame, restore_box


def _line_in_rect(center, direction, rect):
    lo, hi = -float("inf"), float("inf")
    for p, v, minimum, maximum in zip(center, direction, rect[:2], rect[2:]):
        if abs(v) < 1e-9:
            if not minimum <= p <= maximum:
                return None
        else:
            a, b = sorted(((minimum-p)/v, (maximum-p)/v))
            lo, hi = max(lo, a), min(hi, b)
    if hi <= lo:
        return None
    return [[max(0, min(1, center[i]+t*direction[i])) for i in (0, 1)] for t in (lo, hi)]


def _propose(tracks, rect, name, minimum):
    if len(tracks) < minimum:
        return None, {"tracks": len(tracks), "reason": "observations insuffisantes"}
    xx = yy = xy = 0.0
    for start, end, center in tracks:
        dx, dy = end[0]-start[0], end[1]-start[1]
        length = math.hypot(dx, dy)
        dx, dy = dx/length, dy/length
        xx += dx*dx
        yy += dy*dy
        xy += dx*dy
    coherence = math.hypot(xx-yy, 2*xy)/(xx+yy)
    angle = .5*math.atan2(2*xy, xx-yy)
    center = (median(t[2][0] for t in tracks), median(t[2][1] for t in tracks))
    points = _line_in_rect(center, (-math.sin(angle), math.cos(angle)), rect)
    support = sum(intersects(a, b, *points) for a,b,_ in tracks) if points else 0
    report = {"tracks": len(tracks), "coherence": round(coherence, 3), "crossing_support": support}
    if not points or coherence < .72 or support < max(3, math.ceil(len(tracks)*.15)):
        report["reason"] = "orientation ou franchissements insuffisamment cohérents"
        return None, report
    return {"id": name, "type": "line", "points": points}, report


def propose_from_tracks(tracks):
    """tracks contient (début, fin, milieu) pour des trajectoires mobiles fiables."""
    gate, report = _propose(tracks, (0, 0, 1, 1), "auto_01", 12)
    if gate:
        return {"config": validate_config({"gates": [gate]}), "regions": [report]}
    # Les croisements complexes sont examinés par région sans extrapoler les régions pauvres.
    gates, regions = [], []
    for row in range(2):
        for col in range(2):
            rect = (col/2, row/2, (col+1)/2, (row+1)/2)
            local = [t for t in tracks if rect[0] <= t[2][0] < rect[2] and rect[1] <= t[2][1] < rect[3]]
            candidate, detail = _propose(local, rect, f"auto_{row}_{col}", 8)
            regions.append({"region": [*rect], **detail})
            if candidate:
                gates.append(candidate)
    # Une région active ambiguë déclenche le repli par trajectoire.
    ambiguous = any(r["tracks"] >= 4 and "reason" in r for r in regions)
    covered = sum(r["tracks"] for r in regions if "reason" not in r)
    if gates and not ambiguous and covered >= .8 * len(tracks):
        return {"config": validate_config({"gates": gates}), "regions": regions}
    return {"config": None, "regions": regions, "global": report,
            "suggestions": gates}


def calibrate_video(video_path, model_path, conf=.30, imgsz=640, progress=None, rotation=0):
    import cv2
    from ultralytics import YOLO

    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        raise RuntimeError("Vidéo illisible pendant la calibration.")
    model = YOLO(str(model_path))
    total = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))
    length = min(120, total) if total > 0 else 120
    starts = sorted(set(max(0, int((total-length)*fraction)) for fraction in (0, .5, 1)))
    tracks = []
    try:
        for index, start in enumerate(starts):
            cap.set(cv2.CAP_PROP_POS_FRAMES, start)
            if model.predictor and getattr(model.predictor, "trackers", None):
                model.predictor.trackers[0].reset()
            local = {}
            for frame_no in range(length):
                ok, frame = cap.read()
                if not ok:
                    break
                frame = rotate_frame(frame, rotation)
                h, w = frame.shape[:2]
                result = model.track(frame, persist=True, tracker="bytetrack.yaml", classes=[2,3,5,7],
                                     conf=conf, imgsz=imgsz, verbose=False, save=False)[0]
                boxes = result.boxes
                if boxes is not None and boxes.id is not None:
                    for box, tid in zip(boxes.xyxy.cpu().tolist(), boxes.id.int().cpu().tolist()):
                        x1,y1,x2,y2 = restore_box((box[0]/w, box[1]/h, box[2]/w, box[3]/h), rotation)
                        p = ((x1+x2)/2, (y1+y2)/2)
                        local.setdefault(tid, Trajectory()).add(frame_no, p, "vehicle", 1.0)
                if progress and frame_no % 20 == 0:
                    progress(index*length+frame_no, len(starts)*length)
            for trajectory in local.values():
                if trajectory.observations < 8:
                    continue
                dx, dy = trajectory.displacement()
                if math.hypot(dx, dy) < .06:
                    continue
                pts = list(trajectory.points)
                start_p, end_p = pts[0][1], pts[-1][1]
                if distance(start_p, end_p) < .06:
                    continue
                tracks.append((start_p, end_p, pts[len(pts)//2][1]))
    finally:
        cap.release()
    report = propose_from_tracks(tracks)
    return report
