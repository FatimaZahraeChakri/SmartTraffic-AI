"""Orientation d'inférence et retour dans le repère de la vidéo."""

import cv2


def rotate_frame(frame, degrees):
    if degrees == 0:
        return frame
    return cv2.rotate(frame, {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180,
                              270: cv2.ROTATE_90_COUNTERCLOCKWISE}[degrees])


def restore_box(box, degrees):
    """Convertit une boîte normalisée après rotation en boîte originale normalisée."""
    x1, y1, x2, y2 = box
    def inverse(x, y):
        if degrees == 90:
            return y, 1-x
        if degrees == 180:
            return 1-x, 1-y
        if degrees == 270:
            return 1-y, x
        return x, y
    points = [inverse(x, y) for x in (x1, x2) for y in (y1, y2)]
    return (min(p[0] for p in points), min(p[1] for p in points),
            max(p[0] for p in points), max(p[1] for p in points))


def estimate_orientation(video_path, model_path, conf=.30, imgsz=640):
    """Choisit une rotation si le gain de confiance cumulé est suffisamment net."""
    from ultralytics import YOLO
    cap = cv2.VideoCapture(str(video_path))
    if not cap.isOpened():
        raise RuntimeError("Vidéo illisible pour la calibration d'orientation.")
    total = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))
    frames = []
    try:
        for fraction in (.1, .35, .6, .85):
            cap.set(cv2.CAP_PROP_POS_FRAMES, max(0, int((total-1)*fraction)))
            ok, frame = cap.read()
            if ok:
                frames.append(frame)
    finally:
        cap.release()
    if not frames:
        return 0, {}
    return estimate_frames_orientation(frames, YOLO(str(model_path)), conf, imgsz)


def estimate_frames_orientation(frames, model, conf=.30, imgsz=640):
    scores = {}
    for degrees in (0, 90, 180, 270):
        results = model.predict([rotate_frame(f, degrees) for f in frames], classes=[2,3,5,7],
                                conf=conf, imgsz=imgsz, verbose=False, save=False)
        scores[degrees] = sum(sum(sorted(r.boxes.conf.cpu().tolist(), reverse=True)[:20])
                              for r in results if r.boxes is not None)
    best = max(scores, key=scores.get)
    if scores[best] < max(3.0, scores[0]*1.2):
        best = 0
    return best, {str(k): round(v, 2) for k,v in scores.items()}
