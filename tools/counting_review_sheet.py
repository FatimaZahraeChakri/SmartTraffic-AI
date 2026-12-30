"""Crée une planche des images proches des passages pour vérification visuelle."""

import argparse
import json
from pathlib import Path

import cv2
import numpy as np


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("video", help="Vidéo annotée par le détecteur.")
    parser.add_argument("events", help="Événements JSONL de la même exécution.")
    parser.add_argument("output")
    args = parser.parse_args()
    events = [json.loads(line) for line in Path(args.events).read_text(encoding="utf-8").splitlines() if line.strip()]
    cap = cv2.VideoCapture(args.video)
    if not cap.isOpened():
        raise RuntimeError("Vidéo annotée illisible.")
    tiles = []
    try:
        for event in events:
            for offset in (-4, 0, 4):
                frame_no = max(1, event["frame_index"] + offset)
                cap.set(cv2.CAP_PROP_POS_FRAMES, frame_no-1)
                ok, frame = cap.read()
                if not ok:
                    continue
                tile = cv2.resize(frame, (480, 270))
                cv2.rectangle(tile, (0, 245), (480, 270), (20,20,20), -1)
                cv2.putText(tile, f"f{frame_no} | ID {event['track_id']} | {offset:+d}",
                            (8, 263), cv2.FONT_HERSHEY_SIMPLEX, .48, (255,255,255), 1)
                tiles.append(tile)
    finally:
        cap.release()
    if not tiles:
        raise ValueError("Aucun événement à afficher.")
    while len(tiles) % 3:
        tiles.append(np.zeros_like(tiles[0]))
    sheet = np.vstack([np.hstack(tiles[i:i+3]) for i in range(0, len(tiles), 3)])
    if not cv2.imwrite(args.output, sheet):
        raise RuntimeError("Écriture de la planche impossible.")


if __name__ == "__main__":
    main()
