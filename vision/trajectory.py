"""Positions normalisées et estimation robuste du déplacement."""

from collections import deque
from dataclasses import dataclass, field
import math


def distance(a, b):
    return math.hypot(b[0]-a[0], b[1]-a[1])


def direction_name(dx, dy):
    length = math.hypot(dx, dy)
    if length < 1e-9:
        return "diagonal"
    if abs(dx) >= 2 * abs(dy):
        return "left_to_right" if dx > 0 else "right_to_left"
    if abs(dy) >= 2 * abs(dx):
        return "top_to_bottom" if dy > 0 else "bottom_to_top"
    return "diagonal"


@dataclass
class Trajectory:
    points: deque = field(default_factory=lambda: deque(maxlen=120))
    observations: int = 0
    class_votes: dict = field(default_factory=dict)
    confidence_sum: float = 0.0

    def add(self, frame, point, vehicle_class, confidence):
        self.points.append((frame, tuple(point)))
        self.observations += 1
        self.class_votes[vehicle_class] = self.class_votes.get(vehicle_class, 0.0) + confidence
        self.confidence_sum += confidence

    def displacement(self, samples=5):
        pts = [p for _, p in self.points]
        if len(pts) < 2:
            return 0.0, 0.0
        n = min(samples, max(1, len(pts)//3))
        a = tuple(sum(p[i] for p in pts[:n])/n for i in (0, 1))
        b = tuple(sum(p[i] for p in pts[-n:])/n for i in (0, 1))
        return b[0]-a[0], b[1]-a[1]

    @property
    def vehicle_class(self):
        return max(self.class_votes, key=self.class_votes.get) if self.class_votes else "car"

    @property
    def confidence(self):
        return self.confidence_sum / self.observations if self.observations else 0.0
