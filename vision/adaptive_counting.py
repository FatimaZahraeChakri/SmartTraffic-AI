"""Franchissements confirmés de segments ou de zones polygonales."""

from dataclasses import dataclass
import math

from vision.counting_config import validate_config, validate_settings
from vision.trajectory import Trajectory, direction_name, distance


def cross(a, b, p):
    return (b[0]-a[0])*(p[1]-a[1]) - (b[1]-a[1])*(p[0]-a[0])


def signed_distance(a, b, p):
    return cross(a, b, p) / max(distance(a, b), 1e-12)


def intersects(a, b, c, d):
    # L'intersection doit se trouver sur les deux segments finis.
    ab_c, ab_d, cd_a, cd_b = cross(a,b,c), cross(a,b,d), cross(c,d,a), cross(c,d,b)
    return ab_c*ab_d <= 0 and cd_a*cd_b <= 0 and (
        max(min(a[0],b[0]),min(c[0],d[0])) <= min(max(a[0],b[0]),max(c[0],d[0])) + 1e-9 and
        max(min(a[1],b[1]),min(c[1],d[1])) <= min(max(a[1],b[1]),max(c[1],d[1])) + 1e-9)


def inside_polygon(p, points):
    inside = False
    x, y = p
    for a, b in zip(points, points[1:]+points[:1]):
        if (a[1] > y) != (b[1] > y) and x < (b[0]-a[0])*(y-a[1])/(b[1]-a[1])+a[0]:
            inside = not inside
    return inside


@dataclass
class GateState:
    stable: int = 0
    candidate: int = 0
    run: int = 0
    anchor: tuple | None = None
    crossed: bool = False
    entry_seen: bool = False


class AdaptiveCounter:
    """Un passage maximum par ID et par analyse, même avec plusieurs lignes."""

    def __init__(self, config=None, *, trajectory_only=False):
        self.config = ({"gates": [], "settings": validate_settings({})} if trajectory_only
                       else validate_config(config))
        self.tracks = {}
        self.states = {}
        self.last_frame = {}
        self.counted = set()
        self.rejected_gaps = 0
        self.aliases = {}
        self.reassociations = 0

    def _associate(self, track_id, frame, point, vehicle_class):
        if track_id in self.aliases:
            return self.aliases[track_id]
        settings = self.config["settings"]
        candidates = []
        for old_id, last in self.last_frame.items():
            gap = frame-last
            track = self.tracks.get(old_id)
            if not 2 <= gap <= settings["reassociate_gap"] or not track or len(track.points) < 4:
                continue
            if track.vehicle_class != vehicle_class:
                continue
            (f0, p0), (f1, p1) = list(track.points)[-2:]
            if f1 <= f0:
                continue
            predicted = tuple(p1[i] + (p1[i]-p0[i]) * gap / (f1-f0) for i in (0, 1))
            if distance(predicted, point) <= settings["reassociate_radius"]:
                candidates.append(old_id)
        canonical = candidates[0] if len(candidates) == 1 else track_id
        if canonical != track_id:
            self.reassociations += 1
        self.aliases[track_id] = canonical
        return canonical

    def observe(self, track_id, frame, point, vehicle_class, confidence):
        settings = self.config["settings"]
        track_id = self._associate(track_id, frame, point, vehicle_class)
        last = self.last_frame.get(track_id)
        if last is not None and frame <= last:
            return None
        if last is not None and frame-last > settings["max_gap"] + 1:
            # Une réapparition après une longue absence ne valide aucun franchissement.
            self.tracks.pop(track_id, None)
            for gate in self.config["gates"]:
                self.states.pop((track_id, gate["id"]), None)
            self.rejected_gaps += 1
        self.last_frame[track_id] = frame
        track = self.tracks.setdefault(track_id, Trajectory())
        track.add(frame, point, vehicle_class, confidence)
        return track_id, track

    def update(self, track_id, frame, point, vehicle_class, confidence):
        observation = self.observe(track_id, frame, point, vehicle_class, confidence)
        if observation is None:
            return None
        track_id, track = observation
        settings = self.config["settings"]
        if track_id in self.counted:
            return None
        for gate in self.config["gates"]:
            state = self.states.setdefault((track_id, gate["id"]), GateState())
            if gate["type"] == "line":
                a, b = gate["points"]
                d = signed_distance(a, b, point)
                side = 1 if d > settings["margin"] else -1 if d < -settings["margin"] else 0
            else:
                side = 1 if inside_polygon(point, gate["points"]) else -1
            if not side:
                state.candidate = 0
                state.run = 0
                continue
            if side == state.candidate:
                state.run += 1
            else:
                state.candidate, state.run = side, 1
            if state.stable == 0 and state.run >= settings["side_confirmations"]:
                state.stable, state.anchor = side, point
            if state.stable == side:
                state.anchor = point
                state.crossed = False
            elif state.stable and state.anchor is not None:
                if gate["type"] == "line" and intersects(state.anchor, point, *gate["points"]):
                    state.crossed = True
                if state.run < settings["side_confirmations"]:
                    continue
                old_side = state.stable
                state.stable, state.anchor = side, point
                if gate["type"] == "zone":
                    if old_side == -1 and side == 1:
                        state.entry_seen = True
                    ready = old_side == 1 and side == -1 and state.entry_seen
                    if ready:
                        state.entry_seen = False
                else:
                    ready = state.crossed
                    state.crossed = False
                dx, dy = track.displacement()
                if (ready and track.observations >= settings["min_observations"] and
                        math.hypot(dx, dy) >= settings["min_displacement"]):
                    self.counted.add(track_id)
                    return {"vehicle_class": track.vehicle_class, "confidence": round(track.confidence, 3),
                            "direction": direction_name(dx, dy), "counting_gate_id": gate["id"],
                            "direction_vector": {"dx": round(dx, 5), "dy": round(dy, 5)}}
        return None


class TrajectoryFallbackCounter(AdaptiveCounter):
    """Valide un déplacement continu sans imposer de ligne à une scène ambiguë."""

    def __init__(self):
        super().__init__(trajectory_only=True)
        self.confirmations = {}

    def update(self, track_id, frame, point, vehicle_class, confidence):
        observation = self.observe(track_id, frame, point, vehicle_class, confidence)
        if observation is None:
            return None
        track_id, track = observation
        if track_id in self.counted or len(track.points) < 8:
            return None
        # Moyennes par blocs pour limiter le bruit des centres des boîtes.
        points = [p for _, p in list(track.points)[-32:]]
        blocks = [tuple(sum(p[i] for p in points[j:j+4])/len(points[j:j+4])
                        for i in (0, 1)) for j in range(0, len(points), 4)]
        dx, dy = blocks[-1][0]-blocks[0][0], blocks[-1][1]-blocks[0][1]
        travel = sum(distance(a, b) for a,b in zip(blocks, blocks[1:]))
        displacement = math.hypot(dx, dy)
        if displacement < .06 or not travel or displacement/travel < .65:
            self.confirmations.pop(track_id, None)
            return None
        previous, run, last = self.confirmations.get(track_id, ((dx, dy), 0, frame))
        run = run+1 if frame-last == 1 and previous[0]*dx + previous[1]*dy > 0 else 1
        self.confirmations[track_id] = ((dx, dy), run, frame)
        if run < 3:
            return None
        self.counted.add(track_id)
        return {"vehicle_class": track.vehicle_class, "confidence": round(track.confidence, 3),
                "direction": direction_name(dx, dy), "counting_gate_id": "trajectory_fallback",
                "direction_vector": {"dx": round(dx, 5), "dy": round(dy, 5)}}
