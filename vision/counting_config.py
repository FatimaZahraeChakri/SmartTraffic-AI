"""Configuration normalisée des lignes et zones de comptage."""

import json
import math
import re
from pathlib import Path

CARDINAL_DIRECTIONS = ("left_to_right", "right_to_left", "top_to_bottom", "bottom_to_top", "diagonal")
ALL_DIRECTIONS = ("northbound", "southbound", *CARDINAL_DIRECTIONS)


def validate_config(config):
    if not isinstance(config, dict) or not isinstance(config.get("gates"), list):
        raise ValueError("Une liste de lignes ou zones est requise.")
    if not 1 <= len(config["gates"]) <= 50:
        raise ValueError("Définir entre 1 et 50 lignes ou zones.")
    gates, ids = [], set()
    for gate in config["gates"]:
        name = gate.get("id", "")
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,40}", name) or name in ids:
            raise ValueError("Chaque ligne ou zone doit avoir un identifiant unique.")
        ids.add(name)
        kind = gate.get("type", "line")
        points = gate.get("points", [])
        if kind not in ("line", "zone") or (kind == "line" and len(points) != 2) or (kind == "zone" and len(points) < 3):
            raise ValueError("Une ligne exige deux points et une zone au moins trois points.")
        normalized = []
        for point in points:
            if not isinstance(point, (list, tuple)) or len(point) != 2:
                raise ValueError("Point invalide.")
            x, y = map(float, point)
            if not all(math.isfinite(v) and 0 <= v <= 1 for v in (x, y)):
                raise ValueError("Les coordonnées doivent être comprises entre 0 et 1.")
            normalized.append([x, y])
        if len({tuple(p) for p in normalized}) < len(normalized):
            raise ValueError("Les points doivent être distincts.")
        if kind == "zone":
            area = sum(a[0]*b[1]-b[0]*a[1] for a,b in zip(normalized, normalized[1:]+normalized[:1]))
            if abs(area) < 0.0001:
                raise ValueError("La zone doit avoir une surface.")
        gates.append({"id": name, "type": kind, "points": normalized})
    return {"gates": gates, "settings": validate_settings(config.get("settings", {}))}


def validate_settings(settings):
    if not isinstance(settings, dict):
        raise ValueError("Paramètres de comptage invalides.")
    defaults = {"min_observations": 6, "side_confirmations": 2, "max_gap": 2,
                "margin": 0.012, "min_displacement": 0.035,
                "reassociate_gap": 8, "reassociate_radius": 0.025}
    bounds = {"min_observations": (2, 120), "side_confirmations": (1, 10),
              "max_gap": (0, 15), "margin": (0.001, 0.1), "min_displacement": (0.001, 0.5),
              "reassociate_gap": (0, 30), "reassociate_radius": (0.001, 0.1)}
    for key, default in defaults.items():
        value = settings.get(key, default)
        value = int(value) if isinstance(default, int) else float(value)
        if not bounds[key][0] <= value <= bounds[key][1]:
            raise ValueError(f"Paramètre {key} hors limites.")
        defaults[key] = value
    return defaults


def load_config(path):
    return validate_config(json.loads(Path(path).read_text(encoding="utf-8")))
