"""État persistant des analyses vidéo locales."""

import json
from collections import Counter, deque
from pathlib import Path
import re
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parent.parent
JOBS = ROOT / "data" / "app_jobs"
TERMINAL = {"completed", "partial", "failed", "interrupted", "needs_configuration"}


def now():
    return datetime.now(timezone.utc).isoformat()


def job_dir(job_id):
    if not re.fullmatch(r"[0-9a-f]{32}", job_id):
        raise ValueError("Identifiant de tâche invalide")
    return JOBS / job_id


def read_job(job_id):
    return json.loads((job_dir(job_id) / "job.json").read_text(encoding="utf-8"))


def write_job(job_id, data):
    directory = job_dir(job_id)
    temporary = directory / "job.tmp"
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(directory / "job.json")


def update_job(job_id, **changes):
    data = read_job(job_id)
    data.update(changes)
    data["updated_at"] = now()
    write_job(job_id, data)
    return data


def event_details(job_id, limit=200):
    path = job_dir(job_id) / "events.jsonl"
    recent = deque(maxlen=limit)
    total = 0
    confidence_sum = 0.0
    categories = Counter()
    directions = Counter()
    class_directions = Counter()
    if path.exists():
        with path.open(encoding="utf-8") as source:
            for line in source:
                if not line.strip():
                    continue
                event = json.loads(line)
                recent.append(event)
                total += 1
                confidence_sum += float(event.get("confidence", 0))
                category = event.get("vehicle_class")
                direction = event.get("direction")
                if category:
                    categories[category] += 1
                if direction:
                    directions[direction] += 1
                if category and direction:
                    class_directions[(category, direction)] += 1
    return {"total": total, "mean_confidence": confidence_sum / total if total else None,
            "categories": dict(categories), "direction_counts": dict(directions),
            "class_direction_counts": [{"vehicle_class": c, "direction": d, "count": n}
                                       for (c, d), n in sorted(class_directions.items())],
            "events": list(reversed(recent))}
