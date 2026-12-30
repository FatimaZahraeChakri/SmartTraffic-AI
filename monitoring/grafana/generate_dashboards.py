"""Génère les tableaux Grafana versionnés à partir des requêtes SQL."""

import json
from pathlib import Path

ROOT = Path(__file__).parent / "dashboards"
DS = {"type": "postgres", "uid": "smarttraffic-postgres"}


def dashboard(uid, title, definitions):
    panels = []
    for i, (name, kind, query) in enumerate(definitions):
        panels.append({
            "id": i + 1, "title": name, "type": kind, "datasource": DS,
            "gridPos": {"x": (i % 2) * 12, "y": (i // 2) * 8, "w": 12, "h": 8},
            "targets": [{"refId": "A", "datasource": DS, "rawSql": query,
                         "rawQuery": True, "format": "time_series" if kind == "timeseries" else "table"}],
            "fieldConfig": {"defaults": {}, "overrides": []},
        })
    return {"uid": uid, "title": title, "schemaVersion": 40, "version": 1,
            "refresh": "30s", "time": {"from": "now-24h", "to": "now"}, "panels": panels}


def main():
    boards = {
        "operations": dashboard("smarttraffic-operations", "SmartTraffic — Publications", [
            ("Événements du dernier instantané", "stat",
             "SELECT count(*) AS events FROM traffic_events"),
            ("Dernière publication", "table",
             "SELECT * FROM pipeline_publications ORDER BY published_at DESC LIMIT 1"),
            ("Volumes publiés", "timeseries",
             'SELECT published_at AS "time", history_rows, event_rows, prediction_rows FROM pipeline_publications WHERE $__timeFilter(published_at) ORDER BY published_at'),
            ("Durée des publications (s)", "timeseries",
             'SELECT published_at AS "time", duration_seconds FROM pipeline_publications WHERE $__timeFilter(published_at) ORDER BY published_at'),
            ("Comptages par caméra", "table",
             "SELECT camera_id, vehicle_class, count(*) AS vehicles, round(avg(confidence)::numeric, 3) AS confidence FROM traffic_events GROUP BY 1,2 ORDER BY 1,2"),
            ("Qualité des modèles", "table",
             "SELECT * FROM model_metrics ORDER BY f1_macro DESC"),
        ]),
    }
    ROOT.mkdir(parents=True, exist_ok=True)
    for name, board in boards.items():
        (ROOT / f"{name}.json").write_text(json.dumps(board, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
