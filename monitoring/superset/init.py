"""Initialise les objets Superset de façon idempotente."""

import json

from superset import db
from superset.app import create_app

app = create_app()

with app.app_context():
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    sm = app.appbuilder.sm
    if not sm.find_user(username="admin"):
        sm.add_user("admin", "SmartTraffic", "Admin", "admin@smarttraffic.local",
                    sm.find_role("Admin"), "smarttraffic")
    db.session.commit()

    database = db.session.query(Database).filter_by(database_name="SmartTraffic").one_or_none()
    if database is None:
        database = Database(database_name="SmartTraffic",
                            sqlalchemy_uri="postgresql+psycopg2://smarttraffic:smarttraffic@postgres:5432/smarttraffic")
        db.session.add(database)
        db.session.commit()

    datasets = {}
    for name in ("traffic_history", "traffic_events", "traffic_predictions", "model_metrics"):
        dataset = db.session.query(SqlaTable).filter_by(table_name=name, database_id=database.id).one_or_none()
        if dataset is None:
            dataset = SqlaTable(table_name=name, database=database, schema="public")
            db.session.add(dataset)
            db.session.commit()
        dataset.fetch_metadata()
        db.session.commit()
        datasets[name] = dataset

    definitions = [
        ("Trafic historique par heure", "traffic_history", "dist_bar",
         {"groupby": ["hour"], "metrics": [{"expressionType": "SQL", "sqlExpression": "AVG(total_vehicles)", "label": "Véhicules moyens"}]}),
        ("Niveaux de congestion", "traffic_history", "pie",
         {"groupby": ["traffic_situation"], "metric": "count"}),
        ("Véhicules par caméra", "traffic_events", "table",
         {"groupby": ["camera_id", "vehicle_class"], "metrics": ["count"], "query_mode": "aggregate"}),
        ("Prévisions sur le test historique", "traffic_predictions", "table",
         {"groupby": ["actual", "predicted"], "metrics": ["count"], "query_mode": "aggregate"}),
        ("Comparaison des modèles", "model_metrics", "table",
         {"all_columns": ["model", "accuracy", "f1_macro", "f1_weighted", "f1_high", "f1_heavy"], "query_mode": "raw"}),
    ]
    charts = []
    for title, table, viz, params in definitions:
        chart = db.session.query(Slice).filter_by(slice_name=title).one_or_none()
        if chart is None:
            dataset = datasets[table]
            params.update({"viz_type": viz, "datasource": f"{dataset.id}__table",
                           "adhoc_filters": [], "row_limit": 1000})
            chart = Slice(slice_name=title, viz_type=viz, datasource_type="table",
                          datasource_id=dataset.id, params=json.dumps(params))
            db.session.add(chart)
            db.session.commit()
        charts.append(chart)

    dashboard = db.session.query(Dashboard).filter_by(slug="smarttraffic").one_or_none()
    if dashboard is None:
        dashboard = Dashboard(dashboard_title="SmartTraffic — Décisionnel", slug="smarttraffic",
                              published=True, json_metadata="{}")
        db.session.add(dashboard)
    dashboard.slices = charts
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "parents": ["ROOT_ID"], "children": []},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": dashboard.dashboard_title}},
    }
    for index, chart in enumerate(charts):
        row_id, chart_id = f"ROW-{index}", f"CHART-{index}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"id": row_id, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"],
                            "children": [chart_id], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        position[chart_id] = {"id": chart_id, "type": "CHART", "parents": ["ROOT_ID", "GRID_ID", row_id],
                              "children": [], "meta": {"chartId": chart.id, "sliceName": chart.slice_name,
                                                       "width": 12, "height": 40}}
    dashboard.position_json = json.dumps(position)
    db.session.commit()
    print("Dashboard SmartTraffic initialisé")
