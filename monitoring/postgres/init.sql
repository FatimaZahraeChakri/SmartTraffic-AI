CREATE DATABASE superset;

CREATE TABLE traffic_history (
  seq_idx integer, event_time timestamp, day_of_week text, hour integer,
  car_count integer, bike_count integer, bus_count integer, truck_count integer,
  total_vehicles integer, traffic_situation text
);
CREATE TABLE traffic_events (
  event_id text, camera_id text, event_time timestamp, vehicle_class text,
  direction text, confidence double precision, counting_gate_id text, counting_mode text,
  schema_version integer, direction_dx double precision, direction_dy double precision
);
CREATE TABLE traffic_predictions (
  seq_idx integer, observation_time timestamp, actual text, predicted text, is_correct integer
);
CREATE TABLE model_metrics (
  model text, accuracy double precision, f1_macro double precision,
  f1_weighted double precision, f1_high double precision, f1_heavy double precision
);
CREATE TABLE pipeline_publications (
  published_at timestamptz DEFAULT now(), history_rows integer, event_rows integer,
  prediction_rows integer, duration_seconds double precision
);
