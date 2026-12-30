"""Exécute YOLO, publie dans Kafka et actualise le Lakehouse existant."""

from collections import Counter
import json
import os
import subprocess
import sys
import time

from app.jobs import ROOT, job_dir, now, read_job, update_job


def run_spark(module, *args):
    command = ["docker", "compose", "-f", str(ROOT / "infra/docker-compose.yml"),
               "exec", "-T", "spark", "python", "-m", module, *args]
    try:
        subprocess.run(command, cwd=ROOT, check=True, timeout=1800)
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"Échec de {module} (code {exc.returncode}). Consulter worker.log.") from exc


def convert_video(source, destination):
    import imageio_ffmpeg

    subprocess.run(
        [imageio_ffmpeg.get_ffmpeg_exe(), "-y", "-loglevel", "error", "-i", str(source),
         "-c:v", "libx264", "-pix_fmt", "yuv420p", "-movflags", "+faststart", "-an", str(destination)],
        check=True, timeout=1800,
    )


PIPELINE_STEPS = (
    ("bronze", "Ingestion Kafka vers Bronze", "spark_jobs.streaming.kafka_to_bronze", ("--once",)),
    ("medallion", "Construction Silver et Gold", "spark_jobs.batch.build_medallion", ()),
    ("dashboard", "Publication des tableaux de bord", "spark_jobs.monitoring.publish_dashboard_data", ()),
)


def publish_pipeline(job_id, resume_from=None):
    names = [step[0] for step in PIPELINE_STEPS]
    start = names.index(resume_from) if resume_from in names else 0
    for key, stage, module, args in PIPELINE_STEPS[start:]:
        update_job(job_id, status="publishing", stage=stage, pipeline_step=key)
        run_spark(module, *args)
    update_job(job_id, status="completed", stage="Analyse et publication terminées",
               pipeline_done=True, pipeline_step=None, finished_at=now(), error=None)


def main(job_id, pipeline_only=False):
    from ingestion.kafka_producer import create_producer
    from vision.traffic_detector import iter_vehicle_events

    directory = job_dir(job_id)
    job = read_job(job_id)
    counts = Counter()
    directions = Counter()
    by_class_direction = Counter()
    last_update = 0.0
    producer = None
    try:
        if pipeline_only:
            if not job.get("vision_done"):
                raise ValueError("La détection doit être terminée avant la reprise.")
            publish_pipeline(job_id, resume_from=job.get("pipeline_step"))
            return
        update_job(job_id, status="running", stage="Connexion à Kafka")
        model = ROOT / "vision/models/yolov8n.pt"
        if not model.is_file():
            raise FileNotFoundError("Le modèle vision/models/yolov8n.pt est absent.")
        mode = job.get("counting_mode", "legacy")
        if mode == "manual" and not job.get("counting_config"):
            update_job(job_id, status="needs_configuration", stage="Configurez les lignes ou zones")
            return
        producer = create_producer(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))

        def progress(frame, total):
            nonlocal last_update
            if time.monotonic() - last_update >= 1:
                update_job(job_id, stage="Détection et tracking", frame=frame, total_frames=total,
                           counts=dict(counts), event_count=sum(counts.values()))
                last_update = time.monotonic()

        def save_stats(stats):
            update_job(job_id, vision_stats=stats)

        update_job(job_id, stage="Calibration automatique" if mode == "auto" else "Détection et tracking")
        with (directory / "events.jsonl").open("w", encoding="utf-8") as output:
            for event in iter_vehicle_events(
                directory / job["source_file"], model_path=model, camera_id=job["camera"],
                save_video_path=directory / "annotated_raw.mp4", progress_callback=progress,
                counting_mode=mode, counting_config=job.get("counting_config"), stats_callback=save_stats,
            ):
                # Une nouvelle analyse est une nouvelle observation, même pour une vidéo déjà importée.
                event["event_id"] = f"{job_id}_{event['event_id']}"
                event["video_source"] = job["filename"]
                producer.send(os.getenv("KAFKA_TOPIC", "traffic-events"),
                              key=job["camera"], value=event).get(timeout=15)
                output.write(json.dumps(event, ensure_ascii=False) + "\n")
                output.flush()
                counts[event["vehicle_class"]] += 1
                directions[event["direction"]] += 1
                by_class_direction[(event["vehicle_class"], event["direction"])] += 1
        producer.flush()
        producer.close()
        producer = None
        update_job(job_id, stage="Conversion de la vidéo", counts=dict(counts),
                   direction_counts=dict(directions),
                   class_direction_counts=[{"vehicle_class": c, "direction": d, "count": n}
                                          for (c,d), n in sorted(by_class_direction.items())],
                   event_count=sum(counts.values()), vision_done=True)
        try:
            convert_video(directory / "annotated_raw.mp4", directory / "annotated.mp4")
            update_job(job_id, annotated=True)
        except Exception as exc:
            update_job(job_id, video_warning=f"Conversion vidéo indisponible : {exc}")

        publish_pipeline(job_id)
    except Exception as exc:
        job = read_job(job_id)
        changes = {} if pipeline_only else {"counts": dict(counts), "event_count": sum(counts.values())}
        update_job(job_id, status="partial" if job.get("vision_done") else "failed",
                   stage="Traitement interrompu", error=str(exc), **changes)
        raise
    finally:
        if producer is not None:
            producer.close(timeout=5)


if __name__ == "__main__":
    main(sys.argv[1], pipeline_only="--pipeline-only" in sys.argv[2:])
