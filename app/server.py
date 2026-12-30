"""Serveur local de SmartTraffic AI. Démarrage avec python -m app.server."""

from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from urllib.parse import parse_qs, unquote, urlparse
from uuid import uuid4

from app import data
from app.jobs import JOBS, ROOT, TERMINAL, event_details, job_dir, now, read_job, update_job, write_job

STATIC = Path(__file__).parent / "static"
SAMPLE = ROOT / "data/raw_videos/vehicles.mp4"
EXTENSIONS = {".mp4", ".avi", ".mov", ".mkv"}
MAX_UPLOAD = 1024 * 1024 * 1024
POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="vision")


def execute_job(job_id, pipeline_only=False):
    directory = job_dir(job_id)
    with (directory / "worker.log").open("a", encoding="utf-8") as log:
        command = [sys.executable, "-m", "app.worker", job_id]
        if pipeline_only:
            command.append("--pipeline-only")
        result = subprocess.run(command,
                                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    if result.returncode and read_job(job_id)["status"] not in TERMINAL:
        update_job(job_id, status="failed", stage="Processus arrêté", error="Consulter worker.log.")


def list_jobs():
    jobs = []
    if JOBS.exists():
        for path in JOBS.iterdir():
            if re.fullmatch(r"[0-9a-f]{32}", path.name) and (path / "job.json").is_file():
                jobs.append(read_job(path.name))
    return sorted(jobs, key=lambda j: j["created_at"], reverse=True)


class Handler(BaseHTTPRequestHandler):
    def json_response(self, value, status=200):
        body = json.dumps(value, default=str, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def serve_file(self, path, media=False):
        size = path.stat().st_size
        start, end = 0, size - 1
        partial = False
        if media and self.headers.get("Range"):
            match = re.fullmatch(r"bytes=(\d*)-(\d*)", self.headers["Range"])
            if not match or not any(match.groups()):
                self.send_error(416)
                return
            left, right = match.groups()
            if left:
                start = int(left)
                end = min(int(right), end) if right else end
            else:
                start = max(0, size - int(right))
            if start > end or start >= size:
                self.send_error(416)
                return
            partial = True
        self.send_response(206 if partial else 200)
        self.send_header("Content-Type", mimetypes.guess_type(path.name)[0] or "application/octet-stream")
        self.send_header("Content-Length", str(max(0, end - start + 1)))
        if media:
            self.send_header("Accept-Ranges", "bytes")
        if partial:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        if self.command == "HEAD":
            return
        with path.open("rb") as file:
            file.seek(start)
            remaining = end - start + 1
            while remaining > 0:
                chunk = file.read(min(1024 * 1024, remaining))
                if not chunk:
                    break
                self.wfile.write(chunk)
                remaining -= len(chunk)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlparse(self.path).path
        try:
            static = {"/": "index.html", "/app.js": "app.js", "/style.css": "style.css"}
            if path in static:
                return self.serve_file(STATIC / static[path])
            if path == "/api/overview":
                period = parse_qs(urlparse(self.path).query).get("period", ["all"])[0]
                return self.json_response(data.overview(period))
            if path == "/api/kafka":
                return self.json_response(data.kafka_snapshot())
            if path == "/api/delta":
                return self.json_response(data.delta_status())
            if path == "/api/jobs":
                return self.json_response({"jobs": list_jobs(), "sample_available": SAMPLE.is_file()})
            match = re.fullmatch(r"/api/jobs/([0-9a-f]{32})/events", path)
            if match:
                read_job(match[1])
                return self.json_response(event_details(match[1]))
            match = re.fullmatch(r"/api/jobs/([0-9a-f]{32})", path)
            if match:
                return self.json_response(read_job(match[1]))
            match = re.fullmatch(r"/media/([0-9a-f]{32})/(source|annotated)", path)
            if match:
                job = read_job(match[1])
                name = job["source_file"] if match[2] == "source" else "annotated.mp4"
                return self.serve_file(job_dir(match[1]) / name, media=True)
            self.send_error(404)
        except FileNotFoundError:
            self.send_error(404)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:
            self.json_response({"error": str(exc)}, 503)

    def do_POST(self):
        url = urlparse(self.path)
        resume_auto = re.fullmatch(r"/api/jobs/([0-9a-f]{32})/automatic", url.path)
        if resume_auto:
            try:
                job = read_job(resume_auto[1])
                if job["status"] != "needs_configuration":
                    return self.json_response({"error": "Cette analyse ne peut pas être relancée ainsi."}, 409)
                job = update_job(resume_auto[1], status="queued", stage="En attente",
                                 counting_mode="auto", counting_config=None, error=None)
                POOL.submit(execute_job, resume_auto[1])
                return self.json_response(job, 202)
            except FileNotFoundError:
                return self.send_error(404)
        configure = re.fullmatch(r"/api/jobs/([0-9a-f]{32})/configure", url.path)
        if configure:
            try:
                from vision.counting_config import validate_config
                job = read_job(configure[1])
                if job["status"] != "needs_configuration":
                    return self.json_response({"error": "Cette analyse ne demande pas de configuration."}, 409)
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 65536:
                    raise ValueError("Configuration JSON trop volumineuse ou vide.")
                config = validate_config(json.loads(self.rfile.read(length)))
                job = update_job(configure[1], status="queued", stage="En attente",
                                 counting_mode="manual", counting_config=config, error=None)
                POOL.submit(execute_job, configure[1])
                return self.json_response(job, 202)
            except FileNotFoundError:
                return self.send_error(404)
            except (ValueError, TypeError, KeyError, AttributeError) as exc:
                return self.json_response({"error": str(exc)}, 400)
        retry = re.fullmatch(r"/api/jobs/([0-9a-f]{32})/retry", url.path)
        if retry:
            try:
                job = read_job(retry[1])
                if job["status"] not in {"partial", "interrupted"} or not job.get("vision_done"):
                    return self.json_response({"error": "Reprise indisponible pour cette analyse."}, 409)
                step = job.get("pipeline_step")
                if not step and "publish_dashboard_data" in (job.get("error") or ""):
                    step = "dashboard"
                job = update_job(retry[1], status="queued", stage="Reprise du pipeline",
                                 pipeline_step=step, error=None)
                POOL.submit(execute_job, retry[1], True)
                return self.json_response(job, 202)
            except FileNotFoundError:
                return self.send_error(404)
        if url.path not in ("/api/jobs", "/api/jobs/sample"):
            return self.send_error(404)
        params = parse_qs(url.query)
        mode = params.get("mode", ["auto"])[0]
        if mode not in {"auto", "manual", "legacy"}:
            return self.json_response({"error": "Mode de comptage invalide."}, 400)
        camera = params.get("camera", ["cam_01"])[0]
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,40}", camera):
            return self.json_response({"error": "Identifiant caméra invalide."}, 400)
        sample = url.path.endswith("/sample")
        filename = "vehicles.mp4" if sample else Path(unquote(params.get("filename", [""])[0])).name
        extension = Path(filename).suffix.lower()
        try:
            length = 0 if sample else int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if extension not in EXTENSIONS or (not sample and not 0 < length <= MAX_UPLOAD):
            return self.json_response({"error": "Vidéo MP4, AVI, MOV ou MKV requise, 1 Go maximum."}, 400)
        if sample and not SAMPLE.is_file():
            return self.json_response({"error": "Vidéo de démonstration absente."}, 404)
        job_id = uuid4().hex
        directory = job_dir(job_id)
        directory.mkdir(parents=True)
        source = "source" + extension
        try:
            if sample:
                shutil.copyfile(SAMPLE, directory / source)
            else:
                with (directory / source).open("wb") as out:
                    remaining = length
                    while remaining:
                        chunk = self.rfile.read(min(1024 * 1024, remaining))
                        if not chunk:
                            raise ValueError("Importation interrompue.")
                        out.write(chunk)
                        remaining -= len(chunk)
            job = {"id": job_id, "filename": filename, "source_file": source, "camera": camera,
                   "status": "queued", "stage": "En attente", "created_at": now(),
                   "counting_mode": mode,
                   "counts": {}, "event_count": 0, "frame": 0, "total_frames": 0}
            write_job(job_id, job)
            POOL.submit(execute_job, job_id)
            self.json_response(job, 202)
        except Exception as exc:
            self.json_response({"error": str(exc)}, 400)


def main():
    JOBS.mkdir(parents=True, exist_ok=True)
    for job in list_jobs():
        if job["status"] == "needs_configuration" and job.get("counting_mode", "auto") == "auto":
            update_job(job["id"], status="queued", stage="Reprise automatique",
                       counting_mode="auto", counting_config=None, error=None)
            POOL.submit(execute_job, job["id"])
            continue
        if job["status"] not in TERMINAL:
            update_job(job["id"], status="interrupted", stage="Serveur redémarré",
                       error="Analyse interrompue. Relancer une nouvelle analyse si nécessaire.")
    address = ("127.0.0.1", int(os.getenv("SMARTTRAFFIC_PORT", "8000")))
    print(f"SmartTraffic AI disponible sur http://{address[0]}:{address[1]}", flush=True)
    ThreadingHTTPServer(address, Handler).serve_forever()


if __name__ == "__main__":
    main()
