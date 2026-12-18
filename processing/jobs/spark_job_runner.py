"""Internal, allowlisted Spark job API used by Airflow without Docker socket access."""

import hmac
import json
import os
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock


TOKEN = os.environ.get("SPARK_JOB_RUNNER_TOKEN", "")
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
JOBS = {
    "bronze_ingestion.py",
    "silver_dimensions.py",
    "gold_facts.py",
    "data_quality.py",
    "great_expectations_validation.py",
    "emit_datahub_lineage.py",
    "build_dashboard.py",
    "check_streaming.py",
}
_stream_lock = Lock()
_job_lock = Lock()
_stream_process = None


def spark_command(job_name):
    if job_name not in JOBS and job_name != "streaming_consumer.py":
        raise ValueError(f"Job is not allowlisted: {job_name}")
    return [SPARK_SUBMIT, "--master", SPARK_MASTER, f"/jobs/{job_name}"]


def output_tail(value):
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return (value or "")[-16000:]


class JobHandler(BaseHTTPRequestHandler):
    def _respond(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._respond(200, {"status": "ok"})
            return
        self._respond(404, {"error": "not found"})

    def do_POST(self):
        if not hmac.compare_digest(
            self.headers.get("Authorization", ""),
            f"Bearer {TOKEN}",
        ):
            self._respond(401, {"error": "unauthorized"})
            return

        action, _, job_name = self.path.strip("/").partition("/")
        if action not in ("run", "start") or not job_name:
            self._respond(404, {"error": "not found"})
            return
        try:
            command = spark_command(job_name)
        except ValueError as exc:
            self._respond(404, {"error": str(exc)})
            return

        if action == "start" and job_name == "streaming_consumer.py":
            self._start_stream(command)
            return
        if action != "run" or job_name not in JOBS:
            self._respond(404, {"error": "job/action combination is not allowed"})
            return

        try:
            with _job_lock:
                completed = subprocess.run(
                    command,
                    check=False,
                    capture_output=True,
                    text=True,
                    timeout=3600,
                )
        except subprocess.TimeoutExpired as exc:
            self._respond(
                504,
                {
                    "job": job_name,
                    "error": "Spark job exceeded its one-hour execution limit",
                    "stdout": output_tail(exc.stdout),
                    "stderr": output_tail(exc.stderr),
                },
            )
            return
        self._respond(
            200 if completed.returncode == 0 else 500,
            {
                "job": job_name,
                "returncode": completed.returncode,
                "stdout": output_tail(completed.stdout),
                "stderr": output_tail(completed.stderr),
            },
        )

    def _start_stream(self, command):
        global _stream_process
        with _stream_lock:
            if _stream_process is not None and _stream_process.poll() is None:
                self._respond(200, {"status": "already_running"})
                return
            log_path = Path("/tmp/streaming_consumer.log")
            with log_path.open("a", encoding="utf-8") as log_file:
                _stream_process = subprocess.Popen(
                    command,
                    stdin=subprocess.DEVNULL,
                    stdout=log_file,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            self._respond(
                202,
                {"status": "started", "pid": _stream_process.pid},
            )

    def log_message(self, format_string, *args):
        print("job-runner:", format_string % args, flush=True)


def main():
    if not TOKEN:
        raise RuntimeError("SPARK_JOB_RUNNER_TOKEN must be configured")
    server = ThreadingHTTPServer(("0.0.0.0", 8793), JobHandler)
    print("Spark job runner listening on port 8793", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
