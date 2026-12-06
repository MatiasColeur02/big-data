"""Demo de near real-time (O7, D18): publica dos archivos durante una ejecución real de stream_events --demo.

    make stream-demo
    docker compose run --rm --no-deps spark python infra/stream_demo.py

Arranca el stream sobre un lake temporal con la carpeta de entrada vacía, publica el primer JSONL del
dataset y, cuando Spark confirma su micro-lote en el checkpoint, publica el segundo. Guarda los tiempos
y el registro del job en `evidence/final/streaming/demo.json`. No toca el lake principal.
"""

import json
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "evidence/final/streaming/demo.json"
SOURCE = ROOT / "data/datalake/landing/usage_events_stream"
COMMAND = ["-m", "src.ingest.stream_events", "--profile", "local", "--demo", "60"]


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def wait_for(process, condition, description):
    deadline = monotonic() + 55
    while monotonic() < deadline and process.poll() is None:
        result = condition()
        if result is not None:
            return result
        sleep(0.1)
    raise RuntimeError(f"No se observó {description} durante la demo")


def committed_batch(checkpoint, file_offset):
    commits = checkpoint / "commits"
    if not commits.is_dir():
        return None
    for batch in sorted(int(path.name) for path in commits.iterdir() if path.name.isdecimal()):
        offset = (checkpoint / "offsets" / str(batch)).read_text().splitlines()[-1]
        if offset.startswith("{") and json.loads(offset)["logOffset"] == file_offset:
            return batch
    return None


def demo(root):
    shutil.copytree(ROOT / "src", root / "src", ignore=shutil.ignore_patterns("__pycache__"))
    (root / "config").mkdir()
    shutil.copyfile(ROOT / "config/pipeline.base.yaml", root / "config/pipeline.base.yaml")
    (root / "config/pipeline.local.yaml").write_text("spark:\n  master: 'local[2]'\n", encoding="utf-8")
    landing = root / "data/datalake/landing/usage_events_stream"
    landing.mkdir(parents=True)
    checkpoint = root / "data/datalake/_checkpoints/bronze_usage_events"
    arrivals = []
    with subprocess.Popen([sys.executable, *COMMAND], cwd=root) as process:
        try:
            wait_for(process, lambda: (checkpoint / "offsets").is_dir() or None, "el arranque del stream")
            for index, source in enumerate(sorted(SOURCE.glob("events_part_*.jsonl"))[:2]):
                staging = root / source.name
                shutil.copyfile(source, staging)
                published = utc_now()
                start = monotonic()
                staging.replace(landing / source.name)
                batch = wait_for(process, lambda: committed_batch(checkpoint, index), f"el commit de {source.name}")
                arrivals.append({
                    "file": source.name,
                    "rows": len(source.read_bytes().splitlines()),
                    "published_at_utc": published,
                    "committed_at_utc": utc_now(),
                    "batch_id": batch,
                    "seconds_to_commit_observed": round(monotonic() - start, 2),
                })
            if process.wait(timeout=90):
                raise RuntimeError("El proceso de streaming falló")
        finally:
            if process.poll() is None:
                process.terminate()

    log = root / "data/datalake/_metadata/runs/runs.jsonl"
    run = json.loads(log.read_text(encoding="utf-8"))
    expected_rows = sum(item["rows"] for item in arrivals)
    bronze = run["extra"]["bronze"]
    if (
        run["status"] != "ok"
        or len(arrivals) != 2
        or len({item["batch_id"] for item in arrivals}) != 2
        or run["extra"]["stream"]["batches"] != 2
        or not (bronze["rows"] == bronze["distinct_event_ids"] == expected_rows)
    ):
        raise RuntimeError("La demo no replicó las dos llegadas en micro-lotes distintos")
    return {"command": ["python", *COMMAND], "arrivals": arrivals, "run": run}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="stream-demo-") as directory:
        result = demo(Path(directory))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(OUT.relative_to(ROOT))
