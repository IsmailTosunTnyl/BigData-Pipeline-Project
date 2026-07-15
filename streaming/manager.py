"""Arayüzden streaming bileşenlerini (producer + Spark job) yönetir.

Pidfile tabanlı: süreçler arayüz oturumundan bağımsız yaşar, Streamlit
yeniden başlasa da durumları takip edilebilir.
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import LAKE_DIR, PROJECT_ROOT

STREAM_DIR = LAKE_DIR / "streaming"
PID_FILE = STREAM_DIR / "pids.json"
LOG_DIR = STREAM_DIR / "logs"
# Spark, Java 17 gerektirir. Varsayılan macOS/Homebrew yolu; farklı bir
# sistemde JAVA_HOME ortam değişkeniyle override edilir.
JAVA17 = os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")

COMPONENTS = {
    "producer": [sys.executable, "streaming/producer.py", "--eps", "25"],
    "stream_job": [sys.executable, "streaming/stream_job.py"],
}


def _load() -> dict:
    if PID_FILE.exists():
        return json.loads(PID_FILE.read_text())
    return {}


def _save(pids: dict) -> None:
    PID_FILE.parent.mkdir(parents=True, exist_ok=True)
    PID_FILE.write_text(json.dumps(pids))


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except (OSError, ProcessLookupError):
        return False


def status() -> dict[str, bool]:
    pids = _load()
    return {name: (name in pids and _alive(pids[name])) for name in COMPONENTS}


def start(name: str) -> None:
    pids = _load()
    if name in pids and _alive(pids[name]):
        return
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, JAVA_HOME=JAVA17)
    log = open(LOG_DIR / f"{name}.log", "a")
    proc = subprocess.Popen(
        COMPONENTS[name],
        cwd=str(PROJECT_ROOT),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    pids[name] = proc.pid
    _save(pids)


def stop(name: str) -> None:
    pids = _load()
    pid = pids.pop(name, None)
    if pid and _alive(pid):
        try:
            os.killpg(os.getpgid(pid), signal.SIGTERM)
        except (OSError, ProcessLookupError):
            pass
    _save(pids)


def tail_log(name: str, lines: int = 15) -> str:
    p = LOG_DIR / f"{name}.log"
    if not p.exists():
        return "(log yok)"
    return "\n".join(p.read_text(errors="replace").splitlines()[-lines:])
