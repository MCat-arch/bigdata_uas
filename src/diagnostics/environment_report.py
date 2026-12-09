"""Tulis laporan environment aktual ke results/reports/environment_report.txt.

Dijalankan: python src/diagnostics/environment_report.py
"""
import json
import os
import platform
import socket
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

# Jalankan sebagai skrip: src/ ada di sys.path agar paket core bisa diimpor.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import numpy
import pandas
import psutil
import pyarrow
import sklearn
import xgboost

from core.config import PROJECT_ROOT, REPORTS_DIR, ensure_dirs


def _run(cmd: list[str]) -> str:
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        return (out.stdout + out.stderr).strip()
    except Exception as exc:  # noqa: BLE001
        return f"(gagal: {exc})"


def main() -> None:
    ensure_dirs()
    import pyspark
    from xgboost.spark import SparkXGBRegressor  # noqa: F401

    mem = psutil.virtual_memory()
    disk = psutil.disk_usage(str(PROJECT_ROOT))
    in_docker = Path("/.dockerenv").exists() or os.environ.get("NYC_DOCKER") == "1"
    runtime_note = (
        "Docker container (Linux), Spark local mode (local[*])"
        if in_docker
        else f"{platform.system()} host, Spark local mode (local[*])"
    )
    lines = [
        "ENVIRONMENT REPORT — NYC Property XGBoost",
        f"Generated (UTC): {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        "== OS / hardware ==",
        f"hostname          : {socket.gethostname()}",
        f"platform          : {platform.platform()}",
        _run(["bash", "-lc", "cat /etc/os-release | head -3"]),
        f"kernel            : {platform.release()}",
        f"CPU logical cores : {psutil.cpu_count(logical=True)}",
        f"RAM total (GB)    : {mem.total / 1024**3:.1f}",
        f"disk free (GB)    : {disk.free / 1024**3:.1f} (mount {disk.percent}% used)",
        "",
        "== Software ==",
        f"Python            : {platform.python_version()} ({sys.executable})",
        _run(["bash", "-lc", "java -version 2>&1 | head -2"]),
        f"JAVA_HOME         : {__import__('os').environ.get('JAVA_HOME', '(auto-detected in spark_session)')}",
        f"pyspark           : {pyspark.__version__}",
        f"xgboost           : {xgboost.__version__}",
        f"pandas            : {pandas.__version__}",
        f"numpy             : {numpy.__version__}",
        f"pyarrow           : {pyarrow.__version__}",
        f"scikit-learn      : {sklearn.__version__}",
        f"psutil            : {psutil.__version__}",
        "SparkXGBRegressor : import OK (xgboost.spark)",
        "",
        "== Catatan ==",
        f"{runtime_note}; {psutil.cpu_count(logical=True)} CPU logical.",
        "Local mode bukan bukti skalabilitas cluster multi-node.",
        "Python worker Spark memakai interpreter venv yang sama (PYSPARK_PYTHON).",
    ]
    text = "\n".join(str(x) for x in lines) + "\n"
    out = REPORTS_DIR / "environment_report.txt"
    out.write_text(text, encoding="utf-8")
    (REPORTS_DIR / "environment_report.json").write_text(
        json.dumps(
            {
                "python": platform.python_version(),
                "pyspark": pyspark.__version__,
                "xgboost": xgboost.__version__,
                "pandas": pandas.__version__,
                "numpy": numpy.__version__,
                "pyarrow": pyarrow.__version__,
                "scikit_learn": sklearn.__version__,
                "cpu_logical": psutil.cpu_count(logical=True),
                "ram_gb": round(mem.total / 1024**3, 1),
                "disk_free_gb": round(disk.free / 1024**3, 1),
                "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(text)


if __name__ == "__main__":
    main()
