import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent

PIPELINE_STEPS = [
    ("Bronze Ingestion", "src/bronze/ingestion.py"),
    ("Silver Entities Transformation", "src/silver/entities_transformation.py"),
    ("Silver Orders Transformation", "src/silver/orders_transformation.py"),
    ("Warehouse Load (DuckDB)", "src/warehouse/load_parquet_db.py"),
    ("Gold OBT Creation", "src/gold/create_obt.py"),
]


def format_duration(seconds: float) -> str:
    mins, secs = divmod(seconds, 60)
    if mins >= 1:
        return f"{int(mins)}m {secs:.2f}s"
    return f"{secs:.2f}s"


def log(message: str) -> None:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {message}", flush=True)


def validate_scripts(steps: list[tuple[str, str]]) -> None:
    missing = []
    for name, rel_path in steps:
        script_path = PROJECT_ROOT / rel_path
        if not script_path.is_file():
            missing.append(f"{name} ({rel_path})")
    if missing:
        raise FileNotFoundError(
            "Pipeline scripts not found:\n  - " + "\n  - ".join(missing)
        )


def run_step(index: int, total: int, name: str, rel_path: str) -> float:
    script_path = PROJECT_ROOT / rel_path
    separator = "=" * 70
    print(f"\n{separator}", flush=True)
    log(f"Step {index}/{total}: {name} -> {rel_path}")
    print(f"{separator}\n", flush=True)

    start_time = time.perf_counter()
    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=str(PROJECT_ROOT),
        check=False,
    )
    elapsed = time.perf_counter() - start_time

    if result.returncode != 0:
        raise RuntimeError(
            f"Step {index}/{total} '{name}' ({rel_path}) failed with exit code {result.returncode} "
            f"after {format_duration(elapsed)}."
        )

    log(f"Completed Step {index}/{total}: {name} ({format_duration(elapsed)})")
    return elapsed


def main() -> int:
    log("Starting Olist E-commerce Data Pipeline")
    log(f"Project root: {PROJECT_ROOT}")
    log(f"Python executable: {sys.executable}")

    try:
        validate_scripts(PIPELINE_STEPS)
    except FileNotFoundError as exc:
        log(f"ERROR: {exc}")
        return 1

    total_steps = len(PIPELINE_STEPS)
    step_timings: list[tuple[str, float]] = []
    pipeline_start = time.perf_counter()

    try:
        for idx, (name, rel_path) in enumerate(PIPELINE_STEPS, start=1):
            elapsed = run_step(idx, total_steps, name, rel_path)
            step_timings.append((name, elapsed))
    except RuntimeError as exc:
        log(f"PIPELINE FAILED: {exc}")
        return 1
    except KeyboardInterrupt:
        log("PIPELINE INTERRUPTED by user.")
        return 130

    total_elapsed = time.perf_counter() - pipeline_start
    print("\n" + "=" * 70, flush=True)
    log("PIPELINE SUMMARY")
    print("=" * 70, flush=True)
    for name, elapsed in step_timings:
        print(f"  - {name:<35} {format_duration(elapsed):>10}", flush=True)
    print("-" * 70, flush=True)
    print(f"  {'Total Runtime':<35} {format_duration(total_elapsed):>10}", flush=True)
    print("=" * 70, flush=True)
    log("Olist E-commerce Data Pipeline completed successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
