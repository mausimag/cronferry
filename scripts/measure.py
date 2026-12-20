"""Run release-mode HTTP measurements against a disposable PostgreSQL container."""

import json
import os
from pathlib import Path
import secrets
import subprocess
import signal
import sys
from tempfile import mkdtemp
import time

IMAGE = "postgres:18.7-trixie@sha256:768da55bc59463b98ff61568830df30af8bd092a37cd58b96de65ce3ceb8b2a1"
TEST = "membership::measurement::dispatch_workload"
CARGO = ["cargo", "test", "--release", "--locked", "--test", "scheduler_processes"]


def number(name, default, minimum=0):
    value = os.getenv(name, str(default))
    if not value.isdecimal() or int(value) < minimum:
        sys.exit(f"{name} must be an integer >= {minimum}")
    return int(value)


def flag(name):
    value = os.getenv(name, "false").lower()
    if value not in ("true", "false", "1", "0", "yes", "no"):
        sys.exit(f"{name} must be true or false")
    return value in ("true", "1", "yes")


def scenarios():
    if sys.argv[1] == "bench-matrix":
        yield "burst", 20, 1, 0, False
        yield "burst", 20, 3, 0, False
        yield "burst", 1000, 1, 0, False
        yield "burst", 1000, 3, 0, False
        yield "spread", 1000, 3, 10000, False
        yield "idle", 50000, 1, 0, True
    else:
        idle = flag("IDLE")
        scenario = "idle" if idle else ("spread" if number("SPREAD_MS", 0) > 0 else "burst")
        yield (
            scenario,
            number("JOBS", 20, 1),
            number("REPLICAS", 1, 1),
            number("SPREAD_MS", 0),
            idle,
        )


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def measure(root, env, case, repeat):
    scenario, jobs, replicas, spread, idle = case
    label = f"{scenario}-jobs{jobs}-r{replicas}-spread{spread}-run{repeat}"
    print(label, flush=True)
    folder = root / label
    folder.mkdir()
    timeout = max(30, spread // 1000 + 45)
    options = {
        "JOBS": jobs,
        "REPLICAS": replicas,
        "SPREAD_MS": spread,
        "IDLE": "1" if idle else "0",
        "POOL": number("POOL", 10, 1),
        "EXECUTOR_CONCURRENCY": number("EXECUTOR_CONCURRENCY", 32, 1),
        "LEAD_MS": number("LEAD_MS", 8000, 1000),
        "TIMEOUT_SECONDS": number("TIMEOUT_SECONDS", timeout, 1),
        "IDLE_MS": number("IDLE_MS", 3000, 0),
        "LABEL": label,
    }
    run_env = env | {f"BENCH_{key}": str(value) for key, value in options.items()}
    log = folder / "output.log"
    with log.open("w") as output:
        subprocess.run(
            CARGO + ["--", "--ignored", "--exact", TEST, "--nocapture"],
            env=run_env,
            stdout=output,
            stderr=subprocess.STDOUT,
            check=True,
        )
    results = [
        json.loads(line.removeprefix("BENCH_RESULT "))
        for line in log.read_text().splitlines()
        if line.startswith("BENCH_RESULT ")
    ]
    if len(results) != 1 or results[0]["label"] != label:
        sys.exit(f"Expected exactly one matching result in {log}")
    return results[0]


def report(root, results):
    (root / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    lines = [
        "| Scenario | Jobs | Replicas | Spread ms | Scheduled | Requests | Skipped | Duplicates | Scheduling p95 ms | Completion p95 ms | Rows/s | RSS MiB | Result |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    failed = False
    for result in results:
        config = result["config"]
        expected = result["expected"]
        errors = (
            result["missing"]
            + result["duplicates"]
            + result["unexpected"]
            + result["sink_duplicates"]
            + result["sink_wrong_path"]
            + result["sink_missing_for_success"]
            + result["sink_unexpected"]
        )
        succeeded = result["status_counts"].get("succeeded", 0)
        ok = (
            errors == 0
            and result["scheduled_rows"] == expected
            and result["sink_requests"] == expected
            and (config["idle"] or succeeded == expected)
        )
        failed |= not ok
        scheduling = result["scheduling"]["p95_ms"]
        completion = result["completion"]["p95_ms"]
        rate = result["throughput"]["scheduled_rows_per_second"]
        columns = [
            result["label"].split("-")[0],
            config["jobs"],
            config["replicas"],
            config["spread_ms"],
            result["scheduled_rows"],
            result["sink_requests"],
            result["skipped"],
            result["duplicates"],
            "-" if scheduling is None else f"{scheduling:.1f}",
            "-" if completion is None else f"{completion:.1f}",
            "-" if rate is None else f"{rate:.1f}",
            f"{result['process']['rss_sum_mib']:.1f}",
            "OK" if ok else "CHECK",
        ]
        lines.append("| " + " | ".join(str(value) for value in columns) + " |")
    (root / "summary.md").write_text("\n".join(lines) + "\n")
    if len(results) == 1:
        print(lines[0])
    print(lines[-1], flush=True)
    return failed


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    cases = list(scenarios())
    repeats = number("REPEATS", 1, 1)
    base = Path("target/measurements")
    base.mkdir(parents=True, exist_ok=True)
    root = Path(mkdtemp(prefix=time.strftime("%Y%m%d-%H%M%S-"), dir=base))
    print(f"Results in {root}", flush=True)
    with (root / "environment.txt").open("w") as out:
        for cmd in (["git", "describe", "--always", "--dirty"], ["rustc", "-V"], ["uname", "-smr"]):
            subprocess.run(cmd, stdout=out, check=False)
        print(IMAGE, file=out)
    env = {k: v for k, v in os.environ.items() if not k.startswith("BENCH_") and k != "DATABASE_URL"}
    env["SQLX_OFFLINE"] = "true"
    subprocess.run(CARGO + ["--no-run"], env=env, check=True)
    password = secrets.token_hex(16)
    container = docker(
        "run",
        "--rm",
        "-d",
        "-p",
        "127.0.0.1::5432",
        "-e",
        f"POSTGRES_PASSWORD={password}",
        IMAGE,
    )
    try:
        address = docker("port", container, "5432/tcp")
        env["DATABASE_URL"] = f"postgresql://postgres:{password}@{address}/postgres"
        for _ in range(60):
            if (
                subprocess.call(
                    [
                        "docker",
                        "exec",
                        container,
                        "pg_isready",
                        "-q",
                        "-h",
                        "127.0.0.1",
                        "-U",
                        "postgres",
                    ]
                )
                == 0
            ):
                break
            time.sleep(0.5)
        else:
            sys.exit("PostgreSQL startup timed out")
        results = []
        failed = False
        for case in cases:
            for repeat in range(1, repeats + 1):
                results.append(measure(root, env, case, repeat))
                failed = report(root, results)
        if failed:
            sys.exit(f"Incomplete or inconsistent measurements in {root}")
    finally:
        docker("rm", "-f", "-v", container)


if __name__ == "__main__":
    main()
