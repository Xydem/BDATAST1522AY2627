"""Time repeated YARN runs of the MapReduce jobs. Run inside the client container:

  nohup python3 benchmark.py --jobs m1 m2 --runs 3 --cold-start > /home/user/results/benchmark.out 2>&1 &

Per run: delete the old HDFS output, submit the job, wait for it to finish, then copy the output
into the container (output materialisation). One row per run goes to results/benchmark_runs.csv;
each run's console log is kept in results/benchmark_logs/.
"""
import argparse
import csv
import hashlib
import re
import subprocess
import time
from datetime import datetime
from pathlib import Path

HOME = Path("/home/user")
MR = HOME / "mapreduce"
RESULTS = HOME / "results"
LOGS = RESULTS / "benchmark_logs"
RUNS_CSV = RESULTS / "benchmark_runs.csv"
STOPS = str(HOME / "data/canonical/bus_stops.csv")
STATIONS = str(HOME / "data/canonical/weather_stations.csv")

JOBS = {   # script, side files, HDFS input
    "m1":  ("m1_busiest_corridors.py",        ["--stops", STOPS],       "hdfs:///sg_mobility/canonical/bus_od.csv"),
    "m2":  ("m2_rainfall_station_day.py",     ["--stations", STATIONS], "hdfs:///sg_mobility/canonical/rainfall.csv"),
    "m3":  ("m3_parking_pressure.py",         [],                       "hdfs:///sg_mobility/canonical/carpark.csv"),
    "sg1": ("sg1_peak_hour_concentration.py", ["--stops", STOPS],       "hdfs:///sg_mobility/canonical/bus_od.csv"),
}
FIELDS = ["timestamp", "job", "run", "condition", "reducers", "submit_to_finish_s", "materialise_s",
          "total_s", "yarn_apps", "launched_map", "launched_reduce", "shuffle_bytes",
          "output_rows", "output_sha256"]


def counter_total(pattern, text):
    found = re.findall(pattern, text)            # one hit per MapReduce step, so add them up
    return sum(int(x) for x in found) if found else ""


def run_once(job, k, reducers, condition):
    script, side, source = JOBS[job]
    out_dir = f"/sg_mobility/timing/{job}"
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", out_dir], check=True, capture_output=True)

    cmd = ["python3", str(MR / script), "-r", "hadoop", "--python-bin", "python3", *side]
    if reducers:
        cmd += ["--jobconf", f"mapreduce.job.reduces={reducers}"]
    cmd += [source, "--output-dir", f"hdfs://{out_dir}", "--no-output"]

    t0 = time.perf_counter()
    p = subprocess.run(cmd, capture_output=True, text=True)
    t1 = time.perf_counter()
    log = p.stdout + p.stderr
    (LOGS / f"{job}_run{k}.log").write_text(log, encoding="utf-8")
    if p.returncode != 0:
        raise RuntimeError(f"{job} run {k} failed (see {job}_run{k}.log):\n{log[-1500:]}")

    local = RESULTS / f"timing_{job}.csv"           # scratch copy, not the validated result file
    with local.open("wb") as f:
        subprocess.run(["hdfs", "dfs", "-cat", f"{out_dir}/part-*"], check=True, stdout=f)
    t2 = time.perf_counter()

    lines = local.read_text(encoding="utf-8").splitlines()
    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "job": job, "run": k, "condition": condition, "reducers": reducers or "default",
        "submit_to_finish_s": round(t1 - t0, 1), "materialise_s": round(t2 - t1, 1),
        "total_s": round(t2 - t0, 1),
        "yarn_apps": " ".join(sorted(set(re.findall(r"application_\d+_\d+", log)))),
        "launched_map": counter_total(r"Launched map tasks\W+(\d+)", log),
        "launched_reduce": counter_total(r"Launched reduce tasks\W+(\d+)", log),
        "shuffle_bytes": counter_total(r"Reduce shuffle bytes\W+(\d+)", log),
        "output_rows": len(lines),
        "output_sha256": hashlib.sha256("\n".join(sorted(lines)).encode()).hexdigest()[:12],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", nargs="+", choices=JOBS, default=["m1", "m2"])
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--reducers", type=int, default=None, help="mapreduce.job.reduces (default: cluster default)")
    ap.add_argument("--cold-start", action="store_true",
                    help="the cluster was restarted just before this script: the first run is 'cold'")
    args = ap.parse_args()

    LOGS.mkdir(parents=True, exist_ok=True)
    new_file = not RUNS_CSV.exists()
    with RUNS_CSV.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, lineterminator="\n")
        if new_file:
            writer.writeheader()
        for j, job in enumerate(args.jobs):
            for k in range(1, args.runs + 1):
                cold = args.cold_start and j == 0 and k == 1
                row = run_once(job, k, args.reducers, "cold" if cold else "warm")
                writer.writerow(row)
                f.flush()                              # a crash later does not lose finished runs
                print(f"{job} run {k} ({row['condition']}): {row['total_s']} s, apps {row['yarn_apps']}", flush=True)


if __name__ == "__main__":
    main()