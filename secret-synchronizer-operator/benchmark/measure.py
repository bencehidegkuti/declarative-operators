#!/usr/bin/env python3
import csv
import json
import os
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PROMETHEUS = "http://localhost:9095"
EXPORTER = ("10.42.0.1", 9101)
PROCESSES = {"dcontroller": "dcontroller.js", "kopf": "/src/handlers.py"}
SIZES = [10, 20, 50, 100]
KINDS = ["secret", "configmap"]
REPEAT = 3
NAME = "sync-test"
SETTLE = 10
TAIL = 3

impl = None
pid = None


def kubectl(*args, input=None):
    return subprocess.run(["kubectl", *args], input=input, text=True,
                          capture_output=True, check=True).stdout


def find_process(pattern):
    found = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit() or int(entry) == os.getpid():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                cmdline = f.read().replace(b"\0", b" ").decode()
        except OSError:
            continue
        if pattern in cmdline and "measure.py" not in cmdline:
            found.append(int(entry))
    if len(found) != 1:
        sys.exit(f"pontosan egy '{pattern}' folyamatnak kellene futnia, ennyi fut: {len(found)}")
    return found[0]


def usage():
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    with open(f"/proc/{pid}/status") as f:
        memory = next(int(line.split()[1]) * 1024 for line in f if line.startswith("VmRSS:"))
    return cpu, memory


class Exporter(BaseHTTPRequestHandler):
    def do_GET(self):
        cpu, memory = usage()
        body = (f'operator_cpu_seconds_total{{operator="{impl}"}} {cpu}\n'
                f'operator_memory_bytes{{operator="{impl}"}} {memory}\n').encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def prometheus(path, **params):
    url = f"{PROMETHEUS}/api/v1/{path}?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url) as resp:
        return json.load(resp)["data"]["result"]


def value(promql, at):
    result = prometheus("query", query=promql, time=at)
    if not result:
        sys.exit(f"a Prometheus nem adott eredményt erre: {promql}")
    return float(result[0]["value"][1])


def cleanup():
    kubectl("delete", "namespace", "-l", "secretsync-bench=true", "--wait")


def measure(kind, n):
    targets = [f"sync-{i}" for i in range(1, n + 1)]
    kubectl("apply", "-f", "-", input="".join(
        f"apiVersion: v1\nkind: Namespace\nmetadata:\n  name: {ns}\n"
        f"  labels: {{secretsync-bench: 'true'}}\n---\n" for ns in ["sync-src"] + targets))
    time.sleep(SETTLE)

    obj = {
        "apiVersion": "v1",
        "kind": "Secret" if kind == "secret" else "ConfigMap",
        "metadata": {
            "name": NAME,
            "namespace": "sync-src",
            "annotations": {"synator/sync": "yes", "synator/include-namespaces": ",".join(targets)},
        },
        "stringData" if kind == "secret" else "data": {"key": "value"},
    }

    watch = subprocess.Popen(["kubectl", "get", kind, "-A", "--watch", "--field-selector", f"metadata.name={NAME}",
                              "-o", 'jsonpath={.metadata.namespace}{"\\n"}'], stdout=subprocess.PIPE, text=True)
    timer = threading.Timer(300, watch.kill)
    timer.start()
    time.sleep(1)

    begin = time.time()
    kubectl("create", "-f", "-", input=json.dumps(obj))
    start, copies = None, set()
    for line in watch.stdout:
        ns = line.strip()
        if ns == "sync-src":
            start = start or time.time()
        elif ns in targets:
            copies.add(ns)
            if len(copies) == n:
                break
    seconds = time.time() - start if len(copies) == n else None
    timer.cancel()
    watch.kill()
    if seconds is None:
        sys.exit(f"5 perc alatt sem lett meg mind a {n} másolat")

    time.sleep(TAIL)
    end = time.time()
    time.sleep(2)

    cpu = f'operator_cpu_seconds_total{{operator="{impl}"}}'
    memory = f'operator_memory_bytes{{operator="{impl}"}}'
    cpu_seconds = value(cpu, end) - value(cpu, begin)
    memory_start = value(memory, begin)
    memory_peak = value(f"max_over_time({memory}[{int(end - begin) + 1}s])", end)

    with open("prometheus.jsonl", "a") as f:
        raw = {name: prometheus("query_range", query=q, start=begin, end=end, step=1)
               for name, q in (("cpu", cpu), ("memory", memory))}
        f.write(json.dumps({"impl": impl, "kind": kind, "namespaces": n, "start": begin, **raw}) + "\n")

    return {"seconds": round(seconds, 3), "cpu_seconds": round(cpu_seconds, 2),
            "memory_start_mb": round(memory_start / 2**20, 1), "memory_peak_mb": round(memory_peak / 2**20, 1)}


def main():
    global impl, pid
    if len(sys.argv) != 2 or sys.argv[1] not in PROCESSES:
        sys.exit(f"használat: {sys.argv[0]} dcontroller|kopf")
    impl = sys.argv[1]
    pid = find_process(PROCESSES[impl])
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    threading.Thread(target=ThreadingHTTPServer(EXPORTER, Exporter).serve_forever, daemon=True).start()
    print(f"{impl}: PID {pid}, exporter: http://{EXPORTER[0]}:{EXPORTER[1]}/metrics")

    new_file = not os.path.exists("measurements.csv")
    with open("measurements.csv", "a", newline="") as out:
        writer = csv.writer(out)
        if new_file:
            writer.writerow(["date", "impl", "kind", "namespaces", "run", "seconds",
                             "cpu_seconds", "memory_start_mb", "memory_peak_mb"])
        for n in SIZES:
            for kind in KINDS:
                for run in range(1, REPEAT + 1):
                    print(f"=== {impl}, {kind}, {n} névtér, {run}. futás")
                    try:
                        result = measure(kind, n)
                    finally:
                        cleanup()
                    print(result)
                    writer.writerow([datetime.now(timezone.utc).isoformat(timespec="seconds"), impl, kind, n, run,
                                     *result.values()])
                    out.flush()


if __name__ == "__main__":
    main()
