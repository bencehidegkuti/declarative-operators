#!/usr/bin/env python3
import argparse
import base64
import csv
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

GRAFANA = "http://127.0.0.1:3000"
GRAFANA_AUTH = "admin:admin"
PROMETHEUS = "http://127.0.0.1:9095"
EXPORTER_PORT = 9101
NAMESPACE = "bench"
SIZES = [10, 20, 50, 100]
ROUNDS = 3
IDLE_CPU = 0.005
STEP_TIMEOUT = 1800
STALL_SECONDS = 120
RESULTS = Path(__file__).resolve().parent / "results"

API = "grafana.k8spin.cloud/v1"
KINDS = {
    "Organization": "organizations.grafana.k8spin.cloud",
    "User": "users.grafana.k8spin.cloud",
    "Dashboard": "dashboards.grafana.k8spin.cloud",
    "Datasource": "datasources.grafana.k8spin.cloud",
}
DATASOURCE = json.dumps({"type": "prometheus", "access": "proxy", "url": "http://prometheus.monitoring:9090"})
QUIET_SECONDS = 3
FIELDS = ["date", "operator", "n", "round", "step", "seconds", "kubectl_seconds", "cpu_seconds", "peak_rss_mb", "base_rss_mb", "grafana_writes", "ok"]
STEPS = [
    "create-orgs",
    "create-users",
    "create-datasources",
    "create-dashboards",
    "users-to-orgs",
    "one-email",
    "all-emails",
    "dashboards-to-all-orgs",
    "org-inline-dashboards",
    "org-inline-one-change",
]


class Failure(Exception):
    pass


def org(i):
    return f"bench-org-{i:03d}"


def user(i):
    return f"bench-user-{i:03d}"


def datasource(i):
    return f"bench-ds-{i:03d}"


def dashboard(i):
    return f"bench-dash-{i:03d}"


def inline(i):
    return f"bench-inline-{i:03d}"


def dashboard_data(version):
    return json.dumps({"description": f"v{version}", "panels": []})


def organization_cr(i, inline_dashboards=0, changed=None):
    spec = {}
    if inline_dashboards:
        spec["dashboards"] = [
            {"name": inline(k), "data": dashboard_data(1 if k == changed else 0)} for k in range(1, inline_dashboards + 1)
        ]
    return {"apiVersion": API, "kind": "Organization", "metadata": {"name": org(i)}, "spec": spec}


def user_cr(i, email_version=0, orgs=()):
    spec = {"email": f"{user(i)}-v{email_version}@example.com", "organizations": list(orgs)}
    return {"apiVersion": API, "kind": "User", "metadata": {"name": user(i)}, "spec": spec}


def datasource_cr(i):
    spec = {"datasource": {"name": datasource(i), "data": DATASOURCE}, "organizations": [org(i)]}
    return {"apiVersion": API, "kind": "Datasource", "metadata": {"name": datasource(i)}, "spec": spec}


def dashboard_cr(i, orgs):
    spec = {"dashboard": {"name": dashboard(i), "data": dashboard_data(0)}, "organizations": list(orgs)}
    return {"apiVersion": API, "kind": "Dashboard", "metadata": {"name": dashboard(i)}, "spec": spec}


def kubectl(*args, stdin=None):
    result = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if result.returncode != 0:
        raise Failure(f"kubectl {' '.join(args[:3])}: {result.stderr.strip()}")
    return result.stdout


def apply(objects):
    kubectl("apply", "-n", NAMESPACE, "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": objects}))


def bench_crs(kinds=KINDS):
    return kubectl("get", ",".join(KINDS[k] for k in kinds), "-n", NAMESPACE, "-o", "name").split()


def request(url, method="GET", headers=None, timeout=10):
    req = urllib.request.Request(url, method=method, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return res.read()


def grafana(path, org_id=None, method="GET"):
    headers = {"Authorization": "Basic " + base64.b64encode(GRAFANA_AUTH.encode()).decode()}
    if org_id:
        headers["X-Grafana-Org-Id"] = str(org_id)
    try:
        body = request(GRAFANA + path, method, headers)
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return None
        raise
    return json.loads(body) if body else None


def bench_orgs():
    return {o["name"]: o["id"] for o in grafana("/api/orgs?perpage=5000") if o["name"].startswith("bench-")}


def bench_users():
    return {u["login"]: u for u in grafana("/api/users?perpage=5000") if u["login"].startswith("bench-")}


def org_dashboards(org_id):
    return {d["uid"] for d in grafana("/api/search?type=dash-db&limit=5000", org_id)}


def grafana_writes(successful=False):
    total = 0.0
    for line in request(GRAFANA + "/metrics").decode().splitlines():
        if not line.startswith("grafana_http_request_duration_seconds_count{"):
            continue
        if not any(f'method="{m}"' in line for m in ("POST", "PUT", "DELETE", "PATCH")):
            continue
        if successful and 'status_code="2' not in line:
            continue
        total += float(line.rsplit(" ", 1)[1])
    return int(total)


class Progress:
    def __init__(self):
        self.successes = grafana_writes(successful=True)
        self.last = time.time()

    def stalled(self):
        now = grafana_writes(successful=True)
        if now != self.successes:
            self.successes, self.last = now, time.time()
        return time.time() - self.last > STALL_SECONDS


def wait_progress(check, limit=1800):
    progress = Progress()
    deadline = time.time() + limit
    while time.time() < deadline:
        if safe(check):
            return True
        if progress.stalled():
            return False
        time.sleep(2)
    return False


def prometheus(path, **params):
    data = json.loads(request(f"{PROMETHEUS}{path}?{urllib.parse.urlencode(params)}"))
    if data.get("status") != "success":
        raise Failure(f"Prometheus: {data.get('error')}")
    return data["data"]["result"]


def prometheus_value(query, at):
    result = prometheus("/api/v1/query", query=query, time=f"{at:.3f}")
    if not result:
        raise Failure(f"nincs adat a Prometheusban: {query}")
    return float(result[0]["value"][1])


class Operator:
    def __init__(self, name, pid):
        self.name = name
        self.pid = pid
        self.threads = {}
        self.finished_threads = 0
        self.lock = threading.Lock()

    def cpu_seconds(self):
        with self.lock:
            now = {}
            try:
                for task in Path(f"/proc/{self.pid}/task").iterdir():
                    try:
                        now[task.name] = int((task / "schedstat").read_text().split()[0])
                    except (OSError, ValueError, IndexError):
                        pass
            except OSError:
                raise Failure("az operátor leállt")
            self.finished_threads += sum(v for tid, v in self.threads.items() if tid not in now)
            self.threads = now
            return (self.finished_threads + sum(now.values())) / 1e9

    def memory(self):
        fields = {}
        for line in Path(f"/proc/{self.pid}/status").read_text().splitlines():
            key, _, value = line.partition(":")
            fields[key] = value
        return int(fields["VmRSS"].split()[0]) * 1024, int(fields["VmHWM"].split()[0]) * 1024

    def reset_peak_memory(self):
        Path(f"/proc/{self.pid}/clear_refs").write_text("5")

    def metric(self, name):
        return f'{name}{{operator="{self.name}"}}'

    def wait_quiet(self, timeout=180):
        deadline = time.time() + timeout
        quiet = 0
        cpu, writes = self.cpu_seconds(), grafana_writes()
        while time.time() < deadline:
            time.sleep(1)
            now_cpu, now_writes = self.cpu_seconds(), grafana_writes()
            quiet = quiet + 1 if now_cpu - cpu < IDLE_CPU and now_writes == writes else 0
            cpu, writes = now_cpu, now_writes
            if quiet >= QUIET_SECONDS:
                return True
        return False


def find_operator(name):
    found = {"dbsp": [], "kopf": []}
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            args = [a.decode(errors="replace") for a in (proc / "cmdline").read_bytes().split(b"\0") if a]
        except OSError:
            continue
        if args and args[0].endswith("dbsp") and any(a.endswith("grafana-operator.js") for a in args):
            found["dbsp"].append((int(proc.name), args))
        elif any(a.endswith("/kopf") or a == "kopf" for a in args) and "run" in args and "handler.py" in args:
            found["kopf"].append((int(proc.name), args))

    other = "kopf" if name == "dbsp" else "dbsp"
    if found[other]:
        raise Failure(f"fut a(z) {other} operátor is (pid {found[other][0][0]}); egyszerre csak egy fusson")
    if len(found[name]) != 1:
        raise Failure(f"pontosan egy futó {name} operátor kell, talált: {len(found[name])}")
    pid, args = found[name][0]

    if name == "dbsp":
        environ = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
        watches = f"NAMESPACE={NAMESPACE}".encode() in environ
    else:
        watches = f"--namespace={NAMESPACE}" in args or any(
            a in ("--namespace", "-n") and b == NAMESPACE for a, b in zip(args, args[1:])
        )
    if not watches:
        raise Failure(f"a(z) {name} operátor nem a(z) {NAMESPACE} namespace-t figyeli")
    return Operator(name, pid)


def start_exporter(operator):
    class Metrics(BaseHTTPRequestHandler):
        def do_GET(self):
            try:
                cpu = operator.cpu_seconds()
                rss, peak = operator.memory()
                up = 1
            except (Failure, OSError):
                cpu, rss, peak, up = 0, 0, 0, 0
            body = "".join(
                [
                    f"{operator.metric('operator_up')} {up}\n",
                    f"{operator.metric('operator_cpu_seconds_total')} {cpu!r}\n",
                    f"{operator.metric('operator_memory_rss_bytes')} {rss}\n",
                    f"{operator.metric('operator_memory_peak_bytes')} {peak}\n",
                ]
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    try:
        server = ThreadingHTTPServer(("0.0.0.0", EXPORTER_PORT), Metrics)
    except OSError as err:
        raise Failure(f"a {EXPORTER_PORT}-es port foglalt: {err}")
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def follow_threads():
        while True:
            try:
                operator.cpu_seconds()
            except Failure:
                return
            time.sleep(0.1)

    threading.Thread(target=follow_threads, daemon=True).start()


def quiet_point(operator):
    operator.wait_quiet()
    return prometheus_caught_up(operator)


def prometheus_caught_up(operator):
    mark = time.time()
    while latest_sample(operator) <= mark:
        if time.time() > mark + 20:
            raise Failure(f"a Prometheus nem gyűjti a mérőszkript adatait (a :{EXPORTER_PORT}-es portot scrape-elő job)")
        time.sleep(0.25)
    return time.time()


def latest_sample(operator):
    try:
        return prometheus_value(f"timestamp({operator.metric('operator_cpu_seconds_total')})", time.time())
    except Failure:
        return 0


def all_of(items, check):
    remaining = list(items)

    def done():
        remaining[:] = [item for item in remaining if not safe(check, item)]
        return not remaining

    return done


def safe(check, *args):
    try:
        return bool(check(*args))
    except (urllib.error.URLError, OSError, KeyError, TypeError, ValueError):
        return False


def steps(n):
    x = max(1, n // 10)
    every = range(1, n + 1)
    all_orgs = [org(i) for i in every]

    org_ids = {}
    user_ids = {}

    def org_id(name):
        if name not in org_ids:
            org_ids.update(bench_orgs())
        return org_ids[name]

    def user_id(login):
        if login not in user_ids:
            user_ids.update({u["login"]: u["id"] for u in bench_users().values()})
        return user_ids[login]

    def has_datasource(i):
        return grafana(f"/api/datasources/name/{datasource(i)}", org_id(org(i))) is not None

    def has_dashboard(i):
        return grafana(f"/api/dashboards/uid/{dashboard(i)}", org_id(org(i))) is not None

    def is_member(i):
        return any(o["orgId"] == org_id(org(i)) for o in grafana(f"/api/users/{user_id(user(i))}/orgs"))

    def emails(version, who):
        users = bench_users()
        return all(users.get(user(i), {}).get("email") == f"{user(i)}-v{version}@example.com" for i in who)

    def shared_in(name):
        return {dashboard(i) for i in range(1, x + 1)} <= org_dashboards(org_id(name))

    def inline_dashboards():
        return {inline(k) for k in every} <= org_dashboards(org_id(org(1)))

    def inline_changed():
        board = grafana(f"/api/dashboards/uid/{inline(1)}", org_id(org(1)))
        return board["dashboard"].get("description") == "v1" and inline_dashboards()

    return [
        ("create-orgs", lambda: apply([organization_cr(i) for i in every]), lambda: set(all_orgs) <= set(bench_orgs())),
        (
            "create-users",
            lambda: apply([user_cr(i) for i in every]),
            lambda: {user(i) for i in every} <= set(bench_users()),
        ),
        ("create-datasources", lambda: apply([datasource_cr(i) for i in every]), all_of(every, has_datasource)),
        ("create-dashboards", lambda: apply([dashboard_cr(i, [org(i)]) for i in every]), all_of(every, has_dashboard)),
        ("users-to-orgs", lambda: apply([user_cr(i, 0, [org(i)]) for i in every]), all_of(every, is_member)),
        ("one-email", lambda: apply([user_cr(1, 1, [org(1)])]), lambda: emails(1, [1])),
        ("all-emails", lambda: apply([user_cr(i, 2, [org(i)]) for i in every]), lambda: emails(2, every)),
        (
            "dashboards-to-all-orgs",
            lambda: apply([dashboard_cr(i, all_orgs) for i in range(1, x + 1)]),
            all_of(all_orgs, shared_in),
        ),
        ("org-inline-dashboards", lambda: apply([organization_cr(1, n)]), inline_dashboards),
        ("org-inline-one-change", lambda: apply([organization_cr(1, n, changed=1)]), inline_changed),
    ]


class WriteWatcher:
    def __init__(self, writes):
        self.writes = writes
        self.last_change = None
        self.running = True
        self.thread = threading.Thread(target=self.follow, daemon=True)
        self.thread.start()

    def follow(self):
        while self.running:
            try:
                writes = grafana_writes()
            except OSError:
                writes = self.writes
            if writes != self.writes:
                self.writes = writes
                self.last_change = time.time()
            time.sleep(0.2)

    def stop(self):
        self.running = False
        self.thread.join()


def measure(operator, n, round_no, name, change, done, raw):
    start = quiet_point(operator)
    writes_before = grafana_writes()
    operator.reset_peak_memory()

    began = time.time()
    watcher = WriteWatcher(writes_before)
    change()
    applied = time.time()
    ok = False
    progress = Progress()
    while not ok and time.time() < began + STEP_TIMEOUT:
        operator.wait_quiet(timeout=began + STEP_TIMEOUT - time.time())
        ok = safe(done)
        if not ok and progress.stalled():
            break
    watcher.stop()
    seconds = (watcher.last_change or applied) - began

    end = prometheus_caught_up(operator)
    writes = grafana_writes() - writes_before
    cpu = prometheus_value(operator.metric("operator_cpu_seconds_total"), end) - prometheus_value(
        operator.metric("operator_cpu_seconds_total"), start
    )
    peak = prometheus_value(operator.metric("operator_memory_peak_bytes"), end)
    base = prometheus_value(operator.metric("operator_memory_rss_bytes"), start)

    series = {}
    for metric in ("operator_cpu_seconds_total", "operator_memory_rss_bytes"):
        series[metric] = prometheus(
            "/api/v1/query_range", query=operator.metric(metric), start=f"{start - 2:.3f}", end=f"{end + 2:.3f}", step="1s"
        )
    raw.write(json.dumps({"operator": operator.name, "n": n, "round": round_no, "step": name, "start": start, "end": end, "series": series}) + "\n")
    raw.flush()

    return {
        "date": datetime.now().isoformat(timespec="seconds"),
        "operator": operator.name,
        "n": n,
        "round": round_no,
        "step": name,
        "seconds": f"{seconds:.3f}",
        "kubectl_seconds": f"{applied - began:.3f}",
        "cpu_seconds": f"{cpu:.4f}",
        "peak_rss_mb": f"{peak / 2**20:.1f}",
        "base_rss_mb": f"{base / 2**20:.1f}",
        "grafana_writes": writes,
        "ok": ok,
    }


def remove_finalizers(names):
    for name in names:
        subprocess.run(
            ["kubectl", "patch", name, "-n", NAMESPACE, "--type=merge", "-p", '{"metadata":{"finalizers":null}}'],
            capture_output=True,
        )


def cleanup(operator):
    for kinds in (["User", "Dashboard", "Datasource"], ["Organization"]):
        kubectl("delete", ",".join(KINDS[k] for k in kinds), "-n", NAMESPACE, "--all", "--wait=false")
        if not wait_progress(lambda: not bench_crs(kinds)):
            remove_finalizers(bench_crs(kinds))
    wait_progress(lambda: not any((bench_orgs(), bench_users())))
    operator.wait_quiet()

    leftovers = bench_orgs(), bench_users()
    if any(leftovers):
        grafana("/api/user/using/1", method="POST")
        for org_id in leftovers[0].values():
            grafana(f"/api/orgs/{org_id}", method="DELETE")
        for u in leftovers[1].values():
            grafana(f"/api/admin/users/{u['id']}", method="DELETE")


def preflight():
    if os.geteuid() != 0:
        raise Failure("rootként kell futtatni (az operátor /proc adataihoz)")
    deployments = json.loads(kubectl("get", "deployments", "-A", "-o", "json"))["items"]
    for d in deployments:
        images = " ".join(c.get("image", "") for c in d["spec"]["template"]["spec"]["containers"])
        if "grafana-multi-tenant-operator" in images and d["spec"].get("replicas", 1) > 0:
            meta = d["metadata"]
            raise Failure(f"a clusterben fut egy Grafana-operátor: {meta['namespace']}/{meta['name']}; skálázd le 0-ra")


def run(name, sizes, rounds):
    operator = find_operator(name)
    preflight()
    start_exporter(operator)
    quiet_point(operator)

    RESULTS.mkdir(exist_ok=True)
    results = RESULTS / "meres.csv"
    new_file = not results.exists()
    if not new_file:
        with open(results, newline="") as f:
            if next(csv.reader(f), None) != FIELDS:
                raise Failure(f"a {results} régebbi formátumú; nevezd át vagy töröld")
    with open(results, "a", newline="") as out, open(RESULTS / "meres-prometheus.jsonl", "a") as raw:
        writer = csv.DictWriter(out, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        for n in sizes:
            complete = 0
            round_no = 0
            while complete < rounds and round_no < 2 * rounds:
                round_no += 1
                rows = []
                for step, change, done in steps(n):
                    row = measure(operator, n, round_no, step, change, done, raw)
                    rows.append(row)
                    print(
                        f"{name:4}  N={n:<3} kör {round_no}  {step:<23} {float(row['seconds']):8.2f} s"
                        f" (kubectl {float(row['kubectl_seconds']):4.2f} s)"
                        f"  CPU {float(row['cpu_seconds']):8.3f} s  csúcs-RSS {row['peak_rss_mb']:>6} MB"
                        f"  Grafana-írás {row['grafana_writes']:>5}{'' if row['ok'] else '  NEM KÉSZÜLT EL'}"
                    )
                    if not row["ok"]:
                        for r in rows:
                            r["ok"] = False
                        break
                else:
                    complete += 1
                writer.writerows(rows)
                out.flush()
                cleanup(operator)


def cell(values, digits):
    if not values:
        return "–"
    middle = statistics.median(values)
    if len(values) == 1:
        return f"{middle:.{digits}f}"
    return f"{middle:.{digits}f} ({min(values):.{digits}f}–{max(values):.{digits}f})"


def report(path):
    groups = {}
    rounds = {}
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            key = (row["operator"], int(row["n"]))
            rounds.setdefault(key, {})
            rounds[key][row["round"]] = rounds[key].get(row["round"], True) and row["ok"] == "True"
            if row["ok"] == "True":
                groups.setdefault((row["step"], int(row["n"]), row["operator"]), []).append(row)

    columns = [("seconds", "idő (s)", 2), ("cpu_seconds", "CPU (s)", 3), ("peak_rss_mb", "csúcs-RSS (MB)", 1), ("grafana_writes", "Grafana-írás", 0)]
    print("Medián (min–max) a sikeres körökből.")
    for step in STEPS:
        sizes = sorted({n for (s, n, _) in groups if s == step})
        if not sizes:
            continue
        header = ["N"] + [f"{title} {op}" for _, title, _ in columns for op in ("dbsp", "kopf")]
        print(f"\n### {step}\n")
        print("| " + " | ".join(header) + " |")
        print("|" + "---|" * len(header))
        for n in sizes:
            cells = [str(n)]
            for field, _, digits in columns:
                for op in ("dbsp", "kopf"):
                    cells.append(cell([float(r[field]) for r in groups.get((step, n, op), [])], digits))
            print("| " + " | ".join(cells) + " |")

    print("\n### Megszakadt körök (valamelyik lépés nem készült el)\n")
    print("| operátor | N | teljes kör | megszakadt kör |")
    print("|---|---|---|---|")
    for (op, n), result in sorted(rounds.items()):
        complete = sum(result.values())
        print(f"| {op} | {n} | {complete} | {len(result) - complete} |")


def main():
    parser = argparse.ArgumentParser(description="A dbsp és a kopf Grafana-operátor mérése Prometheusszal.")
    parser.add_argument("operator", choices=["dbsp", "kopf", "report"])
    parser.add_argument("--sizes", default=",".join(map(str, SIZES)))
    parser.add_argument("--rounds", type=int, default=ROUNDS)
    parser.add_argument("--results", default=str(RESULTS / "meres.csv"))
    args = parser.parse_args()

    try:
        if args.operator == "report":
            report(args.results)
        else:
            run(args.operator, [int(s) for s in args.sizes.split(",")], args.rounds)
    except Failure as err:
        print(f"hiba: {err}")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(1)


if __name__ == "__main__":
    main()
