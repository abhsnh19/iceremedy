#!/usr/bin/env python3
"""Local demo: build an Iceberg v3 table history and compare what each library reads.

Usage: demo/server.py [--port 8765]     needs Docker; open http://localhost:8765
Every answer comes from the real libraries, through the same code as fuzz.py.
"""
import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
import threading
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
os.environ.setdefault("COMPOSE_PROJECT_NAME", "iceberg-demo")
import fuzz  # noqa: E402

REVISIONS = {"rust-release": "", "rust-main": "8fde49e"}
# Another version to test, for example RUST_EXTRA=rust-fixed=pr3508 for an image tagged pr3508.
REVISIONS.update(pair.split("=") for pair in os.environ.get("RUST_EXTRA", "").split() if pair)
READERS = [
    {"id": "java", "name": "Java", "version": "Iceberg 1.12.0 on Spark"},
    {"id": "py", "name": "PyIceberg", "version": "0.12.0"},
    {"id": "duck", "name": "DuckDB", "version": "2.0.1"},
    {"id": "rust-release", "name": "iceberg-rust", "version": "0.11.0 release"},
    {"id": "rust-main", "name": "iceberg-rust", "version": "main at 8fde49e"},
]
READERS += [{"id": r, "name": "iceberg-rust", "version": rev} for r, rev in REVISIONS.items() if r not in [x["id"] for x in READERS]]


class Libraries(fuzz.Libraries):
    """The fuzzer's containers, plus more iceberg-rust versions."""

    def __init__(self):
        super().__init__("")
        self.rusts = {"rust-release": self.rust}
        for reader, rev in REVISIONS.items():
            if reader in self.rusts:
                continue
            self.env.update(RUST_REV=rev, RUST_TAG=rev)
            if subprocess.run(["docker", "image", "inspect", f"iceberg-interop-rust:{rev}"], capture_output=True).returncode:
                self.compose("build", "-q", "rust")
            self.rusts[reader] = f"{self.rusts['rust-release']}-{reader}"
            self.compose("run", "-d", "--name", self.rusts[reader], "--entrypoint", "sleep", "rust", "infinity")
        self.rust = self.rusts["rust-main"]  # the newer version does the writing

    def close(self):
        subprocess.run(["docker", "rm", "-f", *self.rusts.values()], stdout=subprocess.DEVNULL)
        super().close()

    def read(self, reader, table, spec):
        """Returns full, project and filter results, or {'error': ...} for a crash."""
        if reader == "java":
            return self.java(do="read", table=table, columns=spec["columns"], predicates=spec["predicates"])
        # New file names every time: Docker's shared folder can show an old version of a file that was overwritten.
        name = f"ask-{reader}-{uuid.uuid4().hex[:12]}"
        asked, out = fuzz.WORK / f"{name}-spec.json", fuzz.WORK / f"{name}.json"
        asked.write_text(json.dumps(spec))
        try:
            return self.read_files(reader, table, asked, out)
        except RuntimeError as e:
            print(f"{reader} could not answer about {table}: {e}", flush=True)
            raise
        finally:
            asked.unlink(missing_ok=True)
            out.unlink(missing_ok=True)

    def read_files(self, reader, table, asked, out):
        paths = (f"/out/fuzz/{asked.name}", f"/out/fuzz/{out.name}")
        if reader in self.rusts:
            command = [self.rusts[reader], "fuzz", "read", table, *paths]
        else:
            command = [{"py": self.py, "duck": self.duck}[reader], "python", f"/fuzz/{reader}_read.py", table, *paths]
        for attempt in range(4):
            try:
                self.exec(*command)
                return json.loads(out.read_text())
            except (RuntimeError, FileNotFoundError, json.JSONDecodeError) as e:
                # A new file can take a moment to show up across Docker's shared folder. That is not the reader's fault.
                if attempt == 3 or not re.search("No such file|EOF while parsing|Expecting value|Unterminated string", str(e)):
                    raise
                print(f"shared folder was late, asking {reader} again", flush=True)
                time.sleep(0.5)


def clean_value(kind, value):
    """The value as SQL-safe text. Raises ValueError if it does not fit the type."""
    text = str(value).strip()
    if kind == "string":
        if not re.fullmatch(r"\w{1,20}", text):
            raise ValueError("Text values can use up to 20 letters, digits and underscores.")
        return text
    pattern = r"-?\d{1,9}" if kind in ("int", "bigint") else r"-?\d{1,6}(\.\d{1,2})?"
    if not re.fullmatch(pattern, text):
        raise ValueError(f"{text or 'An empty value'} is not a valid {kind}.")
    return text


def valid_type(kind):
    if kind not in fuzz.TYPES:
        raise ValueError(f"Unknown type {kind}.")
    return kind


def valid_name(name):
    if not re.fullmatch(r"[a-z]\w{0,19}", str(name)) or name == "id":
        raise ValueError(f"{name} is not a usable column name.")
    return name


def clean_plan(plan):
    """Rebuilds the plan from known fields only, because names and values end up in SQL."""
    initial = [(int(u), valid_name(n), valid_type(t)) for u, n, t in plan["initial"]]
    if not 1 <= len(initial) <= 6 or len(plan["ops"]) > 20:
        raise ValueError("A history can have up to 6 starting columns and 20 steps.")
    ops = []
    for op in plan["ops"]:
        kind = op["op"]
        new = {"op": kind}
        if kind == "append":
            new.update(writer="rust" if op["writer"] == "rust" else "spark",
                       n=max(1, min(100, int(op["n"]))), seed=float(op["seed"]))
        elif kind == "delete":
            new.update(mod=max(2, min(50, int(op["mod"]))), rem=max(0, int(op["rem"])))
        elif kind == "add":
            t = valid_type(op["type"])
            new.update(uid=int(op["uid"]), name=valid_name(op["name"]), type=t,
                       default=None if op.get("default") in (None, "") else clean_value(t, op["default"]))
        elif kind == "rename":
            new.update(uid=int(op["uid"]), name=valid_name(op["name"]))
        elif kind in ("widen", "drop"):
            new.update(uid=int(op["uid"]))
        elif kind != "compact":
            raise ValueError(f"Unknown step {kind}.")
        ops.append(new)
    return {"initial": initial, "ops": ops}


def custom_predicate(question, described):
    name, op = question["column"], question["op"]
    if name not in described:
        raise ValueError(f"The table has no column {name} at the end of this history.")
    kind = described[name][0]
    if op in ("is_null", "not_null"):
        return {"column": name, "op": op, "sql": f"{name} {'IS NULL' if op == 'is_null' else 'IS NOT NULL'}"}
    if op not in fuzz.SYMBOLS:
        raise ValueError("Unknown comparison.")
    values = question["value"]
    if op in ("in", "not_in") and not isinstance(values, list):
        values = str(values).split(",")
    values = values if isinstance(values, list) else [values]
    if not 1 <= len(values) <= 10:
        raise ValueError("Use between 1 and 10 values.")
    return fuzz.question(name, op, kind, [clean_value(kind, v) for v in values])


def evaluate(libs, plan, readers, question=None, say=lambda text: None):
    say("Writing the table")
    return examine(libs, "demo", *fuzz.execute(libs, "demo", plan), readers, question, say)


def examine(libs, table, described, failures, readers, question=None, say=lambda text: None):
    """Asks every reader the same questions about a table that exists."""
    names = ["id"] + list(described)
    say("Asking each library")
    truth = libs.java(do="read", table=table, columns=names, predicates=[])["full"]
    preds = fuzz.predicates(random.Random(1), described, names, truth)
    if question:
        mine = custom_predicate(question, described)
        preds = [mine] + [p for p in preds if p["sql"] != mine["sql"]]
    spec = {"columns": names, "predicates": preds}

    def ask(reader):
        try:
            return reader, libs.read(reader, table, spec)
        except RuntimeError as e:
            return reader, {"full": {"error": str(e)}, "project": {}, "filter": [{"error": str(e)}] * len(preds)}

    with ThreadPoolExecutor(len(readers)) as pool:
        results = dict(pool.map(ask, readers))
    kinds = ["bigint"] + [described[n][0] for n in names[1:]]
    rows = sorted(([fuzz.parse(t, v) for t, v in zip(kinds, r)] for r in truth), key=lambda r: r[0])
    expected = [[r[0] for r in rows if fuzz.matches(p, r[names.index(p["column"])])] for p in preds]
    findings = [{"reader": f[0], "rule": f[1], "history": f[2], "detail": f[3], "question": None} for f in failures]
    for reader, got in results.items():
        for _, rule, history, detail in fuzz.check(reader, got, truth, preds, names, described):
            asked = [i for i, p in enumerate(preds) if rule == "filter" and detail.startswith(p["sql"] + ": ")]
            findings.append({"reader": reader, "rule": rule, "history": history, "detail": detail,
                             "question": asked[0] if asked else None})
    return {
        "columns": [["id", "bigint"]] + [[n, described[n][0]] for n in names[1:]],
        "rows": sorted(truth, key=lambda r: int(r[0])),
        "questions": [p["sql"] for p in preds],
        "predicates": preds,
        "expected": expected,
        "answers": {reader: [a if isinstance(a, dict) else sorted(int(v) for v in a) for a in got["filter"]]
                    for reader, got in results.items()},
        "fullErrors": {reader: got["full"]["error"] for reader, got in results.items()
                       if isinstance(got["full"], dict)},
        "findings": findings,
    }


def shrink(libs, plan, target, job):
    """Drops steps one at a time while the same kind of failure remains."""
    key = tuple(target[k] for k in ("reader", "rule", "history"))
    kept = list(range(len(plan["ops"])))
    for i in reversed(range(len(plan["ops"]))):
        trial = [k for k in kept if k != i]
        job["trying"] = i
        try:
            found = evaluate(libs, dict(plan, ops=[plan["ops"][k] for k in trial]), [key[0]])["findings"]
            still = any(tuple(f[k] for k in ("reader", "rule", "history")) == key for f in found)
        except RuntimeError:
            still = False
        if still:
            kept = trial
            job["removed"].append(i)
        else:
            job["needed"].append(i)
    job["trying"] = None
    return dict(plan, ops=[plan["ops"][k] for k in kept])


def predict(libs, table, result):
    """For each reader and question: the number of files at risk. Uses metadata only."""
    import risk  # imported here because risk itself uses this file
    rules, meta = json.loads(risk.RULES.read_text()), risk.inspect(libs, table)
    result["files"] = len(meta["files"])
    result["risk"] = {r: [len(risk.files_at_risk(rules, r, meta, p["column"], p)) for p in result["predicates"]]
                      for r in risk.READERS}
    return result


def repair(libs, plan, reader, question, everything, say):
    """Writes the table again, rewrites only the files at risk, and asks every question again."""
    import risk
    if reader not in risk.READERS:
        raise ValueError("Java is the reference, so there is nothing to repair for it.")
    say("Writing the table")
    described, failures = fuzz.execute(libs, "patient", plan)
    p = custom_predicate(question, described)
    say("Rewriting the files at risk")
    rules, meta = json.loads(risk.RULES.read_text()), risk.inspect(libs, "patient")
    columns = list(described) if everything else [p["column"]]
    chosen = set().union(*[risk.files_at_risk(rules, reader, meta, c, None if everything else p, ignore={risk.LATE})
                           for c in columns])
    libs.java(do="rewrite", table="patient", paths=sorted(chosen))
    files = [{"rows": f["rows"], "rewritten": f["path"] in chosen} for f in sorted(meta["files"], key=lambda f: f["order"])]
    return examine(libs, "patient", described, failures, [r["id"] for r in READERS], question, say), files


class App:
    def __init__(self):
        self.doctor, self.real = None, None
        self.libs, self.error = None, None
        self.jobs, self.lock = {}, threading.Lock()
        threading.Thread(target=self.start, daemon=True).start()

    def start(self):
        try:
            self.libs = Libraries()
            self.libs.java(do="create", table="demo", columns=[["id", "bigint"]])
        except (Exception, SystemExit) as e:
            traceback.print_exc()
            self.error = f"The libraries did not start: {e}"

    def on_real_files(self, body, job, say):
        import doctor
        import real
        self.real = self.real or real.Real(self.libs, [r["id"] for r in READERS])
        question = body.get("question")
        question = question and custom_predicate(question, {n: (k, "") for n, k in real.SHOWN[1:]})
        kind, reader = body["kind"], body.get("reader")
        if kind != "run" and (not question or reader not in [r["id"] for r in READERS] or reader == "java"):
            raise ValueError("Pick a wrong answer from a library other than Java, which is the reference.")
        self.real.original(say)
        if kind == "explain":
            self.doctor = self.doctor or doctor.Doctor(self.libs)
            job["diagnosis"] = self.plain(self.real.explain(self.doctor, reader, question, say))
        elif kind == "repair":
            job["result"], job["repaired"] = self.real.repair(reader, question, bool(body.get("everything")), say)
        else:
            job["result"] = self.real.result(question, say)

    def explain(self, plan, reader, question, say):
        import doctor
        if reader not in [r["id"] for r in READERS] or reader == "java":
            raise ValueError("Java is the reference, so it cannot be explained.")
        self.doctor = self.doctor or doctor.Doctor(self.libs)  # kept, so lab results are reused
        say("Writing the table and a clean copy")
        described, _ = fuzz.execute(self.libs, "patient", plan)
        columns = [["id", "bigint"]] + [[n, t] for n, (t, _) in described.items()]
        self.doctor.copy_clean("patient", columns)
        say("Tracing wrong rows to files")
        return self.plain(self.doctor.explain("patient", reader, custom_predicate(question, described), columns, say))

    @staticmethod
    def plain(found):
        """The diagnosis in plain words."""
        import doctor
        if found is None:
            raise ValueError("The table and its clean copy give the same answer, so history is not the cause.")
        for f in found.get("files", []):
            f["suspects"] = [doctor.TEXT[s] for s in f["suspects"]]
            f["cause"] = f["cause"] and [doctor.TEXT[s] for s in f["cause"]]
        return found

    def submit(self, body):
        if body["kind"] not in ("run", "shrink", "explain", "repair"):
            raise ValueError("Unknown request.")
        real = bool(body["plan"].get("real"))
        if real and body["kind"] == "shrink":
            raise ValueError("The history of the real files is fixed.")
        plan = None if real else clean_plan(body["plan"])
        job = {"state": "waiting", "say": "Waiting", "trying": None, "removed": [], "needed": [], "result": None}
        number = str(len(self.jobs) + 1)
        self.jobs[number] = job

        def work():
            with self.lock:
                job["state"] = "running"
                say = lambda text: job.update(say=text)
                try:
                    readers = [r["id"] for r in READERS]
                    if real:
                        self.on_real_files(body, job, say)
                        job["state"] = "done"
                        return
                    if body["kind"] == "explain":
                        job["diagnosis"] = self.explain(plan, body["reader"], body["question"], say)
                        job["state"] = "done"
                        return
                    if body["kind"] == "repair":
                        result, files = repair(self.libs, plan, body["reader"], body["question"], bool(body.get("everything")), say)
                        say("Checking what is still at risk")
                        job.update(result=predict(self.libs, "patient", result), repaired=files, state="done")
                        return
                    if body["kind"] == "shrink":
                        plan_now = shrink(self.libs, plan, body["target"], job)
                        job["plan"] = plan_now
                    else:
                        plan_now = plan
                    result = evaluate(self.libs, plan_now, readers, body.get("question"), say)
                    say("Reading the metadata")
                    job["result"] = predict(self.libs, "demo", result)
                    job["state"] = "done"
                except (RuntimeError, ValueError, KeyError) as e:
                    job.update(state="failed", say=str(e))
                except (Exception, SystemExit) as e:
                    traceback.print_exc()
                    job.update(state="failed", say=f"Unexpected problem: {e}")

        threading.Thread(target=work, daemon=True).start()
        return {"job": number}


class Handler(BaseHTTPRequestHandler):
    app = None

    def log_message(self, *args):
        pass

    def reply(self, body, status=200, kind="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def local(self):
        """Refuses requests that another website points at this port."""
        if self.headers.get("Host", "").split(":")[0] in ("localhost", "127.0.0.1"):
            return True
        self.reply({"error": "Open this page as localhost."}, 403)
        return False

    def do_GET(self):
        if not self.local():
            return
        path, _, query = self.path.partition("?")
        if path == "/":
            self.reply((HERE / "index.html").read_bytes(), kind="text/html; charset=utf-8")
        elif path == "/api/status":
            self.reply({"ready": self.app.libs is not None and not self.app.error, "error": self.app.error,
                        "readers": READERS, "types": fuzz.TYPES})
        elif path == "/api/random":
            self.reply(fuzz.generate(int(query) if query.isdigit() else random.randrange(10 ** 6)))
        elif path == "/api/job" and query in self.app.jobs:
            self.reply(self.app.jobs[query])
        else:
            self.reply({"error": "Not found"}, 404)

    def do_POST(self):
        if not self.local():
            return
        if self.headers.get("Content-Type") != "application/json" or self.path != "/api/job":
            return self.reply({"error": "Not found"}, 404)
        if not self.app.libs:
            return self.reply({"error": "The libraries are still starting."}, 503)
        try:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.reply(self.app.submit(body))
        except (ValueError, KeyError, TypeError) as e:
            self.reply({"error": str(e)}, 400)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    fuzz.WORK.mkdir(parents=True, exist_ok=True)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    Handler.app = App()
    print(f"Open http://localhost:{args.port}  (Ctrl-C to stop)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if Handler.app.libs:
            Handler.app.libs.close()


if __name__ == "__main__":
    import signal
    signal.signal(signal.SIGTERM, lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
    main()
