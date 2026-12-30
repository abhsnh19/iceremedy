"""btc_full.py check | btc_full.py repair READER...   Rules are the frozen ones; nothing is learned here."""
from btc import *
what, readers = sys.argv[1], sys.argv[2:]
rules = json.loads(risk.RULES.read_text())
if what == "check": readers = risk.READERS
fuzz.WORK.mkdir(parents=True, exist_ok=True); libs = server.Libraries(); log = open(f"out/btc-{what}-{'-'.join(readers) if what=='repair' else 'all'}.jsonl", "w")
def put(**r): log.write(json.dumps(r) + "\n"); log.flush()
def sizes(t): return {p: (int(b), int(n)) for p, b, n in libs.java(do="query", table=t, sql="SELECT file_path, file_size_in_bytes, record_count FROM {table}.files")}
def verdicts(t, r, rows, qs):
    if len(qs) > 1 and not libs.read(r, t, {"columns": ["id"], "predicates": []}): raise SystemExit("reader down")
    return [outcome(a, rows, q) for a, q in zip(ask(libs, t, [r], ["id"], qs)[r], qs)]
try:
    build(libs, "btc"); rows = truth(libs, "btc"); qs = questions(rows); say(len(rows), "rows", len(qs), "questions")
    if what == "check":
        t = time.time(); meta = inspect(libs, "btc"); say(f"metadata read {time.time()-t:.1f}s")
        info = {c: suspects(meta, c)[0] for c in NAMES[1:]}
        pred = {r: [bool(files_at_risk(rules, r, meta, q["column"], q)) for q in qs] for r in readers}
        got = ask(libs, "btc", readers, ["id"], qs); say("answers in")
        for r in readers:
            n = {}
            for q, k, a in zip(qs, pred[r], got[r]):
                o = outcome(a, rows, q); key = ("risk" if k else "safe", o); n[key] = n.get(key, 0) + 1
                put(reader=r, sql=q["sql"], column=q["column"], op=q["op"], risk=k, outcome=o, got=len(a) if isinstance(a, list) else a["error"],
                    want=len([1 for x in rows if fuzz.matches(q, x[NAMES.index(q["column"])])]),
                    naive=any(f["suspects"] for f in info[q["column"]].values()))
            say(r, n)
    else:
        d = doctor.Doctor(libs); d.copy_clean("btc", COLS); say("clean copy made"); dirty = False
        for r in readers:
            if dirty: build(libs, "btc"); dirty = False
            q = fuzz.question("fee", "ne" if r == "py" else "lt", "double", [0.0 if r == "py" else 0.01])
            e = d.explain("btc", r, q, COLS); put(step="explain", reader=r, sql=q["sql"], groups=e["groups"], files=e["files_total"], wrong=e["wrong_rows"])
            say(r, "explain", e["groups"], e["wrong_rows"], "wrong of", e["files_total"], "files")
            fee = [x for x in qs if x["column"] == "fee"]; everything = qs
            before_all = verdicts("btc", r, rows, everything); say(r, "wrong before", sum(o != "ok" for o in before_all), "of", len(everything))
            for scope, cols, p, rev in (("question", ["fee"], q, False), ("table", NAMES[1:], None, False), ("reverse", ["fee"], q, True)):
                if dirty: build(libs, "btc")
                qs = everything if scope == "table" else fee  # a one-column repair is checked on that column
                before = [o for o, x in zip(before_all, everything) if x in qs]
                dirty = True; s = sizes("btc"); done = repair(libs, rules, r, "btc", cols, p, reverse=rev); left = sizes("btc")
                gone = [v for k, v in s.items() if k not in left]
                same = truth(libs, "btc") == rows; after = verdicts("btc", r, rows, qs)
                rec = dict(step=scope, reader=r, sql=p and p["sql"], files=done["files"], total=done["total"], removed=done["removed"], untouched_kept=done["untouched_kept"],
                    bytes=sum(v[0] for v in gone), bytes_total=sum(v[0] for v in s.values()), rows=sum(v[1] for v in gone), same_rows=same,
                    asked=len(qs), question_ok=verdicts("btc", r, rows, [q]) == ["ok"], wrong_before=sum(o != "ok" for o in before), wrong_after=sum(o != "ok" for o in after),
                    newly_wrong=sum(a == "ok" != b for a, b in zip(before, after)), seconds=done.get("seconds"))
                put(**rec); say(rec)
finally: libs.close(); say("closed")
