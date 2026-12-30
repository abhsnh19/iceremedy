"""Summarises risk.py test output. Usage: risk_report.py out/fuzz/risk.jsonl..."""
import collections
import json
import sys

R = [json.loads(l) for f in sys.argv[1:] for l in open(f)]
print(len(R), "tables")
for reader in dict.fromkeys(x["reader"] for r in R for x in r["questions"]):
    q = [x for r in R for x in r["questions"] if x["reader"] == reader]
    c = collections.Counter((x["risk"], x["outcome"] != "ok") for x in q)
    print(f"{reader}: {len(q)} questions; at risk and failed {c[1, 1]}, at risk but fine {c[1, 0]}, "
          f"safe but FAILED {c[0, 1]}, safe and fine {c[0, 0]}")
    n = collections.Counter((x["naive"], x["outcome"] != "ok") for x in q)
    print(f"   naive rule: at risk and failed {n[1, 1]}, at risk but fine {n[1, 0]}, safe but FAILED {n[0, 1]}, safe and fine {n[0, 0]}")
    print("   at risk but fine:", dict(collections.Counter((x["op"], x["type"].split("(")[0]) for x in q if x["risk"] and x["outcome"] == "ok")))
    for r in R:
        for x in r["questions"]:
            if x["reader"] == reader and not x["risk"] and x["outcome"] != "ok":
                print("   MISSED", r["seed"], x["sql"], x["outcome"])
    for scope in ("question", "table"):
        d = [dict(p, seed=r["seed"]) for r in R for p in r["repairs"] if p["reader"] == reader and p["scope"] == scope]
        if not d:
            continue
        bad = [p for p in d if p["wrong_after"] or not p["same_rows"] or not p["untouched_kept"] or not p["removed"]]
        print(f"   repair for one {scope}: {len(d)} tables, {len(d) - len(bad)} fully fixed; wrong answers "
              f"{sum(p['wrong_before'] for p in d)} -> {sum(p['wrong_after'] for p in d)}; rewrote {sum(p['files'] for p in d)} "
              f"of {sum(p['total'] for p in d)} files; none {sum(p['files'] == 0 for p in d)}, "
              f"some {sum(0 < p['files'] < p['total'] for p in d)}, all {sum(p['files'] == p['total'] for p in d)}")
        control = [p["reverse_still_wrong"] for p in d if "reverse_still_wrong" in p]
        if control:
            print(f"      control, all other files rewritten instead: still wrong {sum(control)} of {len(control)}")
        for p in bad:
            print("      PROBLEM", p)
