"""Cross-check two completed provider runs against their actual invocation logs."""
import argparse
import base64
import hashlib
import json
from pathlib import Path


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def replies(folder):
    commands = []
    for line in (folder/"commands.jsonl").read_text(encoding="utf-8").splitlines():
        entry = json.loads(line)
        if entry["kind"] == "command":
            commands.append(dict(role=entry["role"], call=entry["value"]))
        elif entry["kind"] == "reply":
            reply = entry["value"]
            commands[-1]["reply"] = json.loads(reply[4:]) if reply.startswith("@OK ") else reply
    return commands


def outcome(folder):
    report = read(folder/"result.json")
    calls = replies(folder)
    def did(role, command):
        return any(r["role"]==role and r["call"]==command for r in calls)
    fail = report.get("error","").strip().splitlines()
    return {"status":report["status"], "validated_rounds":len(report["steps"]),
            "save_called":did("publisher","SAVE"), "replacement_join_called":did("replacement","JOIN"),
            "restore_called":did("publisher","RESTORE"), "last_command":report["last_command"],
            "last_successful_reply":report["last_ok"],
            "error":fail[-1] if fail else None, "report_sha256":sha(folder/"result.json"),
            "commands_sha256":sha(folder/"commands.jsonl")}, report, calls


def first_exchange(calls):
    readout = next((x["reply"] for x in calls if x["role"]=="subscriber" and x["call"]=="READ" and "reply" in x),None)
    if not isinstance(readout,dict): return None
    return {"state":readout["state"],"events":[{**e,"tag":base64.b64decode(e["tag"]).hex()} for e in
            sorted(readout["events"],key=lambda e:e["kind"])]}


def compare(gorti,portico):
    genv,penv = [read(p/"environment.json") for p in (gorti,portico)]
    common = ("TestRti.java","ResumeFederate.java","run.py","fom.xml")
    if any(genv["hashes"][k]!=penv["hashes"][k] for k in common):
        raise ValueError("Provider sessions did not share the same sources and FOM")
    if genv["java"]!=penv["java"]: raise ValueError("Provider sessions used different Java settings")
    def pairs(root): return {(p["mode"],p["seed"]):p for p in read(root/"comparison.json")}
    gp,pp=pairs(gorti),pairs(portico)
    if gp.keys()!=pp.keys(): raise ValueError("Different mode/seed sets")
    rows=[]
    for mode,seed in sorted(gp):
        for arm in ("continuous","restore"):
            stem=f"{mode}-{seed}-{arm}"
            g,gr,gc=outcome(gorti/stem); p,pr,pc=outcome(portico/stem)
            keys=("inputs","seed","mode","arm")
            if any(gr[k]!=pr[k] for k in keys): raise ValueError("Different inputs: "+stem)
            n=min(len(gr["steps"]),len(pr["steps"]))
            equal_trajectory=None
            if g["status"]==p["status"]=="pass":
                equal_trajectory=all(gr[k]==pr[k] for k in ("steps","terminal_grants","timed_probe"))
            rows.append(dict(mode=mode,seed=seed,arm=arm,inputs=gr["inputs"],gorti=g,portico=p,
                             complete_trajectory_equal=equal_trajectory,common_validated_rounds=n,
                             common_prefix_equal=gr["steps"][:n]==pr["steps"][:n] if n else None,
                             first_exchange=dict(gorti=first_exchange(gc),portico=first_exchange(pc))))
    return dict(sessions=[gorti.name,portico.name],common_sha256={k:genv["hashes"][k] for k in common},
                java=genv["java"],portico_sha256=penv["hashes"]["portico.jar"],arms=rows)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for arg in ["gorti","portico","out"]: p.add_argument("--"+arg,required=True,type=Path)
    a=p.parse_args()
    a.out.write_text(json.dumps(compare(a.gorti,a.portico),indent=2)+"\n",encoding="utf-8")
