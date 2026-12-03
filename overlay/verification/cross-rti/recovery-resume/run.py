"""Compare uninterrupted and whole-federation rollback runs using two real JVMs."""
import argparse
import base64
import copy
import hashlib
import json
import os
from pathlib import Path
from queue import Queue
import random
import shutil
import socket
import struct
import subprocess as sp
from threading import Thread
import time
import traceback
import xml.etree.ElementTree as ET
import zipfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def prepare_fom(path):
    ns = "http://standards.ieee.org/IEEE1516-2010"
    ET.register_namespace("", ns)
    q = lambda name: "{%s}%s" % (ns, name)
    tree = ET.parse(ROOT / "javasdk/client/src/test/resources/exchange-fom.xml")
    item = next(e for e in tree.iter(q("objectClass")) if e.findtext(q("name")) == "Item")
    hidden = copy.deepcopy(item.find(q("attribute")))
    hidden.find(q("name")).text = "hidden"
    item.append(hidden)
    parent = next(tree.iter(q("interactionClass")))
    noise = copy.deepcopy(parent.find(q("interactionClass")))
    noise.find(q("name")).text = "Noise"
    noise.remove(noise.find(q("parameter")))
    parent.append(noise)
    tree.write(path, encoding="utf-8", xml_declaration=True)

class Worker:
    def __init__(self, args, folder, label, commandlog):
        self.q = Queue()
        self.log = commandlog
        self.label = label
        self.err = (folder / (label + ".stderr")).open("w", encoding="utf-8")
        self.p = sp.Popen(args, stdin=sp.PIPE, stdout=sp.PIPE, stderr=self.err,
                          text=True, encoding="utf-8", errors="replace", bufsize=1, cwd=folder)
        def collect():
            with (folder / (label + ".stdout")).open("w", encoding="utf-8") as f:
                for line in self.p.stdout:
                    f.write(line)
                    f.flush()
                    if line.startswith("@"): self.q.put(line.strip())
            self.q.put("@EOF")
        Thread(target=collect, daemon=True).start()
    def cmd(self, command):
        self.log(self.label, "command", command, self.p.pid)
        self.p.stdin.write(command + "\n")
        self.p.stdin.flush()
        reply = self.q.get(timeout=35)
        self.log(self.label, "reply", reply, self.p.pid)
        if not reply.startswith("@OK "): raise RuntimeError((self.label, command, reply))
        return json.loads(reply[4:])
    def stop(self):
        if self.p.poll() is None: self.p.kill()
        self.p.wait(timeout=10)
        self.err.close()

def require(ok, msg):
    if not ok: raise AssertionError(msg)

def tag(i): return base64.b64encode(struct.pack(">i", i)).decode()

def arm(cfg, mode, seed, inputs, recovery):
    name = "restore" if recovery else "continuous"
    folder = cfg.out / f"{mode}-{seed}-{name}"
    folder.mkdir()
    for sub in ["checkpoints", "server-save"]: (folder / sub).mkdir()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    portico = cfg.provider == "portico"
    flags = [] if portico else [str(cfg.rtid), f"--listen=127.0.0.1:{port}", "--admin-listen=",
             "--metrics-listen=127.0.0.1:0", "--log-level=error", "--auto-resign-grace=1s",
             f"--save-dir={folder / 'server-save'}"]
    report = dict(provider=cfg.provider, mode=mode, seed=seed, arm=name, inputs=inputs, steps=[], recovery={}, server_args=flags[1:])
    if portico:
        sockets = [socket.socket() for _ in range(3)]
        try:
            for s in sockets: s.bind(("127.0.0.1",0))
            ports = dict(zip(("publisher","subscriber","replacement"), (s.getsockname()[1] for s in sockets)))
        finally:
            for s in sockets: s.close()
        hosts = ",".join(f"127.0.0.1[{p}]" for p in ports.values())
        report["tcp_ports"] = ports
    workers = []
    def log(role, kind, value, pid):
        if kind=="command": report["last_command"] = [role,value]
        if kind=="reply" and value.startswith("@OK "): report["last_ok"] = list(report["last_command"])
        with (folder / "commands.jsonl").open("a", encoding="utf-8") as f:
            print(json.dumps(dict(role=role, kind=kind, value=value, pid=pid, monotonic_ns=time.monotonic_ns())), file=f)
    def spawn(role, label):
        props = ([f"-Dcross.port.base={ports[label]}", "-Dcross.rti=portico",
                  "-Djava.net.preferIPv4Stack=true", "-Dportico.jgroups.tcp.bindAddress=127.0.0.1",
                  "-Dportico.loglevel=OFF", "-Dportico.jgroups.responseTimeout=5000",
                  f"-Dportico.jgroups.tcp.initialHosts={hosts}"] if portico else
                 [f"-Dgorti.endpoint=grpc://127.0.0.1:{port}"])
        w = Worker([cfg.java, *props, "-cp", cfg.cp,
                    "org.gorti.rti.ResumeFederate", role, "RecoveryStudy", str(folder/"checkpoints"),
                    str(cfg.out/"fom.xml")], folder, label, log)
        workers.append(w)
        require(w.q.get(timeout=30) == "@READY", "startup: "+label)
        return w
    with (folder/"server.log").open("w", encoding="utf-8") as serverlog:
        server = None if portico else sp.Popen(flags, stdout=serverlog, stderr=sp.STDOUT)
        try:
            deadline = time.monotonic()+20
            while server is not None:
                require(server.poll() is None, "rtid exited; see server.log")
                try:
                    with socket.create_connection(("127.0.0.1",port),.25): break
                except OSError:
                    if time.monotonic() > deadline: raise
                    time.sleep(.1)
            a, b = spawn("A","publisher"), spawn("B","subscriber")
            a.cmd("CREATE")
            a.cmd("JOIN"); b.cmd("JOIN")
            a.cmd("DECLARE"); b.cmd("DECLARE")
            a.cmd("OBJECT"); b.cmd("DISCOVER")
            a.cmd("REGULATE"); b.cmd("REGULATE")
            def grants(t):
                a.cmd(f"ADV {mode} {t}"); b.cmd(f"ADV {mode} {t}")
                got=[a.cmd("GRANT"),b.cmd("GRANT")]
                require(got==[t,t], ("grants", t, got))
                return got
            def step(t, value, seq, prev):
                times=grants(t)
                state=(prev[0]*17+value)%1000003
                sink=(prev[1]+2*state+7)%1000003
                require(a.cmd(f"SEND {value} {seq}")==state, "sender state")
                b.cmd("RECEIVE")
                ar,br=a.cmd("READ"),b.cmd("READ")
                expected=[dict(kind=k, value=v, tag=tag(i+seq), order="RECEIVE", at_grant=t)
                          for k,v,i in [("attribute",state,1000),("interaction",state+7,2000)]]
                observed=sorted(br["events"],key=lambda event:event["kind"])
                require((ar,br["state"],observed)==({"state":state,"events":[]},sink,expected),
                        ("data/state",ar,br,expected,sink))
                return dict(t=t, grants=times, state=[ar["state"],br["state"]], events=observed)
            state=[0,0]
            for t,v in enumerate(inputs,1):
                row=step(t,v,t,state)
                report["steps"].append(row); state=row["state"]
                if recovery and t==2:
                    r=report["recovery"]; r["saved_state"]=state
                    a.cmd("SAVE"); a.cmd("SAVE_PART"); b.cmd("SAVE_PART")
                    a.cmd("SAVED"); b.cmd("SAVED")
                    r["discarded_step"]=step(4,9500,90,state)
                    require(all(x!=y for x,y in zip(state,r["discarded_step"]["state"])), "rollback not observable")
                    old=b.p.pid; b.stop()
                    log("subscriber","kill",b.p.returncode,old)
                    b=spawn("B","replacement"); r["old_pid"]=old
                    r["join"]=b.cmd("JOIN")
                    require(r["join"]["pid"]!=old and r["join"]["name"]=="B", "replacement identity")
                    a.cmd("RESTORE"); a.cmd("RESTORE_PART"); b.cmd("RESTORE_PART")
                    vals=[a.cmd("RESTORED"),b.cmd("RESTORED")]; r["restored"]=vals
                    require(vals==[dict(time=2,state=s,lookahead=.5) for s in state],("restored",vals,state))
            report["terminal_grants"]=grants(6)
            for w,s in zip([a,b],state):
                got=w.cmd("READ"); require(got=={"state":s,"events":[]}, ("trailing callbacks",got))
            require(b.cmd("CONSTRAIN")==6, "constrained time")
            for v in [71,72]: require(a.cmd(f"TIMED {v}"), "invalid TSO retraction handle")
            require(b.cmd("READ")=={"state":state[1],"events":[]}, "early delivery before advance")
            a.cmd("ADV TAR 8"); b.cmd(f"ADV {mode} 8")
            first=b.cmd("GRANT"); require(first==(8 if mode=="TAR" else 7), ("first grant", first))
            received=b.cmd("READ")
            events=sorted(received["events"],key=lambda e:e["value"])
            expected=[dict(value=v,tag=tag(4000+v),timestamp=7,prior_grant=6) for v in [71,72]]
            require(events==expected and received["state"]==(state[1]+143)%1000003, ("TSO group",received))
            bgrants=[first]
            if mode=="NMR":
                b.cmd("ADV NMR 8"); bgrants.append(b.cmd("GRANT"))
            agrant=a.cmd("GRANT")
            require(agrant==8 and bgrants[-1]==8, "final TSO grants")
            for w,s in zip([a,b],[state[0],received["state"]]):
                require(w.cmd("READ")=={"state":s,"events":[]}, "unexpected final callback")
            report["timed_probe"]=dict(request=8,events=events,publisher_grant=agrant,subscriber_grants=bgrants,
                                       states=[state[0],received["state"]])
            b.cmd("RESIGN"); a.cmd("RESIGN"); a.cmd("DESTROY"); b.cmd("CLOSE"); a.cmd("CLOSE")
            report["status"]="pass"
        except Exception:
            report["status"]="fail"; report["error"]=traceback.format_exc()
        finally:
            for w in workers: w.stop()
            if server is not None:
                if server.poll() is None: server.terminate()
                server.wait(timeout=10)
            dump(folder/"result.json",report)
    print(mode,seed,name,report["status"],report.get("error",""),flush=True)
    return report

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--provider",choices=["gorti","portico"],default="gorti")
    for k in ["rtid","client-jar","deps","portico-jar","gson","transport-xml"]: p.add_argument("--"+k,type=Path)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--jdk",type=Path)
    p.add_argument("--seeds",nargs="+",type=int,default=[1516,1517])
    p.add_argument("--modes",nargs="+",choices=["TAR","NMR"],default=["TAR","NMR"])
    cfg=p.parse_args()
    cfg.out=cfg.out.resolve(); cfg.out.mkdir(parents=True,exist_ok=False)
    cfg.java=str(cfg.jdk/"bin"/"java") if cfg.jdk else shutil.which("java")
    javac=str(cfg.jdk/"bin"/"javac") if cfg.jdk else shutil.which("javac")
    classes=cfg.out/"classes"; classes.mkdir()
    if cfg.provider=="portico":
        if not all([cfg.portico_jar,cfg.gson,cfg.transport_xml]): p.error("Portico needs --portico-jar, --gson, --transport-xml")
        override=cfg.out/"transport.jar"
        with zipfile.ZipFile(override,"w") as z: z.write(cfg.transport_xml,"etc/jgroups-udp.xml")
        binaries=[cfg.portico_jar,cfg.gson,cfg.transport_xml]
        cp=os.pathsep.join(str(j.resolve()) for j in [override,cfg.gson,cfg.portico_jar])
    else:
        if not all([cfg.rtid,cfg.client_jar,cfg.deps]): p.error("gorti needs --rtid, --client-jar, --deps")
        cfg.rtid=cfg.rtid.resolve()
        deps=cfg.deps.read_text(encoding="utf-8-sig").strip()
        cp=os.pathsep.join([str(cfg.client_jar.resolve()),deps])
        binaries=[cfg.rtid,cfg.client_jar]
    sources=[HERE.parent/"TestRti.java", HERE/"ResumeFederate.java"]
    sp.run([javac,"--release","11","-encoding","UTF-8","-cp",cp,"-d",str(classes),*map(str,sources)],check=True)
    cfg.cp=str(classes)+os.pathsep+cp
    prepare_fom(cfg.out/"fom.xml")
    dump(cfg.out/"environment.json",dict(java=sp.run([cfg.java,"-version"],capture_output=True,text=True).stderr,
         provider=cfg.provider,hashes={Path(f).name:digest(f) for f in [*binaries,HERE/"run.py",*sources,cfg.out/"fom.xml"]}))
    pairs=[]
    for mode in cfg.modes:
        for seed in cfg.seeds:
            rng=random.Random(seed); inputs=[rng.randint(1,499) for _ in range(5)]
            baseline=arm(cfg,mode,seed,inputs,False); restored=arm(cfg,mode,seed,inputs,True)
            match=all(r["status"]=="pass" for r in [baseline,restored]) and all(
                baseline[k]==restored[k] for k in ["steps","terminal_grants","timed_probe"])
            pairs.append(dict(mode=mode,seed=seed,baseline=baseline["status"],recovery=restored["status"],match=match))
            dump(cfg.out/"comparison.json",pairs)
    return 0 if all(p["match"] for p in pairs) else 1
if __name__=="__main__": raise SystemExit(main())
