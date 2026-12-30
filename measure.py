import subprocess, sys, time, glob, os, threading, queue
exe, ext, label = sys.argv[1], sys.argv[2], sys.argv[3]
def q(p): return glob.glob(f"{ext}/**/{p}.duckdb_extension", recursive=True)[0].replace("\\", "/")
class Db:
    def __init__(s):
        s.p = subprocess.Popen([exe, "-unsigned", "-csv", "-noheader"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        s.q = queue.Queue(); s.n = 0
        threading.Thread(target=lambda: [s.q.put(l.rstrip()) for l in s.p.stdout], daemon=True).start()
        s.run("; ".join(f"LOAD '{q(e)}'" for e in ("core_functions", "httpfs", "quack")))
    def run(s, sql):
        s.n += 1; t = time.time(); s.p.stdin.write(f"{sql};\n.print __done{s.n}\n"); s.p.stdin.flush(); out = []
        while True:
            l = s.q.get(timeout=300)
            if l.endswith(f"__done{s.n}"): s.t = time.time() - t; return out
            out.append(l)
def scenario(name, host="localhost", mem=True, hb="", n=100, stop=True, load=True):
    srv, c = Db(), Db()
    srv.run("CREATE TABLE t AS SELECT range AS i FROM range(100); SET GLOBAL quack_enable_reconnects=true; SET GLOBAL quack_result_ttl=0")
    if mem: srv.run("SET GLOBAL temp_directory='spill_dir'; SET GLOBAL memory_limit='16MB'")
    uri = srv.run(f"SELECT listen_uri FROM quack_serve('quack:{host}:0', token => 'asdf')")[-1]
    A, Q = [], []
    for i in range(n):
        o = c.run(f"ATTACH '{uri}' AS c{i} (TYPE quack, token 'asdf'{hb})"); A.append(c.t)
        if o: print(label, name, "ATTACH:", o[:1])
        c.run(f"SELECT count(*) FROM c{i}.t"); Q.append(c.t)
    tenth = lambda x: " ".join(f"{sum(x[k:k + n // 10]) / (n // 10) * 1000:.0f}" for k in range(0, n, n // 10))
    if stop: srv.run(f"CALL quack_stop('{uri}')"); ts = srv.t
    else: ts = 0
    D = []
    for i in range(n): c.run(f"DETACH c{i}"); D.append(c.t)
    t = time.time(); c.p.stdin.write(".exit\n"); c.p.stdin.flush(); c.p.wait(); te = time.time() - t
    srv.p.kill()
    print(f"{label:8} {name:34} attach {sum(A):6.1f} s  query {sum(Q):6.1f} s  stop {ts:5.1f} s  detach {sum(D):6.1f} s  exit {te:5.1f} s | ms per attach: {tenth(A)} | per detach: {tenth(D)}", flush=True)
scenario("as the test")
scenario("no memory limit", mem=False)
scenario("no heartbeats", hb=", heartbeat_timeout 86400")
scenario("127.0.0.1", host="127.0.0.1")
scenario("server not stopped", stop=False)
