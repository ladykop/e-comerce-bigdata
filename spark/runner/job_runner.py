import os
import re
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

JOBS_DIR = "/opt/jobs"
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"


class Handler(BaseHTTPRequestHandler):
    def reply(self, code, text):
        body = text.encode("utf-8", errors="replace")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply(200, "ok")

    def do_POST(self):
        m = re.fullmatch(r"/run/([a-z0-9_]+\.py)", self.path)
        if not m or not os.path.exists(os.path.join(JOBS_DIR, m.group(1))):
            self.reply(404, "job inconnu")
            return
        job = m.group(1)
        print(f"[runner] debut {job}", flush=True)
        env = dict(os.environ, SPARK_SUBMIT_OPTS="-Djava.net.preferIPv4Stack=true")
        p = subprocess.run([SPARK_SUBMIT, os.path.join(JOBS_DIR, job)], env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        print(f"[runner] fin {job} code={p.returncode}", flush=True)
        if p.returncode == 0:
            self.reply(200, p.stdout[-20000:])
        else:
            self.reply(500, p.stdout[-5000:] + "\n--- erreurs ---\n" + p.stderr[-3000:])


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()