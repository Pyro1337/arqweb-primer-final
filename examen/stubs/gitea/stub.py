"""Stub minimo del monolito (Gitea) para el CI.

Respeta la forma de la API real que usa export-worker:
GET /api/v1/repos/{owner}/{repo}/issues -> lista JSON de issues
con number, title, state y created_at. Exige el header Authorization
como el Gitea real con token. Sin dependencias externas.
"""
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ISSUES_PATH = re.compile(r"^/api/v1/repos/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/issues$")


def issues_for(owner, repo):
    return [
        {"number": n, "title": f"Issue {n} de {owner}/{repo}", "state": "open" if n % 2 else "closed",
         "created_at": f"2026-11-{n:02d}T10:00:00Z"}
        for n in range(1, 6)
    ]


class Handler(BaseHTTPRequestHandler):
    def _json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/v1/version":
            return self._json(200, {"version": "stub-1.22"})
        match = ISSUES_PATH.match(path)
        if not match:
            return self._json(404, {"message": "not found"})
        if not self.headers.get("Authorization", "").startswith("token "):
            return self._json(401, {"message": "token is required"})
        return self._json(200, issues_for(*match.groups()))

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 3000), Handler).serve_forever()
