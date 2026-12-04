import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Вместо каждого HTTP-запроса выводим события Raft.

    def reply(self, code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        node = self.server.node
        if not node.status()["online"]:
            return self.reply(503, {"status": "error", "message": "Node offline"})
        if self.path == "/status":
            return self.reply(200, node.status())
        if self.path == "/internal/tasks":
            return self.reply(200, {**node.status(), "tasks": node.task_list()})
        if self.path.startswith("/tasks/"):
            try:
                node_id = int(self.path.split("/")[-1])
                if node_id not in node.addresses:
                    raise ValueError()
            except ValueError:
                return self.reply(404, {"status": "error", "message": "Unknown node"})
            tasks = node.task_list(node_id)
            return self.reply(200, {"node_id": node_id, "tasks": tasks, "count": len(tasks)})
        self.reply(404, {"status": "error", "message": "Unknown endpoint"})

    def do_POST(self):
        node = self.server.node
        if not node.status()["online"]:
            return self.reply(503, {"status": "error", "message": "Node offline"})
        try:
            data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            if self.path == "/task":
                if not isinstance(data["data"], str) or not data["data"].strip():
                    raise ValueError()
                result = node.add_task(data["data"])
            elif self.path == "/internal/request_vote":
                result = node.request_vote(data["term"], data["candidate_id"])
            elif self.path == "/internal/append_entries":
                result = node.append_entries(data["term"], data["leader_id"])
            elif self.path == "/internal/task":
                result = node.receive_task(data["term"], data["leader_id"], data["task"])
            elif self.path == "/internal/sync":
                result = node.receive_snapshot(data["term"], data["leader_id"], data["tasks"])
            else:
                result = 404, {"status": "error", "message": "Unknown endpoint"}
        except (ValueError, KeyError, TypeError):
            result = 400, {"status": "error", "message": "Invalid request"}
        self.reply(*result)


class NodeServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
