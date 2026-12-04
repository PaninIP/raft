import threading
import time
from node import Node
from network import request
from server import Handler, NodeServer


class Cluster:
    def __init__(self, count=3, base_port=8000, seed=None):
        self.addresses = {i: f"http://127.0.0.1:{base_port+i}" for i in range(1, count+1)}
        self.nodes = {i: Node(i, self.addresses, None if seed is None else seed+i)
                      for i in self.addresses}
        self.servers = []
        self.threads = []
        try:
            for i, node in self.nodes.items():
                server = NodeServer(("127.0.0.1", base_port+i), Handler)
                server.node = node
                self.servers.append(server)
        except OSError:
            for server in self.servers:
                server.server_close()
            raise

    def __enter__(self):
        for server in self.servers:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
            thread.start()
            self.threads.append(thread)
        for node in self.nodes.values():
            with node.lock:
                node.reset_timeout()
            node.start()
        return self

    def __exit__(self, *args):
        for node in self.nodes.values():
            node.stopped.set()
        for node in self.nodes.values():
            node.close()
        for server in self.servers:
            server.shutdown()
            server.server_close()
        for thread in self.threads:
            thread.join()

    def call(self, node_id, path, body=None):
        return request(self.addresses[node_id], path, body, timeout=1.0)

    def statuses(self):
        return [self.call(i, "/status")[1] | {"node_id": i}
                for i in self.nodes]

    def wait_leader(self, timeout=1.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leaders = [s for s in self.statuses() if s.get("role") == "LEADER" and s.get("ready")]
            if len(leaders) == 1:
                return leaders[0]["node_id"]
            time.sleep(0.005)
        raise TimeoutError("No single ready leader")

    def stop_node(self, node_id):
        self.nodes[node_id].set_online(False)

    def start_node(self, node_id):
        self.nodes[node_id].set_online(True)
