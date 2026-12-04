import logging
import random
import threading
import time
from dataclasses import asdict
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

from models import Role, Task
from network import request

HEARTBEAT_INTERVAL = 0.050
ELECTION_MIN = 0.150
ELECTION_MAX = 0.300


class Node:
    def __init__(self, node_id, addresses, seed=None):
        self.node_id = node_id
        self.addresses = addresses
        self.peers = [i for i in addresses if i != node_id]
        self.majority = len(addresses) // 2 + 1
        self.role = Role.FOLLOWER
        self.current_term = 0
        self.voted_for = None
        self.votes_received = set()
        self.leader_id = None
        self.online = True
        self.ready = False
        self.recovering = False
        self.tasks = {}  # Общий каталог: ID задачи -> Task, включая резервные копии.
        self.random = random.Random(seed)
        self.lock = threading.RLock()
        self.submit_lock = threading.Lock()
        self.stopped = threading.Event()
        self.executor = ThreadPoolExecutor(max_workers=len(self.peers))
        self.last_heartbeat = time.monotonic()
        self.reset_timeout()
        self.next_heartbeat = 0.0
        self.worker = threading.Thread(target=self.watchdog, daemon=True)

    def reset_timeout(self):
        self.election_timeout = self.random.uniform(ELECTION_MIN, ELECTION_MAX)
        self.deadline = time.monotonic() + self.election_timeout

    def change_role(self, role, reason):
        if self.role != role:
            logging.info("Node %s: %s -> %s | term=%s | %s", self.node_id,
                         self.role.value, role.value, self.current_term, reason)
        self.role = role

    def become_follower(self, term, leader_id=None, reason="Higher term"):
        # Повторный heartbeat того же term не отменяет уже отданный голос.
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.change_role(Role.FOLLOWER, reason)
        self.votes_received.clear()
        self.leader_id = leader_id
        self.ready = False
        self.reset_timeout()

    def rpc(self, peer, path, body=None):
        return request(self.addresses[peer], path, body)

    def broadcast(self, path, body=None):
        # Запросы параллельны: недоступный узел не задерживает остальные RPC.
        futures = {i: self.executor.submit(self.rpc, i, path, body) for i in self.peers}
        return {i: future.result() for i, future in futures.items()}

    def start(self):
        self.worker.start()

    def close(self):
        self.stopped.set()
        self.worker.join()
        self.executor.shutdown(wait=True)

    def set_online(self, online):
        with self.lock:
            if self.online == online:
                return
            self.online = online
            self.become_follower(self.current_term, reason="Node stopped/restarted")
            # Эмулируем потерю локальной очереди, чтобы проверить резервирование.
            if not online:
                self.tasks.clear()
            self.recovering = online
            self.last_heartbeat = time.monotonic()
            logging.info("Node %s: %s", self.node_id, "ONLINE" if online else "OFFLINE")

    def watchdog(self):
        while not self.stopped.wait(0.005):
            with self.lock:
                if not self.online:
                    continue
                now = time.monotonic()
                heartbeat = self.role == Role.LEADER and now >= self.next_heartbeat
                election = self.role != Role.LEADER and now >= self.deadline
                recovery = self.recovering and self.leader_id is not None
                if heartbeat:
                    self.next_heartbeat = now + HEARTBEAT_INTERVAL
            if heartbeat:
                self.send_heartbeat()
            elif election:
                self.start_election()
            elif recovery:
                self.sync_from_leader()

    def request_vote(self, term, candidate_id):
        with self.lock:
            if not self.online:
                return 503, {}
            if term > self.current_term:
                self.become_follower(term)
            granted = (term == self.current_term and
                       self.voted_for in (None, candidate_id))
            if granted:
                self.voted_for = candidate_id
                self.reset_timeout()
            return 200, {"term": self.current_term, "vote_granted": granted}

    def start_election(self):
        with self.lock:
            if not self.online or self.role == Role.LEADER or time.monotonic() < self.deadline:
                return
            self.current_term += 1
            term = self.current_term
            self.change_role(Role.CANDIDATE, "Election timeout")
            self.leader_id = None
            self.voted_for = self.node_id
            self.votes_received = {self.node_id}
            self.reset_timeout()
        replies = self.broadcast("/internal/request_vote", {
            "term": term, "candidate_id": self.node_id})
        with self.lock:
            if not self.online or self.current_term != term or self.role != Role.CANDIDATE:
                return
            for peer, (code, response) in replies.items():
                if code != 200:
                    continue
                if response["term"] > term:
                    self.become_follower(response["term"])
                    return
                if response["term"] == term and response["vote_granted"]:
                    self.votes_received.add(peer)
            if len(self.votes_received) < self.majority:
                return
            self.change_role(Role.LEADER, f"Votes: {sorted(self.votes_received)}")
            self.leader_id = self.node_id
            self.ready = False
            self.next_heartbeat = time.monotonic() + HEARTBEAT_INTERVAL
        # Сначала уведомляем узлы о лидерстве, затем собираем их очереди.
        self.send_heartbeat()
        self.sync_tasks(term)

    def append_entries(self, term, leader_id):
        with self.lock:
            if not self.online:
                return 503, {}
            if term < self.current_term:
                return 200, {"term": self.current_term, "success": False}
            self.become_follower(term, leader_id, "Heartbeat")
            self.last_heartbeat = time.monotonic()
            return 200, {"term": self.current_term, "success": True}

    def send_heartbeat(self):
        with self.lock:
            if not self.online or self.role != Role.LEADER:
                return
            term = self.current_term
        replies = self.broadcast("/internal/append_entries", {
            "term": term, "leader_id": self.node_id})
        with self.lock:
            if not self.online or self.current_term != term:
                return
            for code, response in replies.values():
                if code == 200 and response["term"] > term:
                    self.become_follower(response["term"])
                    return

    def task_list(self, assigned_node=None):
        with self.lock:
            return [asdict(task) for task in sorted(self.tasks.values(), key=lambda t: t.task_id)
                    if assigned_node is None or task.assigned_node == assigned_node]

    def sync_tasks(self, term):
        replies = self.broadcast("/internal/tasks")
        with self.lock:
            if not self.online or self.role != Role.LEADER or self.current_term != term:
                return
            for code, response in replies.values():
                if code == 200:
                    for raw in response["tasks"]:
                        self.tasks.setdefault(raw["task_id"], Task(**raw))
            snapshot = self.task_list()
        # Рассылаем собранное состояние. Heartbeat остается отдельным RPC.
        self.broadcast("/internal/sync", {"term": term, "leader_id": self.node_id,
                                          "tasks": snapshot})
        with self.lock:
            if self.online and self.role == Role.LEADER and self.current_term == term:
                self.ready = True
                self.recovering = False
                logging.info("Node %s: synchronized %s tasks", self.node_id, len(self.tasks))

    def sync_from_leader(self):
        with self.lock:
            leader = self.leader_id
            term = self.current_term
        if leader is None or leader == self.node_id:
            return
        code, response = self.rpc(leader, "/internal/tasks")
        if code == 200 and response["term"] == term and response["role"] == Role.LEADER.value and response["ready"]:
            self.receive_snapshot(term, leader, response["tasks"])

    def receive_snapshot(self, term, leader_id, tasks):
        with self.lock:
            if not self.online or term != self.current_term or leader_id != self.leader_id:
                return 409, {"status": "error"}
            # Объединение, а не замена: сохраняем задачи, пришедшие параллельно.
            for raw in tasks:
                self.tasks.setdefault(raw["task_id"], Task(**raw))
            self.recovering = False
            return 200, {"status": "accepted", "node_id": self.node_id}

    def receive_task(self, term, leader_id, raw):
        with self.lock:
            if not self.online or term != self.current_term or leader_id != self.leader_id:
                return 409, {"status": "error"}
            self.tasks.setdefault(raw["task_id"], Task(**raw))
            # Одна новая задача не означает, что восстановлена вся очередь.
            return 200, {"status": "accepted", "node_id": self.node_id}

    def status(self):
        with self.lock:
            return {"node_id": self.node_id, "role": self.role.value,
                    "term": self.current_term, "leader_id": self.leader_id,
                    "ready": self.ready, "recovering": self.recovering,
                    "task_count": len(self.tasks), "online": self.online,
                    "election_timeout_ms": round(self.election_timeout * 1000, 2)}

    def not_leader(self):
        return 409, {"status": "error", "message": "This node is not the leader",
                     "leader": self.leader_id,
                     "leader_address": self.addresses.get(self.leader_id)}

    def add_task(self, data):
        # Один лидер последовательно присваивает ID; HTTP запросы могут быть конкурентными.
        with self.submit_lock:
            with self.lock:
                if not self.online or self.role != Role.LEADER:
                    return self.not_leader()
                if not self.ready:
                    return 503, {"status": "error", "message": "Leader is synchronizing"}
                term = self.current_term
            # Определяем доступные узлы. В норме все три участвуют в round-robin.
            replies = self.broadcast("/status")
            active = sorted([self.node_id] + [i for i, (code, s) in replies.items()
                            if code == 200 and s["term"] == term and
                            s["leader_id"] == self.node_id and not s["recovering"]])
            if len(active) < self.majority:
                return 503, {"status": "error", "message": "No quorum"}
            with self.lock:
                if not self.online or self.role != Role.LEADER or self.current_term != term:
                    return self.not_leader()
                task_id = max(self.tasks, default=0) + 1
                assigned_node = active[(task_id - 1) % len(active)]
                task = Task(task_id, data, datetime.now(timezone.utc).isoformat(), assigned_node)
                self.tasks[task_id] = task
            # Копии нужны, иначе задачи упавшего узла нельзя восстановить из памяти.
            replies = self.broadcast("/internal/task", {"term": term, "leader_id": self.node_id,
                                                        "task": asdict(task)})
            accepted = {self.node_id} | {i for i, (code, _) in replies.items() if code == 200}
            with self.lock:
                if not self.online or self.role != Role.LEADER or self.current_term != term:
                    return self.not_leader()
                if len(accepted) < self.majority or assigned_node not in accepted:
                    return 503, {"status": "error", "message": "Task not confirmed"}
            return 201, {"status": "success", "task_id": task_id, "assigned_node": assigned_node,
                         "message": f"Task assigned to node {assigned_node}"}
