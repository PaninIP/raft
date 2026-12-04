from dataclasses import dataclass
from enum import Enum


class Role(str, Enum):
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"


@dataclass
class Task:
    task_id: int
    data: str
    timestamp: str
    assigned_node: int
    status: str = TaskStatus.PENDING.value
