import logging
import time
from collections import Counter
from cluster import Cluster


def wait_until(predicate, timeout=1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("Condition timed out")


def catalog(cluster, node):
    code, response = cluster.call(node, "/internal/tasks")
    assert code == 200
    return {task["task_id"]: task for task in response["tasks"]}


def add(cluster, leader, number):
    result = []
    for i in range(number):
        code, response = cluster.call(leader, "/task", {"data": f"Test task {i+1}"})
        assert code == 201, response
        result.append(response)
    return result


def run_tests():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s.%(msecs)03d %(message)s", datefmt="%H:%M:%S")
    start = time.perf_counter()
    with Cluster(seed=42) as cluster:
        leader = cluster.wait_leader()
        startup = (time.perf_counter() - start) * 1000
        assert startup < 1000
        print(f"[1] Election: OK, node={leader}, {startup:.1f} ms", flush=True)
        follower = next(i for i in cluster.nodes if i != leader)
        code, response = cluster.call(follower, "/task", {"data": "Rejected task"})
        assert code == 409 and response["leader"] == leader
        print("[2a] Follower rejects client: OK", flush=True)
        tasks = add(cluster, leader, 10)
        distribution = Counter(t["assigned_node"] for t in tasks)
        assert [t["assigned_node"] for t in tasks] == [1,2,3,1,2,3,1,2,3,1]
        expected = catalog(cluster, leader)
        assert len(expected) == 10
        for i in cluster.nodes:
            assert catalog(cluster, i) == expected
            code, response = cluster.call(follower, f"/tasks/{i}")
            assert code == 200 and response["count"] == distribution[i]
        print(f"[2b] Round-robin: OK, {dict(distribution)}", flush=True)
        start = time.perf_counter()
        cluster.stop_node(leader)
        new_leader = cluster.wait_leader()
        failover = (time.perf_counter() - start)*1000
        assert new_leader != leader and failover < 500
        print(f"[3] Failover: OK, {leader} -> {new_leader}, {failover:.1f} ms", flush=True)
        assert catalog(cluster, new_leader) == expected
        new_tasks = add(cluster, new_leader, 5)
        assert all(t["assigned_node"] != leader for t in new_tasks)
        assert len({t["task_id"] for t in new_tasks} | expected.keys()) == 15
        print("[4] Five new tasks after failover: OK", flush=True)
        current = catalog(cluster, new_leader)
        assert len(current) == 15 and all(current[i] == t for i,t in expected.items())
        for i in cluster.nodes:
            if i != leader:
                assert catalog(cluster, i) == current
        print("[5] All 15 tasks preserved, active catalogs equal: OK", flush=True)
        cluster.start_node(leader)
        wait_until(lambda: cluster.call(leader, "/status")[1].get("recovering") is False
                   and catalog(cluster, leader) == current)
        follower = next(i for i in cluster.nodes if i != new_leader)
        cluster.stop_node(follower)
        assert cluster.wait_leader() == new_leader
        extra = add(cluster, new_leader, 3)
        assert all(t["assigned_node"] != follower for t in extra)
        print("[6] Follower failure: OK", flush=True)
        cluster.start_node(follower)
        wait_until(lambda: cluster.call(follower, "/status")[1].get("recovering") is False
                   and catalog(cluster, follower) == catalog(cluster, new_leader))
        final = catalog(cluster, new_leader)
        assert len(final) == 18
        assert all(catalog(cluster, i) == final for i in cluster.nodes)
        print("[7] Follower recovery: OK, all catalogs contain 18 tasks", flush=True)
        print("ALL TESTS PASSED", flush=True)


if __name__ == "__main__":
    run_tests()
