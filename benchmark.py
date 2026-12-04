import time
import statistics
from cluster import Cluster


def main():
    count = 500
    with Cluster(seed=42) as cluster:
        leader = cluster.wait_leader()
        durations = []
        start = time.perf_counter()
        for i in range(count):
            t = time.perf_counter()
            code, response = cluster.call(leader, "/task", {"data": f"Benchmark {i}"})
            assert code == 201, response
            durations.append((time.perf_counter() - t) * 1000)
        elapsed = time.perf_counter() - start
        for node in cluster.nodes:
            assert cluster.call(node, "/status")[1]["task_count"] == count
        print(f"Tasks verified on each node: {count}")
        print(f"Mean latency: {statistics.mean(durations):.3f} ms")
        print(f"Throughput: {count/elapsed:.2f} tasks/s")
        print(f"Total time: {elapsed:.3f} s")


if __name__ == "__main__":
    main()
