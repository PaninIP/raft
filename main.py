import json
import logging
from cluster import Cluster


def show(data):
    print(json.dumps(data, ensure_ascii=False, indent=2))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    with Cluster() as cluster:
        print("Leader:", cluster.wait_leader())
        print("HTTP: http://127.0.0.1:8001, :8002, :8003")
        while True:
            print("\n1 — статусы; 2 — добавить задачу; 3 — задачи узла; 4 — остановить узел; 5 — восстановить узел; 0 — выход")
            try:
                choice = input("> ").strip()
                if choice == "0":
                    break
                if choice == "1":
                    show(cluster.statuses())
                elif choice == "2":
                    node_id = int(input("Куда отправить запрос (1-3): "))
                    show(cluster.call(node_id, "/task", {"data": input("Задача: ")}))
                elif choice == "3":
                    node_id = int(input("Задачи какого узла (1-3): "))
                    show(cluster.call(cluster.wait_leader(), f"/tasks/{node_id}"))
                elif choice == "4":
                    cluster.stop_node(int(input("Номер узла (1-3): ")))
                elif choice == "5":
                    cluster.start_node(int(input("Номер узла (1-3): ")))
            except (ValueError, KeyError, TimeoutError) as error:
                print("Ошибка:", error)
            except (EOFError, KeyboardInterrupt):
                break


if __name__ == "__main__":
    main()
