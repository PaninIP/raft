import argparse
import json
from network import request


def main():
    parser = argparse.ArgumentParser(description="HTTP client for the task queue")
    parser.add_argument("action", choices=["status", "task", "tasks"])
    parser.add_argument("node", type=int, choices=[1, 2, 3])
    parser.add_argument("value", nargs="?")
    args = parser.parse_args()
    address = f"http://127.0.0.1:{8000+args.node}"
    if args.action == "status":
        result = request(address, "/status", timeout=1)
    elif args.action == "task":
        if not args.value:
            parser.error("Enter task data")
        result = request(address, "/task", {"data": args.value}, timeout=1)
    else:
        if args.value not in ("1", "2", "3"):
            parser.error("Enter assigned node ID (1-3)")
        result = request(address, f"/tasks/{args.value}", timeout=1)
    print("HTTP", result[0])
    print(json.dumps(result[1], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
