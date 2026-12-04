import json
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError


# Все RPC и клиентские запросы используют обычный HTTP с JSON.
def request(address, path, data=None, timeout=0.10):
    body = None if data is None else json.dumps(data).encode("utf-8")
    req = Request(address + path, data=body,
                  headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=timeout) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)
    except (URLError, OSError, TimeoutError):
        return 503, {"status": "error", "message": "Node unavailable"}
