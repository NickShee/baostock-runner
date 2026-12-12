"""One disposable BaoStock SDK process. Only the parent owns the ledger and SQLite."""
import json
import os
import socket
import subprocess
import sys
from types import SimpleNamespace


def _serve(channel, sdk, limit):
    with channel, channel.makefile("rb") as stream:
        for line in stream:
            method, params = json.loads(line)
            try:
                result = getattr(sdk, method)(**params)
                reply = {"rows": [], "fields": [], "error_code": getattr(result, "error_code", "0"),
                         "error_msg": getattr(result, "error_msg", "")}
                if method.startswith("query_") and reply["error_code"] == "0":
                    reply["fields"] = result.fields
                    while result.next():
                        if len(reply["rows"]) >= limit:
                            raise ValueError(f"BaoStock result set exceeded {limit} rows")
                        reply["rows"].append(result.get_row_data())
                    reply["error_code"], reply["error_msg"] = result.error_code, result.error_msg
            except Exception as exc:
                reply = {"failure": type(exc).__name__, "network": isinstance(exc, OSError)}
            channel.sendall(json.dumps(reply, ensure_ascii=False).encode() + b"\n")


class SdkProcess:
    """Replicate the small part of the SDK used by the gateway, with bounded IPC."""
    def __init__(self, timeout, max_rows):
        self.timeout, self.max_rows = timeout, max_rows
        self.proc = self.channel = self.stream = None
        self.logged_in = False

    def _start(self):
        self.close()
        self.channel, child = socket.socketpair()
        self.channel.settimeout(self.timeout)
        self.stream = self.channel.makefile("rb")
        with child:
            self.proc = subprocess.Popen(
                [sys.executable, "-m", "baostock_runner.sdk_process", str(child.fileno()), str(self.max_rows)],
                pass_fds=(child.fileno(),), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                env={k: v for k, v in os.environ.items() if not k.startswith("BAOSTOCK_")})

    def is_login(self):
        return self.logged_in and self.proc is not None and self.proc.poll() is None

    def abort(self):
        proc = self.proc
        if proc is not None and proc.poll() is None:
            proc.kill()

    def close(self):
        self.logged_in = False
        self.abort()
        if self.proc is not None:
            self.proc.wait(timeout=5)
        if self.stream:
            self.stream.close()
        if self.channel:
            self.channel.close()
        self.proc = self.stream = self.channel = None

    def _request(self, method, params):
        if method == "login":
            self._start()
        elif not self.is_login():
            raise ConnectionError("BaoStock SDK session unavailable")
        try:
            self.channel.sendall(json.dumps([method, params]).encode() + b"\n")
            line = self.stream.readline()
            if not line:
                raise ConnectionError("BaoStock SDK process exited")
            data = json.loads(line)
        except (OSError, ValueError) as exc:
            self.close()
            raise ConnectionError(f"BaoStock SDK {method} interrupted ({type(exc).__name__})") from exc
        if "failure" in data:
            error = ConnectionError if data["network"] else RuntimeError
            raise error(f"BaoStock SDK {method} failed ({data['failure']})")
        if method == "login":
            self.logged_in = data["error_code"] == "0"
        if method == "logout":
            self.close()
        rows = iter(data.pop("rows"))
        response = SimpleNamespace(**data)

        def advance():
            response.row = next(rows, None)
            return response.row is not None

        response.next = advance
        response.get_row_data = lambda: response.row
        return response

    def __getattr__(self, method):
        if method in ("login", "logout") or method.startswith("query_"):
            return lambda **kwargs: self._request(method, kwargs)
        raise AttributeError(method)


if __name__ == "__main__":
    import baostock
    _serve(socket.socket(fileno=int(sys.argv[1])), baostock, int(sys.argv[2]))
