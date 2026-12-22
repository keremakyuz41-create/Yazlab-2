"""ClickHouse HTTP arayüzü için bağımlılıksız küçük istemci (yalnızca stdlib)."""
import base64
import json
import urllib.parse
import urllib.request


class ClickHouseHTTP:
    def __init__(self, host, port, user, password, database, timeout=15):
        self.base = f"http://{host}:{port}/"
        self.database = database
        self.timeout = timeout
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}"}

    @classmethod
    def from_config(cls, cfg):
        c = cfg["clickhouse"]
        return cls(c["host"], c["http_port"], c["user"], c["password"], c["database"])

    def _post(self, query, body=b""):
        params = urllib.parse.urlencode({"query": query, "database": self.database})
        req = urllib.request.Request(self.base + "?" + params, data=body, headers=self.headers, method="POST")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return resp.read().decode("utf-8")

    def insert(self, table, rows):
        if not rows:
            return
        body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows).encode("utf-8")
        self._post(f"INSERT INTO {table} FORMAT JSONEachRow", body)

    def query(self, sql):
        out = self._post(sql.rstrip().rstrip(";") + " FORMAT JSONEachRow")
        return [json.loads(line) for line in out.splitlines() if line.strip()]
