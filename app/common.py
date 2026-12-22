import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import psycopg
from psycopg.rows import dict_row


def pg_connection():
    return psycopg.connect(host=os.getenv("PG_HOST", "postgres"), dbname=os.getenv("PG_DATABASE", "lab_db"),
                            user=os.getenv("PG_USER", "postgres"), password=os.getenv("PG_PASSWORD", "postgres"),
                            row_factory=dict_row)


def request(base, path, method="GET", payload=None, headers=None, raw=False):
    data = json.dumps(payload).encode() if payload is not None else None
    req = Request(base + path, data=data, method=method,
                  headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urlopen(req, timeout=180) as response:
            content = response.read()
            return content if raw else json.loads(content) if content else None
    except HTTPError as error:
        raise RuntimeError(f"{method} {path}: {error.code}: {error.read().decode()}") from error


def nifi(path, method="GET", payload=None, raw=False):
    return request(os.getenv("NIFI_URL", "http://nifi:8080/nifi-api"), path, method, payload, raw=raw)
