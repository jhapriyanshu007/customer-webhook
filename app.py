"""
Open webhook: accepts ANY data from customers - no required fields, no validation.
Handles JSON (any shape), form data, or raw text. Everything is stored as received.

Run locally:  pip install flask && python app.py
Render start: gunicorn app:app
"""
import json
import os
import threading
import uuid
from datetime import datetime, timezone

from flask import Flask, jsonify, request

app = Flask(__name__)
DATA_FILE = os.getenv("DATA_FILE", "received.jsonl")  # one JSON record per line
lock = threading.Lock()


def read_all():
    if not os.path.exists(DATA_FILE):
        return []
    with open(DATA_FILE) as f:
        return [json.loads(line) for line in f if line.strip()]


def parse_body():
    """Return whatever the customer sent, in the most useful form."""
    data = request.get_json(force=True, silent=True)
    if data is not None:
        return data
    if request.form:
        return request.form.to_dict(flat=False) if any(
            len(v) > 1 for v in request.form.listvalues()) else request.form.to_dict()
    raw = request.get_data(as_text=True)
    return raw if raw else None


@app.route("/", defaults={"path": ""}, methods=["POST", "PUT", "PATCH"])
@app.route("/<path:path>", methods=["POST", "PUT", "PATCH"])
def receive(path):
    record = {
        "id": uuid.uuid4().hex[:12],
        "received_at": datetime.now(timezone.utc).isoformat(),
        "path": "/" + path,
        "method": request.method,
        "ip": request.headers.get("X-Forwarded-For", request.remote_addr),
        "query": request.args.to_dict(),
        "payload": parse_body(),
    }
    with lock:
        with open(DATA_FILE, "a") as f:
            f.write(json.dumps(record) + "\n")
    print("Received:", json.dumps(record, indent=2), flush=True)
    return jsonify(success=True, id=record["id"])


@app.get("/data")
def list_data():
    rows = read_all()
    rows.reverse()  # newest first
    limit = request.args.get("limit", type=int)
    if limit:
        rows = rows[:limit]
    return jsonify(success=True, count=len(rows), data=rows)


@app.get("/data/<rid>")
def get_data(rid):
    for r in read_all():
        if r["id"] == rid:
            return jsonify(success=True, data=r)
    return jsonify(success=False, error="Not found"), 404


@app.get("/health")
def health():
    return jsonify(status="ok")


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.getenv("PORT", 5000)), debug=True)
