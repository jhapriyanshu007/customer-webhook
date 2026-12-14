"""
Open webhook: accepts ANY data and returns everything received, always with 200 OK.
Also reads "wa_id" + "payload" from the data and sends a WhatsApp template:
    payload "New Booking"       -> template new_booking_tem
    payload "existing_booking"  -> template existing_booking_tem
    payload "Fab Guest"         -> template fab_guest_tem

Run locally:  pip install -r requirements.txt && python app.py
Render start: gunicorn -w 2 --threads 8 -b 0.0.0.0:$PORT app:app
"""
import json
import os
import threading
import re
import uuid
from datetime import datetime, timezone

import requests
from concurrent.futures import ThreadPoolExecutor
from flask import Flask, jsonify, request

app = Flask(__name__)
DATA_FILE = os.getenv("DATA_FILE", "received.jsonl")  # one JSON record per line
lock = threading.Lock()

# WhatsApp calls run in a background pool so the webhook can reply instantly
pool = ThreadPoolExecutor(max_workers=int(os.getenv("WA_WORKERS", "30")))
http = requests.Session()  # reuses connections = much faster repeated calls
http.mount("https://", requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=50))

WA_URL = os.getenv("WA_URL", "https://apiwa.wocom365.com/v3/731944126679010/messages")
WA_API_KEY = os.getenv("WA_API_KEY", "")  # set this as an environment variable

# normalized payload text -> template name
TEMPLATES = {
    "new_booking": "new_booking_tem",
    "existing_booking": "existing_booking_tem",
    "fab_guest": "fab_guest_tem",
}


def find_key(obj, key):
    """Find the first value for `key` anywhere inside nested dicts/lists."""
    if isinstance(obj, dict):
        if key in obj and obj[key] not in (None, ""):
            return obj[key]
        for v in obj.values():
            found = find_key(v, key)
            if found is not None:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = find_key(v, key)
            if found is not None:
                return found
    return None


def normalize(text):
    """'New Booking' / 'new-booking' / 'NEW_BOOKING' -> 'new_booking'"""
    return re.sub(r"[^a-z0-9]+", "_", str(text).lower()).strip("_")


def _send_whatsapp(body):
    """Look for wa_id + payload in the customer's data and send the matching template."""
    wa_id = find_key(body, "wa_id")
    payload = find_key(body, "payload")
    result = {"wa_id": wa_id, "payload": payload, "sent": False}

    if not wa_id or payload is None:
        result["note"] = "wa_id or payload not found, nothing sent"
        return result
    template = TEMPLATES.get(normalize(payload))
    if not template:
        result["note"] = "payload did not match any template, nothing sent"
        return result
    if not WA_API_KEY:
        result["note"] = "WA_API_KEY env var is not set, nothing sent"
        return result

    data = {
        "messaging_product": "whatsapp",
        "recipient_type": "individual",
        "to": str(wa_id),
        "type": "template",
        "template": {"name": template, "language": {"code": "en"}},
    }
    try:
        r = http.post(
            WA_URL,
            headers={"apikey": WA_API_KEY, "Content-Type": "application/json"},
            json=data,
            timeout=10,
        )
        try:
            api_response = r.json()
        except ValueError:
            api_response = r.text
        result.update(sent=r.ok, template=template, status_code=r.status_code,
                      api_response=api_response)
    except Exception as e:
        result.update(template=template, error=repr(e))
    return result


def send_whatsapp(body):
    result = _send_whatsapp(body)
    print("[WHATSAPP]", json.dumps(result), flush=True)  # logged for every outcome
    return result


def parse_body():
    """Return whatever the customer sent, in the most useful form."""
    data = request.get_json(force=True, silent=True)
    if data is not None:
        return data
    if request.form:
        return request.form.to_dict()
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
    try:
        with lock:
            with open(DATA_FILE, "a") as f:
                f.write(json.dumps(record) + "\n")
    except Exception as e:  # never fail the customer because of storage
        print("[STORAGE ERROR]", repr(e), flush=True)
    print("Received:", json.dumps(record), flush=True)

    # send in background; result is printed in the logs as [WHATSAPP]
    pool.submit(lambda: send_whatsapp(record["payload"]))
    whatsapp = "queued (see [WHATSAPP] lines in logs)"

    # always 200 OK with everything that was received
    return jsonify(success=True, **record, whatsapp=whatsapp), 200


@app.get("/data")
def list_data():
    rows = []
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE) as f:
            rows = [json.loads(l) for l in f if l.strip()]
    rows.reverse()  # newest first
    return jsonify(success=True, count=len(rows), data=rows), 200


@app.get("/health")
def health():
    return jsonify(status="ok"), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
