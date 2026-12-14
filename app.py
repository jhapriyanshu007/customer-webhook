"""
Open webhook: accepts ANY data and returns everything received, always with 200 OK.
Then runs the WhatsApp flow in the background:

  Customer taps button "New Booking"      -> send new_booking_tem
      customer replies with details       -> send reservation_team
  Customer taps button "existing_booking" -> send existing_booking_tem
      customer replies with details       -> send support_team_assist_tem
  Customer taps button "Fab Guest"        -> send fab_guest_tem

Run locally:  pip install -r requirements.txt && python app.py
Render start: gunicorn -w 2 --threads 8 -b 0.0.0.0:$PORT app:app
"""
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)
DATA_FILE = os.getenv("DATA_FILE", "received.jsonl")  # one JSON record per line
STATE_DB = os.getenv("STATE_DB", "state.db")           # remembers who is waiting to reply
STATE_TTL_HOURS = float(os.getenv("STATE_TTL_HOURS", "24"))
lock = threading.Lock()

WA_URL = os.getenv("WA_URL", "https://apiwa.wocom365.com/v3/731944126679010/messages")
WA_API_KEY = os.getenv("WA_API_KEY", "").strip().strip("\"'")  # set as an environment variable
print("WA_API_KEY loaded: length=%d starts_with=%s" % (len(WA_API_KEY), WA_API_KEY[:8] or "(empty)"), flush=True)

# WhatsApp calls run in a background pool so the webhook can reply instantly
pool = ThreadPoolExecutor(max_workers=int(os.getenv("WA_WORKERS", "30")))
http = requests.Session()  # reuses connections
http.mount("https://", requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=50))

# customer's button payload (normalized) -> template to send
TEMPLATES = {
    "new_booking": "new_booking_tem",
    "existing_booking": "existing_booking_tem",
    "fab_guest": "fab_guest_tem",
}
# after these buttons, the customer's next reply triggers a follow-up template
FOLLOW_UP = {
    "new_booking": "reservation_team",
    "existing_booking": "support_team_assist_tem",
}


# ---------------- helpers ----------------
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


# ---------------- conversation state (shared by all workers via SQLite) ----------------
def _db():
    conn = sqlite3.connect(STATE_DB, timeout=10, isolation_level=None)
    conn.execute("CREATE TABLE IF NOT EXISTS state (wa_id TEXT PRIMARY KEY, stage TEXT, ts REAL)")
    return conn


def set_state(wa_id, stage):
    conn = _db()
    try:
        conn.execute("INSERT OR REPLACE INTO state (wa_id, stage, ts) VALUES (?,?,?)",
                     (str(wa_id), stage, time.time()))
    finally:
        conn.close()


def claim_state(wa_id):
    """Atomically read + delete the pending stage, so a reply triggers exactly one follow-up."""
    conn = _db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT stage, ts FROM state WHERE wa_id=?", (str(wa_id),)).fetchone()
        conn.execute("DELETE FROM state WHERE wa_id=?", (str(wa_id),))
        conn.execute("COMMIT")
    finally:
        conn.close()
    if row and time.time() - row[1] <= STATE_TTL_HOURS * 3600:
        return row[0]
    return None


# ---------------- WhatsApp ----------------
def send_template(wa_id, template):
    result = {"template": template, "to": str(wa_id), "sent": False}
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
        r = http.post(WA_URL, headers={"apikey": WA_API_KEY, "Content-Type": "application/json"},
                      json=data, timeout=10)
        try:
            api_response = r.json()
        except ValueError:
            api_response = r.text
        result.update(sent=r.ok, status_code=r.status_code, api_response=api_response)
    except Exception as e:
        result["error"] = repr(e)
    return result


def _handle(body):
    wa_id = find_key(body, "wa_id")
    payload = find_key(body, "payload")
    msgs = find_key(body, "messages")
    has_message = isinstance(msgs, list) and len(msgs) > 0  # a customer message (not a status receipt)
    result = {"wa_id": wa_id, "payload": payload}

    if not wa_id:
        result["note"] = "no wa_id found, nothing sent"
        return result

    key = normalize(payload) if payload is not None else None

    # 1) customer tapped a button -> send its template, remember the follow-up
    if key in TEMPLATES:
        result["step"] = "button"
        result.update(send_template(wa_id, TEMPLATES[key]))
        if result["sent"] and key in FOLLOW_UP:
            set_state(wa_id, key)
        return result

    # 2) customer replied (details) -> send the follow-up template if one is pending
    if has_message:
        stage = claim_state(wa_id)
        if stage:
            result["step"] = "reply"
            result["after"] = stage
            result.update(send_template(wa_id, FOLLOW_UP[stage]))
            return result
        result["note"] = "message received but no pending flow for this customer, nothing sent"
        return result

    result["note"] = "not a customer message (e.g. status update), nothing sent"
    return result


def handle(body):
    try:
        result = _handle(body)
    except Exception as e:
        result = {"sent": False, "error": repr(e)}
    print("[WHATSAPP]", json.dumps(result), flush=True)  # logged for every outcome
    return result


# ---------------- routes ----------------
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

    # run the WhatsApp flow in the background; result is printed as [WHATSAPP] in the logs
    pool.submit(handle, record["payload"])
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
