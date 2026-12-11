"""
Simple customer webhook for local testing.
No auth, no database - data is kept in memory and saved to customers.json.

Run:   pip install flask && python app.py
Test:  curl -X POST http://localhost:5000/webhook -H "Content-Type: application/json" \
            -d '{"customer_id":"C1","name":"Acme","email":"a@acme.com"}'
"""
import json
import os
from datetime import datetime

from flask import Flask, jsonify, request

app = Flask(__name__)
FILE = "customers.json"

# load existing data on start
customers = {}
if os.path.exists(FILE):
    with open(FILE) as f:
        customers = json.load(f)


def save():
    with open(FILE, "w") as f:
        json.dump(customers, f, indent=2)


@app.post("/webhook")
def webhook():
    data = request.get_json(silent=True)
    if data is None:
        return jsonify(success=False, error="Send valid JSON"), 400

    records = data if isinstance(data, list) else [data]
    saved = []
    for rec in records:
        cid = str(rec.get("customer_id", "")).strip()
        if not cid:
            return jsonify(success=False, error="customer_id is required"), 400
        rec["received_at"] = datetime.now().isoformat()
        customers[cid] = rec
        saved.append(cid)
    save()
    print("Received:", json.dumps(records, indent=2))
    return jsonify(success=True, saved=saved)


@app.get("/customers")
def list_customers():
    return jsonify(success=True, count=len(customers), data=list(customers.values()))


@app.get("/customers/<cid>")
def get_customer(cid):
    if cid not in customers:
        return jsonify(success=False, error="Not found"), 404
    return jsonify(success=True, data=customers[cid])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))