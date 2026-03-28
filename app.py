import os
import datetime
from flask import Flask, request, jsonify
from flask_cors import CORS
from pymongo import MongoClient
from bson.objectid import ObjectId

# ---- CONFIG ----
app = Flask(__name__)

CORS(app, resources={r"/api/*": {"origins": "*"}}, supports_credentials=True)


MONGO_URI = os.getenv("MONGO_URI")
GEBETA_API_KEY = os.getenv("GEBETA_API_KEY")
client = MongoClient(MONGO_URI)
db = client.tolo_delivery
orders = db.deliveries


@app.route("/api/order", methods=["POST"])
def create_order():
    data = request.json
    required = ["senderPhone", "receiverPhone", "pickup", "dropoff", "item", "quantity", "price"]
    if not all(k in data for k in required):
        return jsonify({"error": "Missing fields"}), 400

    order = {
        "senderPhone": data["senderPhone"],
        "receiverPhone": data["receiverPhone"],
        "pickup": data["pickup"],
        "dropoff": data["dropoff"],
        "item": data["item"],
        "quantity": data["quantity"],
        "price": data["price"],
        "payment": data.get("payment", "Cash"),
        "status": "pending",
        "created_at": datetime.datetime.utcnow()
    }
    order_id = orders.insert_one(order).inserted_id
    return jsonify({"message": "Order saved", "order_id": str(order_id)}), 201

# ---- GET ALL ORDERS (optional, for testing) ----
@app.route("/api/orders", methods=["GET"])
def get_orders():
    all_orders = list(orders.find())
    for o in all_orders:
        o["_id"] = str(o["_id"])
    return jsonify(all_orders), 200

from dotenv import load_dotenv
load_dotenv()

CHAPA_SECRET = os.getenv("CHAPA_SECRET")

@app.post("/api/pay")
def init_payment():
    data = request.json

    # Validate fields
    required = ["order_id", "amount", "email", "phone"]
    if not all(k in data for k in required):
        return jsonify({"error": "Missing fields"}), 400

    order_id = data["order_id"]
    amount = data["amount"]
    email = data["email"]
    phone = data["phone"]

    tx_ref = f"Tolo-{order_id}"

    payload = {
        "amount": str(amount),
        "currency": "ETB",
        "email": email,
        "first_name": "Customer",
        "last_name": "User",
        "phone_number": phone,
        "tx_ref": tx_ref,

        # For testing — these MUST be valid
        "callback_url": "https://api.chapa.co/redirect",
        "return_url": "http://localhost:5173/payment-success",

        "customization": {
            "title": "Tolo Delivery Payment",
            "description": "Payment for delivery order",
            "logo": "https://your-logo-link.png"
        }
    }

    headers = {
        "Authorization": f"Bearer {CHAPA_SECRET}",
        "Content-Type": "application/json"
    }

    r = requests.post(
        "https://api.chapa.co/v1/transaction/initialize",
        json=payload,
        headers=headers
    )

    res = r.json()

    if res.get("status") == "success":
        return jsonify({
            "checkout_url": res["data"]["checkout_url"],
            "tx_ref": tx_ref
        })

    return jsonify({"error": "Payment Init Failed", "details": res}), 400


@app.get("/api/chapa/callback")
def chapa_callback():
    tx_ref = request.args.get("tx_ref")

    r = requests.get(f"https://api.chapa.co/v1/transaction/verify/{tx_ref}",
        headers={"Authorization": f"Bearer {CHAPA_SECRET}"}
    )
    data = r.json()

    if data["status"] == "success":
        order_id = tx_ref.split("-")[1]
        db.orders.update_one({"_id": ObjectId(order_id)}, {"$set": {"payment": "paid"}})

    return "Payment Verified"


@app.route("/api/gebeta/suggestions", methods=["GET"])
def gebeta_suggestions():
    query = request.args.get("q")
    if not query:
        return jsonify({"error": "Missing query"}), 400

    try:
        # Correct URL for Gebeta forward geocoding
        url = f"https://mapapi.gebeta.app/api/v1/route/geocoding?name={query}&apiKey={GEBETA_API_KEY}"
        r = requests.get(url, verify=False)
        data = r.json()
        
        # Gebeta usually returns results in 'results' or 'data' depending on endpoint
        results = data.get("results") or data.get("data") or []
        
        # Format for frontend
        suggestions = []
        for item in results:
            suggestions.append({
                "name": item.get("name"),
                "lat": float(item.get("lat", 0)),
                "lon": float(item.get("lon") or item.get("lng") or 0),
                "city": item.get("city"),
                "country": item.get("country")
            })
        
        return jsonify(suggestions), 200
    except Exception as e:
        print(f"Suggestions error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route("/api/gebeta/route", methods=["GET"])
def gebeta_route():
    la1 = request.args.get("la1")
    lo1 = request.args.get("lo1")
    la2 = request.args.get("la2")
    lo2 = request.args.get("lo2")
    
    if not all([la1, lo1, la2, lo2]):
        return jsonify({"error": "Missing coordinates"}), 400

    try:
        url = f"https://mapapi.gebeta.app/api/v1/route/driving/route?la1={la1}&lo1={lo1}&la2={la2}&lo2={lo2}&apiKey={GEBETA_API_KEY}"
        r = requests.get(url, verify=False)
        return jsonify(r.json()), 200
    except Exception as e:
        print(f"Routing error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route("/api/gebeta/tiles/<int:z>/<int:x>/<int:y>.png", methods=["GET"])
def gebeta_tiles(z, x, y):
    try:
        # Use mapapi.gebeta.app for tiles as well
        url = f"https://mapapi.gebeta.app/api/v1/route/tile/{z}/{x}/{y}.png?apiKey={GEBETA_API_KEY}"
        r = requests.get(url, stream=True, verify=False)
        
        if r.status_code != 200:
            # Fallback for tiles if needed
            url_alt = f"https://tiles.gebeta.app/api/v1/tiles/{z}/{x}/{y}.png?apiKey={GEBETA_API_KEY}"
            r = requests.get(url_alt, stream=True, verify=False)

        return (r.content, r.status_code, list(r.headers.items()))
    except Exception as e:
        print(f"Tile proxy error: {e}")
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", 5000)), debug=True)
