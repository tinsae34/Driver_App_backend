import gevent
import os
from flask import current_app
from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection
from tolo_backend.utils.async_http import fire_and_forget

def deduct_commission(order):
    # ── Resolve app-context values BEFORE spawning the greenlet ──────────
    # current_app is not available inside the gevent greenlet, so we read
    # the config now (in the request context) and pass the raw string in.
    try:
        node_url = current_app.config.get("NODE_BACKEND_URL", "")
    except RuntimeError:
        node_url = os.getenv("NODE_BACKEND_URL", "")

    def _deduct():
        try:
            price = float(order.get("price") or 0)
            driver_id = order.get("assigned_driver_id")

            if not (price > 0 and driver_id):
                print(f"ℹ️ Skipping wallet deduction: price={price}, driver_id={driver_id}")
                return

            if not node_url:
                print("⚠️ NODE_BACKEND_URL not set — cannot deduct wallet")
                return

            # Safe ObjectId conversion
            try:
                driver_oid = ObjectId(str(driver_id))
            except Exception:
                print(f"⚠️ Wallet deduction: invalid driver_id format: {driver_id!r}")
                return

            driver_doc = drivers_collection.find_one({"_id": driver_oid})
            if not driver_doc:
                print(f"⚠️ Wallet deduction: driver {driver_id} not found in DB")
                return

            driver_type = (driver_doc.get("driver_type", "official") or "official").lower()
            if driver_type in ("outsource", "walkman"):
                deduction = round(price * 0.15, 2)
                url = f"{node_url}/api/drivers/wallet/update"
                payload = {"driver_id": str(driver_id), "amount": -deduction}
                fire_and_forget(url, payload)
                print(f"💸 Deducted {deduction} ETB (15% of {price}) from driver {driver_id} [{driver_type}]")
            else:
                print(f"ℹ️ Skipped wallet deduction for official driver {driver_id} [{driver_type}]")

        except Exception as e:
            print(f"⚠️ Wallet deduction failed: {e}")

    gevent.spawn(_deduct)
