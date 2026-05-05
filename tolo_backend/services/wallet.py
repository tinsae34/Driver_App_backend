import gevent
from flask import current_app
from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection
from tolo_backend.utils.async_http import fire_and_forget

def deduct_commission(order):
    def _deduct():
        try:
            price = float(order.get("price") or 0)
            driver_id = order.get("assigned_driver_id")
            if price > 0 and driver_id:
                driver_doc = drivers_collection.find_one({"_id": ObjectId(driver_id)})
                driver_type = (driver_doc.get("driver_type", "official") if driver_doc else "official").lower()
                if driver_type in ("outsource", "walkman"):
                    deduction = round(price * 0.15, 2)
                    url = f"{current_app.config['NODE_BACKEND_URL']}/api/drivers/wallet/update"
                    payload = {"driver_id": str(driver_id), "amount": -deduction}
                    fire_and_forget(url, payload)
                    print(f"💸 Deducted {deduction} ETB (15% of {price}) from driver {driver_id} [{driver_type}]")
                else:
                    print(f"ℹ️ Skipped wallet deduction for official driver {driver_id}")
        except Exception as e:
            print(f"⚠️ Wallet deduction failed: {e}")
    
    gevent.spawn(_deduct)
