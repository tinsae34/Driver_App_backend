from bson.objectid import ObjectId
from datetime import datetime
from flask import current_app
from tolo_backend.extensions import ordersCol, socketio
from tolo_backend.utils.async_http import fire_and_forget
from tolo_backend.utils.time import get_forced_local_time
from tolo_backend.services.wallet import deduct_commission

def assign_delivery_logic(delivery_id, driver_id):
    try:
        delivery_oid = ObjectId(delivery_id)
    except:
        return None, "Invalid delivery_id"

    result = ordersCol.update_one(
        {"_id": delivery_oid},
        {"$set": {
            "assigned_driver_id": str(driver_id),
            "status": "assigned",
            "assigned_at": datetime.utcnow()
        }}
    )

    if result.matched_count == 0:
        return None, "Delivery not found"

    delivery = ordersCol.find_one({"_id": delivery_oid})
    # Not serializing here, let the route handle it or return the dict
    return delivery, None

def accept_order_logic(order_id, driver_id):
    forced_now = get_forced_local_time()
    update_result = ordersCol.update_one(
        {
            "_id": ObjectId(order_id),
            "status": {"$in": ["new", "pending", "assigned"]}
        },
        {"$set": {"status": "accepted", "assigned_driver_id": driver_id, "accepted_at": forced_now}}
    )

    if update_result.matched_count > 0:
        sync_data = {
            "order_id": str(order_id),
            "assigned_driver_id": driver_id,
            "status": "accepted",
            "accepted_at": forced_now.isoformat()
        }
        url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync"
        fire_and_forget(url, sync_data)
        return True
    return False

def pickup_order_logic(order_id):
    order = ordersCol.find_one({"_id": ObjectId(order_id)})
    if not order:
        return False

    ordersCol.update_one(
        {"_id": ObjectId(order_id)}, 
        {"$set": {"status": "picked_up", "picked_up_at": get_forced_local_time()}}
    )
    
    sync_data = {"order_id": str(order_id), "status": "picked_up"}
    url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync"
    fire_and_forget(url, sync_data)
    return True

def complete_order_logic(order_id):
    forced_now = get_forced_local_time()
    order = ordersCol.find_one({"_id": ObjectId(order_id)})
    if not order:
        return False

    ordersCol.update_one(
        {"_id": ObjectId(order_id)}, 
        {"$set": {"status": "delivered", "completed_at": forced_now}}
    )
    
    sync_data = {"order_id": str(order_id), "status": "delivered", "completed_at": forced_now.isoformat()}
    url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync"
    fire_and_forget(url, sync_data)
    
    # Deduct commission
    deduct_commission(order)
    return True

def reject_order_logic(order_id):
    forced_now = get_forced_local_time()
    order = ordersCol.find_one({"_id": ObjectId(order_id)})
    if not order:
        return False

    ordersCol.update_one(
        {"_id": ObjectId(order_id)}, 
        {"$set": {
            "status": "rejected", 
            "rejected_at": forced_now,
            "assigned_driver_id": None 
        }}
    )
    
    sync_data = {"order_id": str(order_id), "status": "rejected", "rejected_at": forced_now.isoformat()}
    url = f"{current_app.config['NODE_BACKEND_URL']}/api/internal/status-sync"
    fire_and_forget(url, sync_data)
    return True
