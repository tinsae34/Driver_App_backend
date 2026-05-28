from bson.objectid import ObjectId
from tolo_backend.extensions import drivers_collection, ordersCol, socketio
from tolo_backend.utils.serializers import serialize_mongo, serialize_delivery
from tolo_backend.services.fcm import send_fcm_push_safe
import gevent

def notify_driver_logic(driver_id, delivery_id):
    try:
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)}) or ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        return False, "Order not found"

    cleaned_delivery = serialize_delivery(delivery)

    #Socket Emit
    socketio.emit("new_delivery", cleaned_delivery, room=str(driver_id))

    #Async FCM
    def send_fcm_background():
        try:
            driver = drivers_collection.find_one({"_id": ObjectId(driver_id)}) or drivers_collection.find_one({"_id": driver_id})
            if driver and driver.get("fcm_token"):
                send_fcm_push_safe(
                    driver["fcm_token"], 
                    "New Request! 📦", 
                    f"Pickup: {delivery.get('pickup', '')}", 
                    {"orderId": str(delivery_id), "type": "NEW_ORDER"}
                )
        except Exception as e:
            print(f"❌ Background FCM failed: {e}")

    gevent.spawn(send_fcm_background)
    return True, None

def notify_all_drivers_logic(delivery_id):
    try:
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)}) or ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        return False, "Order not found", 0

    cleaned_delivery = serialize_delivery(delivery)

    #Socket Broadcast
    socketio.emit("new_delivery", cleaned_delivery)

    #Notify online drivers via FCM
    online_drivers = list(drivers_collection.find({
        "is_online": True,
        "is_working_today": True,
        "fcm_token": {"$exists": True, "$ne": None}
    }))

    def broadcast_fcm():
        for driver in online_drivers:
            try:
                send_fcm_push_safe(
                    driver["fcm_token"], 
                    "New Public Order! 📦", 
                    f"Pickup: {delivery.get('pickup', '')}", 
                    {"orderId": str(delivery_id), "type": "NEW_ORDER"}
                )
            except Exception as e:
                print(f"❌ FCM failed for driver {driver.get('_id')}: {e}")

    gevent.spawn(broadcast_fcm)
    return True, None, len(online_drivers)

def notify_nearby_drivers_logic(delivery_id, driver_ids):
    try:
        delivery = ordersCol.find_one({"_id": ObjectId(delivery_id)}) or ordersCol.find_one({"_id": delivery_id})
    except:
        delivery = ordersCol.find_one({"_id": delivery_id})

    if not delivery:
        return False, "Order not found", 0

    cleaned_delivery = serialize_delivery(delivery)

    # Socket Emit to each selected driver room
    for driver_id in driver_ids:
        try:
            socketio.emit("new_delivery", cleaned_delivery, room=str(driver_id))
        except Exception as e:
            print(f"❌ Socket notify failed for driver {driver_id}: {e}")

    # Build object ID list safely
    oid_list = []
    for did in driver_ids:
        try:
            oid_list.append(ObjectId(did))
        except:
            pass

    # Notify selected drivers via FCM
    target_drivers = list(drivers_collection.find({
        "_id": {"$in": oid_list},
        "fcm_token": {"$exists": True, "$ne": None}
    }))

    def broadcast_fcm():
        for driver in target_drivers:
            try:
                send_fcm_push_safe(
                    driver["fcm_token"], 
                    "New Nearby Request! 📦", 
                    f"Pickup: {delivery.get('pickup', '')}", 
                    {"orderId": str(delivery_id), "type": "NEW_ORDER"}
                )
            except Exception as e:
                print(f"❌ FCM failed for driver {driver.get('_id')}: {e}")

    gevent.spawn(broadcast_fcm)
    return True, None, len(driver_ids)

