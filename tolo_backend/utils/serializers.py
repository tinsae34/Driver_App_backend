from bson.objectid import ObjectId
from datetime import datetime

def serialize_mongo(obj):
    if isinstance(obj, list): 
        return [serialize_mongo(item) for item in obj]
    if isinstance(obj, dict): 
        return {k: serialize_mongo(v) for k, v in obj.items()}
    if isinstance(obj, datetime): 
        return obj.isoformat()
    if isinstance(obj, ObjectId): 
        return str(obj)
    return obj

def serialize_delivery(doc):
    if not doc:
        return doc
    doc = serialize_mongo(doc)
    # Attaching +03:00 timezone to all date fields as requested
    date_fields = ["completed_at", "accepted_at", "picked_up_at", "assigned_at", "rejected_at", "createdAt", "broadcast_at"]
    for field in date_fields:
        val = doc.get(field)
        if val and isinstance(val, str) and "+" not in val and "Z" not in val:
            # If it's an ISO format string from serialize_mongo, we append the offset if not present
            doc[field] = f"{val}+03:00"
    return doc
