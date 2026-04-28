"""
Seed baseline hotel + policy data for the StayChat bot (merge/upsert).

Loads Bot/.env from this file's directory. Set MONGODB_URI and MONGODB_DATABASE (e.g. StayChat).

Env:
  SEED_HOTEL_ID          — default 1
  SEED_HOTEL_NAME        — display name for seeded hotel
  META_COM_PHONE_ID      — business WhatsApp number (digits); used for Hotel-Details routing
  TWILIO_WHATSAPP_NUMBER — fallback if META_COM_PHONE_ID unset

Run:
  cd Bot
  python seed_test_data.py
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

from dotenv import load_dotenv
from pymongo import MongoClient

_ROOT = Path(__file__).resolve().parent
load_dotenv(_ROOT / ".env")

CONNECTION_STRING = (os.getenv("MONGODB_URI") or "").strip()
DB_NAME = os.getenv("MONGODB_DATABASE", "StayChat")

if not CONNECTION_STRING:
    print("ERROR: MONGODB_URI not set in Bot/.env", file=sys.stderr)
    sys.exit(1)

try:
    SEED_HOTEL_ID = int(os.getenv("SEED_HOTEL_ID", "1"))
except ValueError:
    SEED_HOTEL_ID = 1

HOTEL_NAME = (os.getenv("SEED_HOTEL_NAME") or "StayChat Test Hotel").strip()


def _digits_only(s: str | None) -> str:
    if not s:
        return ""
    return re.sub(r"[^\d]", "", str(s))


def _business_whatsapp_number() -> str:
    wa = _digits_only(os.getenv("META_COM_PHONE_ID"))
    if not wa:
        wa = _digits_only(os.getenv("TWILIO_WHATSAPP_NUMBER"))
    if not wa:
        wa = "15558869826"
    return wa


HID = SEED_HOTEL_ID
WA = _business_whatsapp_number()

client = MongoClient(
    CONNECTION_STRING,
    serverSelectionTimeoutMS=30000,
    connectTimeoutMS=20000,
    maxPoolSize=20,
)
db = client[DB_NAME]

print(f"Connecting to: {DB_NAME} (hotel_id={HID})")
print("=" * 50)

# 1. Hotel-Details
hotels = db["Hotel-Details"]
hotel_doc = {
    "HotelID": HID,
    "hotel_id": HID,
    "HotelName": HOTEL_NAME,
    "hotel_name": HOTEL_NAME,
    "WhatsAppNumber": WA,
    "PhoneNumber": WA,
    "SMSNumber": WA,
    "address": "123 Test Street, Varanasi",
    "description": "StayChat baseline hotel — update name, address, and rates in Atlas.",
    "star_rating": 4,
    "checkIn": "14:00",
    "checkOut": "11:00",
    "IsActive": True,
    "AIEnabled": True,
    "AutomationEnabled": True,
    "KnowledgeBase": {
        "rooms": [
            {"type": "Standard", "dailyRate": 5000, "weeklyRate": 30000, "capacity": 2},
            {"type": "Deluxe", "dailyRate": 7500, "weeklyRate": 45000, "capacity": 3},
            {"type": "Suite", "dailyRate": 12000, "weeklyRate": 70000, "capacity": 4},
        ],
        "amenities": ["Wi-Fi", "Pool", "Breakfast", "Parking"],
        "checkIn": "14:00",
        "checkOut": "11:00",
    },
}

result = hotels.update_one(
    {"$or": [{"HotelID": HID}, {"hotel_id": HID}]},
    {"$set": hotel_doc},
    upsert=True,
)
print(f"[OK] Hotel-Details: {'upserted' if result.upserted_id else 'updated'} hotel ID {HID} (WhatsApp digits: {WA})")

# 2. Room-Ratesplan
rooms = db["Room-Ratesplan"]
rateplan_doc = {
    "HotelID": HID,
    "hotelId": HID,
    "hotel_id": HID,
    "rooms": [
        {
            "name": "Standard Room",
            "details": {
                "roomType": "Standard",
                "roomView": "Garden",
                "roomSize": 25,
                "roomSizeUnit": "sqm",
                "numberOfRooms": 10,
                "sleeping": {"occupancy": {"maxOccupancy": 2}},
            },
            "ratePlans": [
                {"name": "Standard Rate", "basePrice": 5000, "currency": "INR"},
            ],
        },
        {
            "name": "Deluxe Room",
            "details": {
                "roomType": "Deluxe",
                "roomView": "Garden",
                "roomSize": 35,
                "roomSizeUnit": "sqm",
                "numberOfRooms": 5,
                "sleeping": {"occupancy": {"maxOccupancy": 3}},
            },
            "ratePlans": [
                {"name": "Deluxe Rate", "basePrice": 7500, "currency": "INR"},
            ],
        },
        {
            "name": "Suite",
            "details": {
                "roomType": "Suite",
                "roomView": "Garden",
                "roomSize": 50,
                "roomSizeUnit": "sqm",
                "numberOfRooms": 2,
                "sleeping": {"occupancy": {"maxOccupancy": 4}},
            },
            "ratePlans": [
                {"name": "Suite Rate", "basePrice": 12000, "currency": "INR"},
            ],
        },
    ],
}

result = rooms.update_one(
    {"$or": [{"HotelID": HID}, {"hotelId": HID}, {"hotel_id": HID}]},
    {"$set": rateplan_doc},
    upsert=True,
)
print(f"[OK] Room-Ratesplan: {'upserted' if result.upserted_id else 'updated'} for hotel {HID}")

# 3. AI-Configurations
ai_configs = db["AI-Configurations"]
ai_doc = {
    "hotel_id": HID,
    "HotelID": HID,
    "model_id": "flash",
    "search_type_id": "semantic",
}

result = ai_configs.update_one(
    {"$or": [{"hotel_id": HID}, {"HotelID": HID}]},
    {"$set": ai_doc},
    upsert=True,
)
print(f"[OK] AI-Configurations: {'upserted' if result.upserted_id else 'updated'} for hotel {HID}")

# 4. Hotel-Policies
policies = db["Hotel-Policies"]
policy_doc = {
    "HotelID": HID,
    "CheckInTime": "14:00",
    "CheckOutTime": "11:00",
    "PropertyRules": {
        "GuestProfile": {"unmarriedCouplesAllowed": True},
        "PetPolicy": {"petsAllowed": False},
    },
}

result = policies.update_one(
    {"HotelID": HID},
    {"$set": policy_doc},
    upsert=True,
)
print(f"[OK] Hotel-Policies: {'upserted' if result.upserted_id else 'updated'} for hotel {HID}")

# 5. Hotel-Amenities
amenities = db["Hotel-Amenities"]
amenity_doc = {
    "HotelID": HID,
    "Amenities": {
        "Wi-Fi": {"available": True},
        "Pool": {"available": True},
        "Breakfast": {"available": True},
        "Parking": {"available": True},
        "Gym": {"available": True},
    },
    "Restaurant": {
        "restaurantAvailable": True,
        "inRoomDiningAvailable": True,
        "alcoholServed": True,
        "outsideFoodAllowed": False,
    },
}

result = amenities.update_one(
    {"HotelID": HID},
    {"$set": amenity_doc},
    upsert=True,
)
print(f"[OK] Hotel-Amenities: {'upserted' if result.upserted_id else 'updated'} for hotel {HID}")

# 6. Hotel-Cancellation-Policies (RAG / booking tools)
cancellations = db["Hotel-Cancellation-Policies"]
cancel_doc = {
    "HotelID": HID,
    "hotelId": HID,
    "hotel_id": HID,
    "title": "Standard cancellation",
    "description": (
        "Free cancellation up to 48 hours before check-in. "
        "Cancellations within 48 hours may incur one night charge. "
        "No-shows are charged in full unless otherwise agreed."
    ),
    "policyType": "standard",
    "rules": [
        {"hoursBeforeCheckIn": 48, "refundPercent": 100, "label": "Full refund"},
        {"hoursBeforeCheckIn": 24, "refundPercent": 50, "label": "50% refund"},
        {"hoursBeforeCheckIn": 0, "refundPercent": 0, "label": "No refund"},
    ],
}

result = cancellations.update_one(
    {"$or": [{"HotelID": HID}, {"hotelId": HID}, {"hotel_id": HID}]},
    {"$set": cancel_doc},
    upsert=True,
)
print(f"[OK] Hotel-Cancellation-Policies: {'upserted' if result.upserted_id else 'updated'} for hotel {HID}")

print("=" * 50)
print("Baseline seed completed.")
print("")
print("Next:")
print("  1. Run: python scripts/seed_bot_essentials.py --with-taxes --sync-room-ratesplan --seed-upsell")
print("  2. Or:  python scripts/ensure_baseline.py")
print(f"  3. WhatsApp to your business number should match Hotel-Details (digits): {WA}")
print("")

client.close()
