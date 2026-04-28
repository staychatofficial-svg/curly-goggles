"""Main WhatsApp Webhook Handler — Gemini-first hotel assistant."""
from flask import Flask, request, jsonify
import logging
from datetime import datetime, timedelta
from dotenv import load_dotenv
import threading
import time
from types import SimpleNamespace

from utils.datetime_ist import now_ist
from utils import db_helpers
import os
import json
import traceback
import requests
import uuid
import re
import hashlib
import unicodedata


load_dotenv()

# Import our modules
from utils.db_helpers import (
    find_hotel_by_phone,
    find_hotel_doc_by_hotel_id,
    find_by_hotel_id,
    conversations_collection,
    reservations_collection,
    support_requests_collection,
    normalize_field,
    hotels,
    templates_collection,
    upsert_guest_profile,
    guest_journey_collection,
    get_feature_toggle_flags,
    profile_metadata_collection,
    get_hotel_contact_number,
)
try:
    from utils.escalation_hints import (
        detect_emergency_or_safety,
        detect_complex_custom_arrangement,
        detect_emotional_complaint_escalation,
        parse_room_count_from_message,
        detect_group_or_event_intent,
    )
except ModuleNotFoundError:
    logger = logging.getLogger(__name__)
    logger.warning(
        "utils.escalation_hints not found; using no-op fallbacks. "
        "Deploy utils/escalation_hints.py to re-enable escalation hint logic."
    )

    def detect_emergency_or_safety(_message):
        return False

    def detect_complex_custom_arrangement(_message):
        return False

    def detect_emotional_complaint_escalation(_message):
        return False

    def parse_room_count_from_message(_message):
        return None

    def detect_group_or_event_intent(_message):
        return False

from tools.sms_tools import (
    send_sms_twilio
)

from tools.whatsapp_templates import (
    list_templates,
    create_template,
    update_template,
    delete_template,
    send_template_message,
    send_booking_details_template,
    send_booking_confirmed_template,
    send_booking_cancelled_template,
    send_checkin_reminder_template,
    whatsapp_templates_paused,
)

from tools.email_tools import (
    send_booking_confirmed_email,
    send_booking_cancelled_email,
    send_checkin_reminder_email,
    send_complaint_acknowledgement_email,
    send_staff_alert_email,
)

from tools.hotel_tools import get_hotel_context
from tools.whatsapp_tools import send_whatsapp_message, send_whatsapp_payment_request
from utils.payment_link_client import (
    create_or_reuse_guest_payment_link,
    refresh_payment_status_via_backend,
)
from tools.image_tools import is_photo_request, send_hotel_photos, build_photo_response_context
from utils.gemini_service import gemini_service
from utils.inventory_guard import check_room_availability
from tools.multi_agent_tools import (
    create_escalation_from_bot,
    _get_latest_guest_order,
    _is_paid_status,
)
from tools.escalation import escalation_bp
from tools.tasks_memory import tasks_memory_bp, sync_chat_tasks_for_conversation
from utils.classification import classification_bp, trigger_async_classification
from tools.guest_journey_tools import (
    evaluate_and_track_guest_journey,
    finalize_guest_journey_template_delivery,
    infer_guest_journey_stage,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def _hotel_concierge_mode(hotel_id) -> bool:
    """Hotels with AI-Settings features.concierge_mode — assist/recommend only; no chat booking automation."""
    try:
        return bool(get_feature_toggle_flags(str(hotel_id or "")).get("concierge_mode"))
    except Exception:
        return False
# Reduce noisy HTTP access logs in production (gunicorn still logs requests).
if os.getenv("FLASK_DEBUG", "false").lower() not in ("1", "true", "yes"):
    logging.getLogger("werkzeug").setLevel(logging.WARNING)

app = Flask(__name__)
app.config["JSON_SORT_KEYS"] = False
# Escalation / tasks-memory blueprints expect Flask-PyMongo-style current_app.mongo.db
app.mongo = SimpleNamespace(db=db_helpers.db)
app.register_blueprint(escalation_bp)
app.register_blueprint(tasks_memory_bp)
app.register_blueprint(classification_bp)


@app.route("/health", methods=["GET"])
@app.route("/healthz", methods=["GET"])
def health():
    """Minimal liveness probe for load balancers (no DB calls)."""
    return jsonify({"status": "ok"}), 200


@app.before_request
def _ensure_background_workers_started():
    # Under gunicorn, each worker process imports the app — starting background threads
    # per-worker causes duplicate reminder sends and confusing interleaved logs.
    # Default: only start in Flask dev server (__main__). Opt-in for single-worker prod:
    #   ENABLE_REMINDER_WORKER_IN_WEB_PROCESS=true
    if os.getenv("ENABLE_REMINDER_WORKER_IN_WEB_PROCESS", "false").lower() not in (
        "1",
        "true",
        "yes",
        "on",
    ):
        return
    _start_reminder_worker()


@app.before_request
def _log_whatsapp_webhook_post():
    """If this never appears when you text WhatsApp, ComBot is not hitting this server."""
    if request.method != "POST":
        return
    p = request.path or ""
    if p not in ("/", "/webhook/whatsapp"):
        return
    cl = request.content_length
    if cl is None:
        cl = request.headers.get("Content-Length", "?")
    logger.info(
        "📥 Webhook POST hit path=%s Content-Length=%s Content-Type=%r",
        p,
        cl,
        request.content_type,
    )


# ============================================
# BOOKING STATES
# ============================================

class BookingState:
    """Booking state constants"""
    NEW = "new"
    AWAITING_DATES = "awaiting_dates"
    AWAITING_GUESTS = "awaiting_guests"
    SHOWING_ROOMS = "showing_rooms"
    AWAITING_CONFIRMATION = "awaiting_confirmation"
    AWAITING_GUEST_DETAILS = "awaiting_guest_details"
    AWAITING_ESTIMATE_CONFIRMATION = "awaiting_estimate_confirmation"
    AWAITING_POLICY_ACK = "awaiting_policy_ack"
    AWAITING_PAYMENT = "awaiting_payment"
    CONFIRMED = "confirmed"
    CANCELLED = "cancelled"


BOOKING_INCOMPLETE_STATES = {
    BookingState.NEW,
    BookingState.AWAITING_DATES,
    BookingState.AWAITING_GUESTS,
    BookingState.SHOWING_ROOMS,
    BookingState.AWAITING_CONFIRMATION,
    BookingState.AWAITING_PAYMENT,
}

_reminder_worker_started = False
_reminder_worker_lock = threading.Lock()
_hotel_integrity_warned = False
INQUIRY_FOLLOWUP_DELAYS_MINUTES = [10, 20, 30, 60, 120, 480, 1440, 2880, 7200, 10080]


def _warn_once_orphan_booking_hotel_ids():
    """
    Booking rows sometimes reference HotelID values that don't exist anywhere in hotel master data.
    That breaks reminders/outbound routing for those rows until data is repaired.
    """
    global _hotel_integrity_warned
    if _hotel_integrity_warned:
        return
    if os.getenv("SKIP_HOTEL_INTEGRITY_CHECK", "false").lower() in ("1", "true", "yes"):
        _hotel_integrity_warned = True
        return

    try:
        hotel_ids: set[str] = set()
        for b in reservations_collection.find({}, {"HotelID": 1, "hotelId": 1, "hotel_id": 1}).limit(20000):
            for k in ("HotelID", "hotelId", "hotel_id"):
                v = b.get(k)
                if v is None:
                    continue
                hotel_ids.add(str(v).strip())

        orphans: list[str] = []
        for hid in sorted(hotel_ids):
            if not hid:
                continue
            if find_hotel_doc_by_hotel_id(hid):
                continue
            orphans.append(hid)

        if orphans:
            logger.warning(
                "⚠️ Booking collection references unknown hotel_id values (no Hotels/Hotel-Details/Hotel-Contact match): %s. "
                "Fix by creating the missing hotel master rows or migrating these bookings to a valid HotelID.",
                ", ".join(orphans[:25]) + (" …" if len(orphans) > 25 else ""),
            )
    except Exception as e:
        logger.debug("Hotel integrity check skipped: %s", e)
    finally:
        _hotel_integrity_warned = True


def _is_discount_intent_text(text: str) -> bool:
    t = (text or "").lower()
    return any(
        k in t
        for k in (
            "discount",
            "too expensive",
            "best price",
            "cheaper",
            "lower price",
            "offer",
            "deal",
            "negotiate",
        )
    )


def _is_not_interested_text(text: str) -> bool:
    t = (text or "").lower()
    return any(
        k in t
        for k in (
            "not interested",
            "no longer interested",
            "don't want",
            "do not want",
            "leave it",
            "maybe later",
            "stop message",
            "stop messaging",
        )
    )


def _looks_like_pricing_turn(intent: str, response: str, message_text: str, extracted_data: dict | None) -> bool:
    i = (intent or "").lower()
    r = (response or "").lower()
    m = (message_text or "").lower()
    if "₹" in (response or ""):
        return True
    if i.startswith("booking.") or i.startswith("info."):
        if any(k in m for k in ("price", "rate", "cost", "how much", "availability")):
            return True
    if any(k in r for k in ("/night", "per night", "available", "check-in", "check-out")) and "price" in r:
        return True
    if isinstance(extracted_data, dict) and (
        extracted_data.get("CheckInDate")
        or extracted_data.get("CheckOutDate")
        or extracted_data.get("RoomType")
        or extracted_data.get("Guests")
    ):
        return True
    return False


def _compute_lead_score(
    *,
    hotel_id: str,
    customer_phone: str,
    intent: str,
    message_text: str,
    extracted_data: dict | None,
    conversation: dict | None,
    reservation: dict | None,
    ai_response: str,
) -> tuple[int, str, dict]:
    """
    Stage 2 lead scoring model.
    Returns (score, tier, metadata) where score is clamped to [0, 100].
    """
    score = 0
    signals: list[str] = []
    x = extracted_data or {}
    i = (intent or "").lower()
    msg = (message_text or "").lower()
    bot = (ai_response or "").lower()

    if x.get("CheckInDate"):
        score += 20
        signals.append("check_in_provided")
    if x.get("CheckOutDate"):
        score += 20
        signals.append("check_out_provided")
    if x.get("RoomType"):
        score += 25
        signals.append("room_type_requested")
    if any(k in msg for k in ("price", "rate", "cost", "how much")) or "price" in bot:
        score += 15
        signals.append("price_interest")
    user_turns = sum(1 for m in (conversation or {}).get("Messages", []) if m.get("role") == "user") + 1
    if user_turns >= 3:
        score += 10
        signals.append("engaged_3plus_messages")
    if i == "info.photos" or is_photo_request(message_text):
        score += 10
        signals.append("room_images_interest")
    try:
        prior = reservations_collection.count_documents(
            {
                "HotelID": str(hotel_id),
                "CustomerPhone": customer_phone,
                "BookingState": {"$in": ["confirmed", BookingState.CONFIRMED]},
            },
            limit=1,
        )
        if prior > 0:
            score += 30
            signals.append("returning_guest")
    except Exception:
        pass
    if _is_discount_intent_text(message_text):
        score += 5
        signals.append("discount_intent_buying_signal")
    if _is_not_interested_text(message_text):
        score = 0
        signals.append("not_interested_lost")

    score = max(0, min(100, int(score)))
    tier = "Cold"
    if score >= 61:
        tier = "Hot"
    elif score >= 31:
        tier = "Warm"
    meta = {
        "signals": signals,
        "inquiry_status": "Lost" if "not_interested_lost" in signals else ("Cold" if tier == "Cold" else "Active"),
        "pricing_seen": _looks_like_pricing_turn(i, ai_response, message_text, extracted_data),
    }
    return score, tier, meta


def _followup_message_for_step(step: int) -> str:
    # step is 1..10
    messages = {
        1: "Just checking in - any questions about the room options I shared? 🙂",
        2: "Quick tip: our most-booked rooms are close to major attractions. Want fresh photos for your dates?",
        3: "Heads up: availability can move quickly for your travel window. Want me to hold the best option briefly?",
        4: "If budget is the concern, I can suggest a lower-priced room option as well. Want me to share it?",
        5: "Many guests choose us for location + comfort. I can share a short guest feedback snippet if helpful.",
        6: "Small offer from our side: I can request early check-in (subject to availability) if you confirm today 🙏",
        7: "Still planning this trip? If your dates changed, share updated dates and I will recheck instantly.",
        8: "If you are visiting Varanasi, sunrise/sunset Ganga Aarti is a must-do. Need help planning around it?",
        9: "Final booking offer on this inquiry: I can apply the best currently available value add if you confirm today.",
        10: "No worries if timing is not right. I will close this inquiry for now. Message anytime - we would love to host you 🙏",
    }
    return messages.get(step, "")


def _extract_stage3_guest_fields(message_text: str) -> dict:
    """Deterministic fallback parser for Stage 3 guest-detail fields."""
    t = (message_text or "").strip()
    out: dict = {}
    if not t:
        return out
    m_email = re.search(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b", t)
    if m_email:
        out["GuestEmail"] = m_email.group(0).strip()
    m_id = re.search(
        r"\b(aadhaar|aadhar|passport)\b[\s:,-]*([A-Za-z0-9]{6,20})",
        t,
        flags=re.I,
    )
    if m_id:
        id_type = m_id.group(1).strip().lower()
        out["IDType"] = "Aadhaar" if "aad" in id_type else "Passport"
        out["IDNumber"] = m_id.group(2).strip().upper()
    m_ac = re.search(r"\b(\d{1,2})\s*adult", t, flags=re.I)
    if m_ac:
        out["Adults"] = int(m_ac.group(1))
    m_ch = re.search(r"\b(\d{1,2})\s*child", t, flags=re.I)
    if m_ch:
        out["Children"] = int(m_ch.group(1))
    tl = t.lower()
    if "special request" in tl:
        out["SpecialRequests"] = t
    else:
        compact = re.sub(r"\s+", " ", tl).strip()
        if compact in {"none", "no", "nil", "na", "n/a", "nothing"}:
            out["SpecialRequests"] = "none"
        elif any(
            p in compact
            for p in (
                "no special request",
                "no special requests",
                "no preference",
                "nothing special",
            )
        ):
            out["SpecialRequests"] = "none"
        else:
            lines = [ln.strip().lower() for ln in t.splitlines() if ln.strip()]
            if any(ln in {"none", "no", "nil", "na", "n/a", "nothing"} for ln in lines):
                out["SpecialRequests"] = "none"
    return out


def _is_affirmative_yes(text: str) -> bool:
    t = (text or "").strip().lower()
    return t in {"yes", "y", "yep", "yeah", "confirm", "proceed", "ok yes"}


def _is_policy_ack(text: str) -> bool:
    """Recognize policy consent; avoid treating disagreement as consent."""
    raw = (text or "").strip()
    if not raw:
        return False
    # Normalize Unicode so "İ agree", odd punctuation, etc. still match.
    raw = unicodedata.normalize("NFKC", raw)
    tl = raw.lower()
    tl = re.sub(r"[^\w\s]", " ", tl)
    tl = re.sub(r"\s+", " ", tl).strip()
    collapsed = tl.replace("'", "")
    if any(
        n in collapsed
        for n in (
            "dont agree",
            "do not agree",
            "disagree",
            "not agree",
            "no thanks",
            "reject",
            "decline",
        )
    ):
        return False

    exact = {
        "ok",
        "okay",
        "i agree",
        "agree",
        "accepted",
        "accept",
        "yes i agree",
        "yeah i agree",
        "yep i agree",
        "sure i agree",
        "ok i agree",
        "okay i agree",
        "i agree yes",
        "i agree yeah",
        "agreed",
        "yes agreed",
    }
    if tl in exact:
        return True

    # Word-boundary match avoids false positives like "agreeable".
    if re.search(r"\b(i\s+)?agree(d)?\b", tl) or re.search(r"\baccepted?\b", tl):
        return True
    return False


def _normalize_for_similarity(text: str) -> str:
    t = (text or "").strip().lower()
    t = re.sub(r"\s+", " ", t)
    t = re.sub(r"[^\w\s₹.:/-]", "", t)
    return t


def _is_relevant_secondary(primary_text: str, secondary_text: str) -> bool:
    p = _normalize_for_similarity(primary_text)
    s = _normalize_for_similarity(secondary_text)
    if not s:
        return False
    if s == p:
        return False
    if s in p or p in s:
        return False
    # Very short secondaries tend to be noise.
    if len(s) < 18:
        return False
    return True


def _dedupe_outbound_messages(messages: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for m in messages:
        n = _normalize_for_similarity(m)
        if not n or n in seen:
            continue
        seen.add(n)
        out.append((m or "").strip())
    return out


def _build_outbound_queue(
    *,
    primary_text: str,
    secondary_text: str | None,
    should_send_primary: bool,
    allow_secondary: bool,
) -> list[str]:
    outbound_queue: list[str] = []
    if should_send_primary and primary_text:
        outbound_queue.append(primary_text)
    if (
        allow_secondary
        and secondary_text
        and should_send_primary
        and _is_relevant_secondary(primary_text, secondary_text)
    ):
        outbound_queue.append(secondary_text)
    return _dedupe_outbound_messages(outbound_queue)


def _outbound_fingerprint(text: str) -> str:
    n = _normalize_for_similarity(text)
    return hashlib.sha256(n.encode("utf-8")).hexdigest() if n else ""


def _should_send_outbound_message(conversation: dict | None, text: str, dedupe_window_sec: int = 90) -> bool:
    """
    Prevent duplicate outbound sends for the same normalized message in a short window.
    Helps with provider retries / race conditions.
    """
    if not conversation or not text:
        return True
    fp = _outbound_fingerprint(text)
    if not fp:
        return False
    meta = (conversation.get("outbound_dedupe") or {}) if isinstance(conversation, dict) else {}
    last_fp = str(meta.get("last_fingerprint") or "")
    last_ts = meta.get("last_sent_at")
    if not last_fp or last_fp != fp or not last_ts:
        return True
    try:
        now = now_ist()
        ts = last_ts
        if getattr(ts, "tzinfo", None) is not None:
            ts = ts.replace(tzinfo=None)
        elapsed = (now - ts).total_seconds()
        return elapsed >= max(5, int(dedupe_window_sec))
    except Exception:
        return True


def _track_analytics_event(
    *,
    hotel_id: str,
    customer_phone: str,
    stage: str,
    event: str,
    payload: dict | None = None,
):
    """Best-effort analytics event tracking."""
    try:
        db_helpers.db["Audits-Logs"].insert_one(
            {
                "HotelID": str(hotel_id),
                "CustomerPhone": str(customer_phone),
                "stage": str(stage),
                "event": str(event),
                "payload": payload or {},
                "timestamp": now_ist(),
            }
        )
    except Exception as e:
        logger.debug("Analytics event track failed (%s/%s): %s", stage, event, e)


def _recent_user_turns(conversation: dict | None, limit: int = 12) -> list[dict]:
    msgs = (conversation or {}).get("Messages") or []
    users = [m for m in msgs if m.get("role") == "user"]
    return users[-limit:]


def _is_simple_greeting_or_ack(message_text: str) -> bool:
    """Detect short greetings/acks where escalation would feel noisy."""
    t = (message_text or "").strip().lower()
    if not t:
        return False
    simple_tokens = {
        "hi",
        "hello",
        "hey",
        "ok",
        "okay",
        "k",
        "thanks",
        "thank you",
        "thx",
        "tnx",
        "👍",
        "👌",
    }
    # Exact match keeps this conservative; we don't want to swallow real issues.
    return t in simple_tokens


def _should_escalate_unresolved_query(conversation: dict | None, reservation: dict | None) -> bool:
    """
    Legacy heuristic for 'unresolved' threads based purely on turn count.
    Disabled now because it caused noisy / unnecessary escalations (e.g. simple follow‑ups).
    We rely instead on explicit escalation intents/signals (Support.Escalate, tools, complaint detectors).
    """
    return False


def _detect_contact_request(message_text: str) -> bool:
    """
    Detect if guest is asking for hotel contact number, manager, or staff on call.
    Returns True if message matches contact/manager/call request patterns.
    """
    t = (message_text or "").strip().lower()
    if not t:
        return False
    
    contact_keywords = (
        "contact",
        "contact number",
        "contact details",
        "phone number",
        "call",
        "call me",
        "talk to manager",
        "speak to manager",
        "manager",
        "supervisor",
        "staff",
        "talk to staff",
        "speak to staff",
        "hotel number",
        "hotel phone",
        "hotel contact",
        "customer care",
        "customer support",
        "support team",
        "can i call",
        "can i speak",
        "can i talk",
        "want to speak",
        "want to talk",
        "need to speak",
        "need to talk",
        "what's your number",
        "whats your number",
        "your number",
        "your phone",
        "your contact",
        "reception",
        "front desk",
    )
    
    return any(k in t for k in contact_keywords)


def _build_contact_response(hotel_id: str | None, hotel_name: str | None) -> dict | None:
    """
    Build response with hotel contact details from Hotel-Contact collection.
    Returns dict with intent, response, and extracted_data if contact info found.
    Returns None if no contact info available.
    """
    if not hotel_id:
        return None
    
    try:
        contact_info = get_hotel_contact_number(hotel_id, hotel_name=hotel_name)
        primary_number = contact_info.get("primary_number")
        all_numbers = contact_info.get("all_numbers") or []
        
        if not primary_number and not all_numbers:
            return {
                "intent": "Info.Contact",
                "response": (
                    "I'm checking for this detail, it will take some time. "
                    "If it's urgent, please contact our team directly."
                ),
                "extracted_data": {},
            }
        
        hotel_name_str = str(hotel_name or "our hotel").strip()
        response_lines = [
            f"📞 *{hotel_name_str} Contact Details*\n"
        ]
        
        if primary_number:
            response_lines.append(f"*Phone: {primary_number}*")
        
        if len(all_numbers) > 1:
            response_lines.append("\n**Alternative numbers:**")
            for i, num in enumerate(all_numbers, 1):
                if num != primary_number:  # Don't repeat primary
                    response_lines.append(f"• {num}")
        
        return {
            "intent": "Info.Contact",
            "response": "\n".join(response_lines),
            "extracted_data": {},
        }
    except Exception as e:
        logger.error(f"Failed to build contact response: {e}")
        return None


def _format_guest_bookings_summary(hotel_id: str | None, customer_phone: str | None) -> str | None:
    """List recent bookings for this hotel + phone (for 'all my bookings' style asks)."""
    if not hotel_id or not customer_phone:
        return None
    try:
        cur = list(
            reservations_collection.find(
                {"HotelID": str(hotel_id), "CustomerPhone": str(customer_phone)}
            ).sort("CreatedAt", -1).limit(12)
        )
        if not cur:
            return None
        lines = ["Here are your bookings on file with us (newest first):"]
        for i, b in enumerate(cur, start=1):
            bid = str(b.get("BookingID") or "—")
            st = str(b.get("BookingState") or "—")
            cin = str(b.get("CheckInDate") or "—")[:10]
            cout = str(b.get("CheckOutDate") or "—")[:10]
            rt = str(b.get("RoomType") or "—")
            g = str(b.get("Guests") or "—")
            pr = b.get("Pricing") if isinstance(b.get("Pricing"), dict) else {}
            tot = pr.get("total")
            tot_s = f"₹{float(tot):,.0f}" if tot is not None else "—"
            lines.append(f"{i}. {bid} · {st} · {cin}→{cout} · {rt} · guests {g} · total {tot_s}")
        lines.append(
            "\nWhen you want to cancel one, say which booking (e.g. first booking, or paste the Booking ID)."
        )
        try:
            pol = db_helpers.cancellation_policy_text_for_hotel(str(hotel_id), max_chars=900)
            if pol:
                lines.append("\n*Cancellation policy (hotel summary):*\n" + pol)
        except Exception:
            pass
        return "\n".join(lines)
    except Exception:
        return None


def _special_flow_override(
    message_text: str,
    reservation: dict | None,
    hotel_id: str | None = None,
    customer_phone: str | None = None,
) -> dict | None:
    """
    Deterministic special-flow prompts for amendment / add-room / remove-room.
    Keep this lightweight and only for explicit requests.
    """
    t = (message_text or "").strip().lower()
    if not t:
        return None
    if hotel_id and customer_phone and any(
        k in t
        for k in (
            "all my booking",
            "all my bookings",
            "how many booking",
            "how many bookings",
            "list my booking",
            "list my bookings",
            "booking summary",
            "summary of booking",
            "summary of my bookings",
        )
    ):
        summary = _format_guest_bookings_summary(str(hotel_id), str(customer_phone))
        if summary:
            return {"intent": "General", "response": summary, "extracted_data": {}}
    if any(k in t for k in ("amend", "modify booking", "change my date", "change dates", "reschedule")):
        return {
            "intent": "Booking.Amendment",
            "response": (
                "Sure - I can help amend your booking.\n"
                "Please share your Booking ID and what to change:\n"
                "• new dates, and/or\n"
                "• room type, and/or\n"
                "• guest count.\n"
                "I will check fresh availability and price difference."
            ),
            "extracted_data": {},
        }
    if any(k in t for k in ("add room", "one more room", "another room")):
        return {
            "intent": "Booking.AddRoom",
            "response": (
                "Got it - adding room(s) to your existing booking.\n"
                "Please share Booking ID, additional room type, dates, and guest count.\n"
                "I will run availability and share the additional payable estimate."
            ),
            "extracted_data": {},
        }
    if any(k in t for k in ("remove room", "drop one room", "cancel one room", "reduce room")):
        return {
            "intent": "Booking.RemoveRoom",
            "response": (
                "Understood - I can remove room(s) from your booking.\n"
                "Please share Booking ID and how many rooms to remove.\n"
                "I will apply partial-cancellation policy and share refund/adjustment details."
            ),
            "extracted_data": {},
        }
    return None


def _pricing_snapshot_usable(pricing: dict | None) -> bool:
    """True only when persisted pricing can be shown on the estimate card (avoids all-zero placeholders)."""
    if not isinstance(pricing, dict):
        return False
    try:
        total = float(pricing.get("total"))
        nights = int(pricing.get("numberOfNights") or 0)
    except (TypeError, ValueError):
        return False
    return total > 0 and nights > 0


def _format_estimate_guest_party(reservation: dict) -> str:
    """Guest party line: reconcile Adults vs total Guests when the model miscounts."""
    adults = reservation.get("Adults")
    if adults is None:
        adults = reservation.get("adults")
    children = reservation.get("Children")
    if children is None:
        children = reservation.get("children")
    guests_head = reservation.get("Guests") or reservation.get("guests")

    try:
        ch_i = int(children) if children is not None else None
    except (TypeError, ValueError):
        ch_i = None
    try:
        ad_i = int(adults) if adults is not None else None
    except (TypeError, ValueError):
        ad_i = None
    try:
        gt_i = int(guests_head) if guests_head is not None else None
    except (TypeError, ValueError):
        gt_i = None

    if ch_i is not None:
        ad_disp = ad_i
        if ad_disp is None and gt_i is not None:
            ad_disp = max(0, gt_i - ch_i)
        elif ad_disp is not None and gt_i is not None and gt_i > ad_disp + ch_i:
            ad_disp = max(ad_disp, gt_i - ch_i)
        ad_disp = ad_disp if ad_disp is not None else 1
        return f"{ad_disp} adults, {ch_i} children"
    if gt_i is not None:
        return f"{gt_i} guests"
    if ad_i is not None:
        return f"{ad_i} adults"
    return "1 guest"


def _format_booking_estimate_text(reservation: dict) -> str:
    _ensure_booking_estimate_pricing_loaded(reservation)
    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    if not _pricing_snapshot_usable(pricing):
        return (
            "I could not generate the booking estimate yet because pricing data is incomplete or out of date.\n"
            "Please confirm check-in date, check-out date, and room type once, and I will share the exact quote."
        )

    total = float(pricing.get("total") or 0.0)
    subtotal = float(pricing.get("subtotal") or 0.0)
    tax = float(pricing.get("taxAmount") or max(0.0, total - subtotal))
    ppn = float(pricing.get("pricePerNight") or 0.0)
    nights = int(pricing.get("numberOfNights") or 0)
    currency = str(pricing.get("currency") or "INR")
    adv_pct = float(os.getenv("BOOKING_ADVANCE_PERCENT", "30"))
    advance = round((total * adv_pct) / 100.0, 2)
    balance = round(max(0.0, total - advance), 2)
    guest = str(reservation.get("GuestName") or "Guest")
    room = str(reservation.get("RoomType") or "Room")
    ci = str(reservation.get("CheckInDate") or "")
    co = str(reservation.get("CheckOutDate") or "")
    guests = _format_estimate_guest_party(reservation)

    nr_raw = pricing.get("numRooms")
    if nr_raw is None:
        try:
            from utils.db_helpers import normalize_room_count_from_booking

            nr_raw = normalize_room_count_from_booking(reservation)
        except Exception:
            nr_raw = 1
    try:
        nr = max(1, int(nr_raw))
    except (TypeError, ValueError):
        nr = 1

    room_line = f"{room} × {nr}" if nr > 1 else room
    if nr > 1 and nights > 0:
        charges_desc = f"{currency} {ppn:,.0f} × {nights} nights × {nr} rooms"
    elif nights > 0:
        charges_desc = f"{currency} {ppn:,.0f} × {nights} nights"
    else:
        charges_desc = f"{currency} {ppn:,.0f} × {max(1, nights)} night(s)"

    return (
        "📋 *BOOKING ESTIMATE*\n"
        "[Not yet confirmed - pending payment]\n\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"*Guest:* {guest}\n"
        f"*Room:* {room_line}\n"
        f"*Check-in:* {ci}\n"
        f"*Check-out:* {co}\n"
        f"*Duration:* {nights} nights  |  {guests}\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"*Room Charges:* {charges_desc} = {currency} {subtotal:,.0f}\n"
        f"*GST:* {currency} {tax:,.0f}\n"
        f"*Total Amount:* {currency} {total:,.0f}\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"*Advance Required ({adv_pct:.0f}%):* {currency} {advance:,.0f}\n"
        f"*Balance at check-in:* {currency} {balance:,.0f}\n\n"
        "Does everything look correct?\n"
        "Reply *YES* to confirm and proceed to payment."
    )


def _booking_core_missing_fields(reservation: dict) -> list[tuple[str, str]]:
    """
    Missing core booking fields required for deterministic pricing.
    Returns [(field_key, human_label), ...].
    """
    ci = normalize_field(reservation, ["CheckInDate", "checkInDate", "checkin", "check_in"])
    co = normalize_field(reservation, ["CheckOutDate", "checkOutDate", "checkout", "check_out"])
    rt = normalize_field(reservation, ["RoomType", "roomType", "room_type"])
    missing: list[tuple[str, str]] = []
    if not ci:
        missing.append(("CheckInDate", "Check-in date"))
    if not co:
        missing.append(("CheckOutDate", "Check-out date"))
    if not rt:
        missing.append(("RoomType", "Room type"))
    return missing


def _message_looks_like_property_browse(message_text: str | None) -> bool:
    """Heuristic: guest is browsing hotel/rooms/policies, not supplying Stage-3 identity fields."""
    t = (message_text or "").strip().lower()
    if len(t) < 4:
        return False
    keys = (
        "room type",
        "types of room",
        "room types",
        "which room",
        "what room",
        "categories",
        "deluxe",
        "suite",
        "superior",
        "standard",
        "dorm",
        "amenities",
        "facility",
        "facilities",
        "pool",
        "gym",
        "wifi",
        "wi-fi",
        "parking",
        "pet",
        "policy",
        "policies",
        "check-in time",
        "check out time",
        "checkout time",
        "breakfast",
        "half board",
        "location",
        "address",
        "near ",
        "airport",
        "availability",
        "available",
        "vacancy",
        "any room",
        "photos",
        "images",
        "pictures",
        "rate for",
        "price for",
        "how much",
        "tariff",
        "restaurant",
        "spa",
        "laundry",
        "cctv",
        "security",
    )
    return any(k in t for k in keys)


def _message_signals_payment_or_link_turn(message_text: str | None) -> bool:
    """Guest is asking to pay or receive the link — keep Stage 3 / payment flow deterministic."""
    raw = unicodedata.normalize("NFKC", (message_text or "").strip())
    t = raw.lower()
    t = re.sub(r"\s+", " ", t)
    if not t:
        return False
    needles = (
        "payment link",
        "pay now",
        "send link",
        "send the link",
        "share the link",
        "complete payment",
        "proceed to payment",
        "checkout",
        "razorpay",
        "upi",
        "phonepe",
        "gpay",
        "google pay",
        "paytm",
    )
    if any(n in t for n in needles):
        return True
    # Policy consent belongs in AWAITING_POLICY_ACK, not here — but keep if model misclassified state.
    if _is_policy_ack(message_text or ""):
        return True
    if re.search(r"\b(yes|ok|okay)\b[^.!?]{0,40}\b(send|proceed|go ahead|share)\b", t):
        return True
    return False


def _message_signals_new_booking_reset(message_text: str | None) -> bool:
    t = unicodedata.normalize("NFKC", (message_text or "").strip()).lower()
    t = re.sub(r"\s+", " ", t)
    keys = (
        "start fresh",
        "start over",
        "new booking",
        "book another",
        "different booking",
        "cancel this booking",
        "abort booking",
    )
    return any(k in t for k in keys)


def _defer_stage3_deterministic_override(
    *,
    intent: str | None,
    message_text: str | None,
    booking_state: str | None,
) -> bool:
    """
    When True, skip Stage-3 template overrides so Gemini can answer Info/browse questions.
    While awaiting payment, only defer for browse / reset questions — not for pay/link turns.
    """
    st = str(booking_state or "").strip().lower()
    if st == BookingState.AWAITING_PAYMENT:
        if _message_signals_payment_or_link_turn(message_text):
            return False
        if _message_looks_like_property_browse(message_text):
            return True
        if _message_signals_new_booking_reset(message_text):
            return True
        return False
    il = str(intent or "").strip().lower()
    if il.startswith("info.") or il in ("greeting", "booking.info", "support.escalate"):
        return True
    if il == "general" and _message_looks_like_property_browse(message_text):
        return True
    return False


def _enforce_stage3_deterministic_flow(
    *,
    reservation: dict | None,
    message_text: str,
    intent: str | None = None,
    conversation: dict | None = None,
    hotel_id: str | None = None,
    customer_phone: str | None = None,
) -> str | None:
    """Force deterministic Stage 3 progression and return override reply when needed."""
    if not reservation or not reservation.get("_id"):
        return None
    _s3_hid = str(
        reservation.get("HotelID")
        or reservation.get("hotel_id")
        or reservation.get("hotelId")
        or ""
    ).strip()
    if _hotel_concierge_mode(_s3_hid):
        return None
    state = str(reservation.get("BookingState") or "").lower()
    defer_s3 = _defer_stage3_deterministic_override(
        intent=intent, message_text=message_text, booking_state=state
    )
    # Hydrate missing booking + guest details from chat memory/profile before any missing-field checks.
    try:
        updates: dict[str, object] = {}
        snap = (conversation or {}).get("aiLastBookingSnapshot") or {}
        if isinstance(snap, dict):
            for dst, src in (
                ("CheckInDate", "CheckInDate"),
                ("CheckOutDate", "CheckOutDate"),
                ("RoomType", "RoomType"),
                ("Guests", "Guests"),
                ("Adults", "Adults"),
                ("Children", "Children"),
                ("NumRooms", "NumRooms"),
                ("SpecialRequests", "SpecialRequests"),
            ):
                if reservation.get(dst) in (None, "", []) and snap.get(src) not in (None, "", []):
                    updates[dst] = snap.get(src)
            if not normalize_field(
                reservation, ["GuestName", "guestName", "guest_name", "CustomerName", "name"]
            ) and snap.get("GuestName"):
                updates["GuestName"] = str(snap.get("GuestName")).strip()
            if not normalize_field(
                reservation, ["GuestEmail", "guestEmail", "guest_email", "email"]
            ) and snap.get("GuestEmail"):
                updates["GuestEmail"] = str(snap.get("GuestEmail")).strip()

        hid = str(
            hotel_id
            or reservation.get("HotelID")
            or reservation.get("hotel_id")
            or reservation.get("hotelId")
            or ""
        ).strip()
        phone = str(customer_phone or reservation.get("CustomerPhone") or "").strip()
        if hid and phone:
            prof = profile_metadata_collection.find_one(
                {
                    "hotelId": hid,
                    "$or": [{"conversationId": phone}, {"phone": phone}],
                },
                {"guestName": 1, "guestEmail": 1, "stayDetails": 1},
            ) or {}
            stay = prof.get("stayDetails") if isinstance(prof.get("stayDetails"), dict) else {}
            for dst, src in (
                ("CheckInDate", "checkIn"),
                ("CheckOutDate", "checkOut"),
                ("RoomType", "roomType"),
                ("Guests", "guests"),
                ("Adults", "adults"),
                ("Children", "children"),
                ("NumRooms", "numRooms"),
                ("SpecialRequests", "specialRequests"),
            ):
                if reservation.get(dst) in (None, "", []) and stay.get(src) not in (None, "", []):
                    updates[dst] = stay.get(src)
            if not normalize_field(
                reservation, ["GuestName", "guestName", "guest_name", "CustomerName", "name"]
            ) and prof.get("guestName"):
                updates["GuestName"] = str(prof.get("guestName")).strip()
            if not normalize_field(
                reservation, ["GuestEmail", "guestEmail", "guest_email", "email"]
            ) and prof.get("guestEmail"):
                updates["GuestEmail"] = str(prof.get("guestEmail")).strip()
        if updates:
            reservations_collection.update_one({"_id": reservation["_id"]}, {"$set": updates})
            reservation.update(updates)
    except Exception as mem_fill_err:
        logger.debug("Stage3 memory hydration skipped: %s", mem_fill_err)

    # Be tolerant of field-name variations so we don't re-ask already-provided details.
    ci = normalize_field(reservation, ["CheckInDate", "checkInDate", "checkin", "check_in"])
    co = normalize_field(reservation, ["CheckOutDate", "checkOutDate", "checkout", "check_out"])
    room = normalize_field(reservation, ["RoomType", "roomType", "room_type", "Room"])
    guests = (
        normalize_field(reservation, ["Guests", "guests"])
        or reservation.get("Adults")
        or reservation.get("adults")
    )
    core_ready = bool(ci and co and room and guests)
    if not core_ready:
        return None

    guest_name = normalize_field(
        reservation, ["GuestName", "guestName", "guest_name", "CustomerName", "name"]
    )
    guest_email = normalize_field(
        reservation, ["GuestEmail", "guestEmail", "guest_email", "email"]
    )
    adults = reservation.get("Adults")
    if adults is None:
        adults = reservation.get("adults")
    children = reservation.get("Children")
    if children is None:
        children = reservation.get("children")

    # Special requests should not block payment flow. If absent, treat as "none".
    special = normalize_field(
        reservation, ["SpecialRequests", "specialRequests", "special_requests", "notes"]
    )
    if special in (None, ""):
        special = "none"
        try:
            reservations_collection.update_one(
                {"_id": reservation["_id"]},
                {"$set": {"SpecialRequests": "none"}},
            )
            reservation["SpecialRequests"] = "none"
        except Exception:
            pass

    stage3_details_ready = bool(
        guest_name
        and guest_email
        and adults is not None
        and children is not None
    )

    # Guardrail: never allow awaiting_payment unless deterministic Stage 3 checkpoints are complete.
    if state == BookingState.AWAITING_PAYMENT and not _reservation_payment_verified(reservation):
        if not stage3_details_ready:
            reservations_collection.update_one(
                {"_id": reservation["_id"]},
                {"$set": {"BookingState": BookingState.AWAITING_GUEST_DETAILS}},
            )
            state = BookingState.AWAITING_GUEST_DETAILS
            reservation["BookingState"] = state
        elif not reservation.get("EstimateConfirmedAt"):
            reservations_collection.update_one(
                {"_id": reservation["_id"]},
                {"$set": {"BookingState": BookingState.AWAITING_ESTIMATE_CONFIRMATION}},
            )
            return _format_booking_estimate_text(reservation)
        elif not reservation.get("PolicyAcknowledgedAt"):
            reservations_collection.update_one(
                {"_id": reservation["_id"]},
                {"$set": {"BookingState": BookingState.AWAITING_POLICY_ACK}},
            )
            return (
                "*Before payment, please review and acknowledge policy terms:*\n"
                "• Check-in: 12:00 PM\n"
                "• Check-out: 11:00 AM\n"
                "• Cancellation/no-show policy applies as per hotel policy\n"
                "• Child / extra-bed policy applies as configured\n\n"
                "Reply *I agree* or *OK* to continue to payment."
            )
    if (
        not defer_s3
        and state
        in {
            BookingState.NEW,
            BookingState.AWAITING_GUESTS,
            BookingState.SHOWING_ROOMS,
            BookingState.AWAITING_CONFIRMATION,
        }
    ):
        reservations_collection.update_one(
            {"_id": reservation["_id"]},
            {"$set": {"BookingState": BookingState.AWAITING_GUEST_DETAILS}},
        )
        state = BookingState.AWAITING_GUEST_DETAILS
        reservation["BookingState"] = state

    if state == BookingState.AWAITING_GUEST_DETAILS:
        if defer_s3:
            return None
        # Try to auto-fill children / special requests from the latest reply so we don't re-ask
        # when the guest already answered in free text (e.g. "0 and no special request").
        try:
            text_low = (message_text or "").strip().lower()
            if reservation.get("Children") is None:
                m = re.search(r"\b(\d+)\b", text_low)
                if m:
                    try:
                        num_children = int(m.group(1))
                        reservations_collection.update_one(
                            {"_id": reservation["_id"]},
                            {"$set": {"Children": num_children}},
                        )
                        reservation["Children"] = num_children
                        children = num_children
                    except Exception:
                        pass
            if not reservation.get("SpecialRequests"):
                # Use the text as special requests, normalizing common "none" phrasing.
                sr = text_low
                if any(p in sr for p in ("no special", "no request", "no requests", "none")):
                    sr = "none"
                if sr:
                    reservations_collection.update_one(
                        {"_id": reservation["_id"]},
                        {"$set": {"SpecialRequests": sr}},
                    )
                    reservation["SpecialRequests"] = sr
        except Exception:
            pass

        missing_map: list[tuple[str, str]] = []
        if not guest_name:
            missing_map.append(("GuestName", "Full name"))
        if not guest_email:
            missing_map.append(("GuestEmail", "Email address"))
        if reservation.get("Adults") is None:
            missing_map.append(("Adults", "Number of adults"))
        if reservation.get("Children") is None:
            missing_map.append(("Children", "Number of children (use 0 if none)"))
        if missing_map:
            now_ts = now_ist()
            ask_now = list(missing_map)
            try:
                cooldown_min = int(
                    os.getenv("STAGE3_FIELD_REASK_COOLDOWN_MINUTES", "30").strip() or "30"
                )
            except Exception:
                cooldown_min = 30
            if cooldown_min < 1:
                cooldown_min = 1
            if conversation and conversation.get("_id"):
                prompt_state = conversation.get("stage3_missing_prompt") or {}
                if isinstance(prompt_state, dict):
                    cutoff = now_ts - timedelta(minutes=cooldown_min)
                    filtered: list[tuple[str, str]] = []
                    for fkey, label in ask_now:
                        last = prompt_state.get(fkey)
                        is_recent = False
                        if isinstance(last, datetime):
                            is_recent = last >= cutoff
                        elif isinstance(last, str):
                            try:
                                last_dt = datetime.fromisoformat(last.replace("Z", "+00:00"))
                                is_recent = last_dt >= cutoff
                            except Exception:
                                is_recent = False
                        if not is_recent:
                            filtered.append((fkey, label))
                    ask_now = filtered
                try:
                    conversations_collection.update_one(
                        {"_id": conversation["_id"]},
                        {
                            "$set": {
                                **{
                                    f"stage3_missing_prompt.{fkey}": now_ts
                                    for fkey, _ in missing_map
                                },
                                "stage3_missing_prompt_last_missing": [f for f, _ in missing_map],
                            }
                        },
                    )
                except Exception as ask_state_err:
                    logger.debug("Stage3 re-ask state update skipped: %s", ask_state_err)
            if ask_now:
                return (
                    "*Before we confirm your booking, I need these details:*\n"
                    + "\n".join(f"• {label}" for _, label in ask_now)
                )
            return (
                "I have saved your booking details from this chat. "
                "When ready, please share the remaining details and I will continue."
            )
        _ensure_booking_estimate_pricing_loaded(reservation)
        pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
        # Never send an estimate card with zeroed placeholders.
        if not _pricing_snapshot_usable(pricing):
            missing_core = _booking_core_missing_fields(reservation)
            if missing_core:
                now_ts = now_ist()
                ask_now = list(missing_core)
                try:
                    cooldown_min = int(
                        os.getenv("BOOKING_CORE_REASK_COOLDOWN_MINUTES", "120").strip() or "120"
                    )
                except Exception:
                    cooldown_min = 120
                if cooldown_min < 1:
                    cooldown_min = 1

                if conversation and conversation.get("_id"):
                    prompt_state = conversation.get("booking_core_missing_prompt") or {}
                    if isinstance(prompt_state, dict):
                        cutoff = now_ts - timedelta(minutes=cooldown_min)
                        filtered: list[tuple[str, str]] = []
                        for fkey, label in ask_now:
                            last = prompt_state.get(fkey)
                            is_recent = False
                            if isinstance(last, datetime):
                                is_recent = last >= cutoff
                            elif isinstance(last, str):
                                try:
                                    last_dt = datetime.fromisoformat(last.replace("Z", "+00:00"))
                                    is_recent = last_dt >= cutoff
                                except Exception:
                                    is_recent = False
                            if not is_recent:
                                filtered.append((fkey, label))
                        ask_now = filtered
                    try:
                        conversations_collection.update_one(
                            {"_id": conversation["_id"]},
                            {
                                "$set": {
                                    **{
                                        f"booking_core_missing_prompt.{fkey}": now_ts
                                        for fkey, _ in missing_core
                                    },
                                    "booking_core_missing_prompt_last_missing": [f for f, _ in missing_core],
                                }
                            },
                        )
                    except Exception as core_prompt_err:
                        logger.debug("Booking core re-ask state update skipped: %s", core_prompt_err)

                if ask_now:
                    return (
                        "I could not generate the booking estimate yet because pricing data is incomplete.\n"
                        "Please share only these missing details:\n"
                        + "\n".join(f"• {label}" for _, label in ask_now)
                    )
                return (
                    "I am waiting for the missing booking details already requested. "
                    "Please share the pending item(s), and I will continue immediately."
                )

            return (
                "I have your dates and room details. Pricing could not be computed right now due to a temporary sync issue.\n"
                "I am retrying now and will share the estimate once ready."
            )
        reservations_collection.update_one(
            {"_id": reservation["_id"]},
            {
                "$set": {
                    "BookingState": BookingState.AWAITING_ESTIMATE_CONFIRMATION,
                    "EstimateSentAt": now_ist(),
                }
            },
        )
        return _format_booking_estimate_text(reservation)

    if state == BookingState.AWAITING_ESTIMATE_CONFIRMATION:
        if _is_affirmative_yes(message_text):
            reservations_collection.update_one(
                {"_id": reservation["_id"]},
                {
                    "$set": {
                        "BookingState": BookingState.AWAITING_POLICY_ACK,
                        "EstimateConfirmedAt": now_ist(),
                    }
                },
            )
            return (
                "*Before payment, please review and acknowledge policy terms:*\n"
                "• Check-in: 12:00 PM\n"
                "• Check-out: 11:00 AM\n"
                "• Cancellation/no-show policy applies as per hotel policy\n"
                "• Child / extra-bed policy applies as configured\n\n"
                "Reply *I agree* or *OK* to continue to payment."
            )
        if defer_s3:
            return None
        return "Please reply *YES* to confirm the estimate, or tell me what needs to be changed."

    if state == BookingState.AWAITING_POLICY_ACK:
        if _is_policy_ack(message_text):
            reservations_collection.update_one(
                {"_id": reservation["_id"]},
                {
                    "$set": {
                        "BookingState": BookingState.AWAITING_PAYMENT,
                        "PaymentStatus": "pending",
                        "PolicyAcknowledgedAt": now_ist(),
                    }
                },
            )
            return "Thank you. Policy acknowledged. Proceeding to secure payment now."
        if defer_s3:
            return None
        return "To proceed, please reply *I agree* or *OK* after reviewing the policy."

    return None


def _run_inquiry_followup_pass():
    """Stage 1 re-engagement sequence for pricing drop-offs."""
    now = now_ist()
    q = {
        "inquiry_followup.active": True,
        "inquiry_followup.next_due_at": {"$lte": now},
    }
    for conv in conversations_collection.find(q).limit(100):
        try:
            step = int(((conv.get("inquiry_followup") or {}).get("step") or 0)) + 1
            if step > 10:
                conversations_collection.update_one(
                    {"_id": conv["_id"]},
                    {
                        "$set": {
                            "inquiry_followup.active": False,
                            "inquiry_followup.closed_at": now,
                            "inquiry_status": "Cold",
                        }
                    },
                )
                continue

            msg = _followup_message_for_step(step)
            if not msg:
                continue
            hotel_id = str(conv.get("HotelID") or "")
            phone = str(conv.get("CustomerPhone") or "")
            if not hotel_id or not phone:
                continue
            hotel_doc = find_hotel_doc_by_hotel_id(hotel_id)
            if not hotel_doc:
                logger.warning(
                    "Skipping inquiry follow-up: missing hotel doc for hotel_id=%s phone=%s",
                    hotel_id,
                    phone,
                )
                continue
            ok = send_whatsapp_message(
                to_number=phone,
                message_body=msg,
                hotel_doc=hotel_doc,
            )
            if not ok:
                continue

            bot_message = {
                "role": "bot",
                "text": msg,
                "timestamp": now,
                "cx_page": "N/A",
                "intent": "Inquiry.FollowUp",
                "seen": False,
                "translated": False,
                "message_id": str(uuid.uuid4()),
            }
            set_payload = {
                "inquiry_followup.step": step,
                "inquiry_followup.last_sent_at": now,
            }
            if step >= 10:
                set_payload["inquiry_followup.active"] = False
                set_payload["inquiry_followup.closed_at"] = now
                set_payload["inquiry_status"] = "Cold"
            else:
                delay = INQUIRY_FOLLOWUP_DELAYS_MINUTES[step]
                set_payload["inquiry_followup.next_due_at"] = now + timedelta(minutes=delay)
            conversations_collection.update_one(
                {"_id": conv["_id"]},
                {"$push": {"Messages": bot_message}, "$set": set_payload},
            )
        except Exception as e:
            logger.warning("Inquiry follow-up pass error: %s", e)


# ============================================
# HELPER FUNCTIONS
# ============================================

def _generate_booking_id() -> str:
    """Generate a short unique BookingID (8 chars)."""
    # Keep it short for WhatsApp/SMS sharing, but still reasonably unique.
    # Ensure uniqueness against existing Booking documents.
    for _ in range(20):
        bid = str(uuid.uuid4())[:8].upper()
        if not reservations_collection.find_one({"BookingID": bid}, {"_id": 1}):
            return bid
    # Extremely unlikely fallback: use a longer prefix
    for _ in range(20):
        bid = str(uuid.uuid4())[:12].upper()
        if not reservations_collection.find_one({"BookingID": bid}, {"_id": 1}):
            return bid
    # Last resort
    return str(uuid.uuid4()).replace("-", "").upper()[:16]


def _extract_booking_id_from_text(text: str) -> str | None:
    """Try to extract a BookingID like 'A1B2C3D4' from free text."""
    if not text:
        return None
    # BookingID generation is uppercase hex-ish; keep broad to allow alnum.
    m = re.search(r"\b[A-Z0-9]{8}\b", str(text).upper())
    return m.group(0) if m else None


def _extract_promo_code_from_text(text: str) -> str | None:
    """Extract likely promo code from message patterns."""
    if not text:
        return None
    raw = str(text).strip()
    m = re.search(r"(?:promo\s*code|coupon\s*code|offer\s*code)\s*(?:is|:)?\s*([A-Za-z0-9_-]{4,40})", raw, flags=re.I)
    if m:
        return m.group(1).strip()
    return None


def _active_promo_codes_for_hotel(hotel_id: str | None) -> set[str]:
    """
    Active promo / coupon codes for guest-facing validation: **Promotions** collection only
    (StayChat mapping). Codes must exist here to be applied or discussed as valid.
    """
    if not hotel_id:
        return set()
    try:
        return set(db_helpers.promotion_codes_for_hotel(str(hotel_id)))
    except Exception:
        return set()


def _strip_payment_links(text: str) -> str:
    """Remove direct payment URLs to avoid stale-link reuse."""
    if not text:
        return ""
    cleaned = re.sub(r"https?://\S+", "", str(text))
    cleaned = re.sub(r"[ \t]{2,}", " ", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def _extract_inr_amounts(text: str) -> list[float]:
    """Extract numeric INR-style amounts from free text."""
    out: list[float] = []
    if not text:
        return out
    for m in re.finditer(
        r"(?:\bINR\b|₹|Rs\.?)\s*([0-9][0-9,]*(?:\.\d{1,2})?)",
        str(text),
        flags=re.I,
    ):
        raw = (m.group(1) or "").replace(",", "").strip()
        try:
            out.append(float(raw))
        except (TypeError, ValueError):
            continue
    return out


def _should_skip_pricing_overrides_for_user_message(message_text: str) -> bool:
    """
    Meta / identity / browse questions — do not replace the whole reply with payable-total copy
    or append pricing footers (stale BookingState in extractedData confuses these turns).
    """
    t = unicodedata.normalize("NFKC", (message_text or "").strip()).lower()
    if not t:
        return False
    needles = (
        "how many hotel",
        "other hotel",
        "in your db",
        "in your database",
        "which hotel am i",
        "what hotel am i",
        "who am i speaking",
        "talking with",
        "are you ai",
        "are you a bot",
        "human or",
        "real person",
        "room type",
        "types of room",
        "room types",
        "which room",
        "what room",
        "tell me room",
        "list room",
        "categories",
        "tariff",
        "rate card",
        "starting rate",
        "start fresh",
        "start over",
        "new booking",
        "book another",
        "amenities",
        "location",
        "address",
        "policy",
        "policies",
        "photos",
        "pictures",
    )
    return any(n in t for n in needles)


def _ai_response_contains_risky_pricing_claims(ai_response: str) -> bool:
    """
    True when the model is plausibly quoting money or payment — not phrases like
    'total number of hotels' (substring 'total' alone is too broad).
    """
    base = (ai_response or "").strip()
    if not base:
        return False
    low = base.lower()
    if _extract_inr_amounts(base):
        return True
    if re.search(
        r"\b(total\s+payable|payable\s+total|grand\s+total|payment\s+link|pay\s+now|secure\s+payment)\b",
        low,
    ):
        return True
    if re.search(r"\binr\s*[0-9₹]", low) or ("₹" in base and re.search(r"\d", base)):
        return True
    if any(
        k in low
        for k in (
            "promo code",
            "coupon code",
            "offer code",
            "payment status",
            "awaiting payment",
        )
    ):
        return True
    if re.search(
        r"\b(total\s+cost|total\s+price|total\s+amount|full\s+total|total\s+for)\b",
        low,
    ):
        return True
    if "discount" in low or "promotion" in low:
        return True
    if re.search(r"\b(payable|payment)\b", low):
        return True
    return False


def _enforce_pricing_and_link_consistency(
    ai_response: str,
    reservation: dict | None,
    hotel_id: str | None,
    user_message: str | None = None,
) -> str:
    """
    Ensure bot message cannot claim mismatched totals/promos, and avoid stale payment links.
    If mismatch is detected, replace with authoritative booking-safe copy.
    """
    if user_message is not None:
        if _should_skip_pricing_overrides_for_user_message(user_message):
            return ai_response
        # On explicit link requests, do not replace the model output with a total-only fallback.
        # Link append logic runs later and should be allowed to attach the live URL.
        if _user_asks_payment_link_or_checkout(user_message):
            return ai_response
    if not reservation:
        return ai_response
    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    total = pricing.get("total")
    if total is None:
        return ai_response
    try:
        authoritative_total = float(total)
    except (TypeError, ValueError):
        return ai_response
    currency = pricing.get("currency") or "INR"
    base = (ai_response or "").strip()
    if not base:
        return ai_response

    if not _ai_response_contains_risky_pricing_claims(base):
        return ai_response
    low = base.lower()

    amounts = _extract_inr_amounts(base)
    mismatched_total = any(abs(a - authoritative_total) > 0.02 for a in amounts)

    has_promo_code_mention = bool(
        re.search(r"(?:promo|coupon|offer)\s*code\s*(?:is|:)?\s*[A-Za-z0-9_-]{4,40}", base, flags=re.I)
    )
    reservation_promo = str(
        reservation.get("PromoCode") or reservation.get("promoCode") or ""
    ).strip().lower()
    known_codes = _active_promo_codes_for_hotel(hotel_id)
    promo_seems_unverified = has_promo_code_mention and (
        not reservation_promo or reservation_promo not in known_codes
    )

    if not mismatched_total and not promo_seems_unverified:
        return ai_response

    safe_base = (
        f"I can only confirm the payable amount from our booking system. "
        f"The current payable total for your reservation is {currency} {authoritative_total:.2f}."
    )
    if promo_seems_unverified:
        safe_base += (
            " If you share a promo code, I will apply it **only** when it exists in our **Promotions** "
            "database for this hotel; otherwise the total stays unchanged."
        )
    return _strip_payment_links(safe_base)


def _enforce_promo_disclosure_policy(
    *,
    ai_response: str,
    user_message: str,
    hotel_id: str | None,
    reservation: dict | None,
) -> str:
    """
    Never disclose promo/coupon codes proactively.
    Guest must provide a code first; backend then validates against DB.
    """
    base = (ai_response or "").strip()
    if not base:
        return ai_response
    guest_code = _extract_promo_code_from_text(user_message or "")
    # If guest already provided one, allow normal flow.
    if guest_code:
        return ai_response

    low = base.lower()
    mentions_code_phrase = bool(re.search(r"\b(promo|coupon|offer)\s*code\b", low))
    if not mentions_code_phrase:
        return ai_response

    # Detect if model is exposing a specific code-like token.
    exposes_code_token = bool(
        re.search(r"(?:promo|coupon|offer)\s*code\s*(?:is|:)?\s*[A-Za-z0-9_-]{4,40}", base, flags=re.I)
    )

    # Also catch leakage of known active codes from DB.
    leaks_known_db_code = False
    try:
        known = _active_promo_codes_for_hotel(hotel_id)
        b_low = base.lower()
        leaks_known_db_code = any(c and c in b_low for c in known)
    except Exception:
        leaks_known_db_code = False

    if not exposes_code_token and not leaks_known_db_code:
        return ai_response

    return (
        "We do not share promo codes directly in chat. "
        "If you already have a promo/coupon code, share it here and I will verify it in our system "
        "and apply the eligible discount."
    )


def _enforce_discount_gate_policy(
    *,
    ai_response: str,
    user_message: str,
) -> str:
    """
    Discount policy:
    - Discuss promo discounts only when guest asks discount and shares a promo code.
    - Discuss season / seasonal pricing discounts only when guest explicitly asks for a seasonal discount.
    """
    base = (ai_response or "").strip()
    if not base:
        return ai_response
    um = (user_message or "").strip().lower()
    has_discount_ask = any(k in um for k in ("discount", "cheaper", "best price", "lower price", "offer"))
    has_promo_code = bool(_extract_promo_code_from_text(user_message or ""))
    asks_season_discount = (
        "seasonal discount" in um
        or ("season" in um and "discount" in um)
        or ("seasonal" in um and "discount" in um)
        or ("seasonal" in um and "off" in um)
    )
    low = base.lower()

    season_talk = (
        "season discount" in low
        or "seasonal discount" in low
        or ("seasonal" in low and "discount" in low)
        or ("seasonal" in low and "off" in low and "rate" in low)
        or ("high season" in low and "discount" in low)
        or ("low season" in low and "discount" in low)
    )
    if season_talk and not asks_season_discount:
        return (
            "I can quote the best available rate from our system for your dates. "
            "**Seasonal discounts are only considered when you explicitly ask for a seasonal discount** "
            "(for example: “any seasonal discount?”). Otherwise I will not assume season-based reductions."
        )

    mentions_promo = "promo code" in low or "coupon code" in low or "offer code" in low
    if mentions_promo and (not has_discount_ask or not has_promo_code):
        return (
            "I can check discounts for you. Please share your promo/coupon code, and I will verify it in our system "
            "and apply it if eligible."
        )
    return ai_response


def _build_inventory_alternative_text(
    *,
    hotel_id: str,
    reservation: dict,
) -> str | None:
    check_in = reservation.get("CheckInDate") or reservation.get("checkInDate")
    check_out = reservation.get("CheckOutDate") or reservation.get("checkOutDate")
    room_type = reservation.get("RoomType")
    if not (check_in and check_out and room_type):
        return None
    try:
        requested_rooms = int(reservation.get("NumRooms") or reservation.get("numRooms") or 1)
    except Exception:
        requested_rooms = 1

    inv = check_room_availability(
        db=db_helpers.db,
        hotel_id=hotel_id,
        room_type=room_type,
        check_in=check_in,
        check_out=check_out,
        requested_rooms=max(1, requested_rooms),
        exclude_booking_id=reservation.get("BookingID"),
    )
    if inv.get("ok"):
        return None
    if inv.get("reason") not in {"sold_out", "unknown_room", "inventory_unavailable"}:
        return None

    doc = find_by_hotel_id(db_helpers.rooms, str(hotel_id)) or {}
    rows = doc.get("rooms") if isinstance(doc, dict) else []
    if not isinstance(rows, list) or not rows:
        return None

    adults = reservation.get("Adults")
    children = reservation.get("Children")
    guests = reservation.get("Guests")
    try:
        party_total = int(guests) if guests is not None else 0
    except Exception:
        party_total = 0
    try:
        ad_i = int(adults) if adults is not None else None
    except Exception:
        ad_i = None
    try:
        ch_i = int(children) if children is not None else None
    except Exception:
        ch_i = None
    if ad_i is not None or ch_i is not None:
        party_total = max(1, (ad_i or 0) + (ch_i or 0))
    if party_total <= 0:
        party_total = 1

    alternatives: list[tuple[str, int, int, float]] = []
    for r in rows:
        if not isinstance(r, dict) or r.get("active") is False:
            continue
        name = str(r.get("name") or r.get("roomId") or "").strip()
        if not name:
            continue
        if name.lower() == str(room_type).strip().lower():
            continue
        details = r.get("details") if isinstance(r.get("details"), dict) else {}
        try:
            max_occ = int(details.get("maxOccupancy") or details.get("maxGuests") or 2)
        except Exception:
            max_occ = 2
        if max_occ <= 0:
            max_occ = 2
        rate = 0.0
        for rp in (r.get("ratePlans") or []):
            if isinstance(rp, dict) and rp.get("active") is not False:
                try:
                    rate = float(rp.get("basePrice") or 0.0)
                except Exception:
                    rate = 0.0
                break
        chk = check_room_availability(
            db=db_helpers.db,
            hotel_id=hotel_id,
            room_type=name,
            check_in=check_in,
            check_out=check_out,
            requested_rooms=1,
            exclude_booking_id=reservation.get("BookingID"),
        )
        if not chk.get("ok"):
            continue
        available = int(chk.get("available") or 0)
        if available <= 0:
            continue
        need = (party_total + max_occ - 1) // max_occ
        if need <= available:
            alternatives.append((name, need, max_occ, rate))

    if not alternatives:
        return (
            f"For {check_in} to {check_out}, {room_type} is currently not available in required inventory. "
            "If you want, I can check nearby dates or connect our front office team for a manual room mix."
        )

    alternatives.sort(key=lambda x: (x[1], x[3] if x[3] > 0 else 10**9))
    lines = []
    for name, need, max_occ, rate in alternatives[:3]:
        price_note = f" @ INR {rate:g}/night" if rate > 0 else ""
        lines.append(f"- {need} x {name} (up to {max_occ} guests/room){price_note}")
    return (
        f"{room_type} is sold out / insufficient for these dates ({check_in} to {check_out}).\n"
        "Based on current inventory, you can book these alternatives:\n"
        + "\n".join(lines)
        + "\n\nWould you like me to proceed with one of these options?"
    )


def _sanitize_unpaid_confirmation_language(ai_response: str, reservation: dict | None) -> str:
    """
    Prevent misleading 'booking complete/confirmed' wording before payment verification.
    """
    if not reservation:
        return ai_response
    if _reservation_payment_verified(reservation):
        return ai_response
    if str(reservation.get("BookingState") or "").lower() != BookingState.AWAITING_PAYMENT:
        return ai_response
    base = (ai_response or "").strip()
    if not base:
        return ai_response
    low = base.lower()
    risky = (
        "booking is now complete",
        "reservation is now complete",
        "booking confirmed",
        "reservation confirmed",
        "your booking is complete",
    )
    if any(k in low for k in risky):
        return (
            "Your reservation details are saved and currently on hold pending payment. "
            "Once payment is completed, we will confirm the booking immediately."
        )
    return ai_response


def _parse_date_safe(val):
    if not val:
        return None
    try:
        from dateutil import parser as dp
        return dp.parse(str(val))
    except Exception:
        return None


def _get_hotel_name_for_id(hotel_id: str) -> str:
    doc = find_by_hotel_id(hotels, str(hotel_id))
    return normalize_field(doc, ["HotelName", "hotelName", "hotel_name", "name"]) if doc else "the hotel"


def _choose_template_shortcut(candidates: list[str]) -> str | None:
    for name in candidates:
        if templates_collection.find_one({"shortcut": str(name)}):
            return str(name)
    return None


def _send_incomplete_booking_reminder(booking: dict) -> bool:
    phone = str(booking.get("CustomerPhone") or "").strip()
    hotel_id = str(booking.get("HotelID") or "").strip()
    if not phone or not hotel_id:
        return False

    guest_name = normalize_field(booking, ["GuestName", "guestName", "guest_name", "CustomerName"]) or "Guest"
    hotel_name = _get_hotel_name_for_id(hotel_id)
    check_in = str(booking.get("CheckInDate") or "")
    check_out = str(booking.get("CheckOutDate") or "")
    room_type = str(booking.get("RoomType") or "Room")
    guests = str(booking.get("Guests") or "1")

    reminder_template = _choose_template_shortcut(
        ["booking_incomplete_reminder", "booking_reminder", "booking_details", "booking_confirmation"]
    )
    if reminder_template:
        return send_template_message(
            to_number=phone,
            template_name=reminder_template,
            body_params=[guest_name, hotel_name, check_in, check_out, room_type, guests],
            hotel_id=hotel_id,
        )

    # Fallback if no suitable template exists.
    msg = (
        f"Hi {guest_name}, just checking in about your stay at {hotel_name}. "
        "If you want, I can help complete your booking."
    )
    hotel_doc = find_hotel_doc_by_hotel_id(hotel_id)
    if not hotel_doc:
        logger.warning(
            "Skipping incomplete reminder: missing hotel doc for hotel_id=%s phone=%s",
            hotel_id,
            phone,
        )
        return False
    return send_whatsapp_message(
        to_number=phone,
        message_body=msg,
        hotel_doc=hotel_doc,
    )


def _run_reminder_pass():
    now = now_ist()
    one_hour_ago = now - timedelta(hours=1)
    next_24h = now + timedelta(hours=24)

    # 1) Incomplete booking reminder (if guest dropped in the middle for >=1h)
    incomplete_query = {
        "BookingState": {"$in": list(BOOKING_INCOMPLETE_STATES)},
        "$or": [
            {"ReminderMeta.incompleteSentAt": {"$exists": False}},
            {"ReminderMeta.incompleteSentAt": None},
        ],
    }
    for booking in reservations_collection.find(incomplete_query).limit(100):
        b_id = booking.get("_id")
        if not b_id:
            continue
        last_ts = _parse_date_safe(booking.get("UpdatedAt")) or _parse_date_safe(booking.get("CreatedAt"))
        if not last_ts or last_ts > one_hour_ago:
            continue
        ok = _send_incomplete_booking_reminder(booking)
        if ok:
            reservations_collection.update_one(
                {"_id": b_id},
                {"$set": {"ReminderMeta.incompleteSentAt": now_ist(), "ReminderMeta.incompleteTemplate": True}},
            )

    # 2) Upcoming check-in reminder (within next 24h)
    confirmed_query = {
        "BookingState": BookingState.CONFIRMED,
        "$or": [
            {"ReminderMeta.checkinSentForDate": {"$exists": False}},
            {"ReminderMeta.checkinSentForDate": None},
        ],
    }
    for booking in reservations_collection.find(confirmed_query).limit(300):
        b_id = booking.get("_id")
        if not b_id:
            continue

        check_in_dt = _parse_date_safe(booking.get("CheckInDate"))
        if not check_in_dt:
            continue
        if not (now <= check_in_dt <= next_24h):
            continue

        check_in_key = check_in_dt.strftime("%Y-%m-%d")
        if booking.get("ReminderMeta", {}).get("checkinSentForDate") == check_in_key:
            continue

        phone = str(booking.get("CustomerPhone") or "").strip()
        if not phone:
            continue

        guest_name = normalize_field(booking, ["GuestName", "guestName", "guest_name", "CustomerName"]) or "Guest"
        hotel_id = str(booking.get("HotelID") or "").strip()
        hotel_name = _get_hotel_name_for_id(hotel_id) if hotel_id else "the hotel"

        wa_ok = send_checkin_reminder_template(
            to_number=phone,
            guest_name=guest_name,
            hotel_name=hotel_name,
            check_in=str(booking.get("CheckInDate") or ""),
            check_in_time="14:00",
        )

        guest_email = booking.get("GuestEmail") or booking.get("guest_email")
        email_ok = False
        if guest_email:
            email_ok = send_checkin_reminder_email(
                guest_email=str(guest_email),
                guest_name=guest_name,
                hotel_name=hotel_name,
                check_in=str(booking.get("CheckInDate") or ""),
                check_in_time="14:00",
            )

        if wa_ok or email_ok:
            reservations_collection.update_one(
                {"_id": b_id},
                {"$set": {
                    "ReminderMeta.checkinSentAt": now_ist(),
                    "ReminderMeta.checkinSentForDate": check_in_key,
                }},
            )

    # 3) Inquiry follow-up sequence for pricing drop-offs.
    _run_inquiry_followup_pass()


def _start_reminder_worker():
    global _reminder_worker_started
    with _reminder_worker_lock:
        if _reminder_worker_started:
            return
        _reminder_worker_started = True

    _warn_once_orphan_booking_hotel_ids()

    interval_sec = int(os.getenv("REMINDER_SCAN_INTERVAL_SEC", "300"))

    def _loop():
        logger.info(f"⏰ Reminder worker started (interval={interval_sec}s)")
        while True:
            try:
                _run_reminder_pass()
            except Exception as e:
                logger.warning(f"Reminder worker pass failed: {e}")
            time.sleep(max(60, interval_sec))

    t = threading.Thread(target=_loop, name="reminder-worker", daemon=True)
    t.start()


def _resolve_booking_for_action(
    *,
    action: str,
    hotel_id: str,
    customer_phone: str,
    extracted_data: dict,
    message_text: str,
    fallback_reservation: dict | None,
):
    """
    Resolve which booking document to act on for a given action.
    Priority:
      1) explicit BookingID (from extracted_data or message text)
      2) date match / closest check-in match if user provided dates
      3) best candidate among active bookings (upcoming check-in, else most recent)
      4) fallback_reservation
    """
    booking_id = (extracted_data or {}).get("BookingID") or _extract_booking_id_from_text(message_text or "")
    if booking_id:
        doc = reservations_collection.find_one(
            {"HotelID": str(hotel_id), "CustomerPhone": customer_phone, "BookingID": str(booking_id)}
        )
        if doc:
            return doc

    # Consider only non-cancelled bookings; for cancellation we also allow confirmed/in-progress.
    active = list(
        reservations_collection.find(
            {"HotelID": str(hotel_id), "CustomerPhone": customer_phone, "BookingState": {"$ne": "cancelled"}}
        )
    )
    if not active:
        return fallback_reservation

    msg_l = (message_text or "").strip().lower()
    if str(action or "").strip().lower() == "cancel" and any(
        p in msg_l
        for p in (
            "first booking",
            "first reservation",
            "cancel the first",
            "cancel first",
            "cancel my first",
            "my first booking",
        )
    ):
        active.sort(
            key=lambda d: d.get("CreatedAt")
            or _parse_date_safe(d.get("CheckInDate"))
            or datetime.min
        )
        return active[0]

    # If dates are present, try to match/choose closest by check-in.
    target_in = _parse_date_safe((extracted_data or {}).get("CheckInDate"))
    if target_in:
        best = None
        best_score = None
        for b in active:
            b_in = _parse_date_safe(b.get("CheckInDate"))
            if not b_in:
                continue
            score = abs((b_in - target_in).total_seconds())
            if best is None or score < best_score:
                best = b
                best_score = score
        if best:
            return best

    # Otherwise, pick "most relevant":
    # - prefer confirmed bookings with upcoming check-in
    # - else newest CreatedAt
    now = now_ist()
    upcoming_confirmed = []
    for b in active:
        if b.get("BookingState") != "confirmed":
            continue
        b_in = _parse_date_safe(b.get("CheckInDate"))
        if b_in and b_in >= now:
            upcoming_confirmed.append((b_in, b))
    if upcoming_confirmed:
        upcoming_confirmed.sort(key=lambda t: t[0])
        return upcoming_confirmed[0][1]

    active.sort(key=lambda d: d.get("CreatedAt") or now, reverse=True)
    return active[0]


def get_or_create_conversation(hotel_id, phone):
    """Get or create conversation"""
    conv = conversations_collection.find_one({
        "HotelID": str(hotel_id),
        "CustomerPhone": phone
    })

    if not conv:
        conv = {
            "HotelID": str(hotel_id),
            "CustomerPhone": phone,
            "Status": "active",
            "Messages": [],
            "Category": "General",
            "CreatedAt": now_ist(),
            "LastActive": now_ist(),
            "ai_enabled": True,
        }
        res = conversations_collection.insert_one(conv)
        conv["_id"] = res.inserted_id
        logger.info(f"✓ New conversation created: {res.inserted_id}")

    return conv


def _infer_journey_stages(*, user_msg: str, intent: str, reservation: dict | None) -> list[str]:
    """
    Infer likely journey stages from intent + booking context + user phrasing.
    Ordered by relevance (first = strongest).
    """
    msg_l = (user_msg or "").lower()
    i = (intent or "").lower()
    stages = []

    def add(stage: str):
        if stage not in stages:
            stages.append(stage)

    if i in ("greeting",):
        add("Inquiry")
    if i.startswith("booking.") and "confirm" in i:
        add("Booking Confirmation")
    if i.startswith("booking."):
        add("Lead Qualification")
    if i.startswith("info."):
        add("Inquiry")

    # Context-aware stage boosts for better guest experience.
    if reservation:
        state = str(reservation.get("BookingState") or "").lower()
        if state == "confirmed":
            add("Pre-Arrival")
        if state in ("awaiting_confirmation", "showing_rooms", "awaiting_guests", "new", "awaiting_payment"):
            add("Lead Qualification")
        if state == "awaiting_payment":
            add("Booking Confirmation")

        # If booking dates exist and guest asks logistics, prefer pre-arrival/check-in content.
        if reservation.get("CheckInDate") and any(k in msg_l for k in ("check in", "check-in", "arrival", "location", "where", "map", "reach")):
            add("Pre-Arrival")
            add("Check-In")

    # Phrase-based hints.
    if any(k in msg_l for k in ("check in", "check-in", "arriving", "arrival", "reaching", "location", "where is hotel", "how to reach")):
        add("Check-In")
        add("Pre-Arrival")
    if any(k in msg_l for k in ("review", "rating", "feedback", "thanks for stay", "checkout complete", "check-out done")):
        add("Post-Checkout")
    if any(k in msg_l for k in ("confirm booking", "booking confirmed", "payment done", "advance paid")):
        add("Booking Confirmation")

    if not stages:
        add("Inquiry")
    return stages


def _amount_from_reservation(reservation: dict | None) -> str:
    if not reservation:
        return ""
    for k in (
        "TotalAmount",
        "GrandTotal",
        "Amount",
        "totalAmount",
        "QuotedTotal",
        "Total",
        "FinalAmount",
        "total",
    ):
        v = reservation.get(k)
        if v is not None and str(v).strip() != "":
            s = str(v).strip()
            try:
                num = float(str(s).replace(",", "").replace("INR", "").strip())
                return f"INR {num:,.0f}"
            except ValueError:
                return s
    return ""


def _payment_status_from_reservation(reservation: dict | None) -> str:
    if not reservation:
        return "pending"
    ps = reservation.get("PaymentStatus") or reservation.get("payment_status") or ""
    return str(ps).strip() or "pending"


def _reservation_payment_verified(reservation: dict | None) -> bool:
    """True when Payments / Guest_Order / Booking.PaymentStatus indicate money received."""
    if not reservation:
        return False
    ps = str(
        reservation.get("PaymentStatus")
        or reservation.get("payment_status")
        or reservation.get("paymentStatus")
        or ""
    ).strip().lower()
    if ps in ("paid", "success", "completed", "captured"):
        return True
    bid = str(reservation.get("BookingID") or "").strip()
    if bid:
        if db_helpers.db["Payment_Collections"].find_one(
            {"BookingID": bid, "Status": {"$in": ["success", "completed", "paid", "captured"]}}
        ):
            return True
        latest = _get_latest_guest_order(bid)
        if latest and _is_paid_status(latest.get("status")):
            return True
    return False


def _reservation_payment_status_label(reservation: dict | None) -> str:
    if not reservation:
        return "pending"
    ps = str(
        reservation.get("PaymentStatus")
        or reservation.get("payment_status")
        or reservation.get("paymentStatus")
        or ""
    ).strip().lower()
    if not ps:
        return "pending"
    return ps


def _user_asks_payment_status(user_msg: str) -> bool:
    low = (user_msg or "").lower()
    return any(
        k in low
        for k in (
            "payment done",
            "i have done the payment",
            "i paid",
            "payment done?",
            "is payment done",
            "payment received",
            "payment status",
            "confirm payment",
            "can you confirm if my payment is done",
            "did you receive payment",
            "have you received payment",
        )
    )


def _sync_payment_state_from_sources(reservation: dict | None) -> dict | None:
    """
    If payment is already recorded in DB sources, persist Booking.PaymentStatus + state.
    Returns latest reservation snapshot.
    """
    if not reservation or not reservation.get("_id"):
        return reservation
    if not _reservation_payment_verified(reservation):
        return reservation

    updates: dict = {}
    ps = str(
        reservation.get("PaymentStatus")
        or reservation.get("payment_status")
        or reservation.get("paymentStatus")
        or ""
    ).strip().lower()
    if ps not in ("paid", "success", "completed", "captured"):
        updates["PaymentStatus"] = "paid"
    if str(reservation.get("BookingState") or "").lower() != BookingState.CONFIRMED:
        updates["BookingState"] = BookingState.CONFIRMED
    if updates:
        updates["PaymentVerifiedAt"] = now_ist()
        reservations_collection.update_one({"_id": reservation["_id"]}, {"$set": updates})
        latest = reservations_collection.find_one({"_id": reservation["_id"]})
        if latest:
            return latest
    return reservation


def _resolve_booking_payment_link_url(hotel_doc: dict | None) -> str:
    """Payment URL for chat copy: env override, then optional hotel fields."""
    env_url = (os.getenv("BOOKING_PAYMENT_LINK_URL") or os.getenv("DEFAULT_RAZORPAY_LINK") or "").strip()
    if env_url:
        return env_url
    if not hotel_doc:
        return ""
    for key in (
        "PaymentLinkUrl",
        "paymentLinkUrl",
        "payment_link_url",
        "RazorpayPaymentLink",
        "razorpayPaymentLink",
    ):
        v = hotel_doc.get(key)
        if v:
            return str(v).strip()
    return ""


def _strip_future_payment_link_phrases(text: str) -> str:
    """Remove model lines that promise a link 'shortly' when we can attach the real URL now."""
    if not text:
        return ""
    s = str(text)
    patterns = (
        r"(?is)\bthe\s+secure\s+payment\s+link\s+will\s+be\s+shared[^\n.]*",
        r"(?is)\bsecure\s+payment\s+link\s+will\s+be\s+shared[^\n.]*",
        r"(?is)\bpayment\s+link\s+will\s+(appear|be\s+sent|be\s+shared|follow)[^\n.]*",
        r"(?is)\bwill\s+share\s+the\s+(secure\s+)?payment\s+link[^\n.]*",
        r"(?is)\b(link|payment)\s+will\s+be\s+sent\s+shortly[^\n.]*",
        r"(?is)\b(link|payment)\s+is\s+being\s+(prepared|generated)[^\n.]*",
        r"(?is)\bshortly[^\n.]*payment[^\n.]*",
        r"(?is)\b(in\s+this\s+)?whatsapp\s+chat\s+shortly[^\n.]*",
        r"(?is)\b(payment\s+link|link)\s+[^\n.]{0,80}\bshortly\b[^\n.]*",
    )
    for pat in patterns:
        s = re.sub(pat, "", s)
    s = re.sub(r"(?is)[, ]+\s*and\s*\.\s*$", ".", s)
    s = re.sub(r"(?is)\s+and\s*\.\s*$", ".", s)
    s = re.sub(r"(?is),\s*$", "", s)
    s = re.sub(r"\n{3,}", "\n\n", s).strip()
    return s


def _append_payment_pending_context(
    ai_response: str,
    reservation: dict | None,
    hotel_doc: dict | None,
    hotel_id_for_link: str | None = None,
) -> str:
    """
    After moving to awaiting_payment: show total and attach the live Razorpay URL when the backend can create it.
    Avoids 'link will follow shortly' while the link already exists.
    """
    if hotel_doc:
        _pchid = normalize_field(hotel_doc, ["hotel_id", "HotelID", "hotelId", "hotelid"])
        if _hotel_concierge_mode(_pchid):
            return ai_response
    if not reservation:
        return ai_response
    if str(reservation.get("BookingState") or "").lower() != BookingState.AWAITING_PAYMENT:
        return ai_response
    if _reservation_payment_verified(reservation):
        return ai_response
    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    if not _pricing_snapshot_usable(pricing):
        return ai_response
    total = pricing.get("total")
    currency = pricing.get("currency") or "INR"
    base = _strip_future_payment_link_phrases((ai_response or "").rstrip())
    booking_id = str(reservation.get("BookingID") or "").strip()
    amt, total_amt, _advance_amt, currency, adv_pct, pay_full = _payment_link_amount_for_reservation(
        reservation, user_msg=None
    )
    try:
        total_amt_disp = float(total_amt)
    except (TypeError, ValueError):
        total_amt_disp = None
    if amt is None:
        return base
    if amt <= 0 or not booking_id:
        return (
            f"{base}\n\nYour total is {currency} {total_amt if total_amt is not None else total}. "
            "Can I send the secure payment link here in this chat?"
        )

    hid = str(
        hotel_id_for_link
        or reservation.get("HotelID")
        or reservation.get("hotel_id")
        or reservation.get("hotelId")
        or ""
    ).strip()
    pay_url = ""
    try:
        prev = str(reservation.get("LastPaymentLinkUrl") or "").strip()
        if prev and ("rzp.io" in prev or "razorpay" in prev.lower()):
            pay_url = prev
        else:
            pl = create_or_reuse_guest_payment_link(
                booking_id=booking_id,
                amount_inr=amt,
                hotel_id=hid or None,
            )
            pay_url = str((pl or {}).get("payment_link") or "").strip()
        if pay_url and reservation.get("_id"):
            try:
                reservations_collection.update_one(
                    {"_id": reservation["_id"]},
                    {"$set": {"LastPaymentLinkUrl": pay_url}},
                )
                reservation["LastPaymentLinkUrl"] = pay_url
            except Exception:
                pass
    except Exception as link_err:
        logger.debug("Live payment link attach skipped: %s", link_err)

    low_base = base.lower()
    amt_plain = f"{amt:,.2f}"
    total_plain = f"{(total_amt_disp if total_amt_disp is not None else amt):,.2f}"
    has_total_line = "your total is" in low_base or total_plain in base
    has_yes_prompt = "reply *yes*" in low_base or "payment link* anytime" in low_base

    if pay_url:
        if pay_url in base or "rzp.io" in low_base or "razorpay" in low_base:
            return base.rstrip()
        pay_now_line = f"Amount due now (advance {adv_pct:.0f}%): {currency} {amt:,.2f}"
        if pay_full:
            pay_now_line = f"Amount due now (full): {currency} {amt:,.2f}"
        tail = (
            f"\n\nYour total is {currency} {(total_amt_disp if total_amt_disp is not None else amt):,.2f}.\n"
            f"{pay_now_line}.\n\n"
            f"*Secure payment link (pay now):*\n{pay_url}\n\n"
            "_If you already paid, ignore this link — we will confirm from our system._"
        )
        if has_total_line:
            tail = (
                f"\n\n*Secure payment link (pay now):*\n{pay_url}\n\n"
                "_If you already paid, ignore this link — we will confirm from our system._"
            )
        return f"{base}{tail}".strip()

    if has_yes_prompt:
        return base.rstrip()
    if has_total_line:
        extra = f"\n\nAmount due now (advance {adv_pct:.0f}%): {currency} {amt:,.2f}."
    else:
        extra = (
            f"\n\nYour total is {currency} {(total_amt_disp if total_amt_disp is not None else amt):,.2f}."
            f"\nAmount due now (advance {adv_pct:.0f}%): {currency} {amt:,.2f}."
        )
    return (
        f"{base}{extra}\n\n"
        "Reply *yes* when you want the secure payment link here, or say *payment link* anytime."
    ).strip()


def _append_promo_code_prompt(ai_response: str, reservation: dict | None, hotel_id: str | None = None) -> str:
    """
    Optional footer asking for a promo code. Default OFF — only apply when guest-initiated
    promo flow is explicitly enabled (GUEST_PROMO_FOOTER_ENABLED=true).
    """
    if os.getenv("GUEST_PROMO_FOOTER_ENABLED", "false").lower() not in ("1", "true", "yes"):
        return ai_response
    if not reservation:
        return ai_response
    if hotel_id:
        try:
            from utils.db_helpers import get_feature_toggle_flags

            if not get_feature_toggle_flags(str(hotel_id)).get("coupon_visibility"):
                return ai_response
        except Exception:
            pass
    state = str(reservation.get("BookingState") or "").lower()
    if state not in (BookingState.AWAITING_CONFIRMATION, BookingState.SHOWING_ROOMS):
        return ai_response
    if _reservation_payment_verified(reservation):
        return ai_response
    if reservation.get("PromoCode") or reservation.get("promoCode"):
        return ai_response

    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    currency = pricing.get("currency") or "INR"
    if not _pricing_snapshot_usable(pricing):
        return ai_response
    total = pricing.get("total")

    base = (ai_response or "").rstrip()
    low = base.lower()
    if "promo code" in low or "coupon code" in low or "offer code" in low:
        return base
    return (
        f"{base}\n\nCurrent total (before any promo code): {currency} {total}. "
        "If you have a promo code for this hotel/room, share it now and I will apply it before tax (if eligible) and send the updated total."
    )


def _append_authoritative_pricing_total(ai_response: str, reservation: dict | None) -> str:
    """
    Ensure guest-facing text includes the payable amount from Booking.Pricing (payment link uses this total).
    """
    if not reservation:
        return ai_response
    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    if not _pricing_snapshot_usable(pricing):
        return ai_response
    total = pricing.get("total")
    currency = pricing.get("currency") or "INR"
    base = (ai_response or "").rstrip()
    low = base.lower()
    if "total payable:" in low or "authoritative payable total:" in low:
        return base
    # Do not stack another INR line when estimate / policy / payment copy already quoted the amount.
    if any(
        marker in low
        for marker in (
            "booking estimate",
            "total amount:",
            "*total amount*",
            "your total is",
            "before payment, please review",
            "policy acknowledged",
            "secure payment",
        )
    ):
        return base
    # Avoid stacking a second total line (e.g. after _append_payment_pending_context: "Total: INR …").
    ts = str(total).replace(",", "").strip()
    if ts and ts in base.replace(",", "") and re.search(r"\btotal\s*:\s*", low):
        return base
    return f"{base}\n\nTotal payable: {currency} {total}."


def _booking_pricing_fingerprint(reservation: dict | None) -> str | None:
    """Stable snapshot when Pricing.total exists; any pricing or booking-input change yields a new value."""
    if not reservation:
        return None
    p = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    if not _pricing_snapshot_usable(p):
        return None
    fingerprint = {
        "pricing": {k: p.get(k) for k in sorted(p.keys())},
        "checkIn": str(
            reservation.get("CheckInDate")
            or reservation.get("checkInDate")
            or ""
        ),
        "checkOut": str(
            reservation.get("CheckOutDate")
            or reservation.get("checkOutDate")
            or ""
        ),
        "guests": reservation.get("Guests") or reservation.get("guests"),
        "numRooms": reservation.get("NumRooms") or reservation.get("numRooms"),
        "roomType": str(reservation.get("RoomType") or reservation.get("roomType") or "").lower(),
        "promo": str(reservation.get("PromoCode") or reservation.get("promoCode") or "").lower(),
    }
    return json.dumps(fingerprint, sort_keys=True, default=str)


def _guest_explicitly_asks_for_price_or_total(message_text: str) -> bool:
    t = (message_text or "").strip().lower()
    if not t:
        return False
    needles = (
        "how much",
        "what's the total",
        "what is the total",
        "total cost",
        "total price",
        "total amount",
        "total payable",
        "payable",
        "pricing",
        "rate for",
        "rates for",
        "cost for",
        "quote",
        " rupees",
        " inr",
        "₹",
        "estimate",
        "how much will",
        "what would it cost",
        "charges",
        "bill amount",
    )
    if any(n in t for n in needles):
        return True
    if re.search(r"\b(total|price|cost|rate)\b", t):
        return True
    return False


def _reservation_has_confirmed_dates(reservation: dict | None) -> bool:
    """
    True only when both CheckInDate and CheckOutDate are non-empty on the reservation.
    Used to guard pricing footers so stale Pricing from a previous session is never
    shown while the bot is still collecting dates for a new booking.
    """
    if not reservation:
        return False
    cin = (
        reservation.get("CheckInDate")
        or reservation.get("checkInDate")
        or ""
    )
    cout = (
        reservation.get("CheckOutDate")
        or reservation.get("checkOutDate")
        or ""
    )
    return bool(str(cin).strip()) and bool(str(cout).strip())


def _should_append_pricing_total_footer(
    conversation: dict | None,
    reservation: dict | None,
    message_text: str,
    intent: str,
    extracted_data: dict | None,
) -> bool:
    """
    Append the authoritative total line only when booking-ish turns warrant it AND either
    the payable snapshot changed, the guest asks for price/total, or we have not stored a
    fingerprint yet for this quote — not on every booking reply (e.g. inventory-only).

    IMPORTANT: Never show a stale total when dates have not been confirmed yet for this
    booking (e.g. guest just said room/guests but no dates). That causes contradictory
    responses like "which dates would you like?" followed by "Total payable: INR 13400".
    """
    if not reservation:
        return False
    p = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    if not _pricing_snapshot_usable(p):
        return False
    # Guard 1: Block footer when dates are not yet confirmed — pricing is stale/irrelevant.
    if not _reservation_has_confirmed_dates(reservation):
        return False
    # Guard 2: Block footer when BookingState is in an early "collecting info" phase.
    # Handles "start fresh / new chat" where the bot reset BookingState→new but
    # old CheckIn/CheckOut dates still linger on the reservation document.
    _EARLY_STATES = {"new", "awaiting_dates", "awaiting_guests", "showing_rooms"}
    _current_state = str(reservation.get("BookingState") or "").strip().lower()
    if _current_state in _EARLY_STATES:
        return False
    if not _should_attach_pricing_footer(intent, message_text, extracted_data):
        return False
    fp = _booking_pricing_fingerprint(reservation)
    if not fp:
        return False
    last = (conversation or {}).get("last_pricing_footer_fingerprint")
    if last != fp:
        return True
    if _guest_explicitly_asks_for_price_or_total(message_text):
        return True
    return False


def _should_attach_pricing_footer(intent: str, message_text: str, extracted_data: dict | None) -> bool:
    """
    Add pricing footer only during booking/payment turns.
    Avoid polluting unrelated turns (e.g., simple greetings, meta questions about DB/hotels).
    Do not rely on stale BookingState in extractedData alone — Gemini often echoes it every turn.
    """
    msg = (message_text or "").strip().lower()
    if _should_skip_pricing_overrides_for_user_message(message_text):
        return False
    i = (intent or "").strip().lower()
    if i.startswith("booking"):
        return True
    if _user_asks_payment_link_or_checkout(message_text):
        return True
    if any(k in msg for k in ("promo code", "coupon code", "offer code", "discount")):
        return True
    if isinstance(extracted_data, dict) and (
        extracted_data.get("PromoCode") or extracted_data.get("promoCode")
    ):
        return True
    if isinstance(extracted_data, dict) and extracted_data.get("BookingState") in (
        "awaiting_payment",
        "confirmed",
    ):
        bookingish = (
            _guest_explicitly_asks_for_price_or_total(message_text)
            or bool(
                re.search(
                    r"\b(book|booking|room|reservation|check-?in|check-?out|payment|pay|guests?|nights?)\b",
                    msg,
                )
            )
        )
        if bookingish:
            return True
    return False


def _append_dynamic_payment_link_on_request(
    ai_response: str,
    reservation: dict | None,
    message_text: str,
    conversation: dict | None = None,
    hotel_id: str | None = None,
) -> str:
    """
    If guest explicitly asks for a payment link and booking is awaiting_payment,
    append the live link directly in the same response (all channels).

    hotel_id: optional WhatsApp routing hotel id; falls back to fields on reservation.
    """
    _pl_hid = str(
        hotel_id
        or (reservation.get("HotelID") if reservation else "")
        or (reservation.get("hotel_id") if reservation else "")
        or (reservation.get("hotelId") if reservation else "")
        or ""
    ).strip()
    if _hotel_concierge_mode(_pl_hid):
        return ai_response
    if not reservation:
        return ai_response
    asks_link = _user_asks_payment_link_or_checkout(message_text)
    confirms_after_prompt = _guest_confirms_send_payment_link(message_text, conversation)
    if not asks_link and not confirms_after_prompt:
        return ai_response
    state = str(reservation.get("BookingState") or "").lower()
    if _reservation_payment_verified(reservation):
        return ai_response
    if state in (BookingState.CONFIRMED, BookingState.CANCELLED):
        return ai_response

    booking_id = str(reservation.get("BookingID") or "").strip()
    try:
        _ensure_booking_estimate_pricing_loaded(reservation)
    except Exception:
        pass
    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    total = pricing.get("total")
    if not _pricing_snapshot_usable(pricing) or not booking_id:
        return (
            (ai_response or "").rstrip()
            + "\n\nI cannot generate the payment link yet because pricing is incomplete in your booking record. "
              "Please confirm your dates and room once, and I will send the link immediately."
        ).strip()
    amt, total_amt, _advance_amt, currency, adv_pct, pay_full = _payment_link_amount_for_reservation(
        reservation, user_msg=message_text
    )
    if amt is None:
        return ai_response
    if amt <= 0:
        return ai_response

    pl = create_or_reuse_guest_payment_link(
        booking_id=booking_id,
        amount_inr=amt,
        hotel_id=_pl_hid or None,
    )
    pay_url = (pl or {}).get("payment_link")
    if not pay_url:
        return (
            (ai_response or "").rstrip()
            + "\n\nI could not fetch the live payment link right now due to a temporary delay. "
              "Please try again in a moment; your booking is still on hold."
        ).strip()

    base = _strip_payment_links((ai_response or "").rstrip())
    if str(pay_url) in base:
        return base
    if pay_full:
        amount_line = f"Payable now (full amount): {currency} {amt:,.2f}"
    else:
        amount_line = (
            f"Payable now (advance {adv_pct:.0f}%): {currency} {amt:,.2f} "
            f"(Total: {currency} {float(total_amt):,.2f})"
        )
    return f"{base}\n\n{amount_line}\nSecure payment link: {pay_url}"


def _guest_email_valid_for_payment(email: str | None) -> bool:
    s = (email or "").strip()
    return bool(s) and "@" in s and "." in s.split("@", 1)[-1]


def _append_escalation_team_handoff(ai_response: str) -> str:
    """
    Ensure escalations include clear staff follow-up when the model omits it.
    Skips if the reply already promises human contact.
    """
    base = (ai_response or "").rstrip()
    low = base.lower()
    if any(
        x in low
        for x in (
            "connect you",
            "connecting you",
            "team will",
            "contact you",
            "reach out",
            "reach you",
            "shortly to assist",
            "executive",
        )
    ):
        return base
    return f"{base}\n\nOur staff will get back to you shortly to help resolve this."


def _enforce_no_unverified_claims(
    ai_response: str,
    *,
    support_request_logged: bool = False,
) -> str:
    """
    Remove claims that require hard evidence (email sent / staff already notified).
    Keep replies truthful and channel-correct (payment links in WhatsApp).
    """
    text = str(ai_response or "").strip()
    if not text:
        return text

    low = text.lower()
    email_claim = (
        ("email" in low or "mail" in low)
        and any(k in low for k in ("sent", "shared", "check your", "inbox", "forwarded"))
    )
    if email_claim:
        text = re.sub(
            r"(?is)\b(?:i(?: have|'ve)?|we(?: have|'ve)?)?\s*(?:already\s+)?(?:sent|shared|forwarded)[^.!\n]*(?:email|mail)[^.!\n]*[.!]?",
            "",
            text,
        ).strip()
        if "payment link" in low or "razorpay" in low:
            text = (text + "\n\nI will share the secure payment link in this WhatsApp chat.").strip()

    if not support_request_logged:
        staff_claim = any(
            k in low
            for k in (
                "team has been notified",
                "staff has been notified",
                "forwarded to staff",
                "forwarded your request",
                "already escalated",
                "i have escalated",
            )
        )
        if staff_claim:
            text = re.sub(
                r"(?is)\b(?:our\s+)?(?:team|staff)\s+has\s+been\s+notified[^.!\n]*[.!]?",
                "",
                text,
            )
            text = re.sub(
                r"(?is)\b(?:i|we)\s+(?:have\s+)?(?:forwarded|escalated)[^.!\n]*[.!]?",
                "",
                text,
            )
            text = (text + "\n\nOur staff will get back to you shortly to help resolve this.").strip()

    # Keep fallback phrasing customer-safe (no raw "error/issue" wording).
    text = text.replace("temporary backend issue", "temporary delay")
    text = text.replace("an error occurred", "there was a delay")
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def _wa_safe_display_name(name: str, fallback: str = "our hotel") -> str:
    """Avoid * and _ in names so WhatsApp bold/italic stays readable."""
    s = (name or "").replace("*", "·").replace("_", " ").strip()
    return s if s else fallback


def _claim_payment_link_send_lock(reservation: dict | None, *, lock_owner: str) -> str | None:
    """Atomically claim payment-link send lock; returns lock id if claimed."""
    if not reservation or not reservation.get("_id"):
        return None
    if str(reservation.get("BookingState") or "").lower() != BookingState.AWAITING_PAYMENT:
        return None
    if _reservation_payment_verified(reservation):
        return None
    lock_id = str(uuid.uuid4())
    filt = {
        "_id": reservation["_id"],
        "$and": [
            {
                "$or": [
                    {"PaymentLinkWhatsAppSentAt": {"$exists": False}},
                    {"PaymentLinkWhatsAppSentAt": None},
                ]
            },
            {
                "$or": [
                    {"PaymentLinkSendLockId": {"$exists": False}},
                    {"PaymentLinkSendLockId": None},
                ]
            },
        ],
        "BookingState": BookingState.AWAITING_PAYMENT,
        "PaymentStatus": {"$ne": "paid"},
    }
    upd = {
        "$set": {
            "PaymentLinkSendLockId": lock_id,
            "PaymentLinkSendLockAt": now_ist(),
            "PaymentLinkSendLockBy": lock_owner,
        }
    }
    try:
        res = reservations_collection.update_one(filt, upd)
        if res.modified_count == 1:
            return lock_id
    except Exception as e:
        logger.warning("Payment link lock claim failed: %s", e)
    return None


def _release_payment_link_send_lock(reservation_id, lock_id: str) -> None:
    """Release payment-link lock when send did not complete."""
    if not reservation_id or not lock_id:
        return
    try:
        reservations_collection.update_one(
            {"_id": reservation_id, "PaymentLinkSendLockId": lock_id},
            {
                "$unset": {
                    "PaymentLinkSendLockId": "",
                    "PaymentLinkSendLockAt": "",
                    "PaymentLinkSendLockBy": "",
                }
            },
        )
    except Exception as e:
        logger.warning("Payment link lock release failed: %s", e)


def _maybe_send_whatsapp_payment_link(
    *,
    reservation: dict | None,
    hotel_id: str,
    hotel_doc: dict | None,
    from_number: str,
    to_number: str,
    is_meta_channel: bool,
    primary_bot_text: str | None = None,
) -> None:
    """
    After booking is awaiting_payment, create a Razorpay link via StayChat-Backend
    (POST /api/guests/createlink) and send a second WhatsApp with summary + Pay CTA.
    """
    pay_mode = (os.getenv("PAYMENT_LINK_SEND_MODE") or "separate").strip().lower()
    if pay_mode in ("inline", "combined", "single", "one"):
        return
    if primary_bot_text and os.getenv(
        "SKIP_DUPLICATE_PAYMENT_WHATSAPP_WHEN_PRIMARY_HAS_LINK", "true"
    ).lower() in ("1", "true", "yes"):
        low = str(primary_bot_text).lower()
        if "rzp.io" in low or "razorpay" in low:
            logger.info("Skipping separate payment WhatsApp — primary reply already includes payment URL")
            return
    if not reservation or not reservation.get("_id"):
        return
    if str(reservation.get("BookingState") or "").lower() != BookingState.AWAITING_PAYMENT:
        return
    if reservation.get("PaymentLinkWhatsAppSentAt"):
        return

    require_email = os.getenv("PAYMENT_LINK_REQUIRE_GUEST_EMAIL", "true").lower() in (
        "1",
        "true",
        "yes",
    )
    guest_email = normalize_field(
        reservation, ["GuestEmail", "guest_email", "guestEmail", "email"]
    )
    guest_name = normalize_field(
        reservation, ["GuestName", "guestName", "guest_name", "CustomerName"]
    )
    if require_email and not _guest_email_valid_for_payment(guest_email):
        return

    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    total = pricing.get("total")
    booking_id = str(reservation.get("BookingID") or "").strip()
    if total is None or not booking_id:
        return

    amt, total_amt, _advance_amt, currency, adv_pct, _pay_full = _payment_link_amount_for_reservation(
        reservation, user_msg=None
    )
    if amt is None:
        return
    if amt <= 0:
        return

    lock_id = _claim_payment_link_send_lock(
        reservation, lock_owner="separate_payment_whatsapp"
    )
    if not lock_id:
        return

    hid_pay = str(
        hotel_id
        or reservation.get("HotelID")
        or reservation.get("hotel_id")
        or reservation.get("hotelId")
        or ""
    ).strip()
    pl = create_or_reuse_guest_payment_link(
        booking_id=booking_id,
        amount_inr=amt,
        hotel_id=hid_pay or None,
    )
    if not pl or not pl.get("payment_link"):
        logger.warning(
            "Payment WhatsApp skipped — no payment link "
            "(set STAYCHAT_BACKEND_URL; for Railway payment-collections also STAYCHAT_PAYMENT_ORDER_KEY + hotel id)"
        )
        _release_payment_link_send_lock(reservation.get("_id"), lock_id)
        return

    pay_url = str(pl["payment_link"]).strip()
    _hn = (
        normalize_field(
            hotel_doc,
            ["HotelName", "hotel_name", "hotelName", "hotelname", "name"],
        )
        if hotel_doc
        else "Hotel"
    )
    hotel_name = _wa_safe_display_name(_hn, "Hotel")
    currency = pricing.get("currency") or "INR"
    lines = [
        "💳 Payment summary",
        f"🏨 {hotel_name}",
        f"📋 Booking ID · {booking_id}",
        f"📅 Check-in · {reservation.get('CheckInDate', '—')}",
        f"📅 Check-out · {reservation.get('CheckOutDate', '—')}",
        f"🛏️ Room · {reservation.get('RoomType', '—')}",
        f"👥 Guests · {reservation.get('Guests', '—')}",
        f"💰 Total booking amount · {currency} {float(total_amt):,.2f}",
        f"💳 Payable now (advance {adv_pct:.0f}%) · {currency} {amt:,.2f}",
    ]
    if guest_name:
        lines.append(f"👤 {guest_name}")
    if guest_email:
        lines.append(f"📧 {guest_email}")
    lines.append("👉 Tap the button below to pay securely.")

    ok = send_whatsapp_payment_request(
        to_number=from_number,
        sender_id=to_number,
        hotel_id=str(hotel_id),
        hotel_doc=hotel_doc,
        body_lines=lines,
        payment_url=pay_url,
        button_label="Pay securely",
    )
    if ok:
        try:
            reservations_collection.update_one(
                {"_id": reservation["_id"], "PaymentLinkSendLockId": lock_id},
                {
                    "$set": {
                        "PaymentLinkWhatsAppSentAt": now_ist(),
                        "LastPaymentLinkUrl": pay_url,
                    },
                    "$unset": {
                        "PaymentLinkSendLockId": "",
                        "PaymentLinkSendLockAt": "",
                        "PaymentLinkSendLockBy": "",
                    },
                },
            )
        except Exception as ex:
            logger.warning(f"Could not persist PaymentLinkWhatsAppSentAt: {ex}")
        logger.info("💳 Payment link sent on WhatsApp for booking %s", booking_id)
    else:
        _release_payment_link_send_lock(reservation.get("_id"), lock_id)


def _merge_payment_link_into_main_reply(
    ai_response: str,
    reservation: dict | None,
    hotel_doc: dict | None,
    hotel_id: str,
    from_number: str,
    is_meta_channel: bool,
) -> tuple[str, bool]:
    """
    When PAYMENT_LINK_SEND_MODE=inline, append Razorpay summary + URL to the main reply
    instead of sending a second WhatsApp (reduces conflicting double bubbles).
    Returns (text, merged_flag).
    """
    mode = (os.getenv("PAYMENT_LINK_SEND_MODE") or "separate").strip().lower()
    if mode not in ("inline", "combined", "single", "one"):
        return ai_response, False
    if not reservation or not reservation.get("_id"):
        return ai_response, False
    if str(reservation.get("BookingState") or "").lower() != BookingState.AWAITING_PAYMENT:
        return ai_response, False
    if reservation.get("PaymentLinkWhatsAppSentAt"):
        return ai_response, False

    require_email = os.getenv("PAYMENT_LINK_REQUIRE_GUEST_EMAIL", "true").lower() in (
        "1",
        "true",
        "yes",
    )
    guest_email = normalize_field(
        reservation, ["GuestEmail", "guest_email", "guestEmail", "email"]
    )
    guest_name = normalize_field(
        reservation, ["GuestName", "guestName", "guest_name", "CustomerName"]
    )
    if require_email and not _guest_email_valid_for_payment(guest_email):
        return ai_response, False

    pricing = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    total = pricing.get("total")
    booking_id = str(reservation.get("BookingID") or "").strip()
    if total is None or not booking_id:
        return ai_response, False
    amt, total_amt, _advance_amt, currency, adv_pct, _pay_full = _payment_link_amount_for_reservation(
        reservation, user_msg=None
    )
    if amt is None:
        return ai_response, False
    if amt <= 0:
        return ai_response, False

    lock_id = _claim_payment_link_send_lock(reservation, lock_owner="inline_payment_merge")
    if not lock_id:
        return ai_response, False

    hid_pay = str(
        hotel_id
        or (reservation.get("HotelID") if reservation else "")
        or (reservation.get("hotel_id") if reservation else "")
        or (reservation.get("hotelId") if reservation else "")
        or ""
    ).strip()
    pl = create_or_reuse_guest_payment_link(
        booking_id=booking_id,
        amount_inr=amt,
        hotel_id=hid_pay or None,
    )
    pay_url = (pl or {}).get("payment_link")
    if not pay_url:
        _release_payment_link_send_lock(reservation.get("_id"), lock_id)
        return ai_response, False
    pay_url = str(pay_url).strip()
    base = (ai_response or "").rstrip()
    if pay_url in base:
        _release_payment_link_send_lock(reservation.get("_id"), lock_id)
        return base, False

    hotel_name = (
        normalize_field(
            hotel_doc,
            ["HotelName", "hotel_name", "hotelName", "hotelname", "name"],
        )
        if hotel_doc
        else "Hotel"
    )
    currency = pricing.get("currency") or "INR"
    hotel_name = _wa_safe_display_name(hotel_name, "Hotel")
    lines = [
        "━━━━━━━━━━━━━━━━━━",
        "💳 *Payment summary*",
        f"🏨 {hotel_name}",
        f"📋 Booking ID · *{booking_id}*",
        f"📅 Check-in · {reservation.get('CheckInDate', '—')}",
        f"📅 Check-out · {reservation.get('CheckOutDate', '—')}",
        f"🛏️ Room · {reservation.get('RoomType', '—')}",
        f"👥 Guests · {reservation.get('Guests', '—')}",
        f"💰 *Total booking amount · {currency} {float(total_amt):,.2f}*",
        f"💳 *Payable now (advance {adv_pct:.0f}%) · {currency} {amt:,.2f}*",
    ]
    if guest_name:
        lines.append(f"👤 {guest_name}")
    if guest_email:
        lines.append(f"📧 {guest_email}")
    block = (
        "\n".join(lines)
        + f"\n\n👉 Tap to pay securely:\n{pay_url}\n\n"
        "_If you already paid, ignore this link — we'll confirm shortly._"
    )
    merged = f"{base}\n\n{block}".strip()
    if len(merged) > 3800:
        _release_payment_link_send_lock(reservation.get("_id"), lock_id)
        return ai_response, False
    try:
        reservation["_payment_link_lock_id"] = lock_id
        reservation["_payment_link_url"] = pay_url
    except Exception:
        pass
    return merged, True


def _render_template_message(
    raw_message: str, hotel_name: str, reservation: dict | None = None
) -> str:
    """Render template edge cases: escaped newlines + hotel + booking placeholders."""
    msg = str(raw_message or "")
    msg = msg.replace("\\n", "\n")
    hn = str(hotel_name or "our hotel")
    msg = msg.replace("{hotel_name}", hn)
    msg = msg.replace("{{hotel_name}}", hn)
    amt = _amount_from_reservation(reservation)
    pay = _payment_status_from_reservation(reservation)
    for a in ("{{amount}}", "{amount}"):
        msg = msg.replace(a, amt or "TBD")
    for p in ("{{payment_status}}", "{payment_status}"):
        msg = msg.replace(p, pay)
    return msg.strip()


def _pick_best_db_template(*, user_msg: str, intent: str, hotel_name: str, reservation: dict | None = None):
    """
    Select a suitable entry from Templates collection.
    Priority:
      1) shortcut exact/contains
      2) category intent fit
      3) journey stage fit
    """
    docs = list(templates_collection.find({}))
    if not docs:
        return None

    msg_l = (user_msg or "").lower()
    intent_l = (intent or "").lower()

    # Informational Q&A (room types, policies, amenities) should use Gemini/RAG, not generic
    # funnel "Utility" templates that push booking steps.
    if intent_l == "booking.info" or intent_l.startswith("info."):
        return None

    # Confirmation / cancellation — never replace model output with generic DB "Utility" rows
    # (e.g. wrong OTA/hotel names like booking.com / SANIDHYAM).
    if intent_l in ("booking.confirm", "booking.cancel", "booking.revertcancellation"):
        return None

    # After a booking exists, price / total / payment questions need real numbers from Gemini + reservation.
    _price_markers = (
        "what's the price",
        "what is the price",
        "whats the price",
        "price of my",
        "price for",
        "how much",
        "total amount",
        "total for",
        "cost of",
        "my booking price",
        "payment status",
        "how much is",
        "what did i pay",
    )
    if any(m in msg_l for m in _price_markers):
        return None

    # Same when phrasing is clearly FAQ even if the model labeled intent as General.
    _faq_markers = (
        "what are the room",
        "what room types",
        "list the room",
        "types of room",
        "which room types",
        "room types available",
        "what rooms do",
        "describe your rooms",
    )
    if any(m in msg_l for m in _faq_markers):
        return None

    stage_candidates = _infer_journey_stages(user_msg=user_msg, intent=intent, reservation=reservation)
    stage_candidates_l = [s.lower() for s in stage_candidates]

    # Category hints mapped by intent / message context.
    category_hints = set()
    if intent_l == "greeting":
        category_hints.update(["greeting", "greetings"])
    if "upsell" in intent_l or any(k in msg_l for k in ("pickup", "airport", "pool", "spa", "upgrade", "add-on", "addon")):
        category_hints.update(["upsell", "upselling", "marketing"])
    # Booking.* funnel Utility templates — not for pure info / confirm / cancel (handled above).
    _booking_skip_utility = frozenset(
        {
            "booking.info",
            "booking.confirm",
            "booking.cancel",
            "booking.revertcancellation",
        }
    )
    if intent_l.startswith("info."):
        category_hints.update(["utility"])
    if intent_l.startswith("booking.") and intent_l not in _booking_skip_utility:
        category_hints.update(["utility"])

    best = None
    best_score = -1

    for d in docs:
        shortcut = str(d.get("shortcut") or "").strip().lower()
        category = str(d.get("category") or "").strip().lower()
        journey_stages = d.get("journey_stages") or []
        if not isinstance(journey_stages, list):
            journey_stages = []
        journey_stages_l = [str(s).strip().lower() for s in journey_stages]
        message = d.get("message")
        if not message:
            continue

        # Do not auto-pick OTA / third-party promo templates unless the guest typed that OTA.
        ota_shortcuts = frozenset(
            {"bookingcom", "booking_com", "makemytrip", "agoda", "ota", "ota_booking"}
        )
        if shortcut in ota_shortcuts:
            if "booking.com" not in msg_l and "makemytrip" not in msg_l and "agoda" not in msg_l:
                if shortcut not in msg_l and f"#{shortcut}" not in msg_l:
                    continue

        score = 0

        # Strong: direct shortcut usage from user text.
        if shortcut and msg_l == shortcut:
            score += 120
        elif shortcut and f"#{shortcut}" in msg_l:
            score += 100
        elif shortcut and shortcut in msg_l:
            score += 40

        # Medium: category fit.
        if category and category in category_hints:
            score += 30

        # Medium/strong: prefer closest stage match, but keep it flexible.
        if journey_stages_l:
            for rank, cand in enumerate(stage_candidates_l):
                if cand in journey_stages_l:
                    score += max(30 - (rank * 6), 12)
                    break
            else:
                score += 4
        else:
            score += 5

        # Light: semantic keyword cues for common categories.
        if category in ("greeting", "greetings") and any(k in msg_l for k in ("hi", "hello", "hey", "good morning", "good evening")):
            score += 20
        if category in ("upsell", "upselling", "marketing") and any(k in msg_l for k in ("service", "facility", "extra", "pickup", "pool", "offer")):
            score += 15

        if score > best_score:
            best_score = score
            best = d

    # Keep bar high so we don't force random template replies.
    if best and best_score >= 35:
        rendered = _render_template_message(
            best.get("message", ""), hotel_name, reservation=reservation
        )
        return {"doc": best, "message": rendered, "score": best_score}
    return None


def _is_refund_request(text: str) -> bool:
    t = (text or "").lower()
    return any(
        k in t
        for k in (
            "refund", "money back", "return my payment", "return payment",
            "cancel and refund", "full refund", "partial refund", "chargeback",
        )
    )


def _pricing_guardrail_response(message_text: str, hotel_id: str | None = None) -> str | None:
    """OTA / policy-time playbooks + arbitrary-discount refusal (see gemini_service.pricing_guardrail_response)."""
    try:
        return gemini_service.pricing_guardrail_response(message_text, hotel_id)
    except Exception as e:
        logger.warning(f"pricing_guardrail_response failed: {e}")
        return None


def _is_trivial_ack_message(text: str) -> bool:
    t = (text or "").strip().lower()
    if not t or len(t) <= 2:
        return True
    short_ok = {
        "ok",
        "okay",
        "k",
        "kk",
        "yes",
        "no",
        "thanks",
        "thank you",
        "thankyou",
        "thx",
        "👍",
    }
    return t in short_ok


def _try_staff_escalation_guardrails(
    message_text: str,
    reservation,
) -> dict | None:
    """
    Human handover before Gemini: emergencies, complaints, bespoke requests,
    high-value / group deals.
    Returns dict with EscalationCategory + escalation_guest_copy, or None.
    """
    t = (message_text or "").strip()
    tl = t.lower()
    # Never escalate pure photo/visual requests.
    if any(k in tl for k in ("photo", "photos", "picture", "pictures", "image", "images", "see room")):
        return None

    if detect_emergency_or_safety(t):
        return {
            "EscalationCategory": "emergency",
            "escalation_guest_copy": (
                "Your safety and wellbeing come first. If you are on-site, please reach the front desk right away; "
                "I'm flagging the duty manager for you."
            ),
        }

    if detect_complex_custom_arrangement(t):
        return {
            "EscalationCategory": "extra_service",
            "escalation_guest_copy": (
                "That kind of special arrangement is best coordinated directly with our front office. "
                "I'm connecting you with our team so they can plan it properly."
            ),
        }

    if detect_emotional_complaint_escalation(t):
        return {
            "EscalationCategory": "complaint",
            "escalation_guest_copy": (
                "I understand your concern. Let me connect you with my senior right away so we can sort this out."
            ),
        }

    try:
        threshold = float(os.getenv("HIGH_VALUE_BOOKING_ESCALATION_INR", "15000") or 15000)
    except (TypeError, ValueError):
        threshold = 15000.0

    pr = reservation or {}
    pricing = pr.get("Pricing") if isinstance(pr.get("Pricing"), dict) else {}
    total = None
    try:
        if pricing.get("total") is not None:
            total = float(pricing["total"])
    except (TypeError, ValueError):
        total = None
    # Edge case: confirmed / in-progress booking without persisted Pricing — compute from Room-Ratesplan.
    if total is None and pr:
        try:
            from utils.db_helpers import build_pricing_breakdown, normalize_room_count_from_booking

            cin = pr.get("CheckInDate") or pr.get("checkInDate")
            cout = pr.get("CheckOutDate") or pr.get("checkOutDate")
            hid = pr.get("HotelID") or pr.get("hotelId")
            rt = pr.get("RoomType")
            if cin and cout and hid:
                br = build_pricing_breakdown(
                    hotel_id=str(hid),
                    check_in_date=str(cin)[:10],
                    check_out_date=str(cout)[:10],
                    room_type=str(rt) if rt else None,
                    room_id=str(rt) if rt else None,
                    num_rooms=normalize_room_count_from_booking(pr),
                )
                if br and br.get("total") is not None:
                    total = float(br["total"])
        except Exception as ex:
            logger.debug("guardrail booking total from build_pricing_breakdown failed: %s", ex)

    price_or_booking_context = any(
        k in tl
        for k in (
            "rate",
            "price",
            "quote",
            "discount",
            "deal",
            "offer",
            "best",
            "cheap",
            "book",
            "reserve",
            "block",
            "package",
            "payment",
            "invoice",
            "negotiat",
        )
    )
    commercial_intent = any(
        k in tl
        for k in (
            "rate",
            "price",
            "quote",
            "discount",
            "deal",
            "offer",
            "payment",
            "invoice",
            "negotiat",
            "book",
            "reserve",
            "block",
        )
    )

    rooms = parse_room_count_from_message(t)
    if total is not None and total >= threshold and not _is_trivial_ack_message(t) and commercial_intent:
        return {
            "EscalationCategory": "extra_service",
            "escalation_guest_copy": (
                "For a booking of this size, our manager will personally assist you with the best rates and arrangements. "
                "Connecting you with our team now."
            ),
        }

    group_ctx = detect_group_or_event_intent(t) and (
        price_or_booking_context
        or parse_room_count_from_message(t) is not None
        or "block" in tl
        or ("room" in tl and any(x in tl for x in ("group", "corporate", "event", "wedding")))
    )
    if group_ctx:
        return {
            "EscalationCategory": "extra_service",
            "escalation_guest_copy": (
                "For group and event bookings, our manager can offer the best package and confirm room blocks. "
                "I'm connecting you with them now."
            ),
        }

    if rooms is not None and rooms >= 5 and commercial_intent:
        return {
            "EscalationCategory": "extra_service",
            "escalation_guest_copy": (
                "For multi-room stays like this, our manager can share the best group rate and hold rooms for you. "
                "Connecting you now."
            ),
        }

    return None


def _save_user_message_only(conversation, message_text, message_type):
     """Save incoming user message to DB without sending any reply."""
     user_message = {
         "role":         "user",
         "text":         message_text,
         "timestamp":    now_ist(),
         "message_type": message_type,
         "seen":         False,
         "translated":   False,
         "message_id":   str(uuid.uuid4())
     }
     conversations_collection.update_one(
         {"_id": conversation["_id"]},
         {
             "$push": {"Messages": user_message},
             "$set":  {"LastActive": now_ist()}
         }
     )


def _compute_pricing_snapshot(booking_doc: dict) -> dict | None:
    """
    Compute booking final pricing from room rates + hotel tax settings.
    Returns normalized Pricing dict or None when data is insufficient.
    """
    if not booking_doc:
        return None

    check_in = booking_doc.get("CheckInDate")
    check_out = booking_doc.get("CheckOutDate")
    room_type = booking_doc.get("RoomType")
    raw_hid = booking_doc.get("HotelID")
    rate_plan_id = (
        booking_doc.get("RatePlanID")
        or booking_doc.get("ratePlanId")
        or booking_doc.get("RatePlan")
        or booking_doc.get("ratePlan")
    )
    promo_code = (
        booking_doc.get("PromoCode")
        or booking_doc.get("promoCode")
        or booking_doc.get("CouponCode")
        or booking_doc.get("couponCode")
    )
    if not (check_in and check_out and raw_hid):
        return None

    from utils.db_helpers import build_pricing_breakdown, normalize_room_count_from_booking

    pricing = build_pricing_breakdown(
        hotel_id=str(raw_hid),
        check_in_date=str(check_in),
        check_out_date=str(check_out),
        room_type=str(room_type) if room_type else None,
        room_id=str(room_type) if room_type else None,
        rate_plan_id=str(rate_plan_id) if rate_plan_id else None,
        promo_code=str(promo_code) if promo_code else None,
        num_rooms=normalize_room_count_from_booking(booking_doc),
    )
    if not pricing:
        return None

    return {
        "currency": pricing["currency"],
        "pricePerNight": pricing["pricePerNight"],
        "numberOfNights": pricing["numberOfNights"],
        "numRooms": pricing.get("numRooms"),
        "rackSubtotal": pricing.get("rackSubtotal"),
        "subtotalAfterSeasons": pricing.get("subtotalAfterSeasons"),
        "subtotal": pricing["subtotal"],
        "discount": pricing["discount"],
        "taxPercentage": pricing["taxPercentage"],
        "taxAmount": pricing["taxAmount"],
        "total": pricing["total"],
        "roomTypeResolved": pricing.get("roomTypeResolved"),
        "roomNameResolved": pricing.get("roomNameResolved"),
        "ratePlanResolved": pricing.get("ratePlanResolved"),
        "appliedPromotion": pricing.get("appliedPromotion"),
    }


def _ensure_booking_estimate_pricing_loaded(reservation: dict) -> None:
    """
    If Pricing on the reservation is missing or not guest-safe (zeros / no nights),
    recompute from Room-Ratesplan and persist so estimate cards never show placeholders.
    """
    if not reservation or not reservation.get("_id"):
        return
    cur = reservation.get("Pricing") if isinstance(reservation.get("Pricing"), dict) else {}
    if _pricing_snapshot_usable(cur):
        return
    snap = _compute_pricing_snapshot(reservation)
    if not (snap and _pricing_snapshot_usable(snap)):
        return
    try:
        reservations_collection.update_one({"_id": reservation["_id"]}, {"$set": {"Pricing": snap}})
        reservation["Pricing"] = snap
    except Exception:
        pass


def update_reservation_data(res_id, data, is_meta=True):
    """Update reservation with extracted data"""
    updates = {k: v for k, v in data.items() if v is not None}

    if not updates:
        return

    # Payment-first: never persist "confirmed" until money is recorded on the booking.
    if updates.get("BookingState") == BookingState.CONFIRMED:
        existing = reservations_collection.find_one({"_id": res_id}) or {}
        merged = {**existing, **updates}
        if not _reservation_payment_verified(merged):
            updates["BookingState"] = BookingState.AWAITING_PAYMENT
            updates.setdefault("PaymentStatus", "pending")
            logger.info(
                "⏳ Payment not verified — BookingState coerced to awaiting_payment (not confirmed in DB)"
            )

    # Only auto-progress if Gemini didn't explicitly set a state
    if not updates.get("BookingState"):
        if "CheckInDate" in updates:
            updates["BookingState"] = BookingState.AWAITING_GUESTS
        if "Guests" in updates:
            updates["BookingState"] = BookingState.SHOWING_ROOMS
        if "RoomType" in updates:
            updates["BookingState"] = BookingState.AWAITING_CONFIRMATION

    reservations_collection.update_one({"_id": res_id}, {"$set": updates})
    logger.info(f"✓ Reservation updated: {updates}")

    # Auto WhatsApp Template + SMS trigger on confirmed/cancelled
    new_state = updates.get("BookingState")
    if new_state in [BookingState.CONFIRMED, BookingState.CANCELLED]:
        try:
            # When a booking is confirmed, store computed pricing snapshot on the Booking document.
            if new_state == BookingState.CONFIRMED:
                try:
                    booking_doc = reservations_collection.find_one({"_id": res_id})
                    pricing = _compute_pricing_snapshot(booking_doc) if booking_doc else None
                    if pricing:
                        reservations_collection.update_one(
                            {"_id": res_id},
                            {"$set": {"Pricing": pricing}},
                        )
                except Exception as price_err:
                    logger.warning(f"Pricing snapshot failed for booking {res_id}: {price_err}")

            from tools.whatsapp_templates import (
                send_booking_confirmed_template,
                send_booking_cancelled_template
            )
            from tools.sms_tools import send_booking_sms

            booking = reservations_collection.find_one({"_id": res_id})
            if booking:
                # Ensure Pricing.total exists for templates (avoid "—" when snapshot failed earlier).
                if booking.get("BookingState") == BookingState.CONFIRMED:
                    _p = booking.get("Pricing") if isinstance(booking.get("Pricing"), dict) else {}
                    if not _pricing_snapshot_usable(_p):
                        _snap = _compute_pricing_snapshot(booking)
                        if _snap and _pricing_snapshot_usable(_snap):
                            reservations_collection.update_one(
                                {"_id": res_id},
                                {"$set": {"Pricing": _snap}},
                            )
                            booking = reservations_collection.find_one({"_id": res_id}) or booking
                # ── Robust hotel lookup (int + string, all field variants) ──
                raw_hid = (
                    booking.get("HotelID")
                    or booking.get("hotelId")
                    or booking.get("hotel_id")
                    or booking.get("HotelId")
                    or 0
                )
                hotel_doc = find_by_hotel_id(hotels, str(raw_hid)) if raw_hid not in (None, "", 0) else None
                logger.info(f"🏨 Notification hotel lookup: HotelID={raw_hid} → found={bool(hotel_doc)}")

                # All field name variants across both hotels
                hotel_name = normalize_field(
                    hotel_doc,
                    ["HotelName", "hotelName", "hotel_name", "hotelname", "name"]
                ) if hotel_doc else "the hotel"
                logger.info(f"🏨 Hotel name resolved: '{hotel_name}'")

                customer_phone = booking.get("CustomerPhone", "")
                guest_name = normalize_field(
                    booking, ["GuestName", "guestName", "guest_name", "CustomerName"]
                ) or "Guest"

                logger.info(f"📬 Sending notifications → phone={customer_phone}, state={new_state}, hotel={hotel_name}")

                if not customer_phone:
                    logger.error("❌ No CustomerPhone on booking — cannot send notification")
                else:
                    # ── 1. WhatsApp Template ──────────────────────────────
                    template_sent = False
                    if not is_meta:
                        logger.info("📵 Twilio channel — skipping WhatsApp template")
                    elif whatsapp_templates_paused():
                        logger.info("⏸️ WHATSAPP_TEMPLATES_PAUSED — skipping booking state WhatsApp template")
                    else:
                      try:
                        if new_state == BookingState.CONFIRMED:
                            # send_booking_confirmed_template tries 'booking_confirmation' (6 vars)
                            # then falls back to 'booking_confirmed' (4 vars) automatically
                            _hid = str(booking.get("HotelID") or raw_hid or "")
                            pricing = booking.get("Pricing") if isinstance(booking.get("Pricing"), dict) else {}
                            total_price = pricing.get("total")
                            currency = pricing.get("currency") or "INR"
                            _pay_st = (
                                booking.get("PaymentStatus")
                                or booking.get("payment_status")
                                or "pending"
                            )
                            template_sent = send_booking_confirmed_template(
                                to_number  = customer_phone,
                                guest_name = guest_name,
                                check_in   = str(booking.get("CheckInDate", "")),
                                check_out  = str(booking.get("CheckOutDate", "")),
                                room_type  = str(booking.get("RoomType", "Standard")),
                                hotel_name = hotel_name,
                                guests     = str(booking.get("Guests", "1")),
                                hotel_id   = _hid,
                                total_price= total_price,
                                currency   = str(currency),
                                payment_status=str(_pay_st),
                            )
                        elif new_state == BookingState.CANCELLED:
                            template_sent = send_booking_cancelled_template(
                                to_number  = customer_phone,
                                guest_name = guest_name,
                                hotel_name = hotel_name
                            )

                        if template_sent:
                            logger.info(f"✅ WhatsApp template sent for state: {new_state}")
                        else:
                            logger.warning(f"⚠️ WhatsApp template failed for state: {new_state}")
                      except Exception as tmpl_err:
                        logger.error(f"❌ Template send exception: {tmpl_err}")

                    # ── 2. SMS — always send alongside template ───────────
                    try:
                        sms_sent = send_booking_sms(
                            to_number    = customer_phone,
                            hotel_name   = hotel_name,
                            booking_state= new_state,
                            check_in     = str(booking.get("CheckInDate", "")),
                            check_out    = str(booking.get("CheckOutDate", "")),
                            room_type    = booking.get("RoomType")
                        )
                        if sms_sent:
                            logger.info(f"✅ SMS sent for state: {new_state}")
                        else:
                            logger.warning(f"⚠️ SMS returned None/False for state: {new_state}")
                    except Exception as sms_err:
                        logger.error(f"❌ SMS send exception: {sms_err}")

                    # ── 3. EMAIL ──────────────────────────────────────────
                    guest_email = booking.get("GuestEmail") or booking.get("guest_email")
                    hotel_email = (hotel_doc.get("ContactEmail") or hotel_doc.get("email")) if hotel_doc else None

                    if guest_email:
                        try:
                            check_in_val  = str(booking.get("CheckInDate",  ""))
                            check_out_val = str(booking.get("CheckOutDate", ""))
                            room_type_val = str(booking.get("RoomType", "Standard Room"))
                            guests_val    = str(booking.get("Guests", "1"))

                            if new_state == BookingState.CONFIRMED:
                                email_sent = send_booking_confirmed_email(
                                    to_email   = guest_email,
                                    guest_name = guest_name,
                                    hotel_name = hotel_name,
                                    check_in   = check_in_val,
                                    check_out  = check_out_val,
                                    room_type  = room_type_val,
                                    guests     = guests_val,
                                )
                            elif new_state == BookingState.CANCELLED:
                                email_sent = send_booking_cancelled_email(
                                    to_email   = guest_email,
                                    guest_name = guest_name,
                                    hotel_name = hotel_name,
                                    check_in   = check_in_val,
                                    check_out  = check_out_val,
                                )
                            else:
                                email_sent = False

                            if email_sent:
                                logger.info(f"✅ Email sent to guest: {guest_email}")
                            else:
                                logger.warning(f"⚠️ Email send failed for: {guest_email}")

                        except Exception as email_err:
                            logger.error(f"❌ Email send exception: {email_err}")
                    else:
                        logger.info("ℹ️ No guest email on booking — skipping email notification")

                    # ── 4. STAFF ALERT EMAIL ──────────────────────────────
                    if hotel_email:
                        try:
                            send_staff_alert_email(
                                to_email   = hotel_email,
                                alert_type = "Booking Confirmed" if new_state == BookingState.CONFIRMED else "Booking Cancelled",
                                hotel_name = hotel_name,
                                guest_name = guest_name,
                                details    = {
                                    "Guest Phone" : customer_phone,
                                    "Guest Email" : guest_email or "Not provided",
                                    "Check-in"    : str(booking.get("CheckInDate",  "N/A")),
                                    "Check-out"   : str(booking.get("CheckOutDate", "N/A")),
                                    "Room"        : str(booking.get("RoomType", "N/A")),
                                    "Guests"      : str(booking.get("Guests", "N/A")),
                                    "Status"      : new_state.upper(),
                                }
                            )
                            logger.info(f"✅ Staff alert email sent to: {hotel_email}")
                        except Exception as staff_err:
                            logger.error(f"❌ Staff alert email failed: {staff_err}")

        except Exception as e:
            logger.error(f"Auto notification failed: {e}")
            import traceback
            traceback.print_exc()

# ============================================
# CORE MESSAGE PROCESSING (Gemini)
# ============================================

def _guest_requests_ai_enabled(user_msg: str) -> bool:
    """Guest explicitly asks to turn the assistant back on (chat had ai_enabled=False)."""
    t = (user_msg or "").strip().lower()
    if not t:
        return False
    compact = re.sub(r"\s+", " ", t)
    one_line = {
        "turn on pls",
        "turn on please",
        "on pls",
        "ai on",
        "ai on pls",
        "enable ai",
        "turn ai on",
        "bot on",
        "chatbot on",
    }
    if compact in one_line:
        return True
    phrases = (
        "turn on ai",
        "turn on the ai",
        "enable bot",
        "turn on bot",
        "turn on chatbot",
        "enable chatbot",
        "switch ai on",
        "resume ai",
        "activate ai",
        "start the bot",
        "start ai again",
    )
    if any(p in compact for p in phrases):
        return True
    if "turn on" in compact and ("ai" in compact or "bot" in compact or "chat" in compact):
        return True
    return False


def _conversation_human_pause_active(conv: dict | None) -> bool:
    """
    Staff / ops can pause automation for a thread without turning off ai_enabled.
    Checked after the guest message is persisted so nothing is lost.
    """
    if not conv or not isinstance(conv, dict):
        return False
    for key in ("human_takeover", "bot_paused", "HumanTakeover", "BotPaused", "manual_takeover"):
        v = conv.get(key)
        if v is True:
            return True
        if isinstance(v, str) and v.strip().lower() in ("true", "1", "yes", "on"):
            return True
    return False


def _guest_brief_greeting_only(user_msg: str) -> bool:
    """Short standalone greetings with no other request (used to avoid stale long-thread context)."""
    t = (user_msg or "").strip().lower()
    if not t or len(t) > 36:
        return False
    compact = re.sub(r"\s+", " ", t)
    lone = {
        "hi",
        "hii",
        "hey",
        "hello",
        "helloo",
        "hlo",
        "hlw",
        "namaste",
        "namaskar",
        "good morning",
        "good afternoon",
        "good evening",
        "gm",
        "ga",
        "ge",
        "yo",
        "sup",
    }
    if compact in lone:
        return True
    for prefix in ("hi ", "hey ", "hello ", "namaste "):
        if compact.startswith(prefix) and len(compact) <= 22:
            return True
    return False


def _reservation_with_ai_snapshot(reservation: dict | None, conv: dict | None) -> dict | None:
    """
    Merge last persisted booking snapshot into the open reservation so Gemini sees fields
    the model extracted on prior turns even if the live doc was missing those keys briefly.
    """
    if not reservation or not conv:
        return reservation
    snap = conv.get("aiLastBookingSnapshot") or {}
    if not isinstance(snap, dict) or not snap:
        return reservation
    out = dict(reservation)
    for k, v in snap.items():
        if k in ("_id",):
            continue
        if v in (None, "", []):
            continue
        cur = out.get(k)
        if cur in (None, "", []):
            out[k] = v
    return out


def _sync_ai_last_booking_snapshot(conv: dict | None, reservation: dict | None) -> None:
    """Denormalize key booking columns onto the conversation for the next AI turn."""
    if not conv or not conv.get("_id") or not reservation or not reservation.get("_id"):
        return
    keys = [
        "CheckInDate",
        "CheckOutDate",
        "Guests",
        "RoomType",
        "NumRooms",
        "RatePlanID",
        "ratePlanId",
        "PromoCode",
        "promoCode",
        "BookingState",
        "GuestEmail",
        "GuestName",
        "IDType",
        "IDNumber",
        "Adults",
        "Children",
        "SpecialRequests",
    ]
    snap = {k: reservation.get(k) for k in keys if reservation.get(k) not in (None, "", [])}
    if not snap:
        return
    try:
        conversations_collection.update_one(
            {"_id": conv["_id"]},
            {"$set": {"aiLastBookingSnapshot": snap}},
        )
    except Exception as ex:
        logger.warning("aiLastBookingSnapshot sync failed: %s", ex)


def _guest_requests_new_chat(user_msg: str) -> bool:
    """Guest explicitly asks to start over with a fresh chat context."""
    t = (user_msg or "").strip().lower()
    if not t:
        return False
    compact = re.sub(r"\s+", " ", t)
    exact = {
        "new chat",
        "start new chat",
        "start a new chat",
        "start fresh",
        "fresh start",
        "start over",
        "restart chat",
        "reset chat",
        "new conversation",
        "start new conversation",
        "clear chat",
    }
    if compact in exact:
        return True
    phrases = (
        "start a fresh chat",
        "let's start fresh",
        "lets start fresh",
        "can we start over",
        "start from beginning",
        "start from the beginning",
        "restart this chat",
        "reset this chat",
    )
    return any(p in compact for p in phrases)


def _is_informational_hotel_query(msg: str) -> bool:
    """
    Returns True when the message is clearly a factual/informational question
    about the hotel (rooms, amenities, rates, location, services, etc.).
    These messages should NEVER trigger a chat context reset.
    """
    t = (msg or "").strip().lower()
    t = re.sub(r"\s+", " ", t)
    if not t:
        return False
    # Direct question words about hotel features
    info_needles = (
        "room type", "room types", "types of room", "room categor",
        "room option", "room available",
        "tell me about", "tell me the", "what are the room",
        "do you have wifi", "is there wifi", "wifi", "wi-fi",
        "airport pickup", "airport transfer", "airport shuttle",
        "do you provide", "do you offer", "is there a",
        "swimming pool", "restaurant", "gym", "spa", "parking",
        "what amenities", "amenities",
        "location", "address", "where is", "how far", "directions",
        "contact", "phone number", "email",
        "check-in time", "check-out time", "check in time", "check out time",
        "rate", "rates", "price", "pricing", "tariff", "how much",
        "availability", "available rooms", "is it available",
        "pet friendly", "pets allowed",
        "breakfast", "meals", "food",
        "cancellation policy", "refund policy",
    )
    if any(n in t for n in info_needles):
        return True
    # Short factual question pattern: "do you have X", "is there X", "what is X"
    if re.search(r"\b(do you|does the hotel|is there|what is|what are|can i|tell me)\b", t):
        return True
    return False


def _classify_chat_context_action_ai(
    *,
    user_msg: str,
    recent_history: list | None = None,
) -> str:
    """
    AI-first classifier for chat-context actions.
    Returns one of: start_fresh | continue | new_booking | unclear

    IMPORTANT: Informational hotel questions (room types, amenities, location,
    rates, etc.) must NEVER return start_fresh. They return 'unclear' so the
    main AI pipeline handles them normally.
    """
    txt = (user_msg or "").strip()
    if not txt:
        return "unclear"
    # Fast-path: explicit reset phrases → start_fresh immediately (no AI call needed)
    if _guest_requests_new_chat(txt):
        return "start_fresh"
    # Fast-path: factual hotel question → never reset, pass straight to main AI
    if _is_informational_hotel_query(txt):
        return "unclear"
    hist_lines = []
    for m in (recent_history or [])[-6:]:
        role = "Guest" if str(m.get("role") or "").lower() == "user" else "Bot"
        body = str(m.get("text") or m.get("message") or "").strip()
        if body:
            hist_lines.append(f"{role}: {body}")
    hist_blob = "\n".join(hist_lines) if hist_lines else "(none)"
    try:
        if not gemini_service.enabled or not gemini_service.client:
            return "unclear"
        prompt = f"""Classify the guest's latest message for chat-context handling.

Recent chat:
{hist_blob}

Latest guest message:
\"\"\"{txt}\"\"\"

RULES (read carefully):
- Factual hotel questions (room types, rates, amenities, location, wifi, airport pickup, etc.) → ALWAYS return "unclear"
- Only return "start_fresh" when the guest explicitly and unambiguously asks to reset/restart/start over the chat
- "new_booking" = guest wants a completely new booking while remembering their name/details
- "continue" = guest clearly wants to resume the previous conversation thread
- "unclear" = anything else, including all hotel info questions

Pick exactly one action:
- start_fresh
- continue
- new_booking
- unclear

Return JSON only:
{{"action":"start_fresh|continue|new_booking|unclear"}}"""
        resp = gemini_service._generate_content_timed(
            model=gemini_service.current_model or "gemini-2.5-flash",
            contents=prompt,
            timeout_sec=8.0,
        )
        raw = (resp.text or "").replace("```json", "").replace("```", "").strip()
        data = json.loads(raw)
        action = str((data or {}).get("action") or "").strip().lower()
        if action in {"start_fresh", "continue", "new_booking", "unclear"}:
            return action
    except Exception:
        pass
    return "unclear"


def _conversation_idle_over_hours(conv: dict | None, *, hours: int) -> bool:
    if not conv:
        return False
    ts = conv.get("LastActive")
    if not ts:
        return False
    now = now_ist()
    try:
        if getattr(ts, "tzinfo", None) is not None:
            ts = ts.replace(tzinfo=None)
        return (now - ts) >= timedelta(hours=max(1, int(hours)))
    except Exception:
        return False


def _collect_persistent_guest_identity(
    *,
    conversation: dict | None,
    reservation: dict | None,
    hotel_id: str | None,
    phone: str | None,
) -> dict:
    out: dict = {}
    if isinstance(conversation, dict):
        pg = conversation.get("persistentGuestIdentity")
        if isinstance(pg, dict):
            out.update({k: v for k, v in pg.items() if v not in (None, "", [])})
        snap = conversation.get("aiLastBookingSnapshot")
        if isinstance(snap, dict):
            for k in ("GuestName", "GuestEmail"):
                v = snap.get(k)
                if v not in (None, "", []):
                    out[k] = v
    if isinstance(reservation, dict):
        for k in ("GuestName", "GuestEmail"):
            v = reservation.get(k)
            if v not in (None, "", []):
                out[k] = v
    try:
        hid = str(hotel_id or "").strip()
        ph = str(phone or "").strip()
        if hid and ph:
            prof = profile_metadata_collection.find_one(
                {"hotelId": hid, "$or": [{"conversationId": ph}, {"phone": ph}]},
                {"guestName": 1, "guestEmail": 1},
            ) or {}
            if prof.get("guestName"):
                out["GuestName"] = str(prof.get("guestName")).strip()
            if prof.get("guestEmail"):
                out["GuestEmail"] = str(prof.get("guestEmail")).strip()
    except Exception:
        pass
    return out


def _sync_persistent_guest_identity(
    *,
    conversation: dict | None,
    extracted_data: dict | None,
    reservation: dict | None,
    hotel_id: str | None,
    phone: str | None,
) -> None:
    if not conversation or not conversation.get("_id"):
        return
    ident = _collect_persistent_guest_identity(
        conversation=conversation,
        reservation=reservation,
        hotel_id=hotel_id,
        phone=phone,
    )
    if isinstance(extracted_data, dict):
        if extracted_data.get("GuestName"):
            ident["GuestName"] = str(extracted_data.get("GuestName")).strip()
        if extracted_data.get("GuestEmail"):
            ident["GuestEmail"] = str(extracted_data.get("GuestEmail")).strip()
    if not ident:
        return
    try:
        conversations_collection.update_one(
            {"_id": conversation["_id"]},
            {"$set": {"persistentGuestIdentity": ident}},
        )
    except Exception as ex:
        logger.debug("persistentGuestIdentity sync skipped: %s", ex)

def _user_asks_payment_link_or_checkout(user_msg: str) -> bool:
    low = (user_msg or "").lower()
    return any(
        k in low
        for k in (
            "payment link",
            "pay link",
            "razorpay",
            "send me the link",
            "send the link",
            "share the link",
            "send me payment",
            "send payment",
            "pay now",
            "payment url",
            "checkout link",
            "complete payment",
            "book my rooms and send",
            "send the payment",
            # Guest asks for the link in-chat (WhatsApp) instead of email
            "send me here",
            "send it here",
            "send link here",
            "payment here",
            "pay here",
            "link here",
        )
    )


def _guest_explicitly_requests_full_payment(user_msg: str | None) -> bool:
    """Detect explicit request to pay 100% now (not advance)."""
    t = (user_msg or "").strip().lower()
    if not t:
        return False
    # If guest clearly asks for advance/token payment, never treat as full.
    if any(k in t for k in ("advance", "token amount", "part payment", "partial payment", "booking amount")):
        return False
    needles = (
        "full payment",
        "pay full",
        "pay in full",
        "pay full amount",
        "full amount",
        "entire amount",
        "complete amount",
        "total amount now",
        "100%",
        "100 %",
    )
    if any(n in t for n in needles):
        return True
    return _ai_detects_full_payment_intent(t)


def _ai_detects_full_payment_intent(user_msg: str) -> bool:
    """
    AI fallback for nuanced payment intent across English/Hindi/Hinglish.
    Returns True only on explicit full-payment intent.
    """
    txt = (user_msg or "").strip()
    if not txt or len(txt) < 3:
        return False
    try:
        if not gemini_service.enabled or not gemini_service.client:
            return False
        prompt = f"""Classify payment intent from the guest message.

Guest message:
\"\"\"{txt}\"\"\"

Question:
Does the guest explicitly want to pay the FULL booking amount right now (100%), instead of only the advance amount?

Rules:
- Return "full" only when intent is explicit (examples: "pay full", "full payment", "poora amount", "total pay now", "100% now", "sara paisa abhi").
- Return "advance" when guest asks for token/advance/partial payment.
- Return "unspecified" when they only ask for payment link, ask price, or intent is unclear.
- Understand Hindi / Hinglish / English naturally.

Return JSON only:
{{"payment_intent":"full|advance|unspecified"}}"""
        resp = gemini_service._generate_content_timed(
            model=gemini_service.current_model or "gemini-2.5-flash",
            contents=prompt,
            timeout_sec=6.0,
        )
        raw = (resp.text or "").replace("```json", "").replace("```", "").strip()
        data = json.loads(raw)
        intent = str((data or {}).get("payment_intent") or "").strip().lower()
        return intent == "full"
    except Exception:
        return False


def _payment_link_amount_for_reservation(
    reservation: dict | None,
    *,
    user_msg: str | None = None,
) -> tuple[float | None, float | None, float | None, str, float, bool]:
    """
    Return:
      (link_amount, total_amount, advance_amount, currency, advance_percent, is_full_payment)
    Default link amount is booking advance. Full amount only when explicitly requested.
    """
    pricing = reservation.get("Pricing") if isinstance((reservation or {}).get("Pricing"), dict) else {}
    total_raw = pricing.get("total")
    try:
        total = float(total_raw)
    except (TypeError, ValueError):
        return None, None, None, str(pricing.get("currency") or "INR"), 0.0, False
    if total <= 0:
        return None, total, None, str(pricing.get("currency") or "INR"), 0.0, False

    try:
        adv_pct = float(os.getenv("BOOKING_ADVANCE_PERCENT", "30"))
    except (TypeError, ValueError):
        adv_pct = 30.0
    adv_pct = max(0.0, min(100.0, adv_pct))

    advance = round((total * adv_pct) / 100.0, 2)
    if advance <= 0:
        advance = total
    if advance > total:
        advance = total

    pay_full = _guest_explicitly_requests_full_payment(user_msg)
    link_amount = total if pay_full else advance
    currency = str(pricing.get("currency") or "INR")
    return link_amount, total, advance, currency, adv_pct, pay_full


def _guest_confirms_send_payment_link(user_msg: str, conversation: dict | None) -> bool:
    """
    Trigger link send when guest says yes right after bot asked
    'Can I send the secure payment link here in this chat?'
    """
    t = (user_msg or "").strip().lower()
    if t not in {"yes", "y", "yeah", "yep", "ok", "okay", "sure", "please send", "send it"}:
        return False
    msgs = (conversation or {}).get("Messages") or []
    for m in reversed(msgs[-6:]):
        if m.get("role") not in ("bot", "assistant"):
            continue
        bt = str(m.get("text") or m.get("message") or "").strip().lower()
        if "can i send the secure payment link here in this chat" in bt:
            return True
    return False


def _is_photo_resend_request(user_msg: str, history: list | None) -> bool:
    """
    Handle follow-up asks like 'send again' right after a photo conversation.
    This avoids dropping into generic templates on resend turns.
    """
    msg = (user_msg or "").strip().lower()
    if not msg:
        return False
    explicit_resend = (
        "send again",
        "send once again",
        "send once more",
        "resend",
        "send photos again",
        "send pics again",
        "send images again",
        "again please",
    )
    if not any(p in msg for p in explicit_resend):
        return False
    for m in reversed(history or []):
        txt = str(m.get("text") or m.get("message") or "").strip().lower()
        if not txt:
            continue
        if any(k in txt for k in ("photo", "photos", "image", "images", "picture", "pictures", "shared photos", "📸")):
            return True
        # Stop scanning once we hit unrelated recent booking/payment chatter.
        if any(k in txt for k in ("payment", "booking id", "total payable:", "authoritative payable total")):
            break
    return False


def _photo_query_for_this_turn(user_msg: str, history: list | None) -> str:
    """
    For resend prompts ("send again"), reuse the latest explicit photo query so
    image selection remains relevant (e.g., deluxe room photos vs generic gallery).
    """
    msg = (user_msg or "").strip()
    if not _is_photo_resend_request(msg, history):
        return msg
    for m in reversed(history or []):
        if str(m.get("role") or "").strip().lower() != "user":
            continue
        txt = str(m.get("text") or m.get("message") or "").strip()
        if not txt:
            continue
        if is_photo_request(txt):
            return txt
    return msg


def _user_asks_room_types_list(text: str) -> bool:
    """Heuristic for listing room categories (used when Gemini fails)."""
    t = (text or "").lower()
    keys = (
        "room type",
        "room types",
        "types of room",
        "rooms available",
        "what rooms",
        "which rooms",
        "available rooms",
        "room categories",
        "kind of room",
        "kinds of room",
    )
    return any(k in t for k in keys)


def _apply_gemini_room_types_fallback(hotel_id: str, user_msg: str, gemini_result: dict) -> dict:
    """If Gemini returns Error, answer room-type list questions from Room-Ratesplan when possible."""
    if (gemini_result or {}).get("intent") != "Error":
        return gemini_result
    if not _user_asks_room_types_list(user_msg):
        return gemini_result
    try:
        from utils.db_helpers import list_room_types_summary

        fb = list_room_types_summary(str(hotel_id))
    except Exception:
        return gemini_result
    if not fb:
        return gemini_result
    out = dict(gemini_result)
    out["intent"] = "General"
    out["response"] = fb
    return out


def _is_generic_greeting_first_contact(user_msg: str, conversation_history: list | None) -> bool:
    """Stage 0: short greeting with no prior user turns — route to clarification menu (doc-aligned)."""
    prior_users = sum(1 for m in (conversation_history or []) if m.get("role") == "user")
    if prior_users > 0:
        return False
    t = (user_msg or "").strip().lower()
    if len(t) > 64:
        return False
    if "?" in t or any(
        x in t
        for x in (
            "book",
            "price",
            "room",
            "cancel",
            "pay",
            "available",
            "need ",
            "want ",
            "looking for",
        )
    ):
        return False
    greetings = (
        "hi",
        "hii",
        "hey",
        "hello",
        "hlo",
        "helo",
        "namaste",
        "namaskar",
        "good morning",
        "good afternoon",
        "good evening",
        "good night",
        "gm",
        "ga",
        "ge",
        "hola",
        "yo",
        "howdy",
        "sup",
    )
    if t in greetings:
        return True
    # "hi there", "hello ji", etc.
    return any(t == g or t.startswith(g + " ") for g in greetings if len(g) > 1)


def _stage0_greeting_menu_text(hotel_doc: dict, conversation_history: list | None, user_msg: str) -> str | None:
    if os.getenv("STAGE0_GREETING_MENU_ENABLED", "true").lower() not in ("1", "true", "yes"):
        return None
    if not _is_generic_greeting_first_contact(user_msg, conversation_history):
        return None
    raw_name = normalize_field(
        hotel_doc,
        ["HotelName", "hotelName", "hotel_name", "hotelname", "name"],
    )
    hn = _wa_safe_display_name(raw_name or "", "our hotel")
    # Compact, scannable on mobile; *bold* only around hotel name.
    return (
        f"🙏 *Welcome to {hn}*\n\n"
        f"I'm your assistant for bookings, your stay, and hotel questions.\n\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"*Tap a number or type freely*\n\n"
        f"1️⃣ New booking\n"
        f"2️⃣ Existing booking / booking ID\n"
        f"3️⃣ Prices & availability\n"
        f"4️⃣ Location & directions\n"
        f"5️⃣ Photos & amenities\n"
        f"6️⃣ Something else\n\n"
        f"💬 Type *agent* anytime to reach our team."
    )


def _rule_based_stage1_intent(user_msg: str) -> str | None:
    """
    Minimal hard-routing only.
    Keep deterministic parsing for explicit, high-risk intents.
    Everything else should be handled by Gemini.
    """
    t = (user_msg or "").strip().lower()
    if not t:
        return None
    if any(k in t for k in ("existing booking", "already booked", "booking id", "i have a booking")):
        return "booking.existing"
    return None


def _stage1_router_override(user_msg: str, hotel_doc: dict, reservation: dict | None) -> dict | None:
    """
    Lightweight CX-free Stage 1 router for deterministic first prompts.
    Returns a response payload when we should short-circuit Gemini.
    """
    intent = _rule_based_stage1_intent(user_msg)
    if not intent:
        return None
    if intent == "booking.existing":
        return {
            "intent": intent,
            "response": (
                "*Welcome back! Let me pull up your booking.*\n\n"
                "Please share either:\n"
                "• Your Booking ID (example: SC-20240220)\n"
                "or\n"
                "• The phone number used during booking\n\n"
                "I'll fetch your details right away."
            ),
            "extracted_data": {},
            "cx_page": "Stage1.ExistingBooking",
            "cx_confidence": 0.95,
            "escalation_guest_copy": None,
        }
    return None


def process_message_with_gemini(
    user_msg,
    hotel_doc,
    customer_phone,
    conversation_history,
    reservation,
    photo_context="",
    request_deadline=None,
):
    """Stage 0/1 short-circuits, then Gemini for intent + reply + extractedData."""
    hotel_id = str(hotel_doc.get("hotel_id") or hotel_doc.get("HotelID"))

    menu = _stage0_greeting_menu_text(hotel_doc, conversation_history, user_msg)
    if menu:
        logger.info("📋 Stage 0 greeting menu — skipping Gemini for this turn")
        return {
            "intent": "greeting.generic",
            "response": menu,
            "extracted_data": {},
            "cx_page": "Start",
            "cx_confidence": 1.0,
            "escalation_guest_copy": None,
        }

    stage1_override = _stage1_router_override(user_msg, hotel_doc, reservation)
    if stage1_override:
        logger.info("🧭 Stage 1 router override")
        return stage1_override

    logger.info("🤖 Gemini processing...")
    gemini_result = gemini_service.process_message(
        user_msg=user_msg,
        hotel_doc=hotel_doc,
        history=conversation_history,
        reservation=reservation,
        photo_context=photo_context,
        negotiation_prompt="",
        cx_context="",
        request_deadline=request_deadline,
    )
    gemini_result = _apply_gemini_room_types_fallback(hotel_id, user_msg, gemini_result)

    return {
        "intent": gemini_result.get("intent", "General"),
        "response": gemini_result.get("response", "How can I help you?"),
        "extracted_data": gemini_result.get("extractedData", {}),
        "cx_page": "N/A",
        "cx_confidence": 0.0,
    }


# ============================================
# WEBHOOK HANDLER
# ============================================

@app.route('/webhook/whatsapp', methods=['GET', 'POST'])
@app.route('/', methods=['GET', 'POST'])
def whatsapp_webhook():
    """Unified WhatsApp webhook for both Twilio and Meta"""

    # GET: Webhook verification
    if request.method == 'GET':
        # hub.challenge = Meta/standard format
        # challange = ComBot's typo (missing 'e') — both must be supported!
        challenge = (
            request.args.get('hub.challenge') or
            request.args.get('challange') or
            "OK"
        )
        logger.info(f"Webhook verification hit — returning: {challenge}")
        return challenge, 200

    # POST: Handle incoming messages
    try:
        # request.content_type can be None (e.g. some proxies/clients) — never use `in None`
        content_type = request.content_type or ""

        # Meta/ComBot JSON often arrives WITHOUT Content-Type; Flask then skips JSON parsing.
        # Twilio uses application/x-www-form-urlencoded — do not force-parse those as JSON.
        ct_lower = content_type.lower()
        is_twilio_form = (
            "application/x-www-form-urlencoded" in ct_lower
            or "multipart/form-data" in ct_lower
        )
        if is_twilio_form:
            json_payload = None
        else:
            json_payload = request.get_json(silent=True, force=True)

        if isinstance(json_payload, dict) and "entry" in json_payload:
            logger.info("📱 Meta webhook detected")
            return handle_meta_webhook(json_payload)

        # Twilio (form)
        logger.info("📱 Twilio webhook detected")
        twilio_form = request.form
        if not (twilio_form.get("From") or twilio_form.get("To")):
            logger.warning(
                "Twilio-style POST with empty From/To (not a user message) — ignoring"
            )
            return "", 200
        return handle_twilio_webhook(twilio_form)

    except Exception as e:
        logger.error(f"Webhook error: {e}")
        import traceback
        traceback.print_exc()
        return '', 500


@app.route('/webhook/twilio', methods=['GET', 'POST'])
def twilio_webhook():
    return whatsapp_webhook()


@app.route('/webhook/sms', methods=['GET', 'POST'])
def sms_webhook():
    """Handle incoming SMS from Twilio"""

    # Twilio verification (GET request)
    if request.method == 'GET':
        return '', 200

    try:
        # Get SMS data from Twilio
        incoming_msg = request.form.get('Body')  # Message text
        from_number = request.form.get('From')  # Sender (e.g., +918127067630)
        to_number = request.form.get('To')  # Your Twilio number (e.g., +14155238886)

        logger.info("=" * 60)
        logger.info("📱 SMS received")
        logger.info(f"📨 MSG: {incoming_msg}")
        logger.info(f"👤 From: {from_number}")
        logger.info(f"🏨 To: {to_number}")
        logger.info("=" * 60)

        # Remove '+' and 'whatsapp:' prefixes if present
        clean_from = from_number.replace('+', '').replace('whatsapp:', '')
        clean_to = to_number.replace('+', '').replace('whatsapp:', '')

        # Find which hotel this number belongs to
        hotel_doc = hotels.find_one({"SMSNumber": clean_to}) or \
                    hotels.find_one({"WhatsAppNumber": clean_to})

        if not hotel_doc:
            logger.warning(f"⚠️ No hotel found for number: {clean_to}")
            return '', 200

        hotel_id = str(hotel_doc.get('hotel_id') or hotel_doc.get('HotelID'))
        logger.info(f"🏨 Hotel found: ID {hotel_id}")

        # Check if there's an active reservation
        reservation = reservations_collection.find_one({
            "HotelID": hotel_id,
            "CustomerPhone": clean_from,
            "BookingState": {"$in": ["pending", "confirmed"]}
        })

        # Get conversation history
        conversation = conversations_collection.find_one({
            "HotelID": hotel_id,
            "CustomerPhone": clean_from
        })

        if not conversation:
            # Create new conversation
            conversation = {
                "HotelID": hotel_id,
                "CustomerPhone": clean_from,
                "Messages": [],
                "Status": "active",
                "Category": "General",
                "CreatedAt": now_ist()
            }
            conversations_collection.insert_one(conversation)

        history = conversation.get("Messages", [])

        # Save user message
        user_message = {
            "role": "user",
            "text": incoming_msg,
            "timestamp": now_ist(),
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4())
        }
        conversations_collection.update_one(
            {"HotelID": hotel_id, "CustomerPhone": clean_from},
            {
                "$push": {"Messages": user_message},
                "$set": {"UpdatedAt": now_ist()}
            }
        )

        # Get AI response using Gemini
        logger.info("🤖 Gemini is thinking...")

        # Build RAG context
        from tools.hotel_tools import get_hotel_context
        rag_context = get_hotel_context(hotel_doc, user_query=incoming_msg, reservation=reservation)

        # Get Gemini response
        result = gemini_service.process_message(
            user_msg=incoming_msg,
            hotel_doc=hotel_doc,
            history=history,
            reservation=reservation
        )

        intent = result.get("intent", "General")
        ai_response = result.get("response", "I'm here to help!")

        logger.info(f"🎯 Intent: {intent}")
        logger.info(f"💬 Gemini response: {ai_response[:50]}...")

        # Save bot message
        bot_message = {
            "role": "bot",
            "text": ai_response,
            "timestamp": now_ist(),
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4())
        }
        conversations_collection.update_one(
            {"HotelID": hotel_id, "CustomerPhone": clean_from},
            {
                "$push": {"Messages": bot_message},
                "$set": {
                    "UpdatedAt": now_ist(),
                    "Category": intent
                }
            }
        )

        # Send SMS reply via Twilio
        logger.info("📤 Sending SMS reply...")
        send_sms_twilio(
            to_number=from_number,  # Send back to sender
            from_number=to_number,  # From your Twilio number
            message=ai_response
        )

        logger.info("✅ SMS processed successfully")
        logger.info("=" * 60)

        return '', 200

    except Exception as e:
        logger.error(f"❌ SMS webhook error: {e}")
        return '', 500


def handle_meta_webhook(data):
    """Handle Meta/ComBot webhook"""
    try:
        if 'entry' not in data:
            logger.info("⚠️ Webhook received without 'entry' - likely a status update")
            return '', 200

        entry = data['entry'][0]
        changes = entry.get('changes', [])

        if not changes:
            logger.info("Meta webhook: no 'changes' in entry — ignoring")
            return '', 200

        value = changes[0].get('value', {})
        messages = value.get('messages', [])

        if not messages:
            # Very common: delivery/read receipts; no user message to answer
            logger.info(
                "Meta webhook: no 'messages' in payload (status/read/delivery echo) — nothing to process"
            )
            return '', 200

        message = messages[0]
        from_number = message.get('from')
        message_type = message.get('type')

        # Extract message text
        if message_type == 'text':
            message_text = message.get('text', {}).get('body', '')
        elif message_type == 'image':
            message_text = message.get('image', {}).get('caption', '[Image]')
        elif message_type == 'audio':
            message_text = '[Audio message]'
        elif message_type == 'video':
            message_text = '[Video message]'
        elif message_type == 'document':
            message_text = '[Document]'
        else:
            message_text = f'[{message_type} message]'

        # Business line (guest messages *to* this number) — Meta uses metadata.display_phone_number
        metadata = value.get('metadata') or {}
        to_number = (
            metadata.get('display_phone_number')
            or metadata.get('DisplayPhoneNumber')
            or ''
        )
        to_number = re.sub(r'[^\d+]', '', str(to_number).replace(' ', ''))
        if not to_number:
            logger.error(
                "Meta webhook: missing business line in metadata.display_phone_number — "
                "cannot match hotel. metadata keys=%s",
                list(metadata.keys()) if isinstance(metadata, dict) else None,
            )
            return '', 200

        message_id = message.get('id')
        
        # --- ECHO DETECTION ---
        # If 'from' matches business line, it's an echo (staff/bot typing)
        is_agent = False
        actual_from = from_number
        
        # Meta often sends echoes where from == business_number
        # In an echo, the recipient (guest) is often in 'recipient_id' or 'to'
        recipient_id = message.get('recipient_id') or message.get('to')
        
        if from_number == to_number or from_number == re.sub(r'[^\d]', '', to_number):
            is_agent = True
            if recipient_id:
                actual_from = recipient_id
                logger.info(f"🔁 Echo detected from business line to {recipient_id}")
            else:
                # If we can't find recipient, we can't route to correct conversation
                logger.info("🔁 Echo detected but no recipient_id found — skipping")
                return '', 200

        return handle_incoming_message(actual_from, to_number, message_text, message_type, message, message_id, is_agent=is_agent)

    except Exception as e:
        logger.error(f"Meta webhook error: {e}")
        traceback.print_exc()
        return '', 500


def handle_twilio_webhook(form_data):
    """Handle Twilio webhook"""
    try:
        from_number = form_data.get('From', '').replace('whatsapp:', '')
        to_number = form_data.get('To', '').replace('whatsapp:', '')
        message_text = form_data.get('Body', '')
        message_type = 'text'
        message_id = form_data.get('MessageSid')

        return handle_incoming_message(from_number, to_number, message_text, message_type, None, message_id)

    except Exception as e:
        logger.error(f"Twilio webhook error: {e}")
        traceback.print_exc()
        return '', 500


def handle_incoming_message(from_number, to_number, message_text, message_type, message_obj, provider_message_id=None, is_agent=False):
    """Process incoming message from any provider"""
    logger.info("=" * 60)
    logger.info(f"📨 Message: {message_text}")
    logger.info(f"👤 From: {from_number}")
    logger.info(f"🏨 To: {to_number}")
    logger.info(f"📱 Type: {message_type}")
    if provider_message_id:
        logger.info(f"🆔 Msg ID: {provider_message_id}")
    logger.info("=" * 60)

    # Find hotel for the business / bot line (Meta JSON "To" or Twilio "To").
    # Phones are often stored on `Hotel-Details` / `Hotel-Contact` even when `Hotels` is sparse.
    hotel_doc = find_hotel_by_phone(to_number)
    if not hotel_doc:
        _digits = re.sub(r"[^\d]", "", str(to_number or ""))
        logger.error(
            "❌ Hotel not found for this business WhatsApp line (webhook To=%r, digits=%s). "
            "Ensure this number exists on `Hotel-Details` / `Hotel-Contact` (WhatsAppNumber / phone_number) "
            "or on `Hotels` if you keep routing numbers there.",
            to_number,
            _digits or "(empty)",
        )
        return '', 200
    hotel_id = str(hotel_doc.get('hotel_id') or hotel_doc.get('HotelID'))
    hotel_name = hotel_doc.get('hotel_name') or hotel_doc.get('HotelName') or hotel_doc.get('propertyName') or "Hotel"
    logger.info(f"🏨 Hotel ID: {hotel_id}")

    # Provider detection: Meta JSON webhook passes message_obj; Twilio form webhook passes None.
    # Do not infer from META_COM_PHONE_* vs display_phone_number — env often holds Graph "phone number
    # ID" (numeric), which never appears in display_phone_number, so payment links/templates were skipped.
    is_meta_channel = message_obj is not None
    logger.info(
        f"📡 Channel: {'Meta/ComBot' if is_meta_channel else 'Twilio (templates disabled)'} "
        f"(from {'message payload' if is_meta_channel else 'Twilio form'})"
    )

    # Get/create conversation
    conversation = get_or_create_conversation(hotel_id, from_number)
    idle_over_48h_before_message = _conversation_idle_over_hours(conversation, hours=48)
    reengagement_pending = bool((conversation or {}).get("reengagementChoicePending"))
    # Ensure profile row exists per hotel + phone even before AI processing.
    try:
        upsert_guest_profile(
            hotel_id=hotel_id,
            phone=from_number,
            conversation_id=from_number,
            last_user_message=message_text,
            reservation=reservation if 'reservation' in locals() else None,
        )
    except Exception as profile_err:
        logger.warning(f"Profile upsert (initial) failed: {profile_err}")

    # ============================================================
    # DEDUPLICATION CHECK (ATOMIC)
    # ============================================================
    if provider_message_id:
        # Claim this message id only if not already processed ($ne on an array field is wrong in MongoDB).
        result = conversations_collection.update_one(
            {
                "_id": conversation["_id"],
                "$nor": [{"processed_message_ids": provider_message_id}],
            },
            {
                "$push": {"processed_message_ids": {"$each": [provider_message_id], "$slice": -100}},
            },
        )
        if result.modified_count == 0:
            logger.info(
                f"⚠️ Duplicate webhook (already processed) for message {provider_message_id}. Ignoring."
            )
            return "", 200

    history = conversation.get('Messages', [])
    # Guest replied again: stop any pending inquiry follow-up drip for this thread.
    try:
        if (conversation.get("inquiry_followup") or {}).get("active"):
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {
                    "$set": {
                        "inquiry_followup.active": False,
                        "inquiry_followup.stopped_reason": "guest_replied",
                        "inquiry_followup.stopped_at": now_ist(),
                    }
                },
            )
    except Exception as fu_stop_err:
        logger.warning("Inquiry follow-up stop update failed: %s", fu_stop_err)

    # Find most recent non-closed booking for context (Gemini), but avoid
    # accidentally "locking" the user into updating the wrong booking later.
    reservation = reservations_collection.find_one(
        {
            "HotelID": hotel_id,
            "CustomerPhone": from_number,
            "BookingState": {"$nin": ["confirmed", "cancelled"]},
        },
        sort=[("CreatedAt", -1)],
    )
    if _user_asks_payment_status(message_text) and not reservation:
        reservation = _resolve_booking_for_action(
            action="payment_status",
            hotel_id=str(hotel_id),
            customer_phone=from_number,
            extracted_data={},
            message_text=message_text,
            fallback_reservation=reservation,
        )
    reservation = _sync_payment_state_from_sources(reservation)

    classification_triggered = False

    def _trigger_realtime_classification(
        *,
        reason: str,
        guests_override=None,
        stay_override: dict | None = None,
        reservation_override: dict | None = None,
    ) -> None:
        """
        Fire-and-forget classification trigger for all relevant turn exits.
        Keeps classification near real-time even on early-return paths.
        """
        nonlocal classification_triggered
        if classification_triggered:
            return
        try:
            conv_live = conversations_collection.find_one(
                {"_id": conversation["_id"]},
                {"Messages": 1},
            ) or {}
            msgs = conv_live.get("Messages") or []
            res_for_cls = reservation_override if reservation_override is not None else reservation
            stay_for_cls = stay_override
            if stay_for_cls is None and res_for_cls and isinstance(res_for_cls, dict):
                stay_for_cls = {
                    "checkIn": res_for_cls.get("CheckInDate"),
                    "checkOut": res_for_cls.get("CheckOutDate"),
                    "roomType": res_for_cls.get("RoomType"),
                    "guests": res_for_cls.get("Guests"),
                    "numRooms": res_for_cls.get("NumRooms"),
                }
            trigger_async_classification(
                hotel_id=str(hotel_id),
                conversation_id=str(from_number),
                phone=str(from_number),
                messages=msgs,
                stay_details=stay_for_cls,
                guests=guests_override if guests_override is not None else (res_for_cls or {}).get("Guests"),
                reservation=res_for_cls,
            )
            classification_triggered = True
            logger.info("🧠 Classification trigger queued (%s)", reason)
        except Exception as cls_err:
            logger.warning("Classification trigger failed (non-fatal, %s): %s", reason, cls_err)

    # ============================================================
    # AI / AUTOMATION TOGGLE CHECKS
    # ============================================================
    automation_on = hotel_doc.get("AutomationEnabled", True)
    hotel_ai_on   = hotel_doc.get("AIEnabled", True)

    if not automation_on:
        # Save message to DB so staff can see it, then stop
        logger.info(f"⚙️ Automation OFF for hotel {hotel_id} — saving msg, no reply sent")
        _save_user_message_only(conversation, message_text, message_type)
        _trigger_realtime_classification(reason="automation_off")
        return '', 200

    if not hotel_ai_on:
        # Save message — staff will reply manually via the chat panel
        logger.info(f"🤖 AI OFF for hotel {hotel_id} — saving msg, no AI reply")
        _save_user_message_only(conversation, message_text, message_type)
        _trigger_realtime_classification(reason="hotel_ai_off")
        return '', 200

    # Staff handoff: after hotel staff send from the panel (role=agent/staff), the bot stays quiet until
    # STAFF_HANDOFF_MINUTES have passed since that last agent message — then AI is turned back on for the guest.
    STAFF_HANDOFF_MINUTES = 30
    messages_so_far = conversation.get("Messages") or []
    if messages_so_far:
        last_msg = messages_so_far[-1]
        if str(last_msg.get("role") or "").lower() in {"agent", "staff", "admin"}:
            last_agent_ts = last_msg.get("timestamp")
            now = now_ist()
            elapsed_seconds = 0
            if last_agent_ts:
                try:
                    ts = last_agent_ts
                    if getattr(ts, "tzinfo", None) is not None:
                        ts = ts.replace(tzinfo=None)
                    elapsed_seconds = (now - ts).total_seconds()
                except (TypeError, AttributeError, ValueError):
                    elapsed_seconds = 0
            if elapsed_seconds < (STAFF_HANDOFF_MINUTES * 60):
                logger.info("👤 Last message was from staff (agent) — saving customer message, no bot reply")
                _save_user_message_only(conversation, message_text, message_type)
                _trigger_realtime_classification(reason="staff_handoff_window")
                return '', 200
            # 30+ minutes since staff replied — turn bot back on
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {"$set": {"ai_enabled": True, "LastActive": now_ist()}},
            )
            logger.info("🤖 30+ mins since staff message — bot turned back on for this chat")

    # Per-chat check (reload fresh so we see ai_enabled after possible re-enable above)
    fresh_conv = conversations_collection.find_one({"_id": conversation["_id"]})
    chat_ai_on = (fresh_conv or conversation).get("ai_enabled", True)

    if not chat_ai_on:
        if message_type == "text" and _guest_requests_ai_enabled(message_text):
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {"$set": {"ai_enabled": True, "LastActive": now_ist()}},
            )
            conversation = (
                conversations_collection.find_one({"_id": conversation["_id"]}) or conversation
            )
            chat_ai_on = True
            logger.info(
                "✅ Guest requested AI on — re-enabled for %s",
                from_number,
            )
        else:
            logger.info(f"💬 AI OFF for this chat ({from_number}) — saving msg, no AI reply")
            _save_user_message_only(conversation, message_text, message_type)
            _trigger_realtime_classification(reason="conversation_ai_off")
            return '', 200
    # ============================================================
    # END TOGGLE CHECKS
    # ============================================================

    # ==================== HANDLE NON-TEXT MESSAGES ====================
    if message_type != 'text':
        logger.info(f"⚠️ Non-text message received: {message_type}")

        # ── Image messages: save & acknowledge ───────────────────
        if message_type == 'image' and message_obj:
            image_data = message_obj.get('image', {})
            media_id = image_data.get('id')
            caption = image_data.get('caption', '')

            if media_id:
                try:
                    from tools.media_tools import download_media_from_meta, save_photo_to_db
                    media = download_media_from_meta(media_id)
                    if media:
                        save_photo_to_db(hotel_id, media, caption=caption or "customer_upload")
                        logger.info(f"✅ Customer image saved — media_id={media_id}")
                except Exception as img_err:
                    logger.error(f"❌ Image save error: {img_err}")

            bot_response = (
                "Thank you for the photo! 📸 I've received it. "
                "How can I help you with your stay?"
            )
        else:
            bot_response = (
                "I received your media! I can only process text messages at the moment. "
                "Please type your question and I'll be happy to help."
            )

        # Save messages
        user_message = {
            "role": "user",
            "text": message_text,
            "timestamp": now_ist(),
            "message_type": message_type,
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4()),
            "provider_message_id": provider_message_id
        }
        bot_message = {
            "role": "bot",
            "text": bot_response,
            "timestamp": now_ist(),
            "intent": "MediaReceived",
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4())
        }
        conversations_collection.update_one(
            {"_id": conversation["_id"]},
            {
                "$push": {"Messages": {"$each": [user_message, bot_message]}},
                "$set": {"LastActive": now_ist()}
            }
        )
        send_whatsapp_message(
            to_number=from_number,
            message_body=bot_response,
            sender_id=to_number
        )

        logger.info("✅ Non-text message handled")
        logger.info("=" * 60)
        _trigger_realtime_classification(reason="non_text_turn")
        return '', 200

    # ==================== HANDLE TEXT MESSAGES (Existing Logic) ====================

    # Skip empty text messages
    if not message_text or message_text.strip() == '':
        logger.warning("⚠️ Empty message received, ignoring")
        return '', 200

    # Save message
    role = "agent" if is_agent else "user"
    user_message = {
        "role": role,
        "text": message_text,
        "timestamp": now_ist(),
        "seen": is_agent,  # Agent messages are already "seen" by the sender
        "translated": False,
        "message_id": str(uuid.uuid4()),
        "provider_message_id": provider_message_id
    }
    conversations_collection.update_one(
        {"_id": conversation["_id"]},
        {
            "$push": {"Messages": user_message},
            "$set": {"LastActive": now_ist()}
        }
    )

    if is_agent:
        logger.info("👨‍💼 Staff message (echo) saved to DB — skipping AI response")
        _trigger_realtime_classification(reason="staff_echo_message")
        return '', 200

    def _reset_chat_context_with_identity(*, reset_reason: str) -> None:
        identity = _collect_persistent_guest_identity(
            conversation=conversation,
            reservation=reservation if "reservation" in locals() else None,
            hotel_id=str(hotel_id),
            phone=from_number,
        )
        bot_response_local = (
            "Sure - we can start fresh from here. "
            "Please share your stay dates, room preference, adults, children, and number of rooms."
        )
        bot_message_local = {
            "role": "bot",
            "text": bot_response_local,
            "timestamp": now_ist(),
            "intent": "Chat.Reset",
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4()),
        }
        set_payload = {
            "Messages": [user_message, bot_message_local],
            "LastActive": now_ist(),
            "ai_enabled": True,
            "last_escalation_at": None,
            "Escalations": [],
            "negotiationState": {},
            "last_pricing_footer_fingerprint": None,
            "reengagementChoicePending": False,
            "inquiry_followup": {
                "active": False,
                "stopped_reason": reset_reason,
                "stopped_at": now_ist(),
            },
        }
        if identity:
            set_payload["persistentGuestIdentity"] = identity
            # Keep name/email for next booking; only clear booking-specific fields.
            set_payload["aiLastBookingSnapshot"] = {
                k: identity[k] for k in ("GuestName", "GuestEmail") if identity.get(k)
            }
        conversations_collection.update_one(
            {"_id": conversation["_id"]},
            {"$set": set_payload},
        )
        # Cancel any active draft reservations so the new chat doesn't inherit old dates/prices.
        try:
            from main import BookingState
            draft_states = [
                BookingState.NEW,
                BookingState.AWAITING_DATES,
                BookingState.AWAITING_GUESTS,
                BookingState.SHOWING_ROOMS,
                BookingState.AWAITING_CONFIRMATION,
                BookingState.AWAITING_GUEST_DETAILS,
                BookingState.AWAITING_ESTIMATE_CONFIRMATION,
                BookingState.AWAITING_POLICY_ACK
            ]
            reservations_collection.update_many(
                {
                    "HotelID": str(hotel_id),
                    "CustomerPhone": from_number,
                    "BookingState": {"$in": draft_states}
                },
                {"$set": {"BookingState": "abandoned"}}
            )
        except Exception as ex:
            logger.warning(f"Failed to clear draft reservations on start_fresh: {ex}")

        send_whatsapp_message(
            to_number=from_number,
            message_body=bot_response_local,
            sender_id=to_number,
        )

    if reengagement_pending:
        action = _classify_chat_context_action_ai(
            user_msg=message_text,
            recent_history=history,
        )
        if action in {"start_fresh", "new_booking"}:
            _reset_chat_context_with_identity(reset_reason="guest_selected_new_after_reengagement")
            logger.info("🔄 Re-engagement choice resolved: reset/new booking")
            _trigger_realtime_classification(reason="reengagement_start_fresh")
            return "", 200
        if action == "continue":
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {"$set": {"reengagementChoicePending": False}},
            )
            logger.info("↩️ Re-engagement choice resolved: continue previous conversation")
        else:
            follow_up = (
                "Would you like to continue your previous conversation or start a new booking? "
                "Reply in your own words and I will follow that."
            )
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {"$set": {"reengagementChoicePending": True}},
            )
            bot_message = {
                "role": "bot",
                "text": follow_up,
                "timestamp": now_ist(),
                "intent": "ReEngagement.Choice",
                "seen": False,
                "translated": False,
                "message_id": str(uuid.uuid4()),
            }
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {"$push": {"Messages": bot_message}},
            )
            send_whatsapp_message(to_number=from_number, message_body=follow_up, sender_id=to_number)
            _trigger_realtime_classification(reason="reengagement_followup_prompt")
            return "", 200

    if idle_over_48h_before_message:
        ask = (
            "Welcome back. It has been a while since we last chatted.\n"
            "Would you like to continue your previous conversation, or start a new booking?"
        )
        bot_message = {
            "role": "bot",
            "text": ask,
            "timestamp": now_ist(),
            "intent": "ReEngagement.Choice",
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4()),
        }
        conversations_collection.update_one(
            {"_id": conversation["_id"]},
            {
                "$set": {"reengagementChoicePending": True},
                "$push": {"Messages": bot_message},
            },
        )
        send_whatsapp_message(
            to_number=from_number,
            message_body=ask,
            sender_id=to_number,
        )
        logger.info("🕒 48h+ inactivity: asked continue/new choice")
        _trigger_realtime_classification(reason="idle_reengagement_prompt")
        return "", 200

    # Guest asked for a fresh start: reset chat context and continue from scratch.
    if _classify_chat_context_action_ai(user_msg=message_text, recent_history=history) == "start_fresh":
        _reset_chat_context_with_identity(reset_reason="guest_requested_new_chat")
        logger.info("🔄 Guest requested fresh chat context reset")
        _trigger_realtime_classification(reason="guest_requested_start_fresh")
        return "", 200

    conv_post_save = conversations_collection.find_one({"_id": conversation["_id"]}) or conversation
    if _conversation_human_pause_active(conv_post_save):
        logger.info(
            "🛑 bot_paused / human_takeover on conversation %s — skipping AI (message already saved)",
            conversation.get("_id"),
        )
        _trigger_realtime_classification(reason="human_pause_active")
        return "", 200

    # ==================== TEMPLATE TESTING COMMAND (staging only) ====================
    if message_text.lower().startswith("#test ") and os.getenv(
        "ENABLE_TEMPLATE_TEST_COMMAND", "false"
    ).lower() in ("1", "true", "yes"):
        template_name = message_text.split(" ", 1)[1].strip()
        logger.info(f"🛠️ Admin requested template test for: {template_name}")
        from tools.whatsapp_templates import send_template_message
        
        # We pass generic dummy params to fill out the brackets if the template needs them
        dummy_params = [
            "TestName",
            "TestHotel",
            "2026-03-05",
            "2026-03-15",
            "Deluxe",
            "2",
            "INR 5000.00",
            "Pending",
        ]
        success = send_template_message(
            to_number=from_number,
            template_name=template_name,
            lang_code="en",
            body_params=dummy_params
        )
        if success:
            logger.info("✅ Test template sent successfully.")
        else:
            logger.warning("⚠️ Test template failed.")
        _trigger_realtime_classification(reason="template_test_command")
        return '', 200
    # ==================================================================

    # AI budget for this message (photo classification + CX + main Gemini share the same wall clock)
    try:
        _dead_sec = float(os.getenv("WEBHOOK_AI_DEADLINE_SEC", "55"))
    except ValueError:
        _dead_sec = 55.0
    webhook_ai_deadline = time.time() + max(12.0, min(_dead_sec, 120.0))

    # ==================== PHOTO REQUEST DETECTION ====================
    # Check BEFORE main Gemini so we can send images and give Gemini context
    photo_context = ""
    photo_query_text = _photo_query_for_this_turn(message_text, history)
    photo_requested = is_photo_request(
        message_text, request_deadline=webhook_ai_deadline
    ) or _is_photo_resend_request(message_text, history)
    if photo_requested:
        logger.info("📸 Photo request detected — fetching hotel images...")
        photo_result = send_hotel_photos(
            to_number=from_number,
            hotel_id=hotel_id,
            user_message=photo_query_text,
            sender_id=to_number,  # used to decide Meta vs Twilio
            max_photos=3,
            request_deadline=webhook_ai_deadline,
            prefer_meta=bool(is_meta_channel),
        )
        photo_context = build_photo_response_context(photo_result)
        logger.info(f"📸 Photo send result: {photo_result['message']}")
    # =================================================================

    logger.info("🔄 Processing with Gemini...")

    conv_for_ai = conversations_collection.find_one({"_id": conversation["_id"]}) or conversation
    reservation_for_ai = _reservation_with_ai_snapshot(reservation, conv_for_ai)
    history_for_model = list(history)
    if _guest_brief_greeting_only(message_text) and not reservation:
        history_for_model = []
        logger.info("Brief greeting with no open booking — dropped long transcript for this turn")

    skip_db_templates = bool(photo_requested)
    if skip_db_templates:
        logger.info("🖼️ Photo request turn — skipping DB text templates to avoid overriding image response")
    if _is_refund_request(message_text):
        result = {
            "intent": "Support.Escalate",
            "response": "Please wait, our customer executive or support team will contact you shortly to assist with your request.",
            "extracted_data": {"EscalateToSupport": True, "EscalationCategory": "refund"},
            "cx_page": "N/A",
            "cx_confidence": 0.0,
            "escalation_guest_copy": None,
        }
        skip_db_templates = True
        logger.info("🛡️ Refund guardrail — skipping CX/Gemini")
    elif (not photo_requested) and (staff_esc := _try_staff_escalation_guardrails(message_text, reservation)):
        result = {
            "intent": "Support.Escalate",
            "response": staff_esc["escalation_guest_copy"],
            "extracted_data": {
                "EscalateToSupport": True,
                "EscalationCategory": staff_esc.get("EscalationCategory") or "extra_service",
            },
            "cx_page": "N/A",
            "cx_confidence": 0.0,
            "escalation_guest_copy": staff_esc["escalation_guest_copy"],
        }
        skip_db_templates = True
        logger.info("🛡️ Staff handover guardrail — skipping CX/Gemini")
    elif (gr := _pricing_guardrail_response(message_text, hotel_id)):
        result = {
            "intent": "General",
            "response": gr,
            "extracted_data": {},
            "cx_page": "N/A",
            "cx_confidence": 0.0,
            "escalation_guest_copy": None,
        }
        skip_db_templates = True
        logger.info("🛡️ Pricing guardrail — skipping CX/Gemini")
    elif _detect_contact_request(message_text):
        # Customer is asking for hotel contact details or to speak with manager/staff
        contact_response = _build_contact_response(str(hotel_id), hotel_name)
        if contact_response:
            result = {
                "intent": contact_response["intent"],
                "response": contact_response["response"],
                "extracted_data": contact_response.get("extracted_data", {}),
                "cx_page": "N/A",
                "cx_confidence": 1.0,
                "escalation_guest_copy": None,
            }
            _track_analytics_event(
                hotel_id=str(hotel_id),
                customer_phone=from_number,
                stage="Contact Request",
                event="hotel_contact_provided",
                payload={"message": message_text[:100]},
            )
            skip_db_templates = True
            logger.info("📞 Contact request detected — providing hotel contact details")
        else:
            # Fallback if contact info not available
            result = {
                "intent": "Info.Contact",
                "response": (
                    "I'm checking for this detail, it will take some time. "
                    "If it's urgent, please contact our team directly."
                ),
                "extracted_data": {},
                "cx_page": "N/A",
                "cx_confidence": 1.0,
                "escalation_guest_copy": None,
            }
            skip_db_templates = True
            logger.info("📞 Contact request detected — escalating to manager")
    elif (special_flow := _special_flow_override(message_text, reservation, str(hotel_id), from_number)):
        result = {
            "intent": special_flow["intent"],
            "response": special_flow["response"],
            "extracted_data": special_flow.get("extracted_data", {}),
            "cx_page": "N/A",
            "cx_confidence": 1.0,
            "escalation_guest_copy": None,
        }
        _track_analytics_event(
            hotel_id=str(hotel_id),
            customer_phone=from_number,
            stage="Amend/Cancel",
            event="special_flow_routed",
            payload={"intent": special_flow["intent"]},
        )
        skip_db_templates = True
        logger.info("🧭 Special flow override — skipping CX/Gemini")
    else:
        try:
            result = process_message_with_gemini(
                user_msg=message_text,
                hotel_doc=hotel_doc,
                customer_phone=from_number,
                conversation_history=history_for_model,
                reservation=reservation_for_ai,
                photo_context=photo_context,
                request_deadline=webhook_ai_deadline,
            )
        except Exception as hybrid_err:
            logger.exception("process_message_with_gemini failed — sending fallback reply: %s", hybrid_err)
            result = {
                "intent": "General",
                "response": (
                    "Sorry — I hit a brief technical issue processing that. "
                    "Please send your message again in a moment."
                ),
                "extracted_data": {},
                "cx_page": "N/A",
                "cx_confidence": 0.0,
                "escalation_guest_copy": None,
            }
        if "escalation_guest_copy" not in result:
            result["escalation_guest_copy"] = None

    intent = result["intent"]
    ai_response = result["response"]
    extracted_data = result["extracted_data"]
    cx_page = result["cx_page"]
    if extracted_data is None:
        extracted_data = {}
    invalid_promo_line: str | None = None

    logger.info(f"🎯 Intent: {intent}")
    logger.info(f"📄 CX Page: {cx_page}")
    logger.info(f"💬 Response: {ai_response[:100]}...")
    logger.info(f"📊 Extracted: {extracted_data}")
    try:
        _track_analytics_event(
            hotel_id=str(hotel_id),
            customer_phone=from_number,
            stage="Stage 0/1",
            event="intent_classified",
            payload={"intent": intent, "cx_page": cx_page},
        )
    except Exception:
        pass

    # Try DB-driven response templates (Templates collection) for smart reuse.
    if not skip_db_templates and os.getenv("DB_TEMPLATE_OVERRIDE_ENABLED", "true").lower() in (
        "1",
        "true",
        "yes",
    ):
        try:
            hotel_name = normalize_field(
                hotel_doc,
                ["HotelName", "hotelName", "hotel_name", "hotelname", "name"],
            ) or "our hotel"
            chosen_template = _pick_best_db_template(
                user_msg=message_text,
                intent=intent,
                hotel_name=hotel_name,
                reservation=reservation,
            )
            if chosen_template and chosen_template.get("message"):
                ai_response = chosen_template["message"]
                logger.info(
                    f"🧩 Template selected: shortcut={chosen_template['doc'].get('shortcut')} "
                    f"category={chosen_template['doc'].get('category')} score={chosen_template.get('score')}"
                )
        except Exception as tmpl_err:
            logger.warning(f"Template selection failed: {tmpl_err}")

    # Refund / pricing guardrails run before process_message_with_gemini (see above).

    # Upsert profile with extracted identity + latest message metadata.
    try:
        upsert_guest_profile(
            hotel_id=hotel_id,
            phone=from_number,
            conversation_id=from_number,
            guest_name=(extracted_data or {}).get("GuestName"),
            guest_email=(extracted_data or {}).get("GuestEmail"),
            intent=intent,
            last_user_message=message_text,
            last_bot_message=ai_response,
            reservation=reservation,
        )
    except Exception as profile_err:
        logger.warning(f"Profile upsert (post-AI) failed: {profile_err}")

    # ── Real-time classification (background, non-blocking) ──────────────────
    # Fires after every AI exchange. Reads the live Messages array so the
    # classification always reflects the full conversation up to this point.
    _trigger_realtime_classification(
        reason="post_ai_exchange",
        guests_override=(extracted_data or {}).get("Guests") or (reservation or {}).get("Guests"),
        reservation_override=reservation,
    )
    # ────────────────────────────────────────────────────────────────────────

    # If user typed a BookingID (e.g., "cancel booking AB12CD34"), capture it even if the model didn't.
    if "BookingID" not in extracted_data:
        _bid = _extract_booking_id_from_text(message_text)
        if _bid:
            extracted_data["BookingID"] = _bid
    # Deterministic Stage 3 fallback field extraction for critical guest details.
    try:
        _stage3_fields = _extract_stage3_guest_fields(message_text)
        for _k, _v in _stage3_fields.items():
            if extracted_data.get(_k) in (None, "", []):
                extracted_data[_k] = _v
    except Exception as s3_parse_err:
        logger.warning("Stage3 guest-field parse failed: %s", s3_parse_err)
    if not extracted_data.get("PromoCode") and not extracted_data.get("promoCode"):
        _pc = _extract_promo_code_from_text(message_text)
        if _pc:
            extracted_data["PromoCode"] = _pc

    _raw_pc = str(extracted_data.get("PromoCode") or extracted_data.get("promoCode") or "").strip()
    if _raw_pc:
        if _raw_pc.lower() not in _active_promo_codes_for_hotel(str(hotel_id)):
            extracted_data.pop("PromoCode", None)
            extracted_data.pop("promoCode", None)
            invalid_promo_line = (
                f"The code *{_raw_pc}* is **not** found in our **Promotions** collection for this hotel, "
                "so it was **not applied** — the payable total is **without** that promo discount."
            )

    if extracted_data.get("NumRooms") is None:
        _rc = parse_room_count_from_message(message_text or "")
        if _rc:
            extracted_data["NumRooms"] = _rc

    # Cancellation / revert: intent must drive DB even when the model omits BookingState (common on Cancel).
    if intent == "Booking.Cancel":
        extracted_data["BookingState"] = "cancelled"

    if _hotel_concierge_mode(hotel_id) and intent not in ("Booking.Cancel", "Booking.RevertCancellation"):
        for _ck in (
            "CheckInDate",
            "CheckOutDate",
            "Guests",
            "RoomType",
            "NumRooms",
            "RatePlanID",
            "ratePlanId",
            "PromoCode",
            "promoCode",
            "GuestEmail",
            "GuestName",
            "BookingState",
            "IDType",
            "IDNumber",
            "Adults",
            "Children",
            "SpecialRequests",
        ):
            extracted_data.pop(_ck, None)

    # If guest is already building a booking (in-progress) and suddenly provides a different
    # check-in date, treat it as starting a NEW booking rather than overwriting the old one.
    if reservation and extracted_data.get("CheckInDate") and reservation.get("CheckInDate"):
        if str(extracted_data.get("CheckInDate")) != str(reservation.get("CheckInDate")):
            if extracted_data.get("BookingState") not in ["cancelled"] and intent not in ("Booking.Cancel", "Booking.RevertCancellation"):
                reservation = None
                try:
                    conversations_collection.update_one(
                        {"_id": conversation["_id"]},
                        {"$unset": {"aiLastBookingSnapshot": ""}},
                    )
                except Exception as snap_clr_err:
                    logger.debug("Clear aiLastBookingSnapshot: %s", snap_clr_err)

    # Update/create reservation if booking data extracted
    # KEY FIX: Only block updates if already closed AND no new state change
    # This allows the confirmed trigger to fire even if reservation exists
    already_closed = (
        reservation
        and reservation.get("BookingState") in ["confirmed", "cancelled"]
        and extracted_data.get("BookingState") not in ["confirmed", "cancelled"]
        and intent not in ("Booking.Cancel", "Booking.RevertCancellation")
    )
    if already_closed:
        logger.info("Booking already closed, skipping update")
        extracted_data = {}

    # ✅ FIX: Reject hallucinated confirmations.
    # A real booking confirmation must have BOTH dates present.
    # If Gemini says "confirmed" but has no dates, it's a hallucination
    # from seeing old booking context — discard it.
    if extracted_data.get("BookingState") in ["confirmed", "cancelled"]:
        has_checkin_for_confirm = bool(
            extracted_data.get("CheckInDate")
            or (reservation and reservation.get("CheckInDate"))
        )
        if not has_checkin_for_confirm:
            logger.warning("⚠️ Ignoring hallucinated BookingState — no dates found")
            extracted_data.pop("BookingState", None)

    # Track if we actually sent a confirm/cancel template (so we don't suppress AI reply when e.g. no booking to cancel)
    booking_state_template_sent = False
    booking_keys = [
        'CheckInDate', 'CheckOutDate', 'Guests', 'RoomType',
        'NumRooms',
        'RatePlanID', 'ratePlanId', 'PromoCode', 'promoCode',
        'BookingState', 'GuestEmail', 'GuestName',
        'IDType', 'IDNumber', 'Adults', 'Children', 'SpecialRequests'
    ]
    if extracted_data and any(k in extracted_data for k in booking_keys):
        detail_keys = ("GuestEmail", "GuestName", "IDType", "IDNumber", "Adults", "Children", "SpecialRequests")
        intent_l = str(intent or "").strip().lower()
        intent_bookingish = intent_l.startswith("booking.") or any(
            tok in intent_l for tok in ("lead", "quote", "availability", "rate", "pricing", "room", "stay")
        )
        has_dates = bool(extracted_data.get("CheckInDate") or extracted_data.get("CheckOutDate"))
        has_booking_id = bool(extracted_data.get("BookingID"))

        bs_raw = extracted_data.get("BookingState")
        bs_l = str(bs_raw or "").strip().lower()
        # Treat "BookingState-only" extraction as noise unless intent is booking-shaped OR
        # the state transition is one of the few that must be honored from non-booking intents.
        meaningful_state_change = bool(bs_raw) and (
            intent == "Booking.Cancel"
            or intent == "Booking.RevertCancellation"
            or bs_l in {"confirmed", "cancelled"}
            or (
                intent_bookingish
                and bs_l
                not in {
                    "",
                    "new",
                    "inquiry",
                    "general",
                }
            )
        )

        has_meaningful_data = (
                extracted_data.get('CheckInDate') or
                meaningful_state_change or
                (extracted_data.get('RoomType') and extracted_data.get('Guests')) or
                (reservation is not None and any(extracted_data.get(k) not in (None, "") for k in detail_keys))
        )
        # Low-signal intents (e.g. General): dates alone are often carry-over from prior context.
        # Still allow date-driven writes when a reservation already exists (guest refining an in-flight booking).
        low_signal_intent = intent_l in ("general", "unknown", "") or str(intent or "").strip() == "General"
        dates_ok_for_write = has_dates and (not low_signal_intent or reservation is not None)

        # Guardrail: avoid creating new booking records from weak/noisy extraction on non-booking intents.
        should_allow_reservation_write = (
            intent_bookingish
            or dates_ok_for_write
            or meaningful_state_change
            or has_booking_id
        )
        if not has_meaningful_data:
            logger.info("ℹ️  Skipping reservation create/update — no booking intent detected")
        elif not should_allow_reservation_write:
            logger.info(
                "ℹ️  Skipping reservation create/update — weak booking extraction on non-booking intent "
                "(intent=%s, keys=%s)",
                intent,
                sorted(list(extracted_data.keys())),
            )
        elif extracted_data.get("BookingState") == "cancelled":
            try:
                from tools.multi_agent_tools import handle_cancel_booking

                _cancel_target = _resolve_booking_for_action(
                    action="cancel",
                    hotel_id=str(hotel_id),
                    customer_phone=from_number,
                    extracted_data=extracted_data,
                    message_text=message_text,
                    fallback_reservation=reservation,
                )
                if _cancel_target and _cancel_target.get("BookingID"):
                    extracted_data["BookingID"] = str(_cancel_target.get("BookingID"))

                cancel_res = handle_cancel_booking(
                    {
                        "hotel_id": hotel_id,
                        "booking_id": extracted_data.get("BookingID"),
                        "guestPhone": from_number,
                    }
                )
                cancel_data = cancel_res.get("data", {}) if isinstance(cancel_res, dict) else {}
                status = cancel_data.get("status")
                if status == "cancelled":
                    bid = cancel_data.get("bookingId") or cancel_data.get("booking_id") or ""
                    ai_response = cancel_res.get("message") or f"Your booking ({bid}) has been cancelled successfully."
                    
                    try:
                        pol = db_helpers.cancellation_policy_text_for_hotel(str(hotel_id))
                        if pol:
                            ai_response += "\n\n*Cancellation policy (hotel):*\n" + pol
                    except Exception:
                        pass
                    _track_analytics_event(
                        hotel_id=str(hotel_id),
                        customer_phone=from_number,
                        stage="Amend/Cancel",
                        event="booking_cancelled",
                        payload={"booking_id": bid or extracted_data.get("BookingID")},
                    )
                elif status == "no_confirmed_booking":
                    ai_response = (
                        cancel_res.get("message")
                        or "We couldn't find an active booking on this number to cancel. "
                        "If you have a booking ID or used another phone number, share it and we can look it up."
                    )
                    try:
                        pol = db_helpers.cancellation_policy_text_for_hotel(str(hotel_id), max_chars=700)
                        if pol:
                            ai_response = f"{ai_response}\n\n*Cancellation policy (hotel):*\n{pol}"
                    except Exception:
                        pass
                else:
                    ai_response = (
                        cancel_res.get("message")
                        or "We couldn't complete the cancellation just now. Please try again or say 'agent' for help."
                    )
                    try:
                        pol = db_helpers.cancellation_policy_text_for_hotel(str(hotel_id), max_chars=700)
                        if pol:
                            ai_response = f"{ai_response}\n\n*Cancellation policy (hotel):*\n{pol}"
                    except Exception:
                        pass
            except Exception:
                ai_response = (
                    "We couldn't complete the cancellation just now. "
                    "Please try again in a moment or say 'agent' if you need immediate help."
                )

            extracted_data["BookingState"] = None
            logger.info("ℹ️ Cancellation handled via cancelbooking policy engine")
        elif intent == "Booking.RevertCancellation":
            # Guest said "cancel my cancellation" / "keep my booking": find most recent CANCELLED and set back to confirmed
            to_restore = None
            # If they provided BookingID, restore that; else restore most recent cancelled
            if extracted_data.get("BookingID"):
                to_restore = reservations_collection.find_one(
                    {
                        "HotelID": hotel_id,
                        "CustomerPhone": from_number,
                        "BookingID": str(extracted_data.get("BookingID")),
                        "BookingState": "cancelled",
                    }
                )
            if not to_restore:
                to_restore = reservations_collection.find_one(
                    {
                        "HotelID": hotel_id,
                        "CustomerPhone": from_number,
                        "BookingState": "cancelled",
                    },
                    sort=[("CreatedAt", -1)],
                )
            if to_restore and to_restore.get("_id"):
                update_reservation_data(to_restore["_id"], {"BookingState": BookingState.CONFIRMED}, is_meta=is_meta_channel)
                booking_state_template_sent = True
                _rbid = str(to_restore.get("BookingID") or "").strip()
                ai_response = (
                    f"Done — your reservation{_rbid and f' ({_rbid})' or ''} is active again in our system. "
                    "If your app or email still shows cancelled, it may take a short time to refresh."
                )
                logger.info("✓ Cancellation reverted — booking set back to confirmed")
                reservation = reservations_collection.find_one({"_id": to_restore["_id"]}) or reservation
            else:
                ai_response = (
                    "I couldn't find a recently cancelled booking on this number to restore. "
                    "If you cancelled under a different phone or booking ID, share that and we'll check."
                )
                logger.info("ℹ️ No cancelled booking to restore")
        elif reservation:
            # Verbal "yes" is not payment — do not persist Gemini "confirmed" without payment on file.
            if extracted_data.get("BookingState") == "confirmed":
                extracted_data["BookingState"] = BookingState.AWAITING_PAYMENT
                extracted_data.setdefault("PaymentStatus", "pending")
            # Guest is correcting or adding to existing in-progress booking — update DB
            update_payload = {k: v for k, v in extracted_data.items() if k in booking_keys and v is not None}
            if update_payload:
                res_id = reservation.get("_id")
                if res_id:
                    update_reservation_data(res_id, update_payload, is_meta=is_meta_channel)
                    # Recompute pricing when booking fundamentals change (dates/room/guests).
                    if any(k in update_payload for k in ("CheckInDate", "CheckOutDate", "RoomType", "Guests", "NumRooms", "RatePlanID", "ratePlanId", "PromoCode", "promoCode")):
                        refreshed_booking = reservations_collection.find_one({"_id": res_id})
                        refreshed_pricing = _compute_pricing_snapshot(refreshed_booking) if refreshed_booking else None
                        if refreshed_pricing:
                            reservations_collection.update_one(
                                {"_id": res_id},
                                {"$set": {"Pricing": refreshed_pricing}},
                            )
                            reservation = reservations_collection.find_one({"_id": res_id})
                        else:
                            curp = (
                                refreshed_booking.get("Pricing")
                                if isinstance((refreshed_booking or {}).get("Pricing"), dict)
                                else {}
                            )
                            if refreshed_booking and not _pricing_snapshot_usable(curp):
                                try:
                                    reservations_collection.update_one(
                                        {"_id": res_id},
                                        {"$unset": {"Pricing": ""}},
                                    )
                                except Exception:
                                    pass
                                reservation = reservations_collection.find_one({"_id": res_id})
                    if update_payload.get("BookingState") in ["confirmed", "cancelled"]:
                        booking_state_template_sent = True
                    logger.info(f"✓ Reservation updated with: {list(update_payload.keys())}")
        else:
            if extracted_data.get("BookingState") == "confirmed":
                extracted_data["BookingState"] = BookingState.AWAITING_PAYMENT
                extracted_data.setdefault("PaymentStatus", "pending")
            # Create new reservation with non-null values only
            new_res = {
                "HotelID": hotel_id,
                "CustomerPhone": from_number,
                "BookingID": _generate_booking_id(),
                "BookingState": BookingState.NEW,
                "CreatedAt": now_ist(),
            }
            ident = _collect_persistent_guest_identity(
                conversation=conversation,
                reservation=reservation,
                hotel_id=str(hotel_id),
                phone=from_number,
            )
            if ident.get("GuestName") and not extracted_data.get("GuestName"):
                new_res["GuestName"] = ident.get("GuestName")
            if ident.get("GuestEmail") and not extracted_data.get("GuestEmail"):
                new_res["GuestEmail"] = ident.get("GuestEmail")
            for k, v in extracted_data.items():
                if v is not None:
                    new_res[k] = v
            res = reservations_collection.insert_one(new_res)
            reservation = new_res
            reservation["_id"] = res.inserted_id
            # Calculate final pricing snapshot immediately when enough booking fields are present.
            created_pricing = _compute_pricing_snapshot(reservation)
            if created_pricing:
                reservations_collection.update_one(
                    {"_id": res.inserted_id},
                    {"$set": {"Pricing": created_pricing}},
                )
                reservation["Pricing"] = created_pricing
            logger.info(f"New reservation created: {res.inserted_id}")
            if extracted_data.get("BookingState") in ["confirmed", "cancelled"]:
                update_reservation_data(res.inserted_id, extracted_data, is_meta=is_meta_channel)
                booking_state_template_sent = True

    if reservation and reservation.get("_id"):
        reservation = reservations_collection.find_one({"_id": reservation["_id"]}) or reservation
        # Poll backend (Razorpay) while awaiting payment so Guest_Order + Booking stay aligned.
        if str(reservation.get("BookingState") or "").lower() == BookingState.AWAITING_PAYMENT:
            _bid_poll = str(reservation.get("BookingID") or "").strip()
            if _bid_poll:
                try:
                    _poll_hid = str(
                        reservation.get("HotelID")
                        or reservation.get("hotel_id")
                        or reservation.get("hotelId")
                        or hotel_id
                        or ""
                    ).strip()
                    refresh_payment_status_via_backend(
                        _bid_poll,
                        hotel_id=_poll_hid or None,
                    )
                except Exception as poll_err:
                    logger.debug("Payment status refresh skipped: %s", poll_err)
                reservation = reservations_collection.find_one({"_id": reservation["_id"]}) or reservation
        reservation = _sync_payment_state_from_sources(reservation)
    _sync_ai_last_booking_snapshot(conversation, reservation)
    _sync_persistent_guest_identity(
        conversation=conversation,
        extracted_data=extracted_data,
        reservation=reservation,
        hotel_id=str(hotel_id),
        phone=from_number,
    )

    # Stage 3 deterministic gate: no free-form AI while finalizing booking/payment steps.
    try:
        s3_override = None
        if not _hotel_concierge_mode(hotel_id):
            s3_override = _enforce_stage3_deterministic_flow(
                reservation=reservation,
                message_text=message_text,
                intent=intent,
                conversation=conversation,
                hotel_id=str(hotel_id),
                customer_phone=from_number,
            )
        if s3_override:
            ai_response = s3_override
            if reservation and reservation.get("_id"):
                reservation = reservations_collection.find_one({"_id": reservation["_id"]}) or reservation
    except Exception as s3_err:
        logger.warning("Stage3 deterministic flow enforcement failed (non-fatal): %s", s3_err)
    if reservation and _user_asks_payment_status(message_text):
        if _reservation_payment_verified(reservation):
            bid = str(reservation.get("BookingID") or "").strip()
            hn = normalize_field(
                hotel_doc,
                ["HotelName", "hotel_name", "hotelName", "hotelname", "name"],
            ) or "our hotel"
            hn = _wa_safe_display_name(hn, "our hotel")
            ai_response = (
                f"Thank you for booking with {hn}. "
                f"Your payment is confirmed in our system, and your reservation"
                f"{f' ({bid})' if bid else ''} is fully confirmed. "
                "We look forward to hosting you and hope you enjoy your stay."
            )
        else:
            pay_status = _reservation_payment_status_label(reservation)
            ai_response = (
                f"I checked our system just now — payment status is *{pay_status}* (still pending/processing). "
                "Please wait a few minutes and share a payment reference if you have it; "
                "I will recheck immediately."
            )
    if (
        reservation
        and str(reservation.get("BookingState") or "").lower() == BookingState.AWAITING_PAYMENT
        and not _hotel_concierge_mode(hotel_id)
    ):
        # Always reconcile copy with the live link when awaiting payment (idempotent).
        ai_response = _append_payment_pending_context(
            ai_response, reservation, hotel_doc, hotel_id_for_link=str(hotel_id)
        )
    ai_response = _enforce_pricing_and_link_consistency(
        ai_response, reservation, str(hotel_id), message_text
    )
    ai_response = _sanitize_unpaid_confirmation_language(ai_response, reservation)
    ai_response = _enforce_promo_disclosure_policy(
        ai_response=ai_response,
        user_message=message_text,
        hotel_id=str(hotel_id),
        reservation=reservation,
    )
    ai_response = _enforce_discount_gate_policy(
        ai_response=ai_response,
        user_message=message_text,
    )
    if invalid_promo_line and (invalid_promo_line.strip() not in (ai_response or "")):
        ai_response = f"{invalid_promo_line}\n\n{(ai_response or '').strip()}"
    _applied_pc = str(extracted_data.get("PromoCode") or extracted_data.get("promoCode") or "").strip()
    if _applied_pc and not invalid_promo_line:
        _ack = (
            f"*Promo {_applied_pc}:* verified in our **Promotions** database — **discount applied** in the total below."
        )
        if _ack.strip() not in (ai_response or ""):
            ai_response = f"{_ack}\n\n{(ai_response or '').strip()}"
    try:
        if reservation and str(intent or "").lower().startswith("booking"):
            inv_alt = _build_inventory_alternative_text(
                hotel_id=str(hotel_id),
                reservation=reservation,
            )
            if inv_alt:
                ai_response = inv_alt
    except Exception as inv_alt_err:
        logger.debug("inventory alternative synthesis skipped: %s", inv_alt_err)
    ai_response = _append_dynamic_payment_link_on_request(
        ai_response,
        reservation,
        message_text,
        conversation,
        hotel_id=str(hotel_id),
    )
    if _should_append_pricing_total_footer(
        conversation, reservation, message_text, intent, extracted_data
    ):
        ai_response = _append_authoritative_pricing_total(ai_response, reservation)
        _fp = _booking_pricing_fingerprint(reservation)
        if _fp:
            try:
                conversations_collection.update_one(
                    {"_id": conversation["_id"]},
                    {"$set": {"last_pricing_footer_fingerprint": _fp}},
                )
            except Exception:
                pass
    # Only show promo-code prompt when dates are confirmed (avoid prompting during early info-gathering).
    if (
        _should_attach_pricing_footer(intent, message_text, extracted_data)
        and _reservation_has_confirmed_dates(reservation)
    ):
        ai_response = _append_promo_code_prompt(ai_response, reservation, hotel_id)

    msg_lower = message_text.lower()

    # Support escalation: notify staff / store support request but do NOT turn off AI here.
    # AI pauses when staff sets ai_enabled=False, bot_paused / human_takeover on the conversation,
    # or when a human last replied from the panel (see staff handoff above).
    unresolved_escalation = _should_escalate_unresolved_query(conversation, reservation)
    if unresolved_escalation:
        extracted_data = dict(extracted_data or {})
        extracted_data["EscalateToSupport"] = True
        extracted_data["EscalationCategory"] = "complaint"
        ai_response = (
            "I want to make sure this gets resolved quickly. "
            "I'm connecting you with a team member who can help better."
        )
    support_request_logged = False
    is_escalation = (
        intent == "Support.Escalate"
        or (extracted_data or {}).get("EscalateToSupport") is True
    )
    if is_escalation:
        custom_esc = (result or {}).get("escalation_guest_copy") or (extracted_data or {}).get(
            "EscalationGuestCopy"
        )
        cat = (extracted_data or {}).get("EscalationCategory") or ""
        if custom_esc:
            ai_response = custom_esc
        elif cat == "refund":
            ai_response = (
                "Please wait, our customer executive or support team will contact you shortly "
                "to assist with your request."
            )
        # else: keep model-generated ai_response (staff-like escalation copy)
        if cat != "refund":
            ai_response = _append_escalation_team_handoff(ai_response)
        logger.info("📌 Support escalation (AI-detected) — notifying staff; AI stays on for guest")
        category = (extracted_data or {}).get("EscalationCategory") or "extra_service"
        now_ts = now_ist()
        _track_analytics_event(
            hotel_id=str(hotel_id),
            customer_phone=from_number,
            stage="Escalation",
            event="escalation_triggered",
            payload={"category": category, "intent": intent, "unresolved_trigger": unresolved_escalation},
        )
        try:
            update_doc = {
                "$set": {
                    "LastActive": now_ts,
                    "last_escalation_at": now_ts,
                }
            }
            if category in ("refund", "complaint", "maintenance", "extra_service", "payment"):
                support_requests_collection.insert_one({
                    "HotelID": str(hotel_id),
                    "CustomerPhone": from_number,
                    "Type": category,
                    "Message": message_text,
                    "Timestamp": now_ts,
                    "ConversationId": conversation["_id"],
                    "Status": "open",
                })
                update_doc["$push"] = {
                    "Escalations": {
                        "type": category,
                        "message": message_text,
                        "timestamp": now_ts,
                    }
                }
                logger.info(f"📝 Stored support request: type={category}")
                support_request_logged = True
            conversations_collection.update_one({"_id": conversation["_id"]}, update_doc)
            if category == "emergency":
                conversations_collection.update_one(
                    {"_id": conversation["_id"]},
                    {"$set": {"ai_enabled": False, "LastActive": now_ts}},
                )
        except Exception as e:
            logger.error(f"Failed to store support request / pause chat: {e}")
        try:
            esc_result = create_escalation_from_bot(
                hotel_id=hotel_id,
                conversation_id=from_number,
                category=category,
                message_text=message_text,
            )
            logger.info(f"🧭 Escalation record synced: {esc_result}")
            support_request_logged = True
        except Exception as esc_err:
            logger.error(f"Failed to create Escalation from bot: {esc_err}")

    ai_response = _enforce_no_unverified_claims(
        ai_response,
        support_request_logged=support_request_logged,
    )

    # Guest journey stage + template plan (single source of truth before save/send).
    latest_reservation = reservation
    if latest_reservation and latest_reservation.get("_id"):
        latest_reservation = reservations_collection.find_one({"_id": latest_reservation["_id"]}) or latest_reservation

    journey_res: dict = {"updated": False}
    journey_secondary = None
    pending_journey = None
    try:
        journey_res = evaluate_and_track_guest_journey(
            hotel_id=str(hotel_id),
            customer_phone=from_number,
            conversation_id=from_number,
            user_message=message_text,
            intent=intent,
            ai_response=ai_response,
            reservation=latest_reservation,
            sender_id=to_number,
            is_escalation=is_escalation,
            skip_templates=bool(skip_db_templates or photo_requested or booking_state_template_sent),
        )
        if journey_res.get("primary_outbound_override"):
            ai_response = journey_res["primary_outbound_override"]
        journey_secondary = journey_res.get("secondary_outbound")
        pending_journey = journey_res.get("pending_template")
    except Exception as jr_err:
        logger.warning("Guest journey evaluation failed (non-fatal): %s", jr_err)
        journey_res = {"updated": False}

    # ============================================================
    # AUTO-SEND booking_details TEMPLATE when user asks for it
    # (Meta channel only)
    # ============================================================
    BOOKING_DETAILS_KEYWORDS = [
        # English - direct
        "booking details", "my booking", "reservation details",
        "my reservation", "show booking", "booking status",
        "what's my booking", "whats my booking", "show my reservation",
        "my room details", "booking info", "reservation info",
        "check my booking", "view booking", "see my booking",
        "booking id", "confirm details", "my stay details",
        # English - natural / casual
        "my bookings", "my reservations", "my stay",
        "what did i book", "did i book", "show me my",
        "what's my reservation", "whats my reservation",
        "reservation status", "current booking", "active booking",
        "i want to know about my booking", "tell me about my booking",
        "check reservation", "find my booking", "look up my booking",
        "booking summary", "reservation summary", "stay summary",
        "show reservation", "view reservation", "see reservation",
        "hotel booking", "room booking", "my room",
    ]

    # Withdraw/cancel a previous service request (e.g. "no need uber now", "cancel that request")
    withdraw_subject = (extracted_data or {}).get("WithdrawSubject") or ""
    if (extracted_data or {}).get("WithdrawServiceRequest") and withdraw_subject:
        try:
            subject_escaped = str(withdraw_subject).strip()
            if subject_escaped:
                # Find most recent open extra_service request whose message contains this subject
                to_withdraw = support_requests_collection.find_one(
                    {
                        "ConversationId": conversation["_id"],
                        "Type": "extra_service",
                        "Status": "open",
                        "Message": {"$regex": subject_escaped, "$options": "i"},
                    },
                    sort=[("Timestamp", -1)],
                )
                if to_withdraw and to_withdraw.get("_id"):
                    support_requests_collection.update_one(
                        {"_id": to_withdraw["_id"]},
                        {"$set": {"Status": "withdrawn", "WithdrawnAt": now_ist()}},
                    )
                    logger.info(f"📌 Withdrew support request matching: {subject_escaped}")
        except Exception as e:
            logger.error(f"Failed to withdraw support request: {e}")

    wants_booking_details = any(kw in msg_lower for kw in BOOKING_DETAILS_KEYWORDS)
    booking_details_sent = False

    # Do NOT send booking details when guest is cancelling or reverting cancellation
    is_cancel_or_revert = intent in ("Booking.Cancel", "Booking.RevertCancellation")
    if (
        wants_booking_details
        and is_meta_channel
        and not is_escalation
        and not is_cancel_or_revert
        and not whatsapp_templates_paused()
    ):
        logger.info("📋 User asked for booking details — checking for active reservation...")

        # Look for the most relevant booking. If multiple exist, prefer upcoming confirmed.
        active_res = _resolve_booking_for_action(
            action="details",
            hotel_id=hotel_id,
            customer_phone=from_number,
            extracted_data=extracted_data or {},
            message_text=message_text,
            fallback_reservation=reservation,
        )

        if active_res and active_res.get("CheckInDate"):
            try:
                hotel_name = normalize_field(hotel_doc, ["HotelName", "hotel_name", "hotelName", "hotelname"]) or "Hotel"
                guest_name = normalize_field(active_res, ["GuestName", "guestName", "guest_name", "CustomerName"]) or "Guest"

                success = send_booking_details_template(
                    to_number  = from_number,
                    guest_name = guest_name,
                    hotel_name = hotel_name,
                    check_in   = str(active_res.get("CheckInDate", "TBD")),
                    check_out  = str(active_res.get("CheckOutDate", "TBD")),
                    room_type  = str(active_res.get("RoomType", "Standard Room")),
                    guests     = str(active_res.get("Guests", "1")),
                    hotel_id   = hotel_id,
                )

                if success:
                    logger.info(f"✅ Booking details template sent to {from_number}")
                    booking_details_sent = True
                else:
                    logger.warning(f"⚠️ Booking details template failed for {from_number}")

            except Exception as e:
                logger.error(f"Booking details template error: {e}")
        else:
            logger.info(f"ℹ️ No confirmed reservation found for {from_number} — skipping template")

    # Decide whether we send a plain-text reply (vs Meta template only) — then merge payment into one bubble if configured.
    _just_confirmed = is_meta_channel and booking_state_template_sent
    should_send_primary = not (_just_confirmed or booking_details_sent)
    if is_escalation and ((extracted_data or {}).get("EscalationCategory") == "emergency"):
        # Full human takeover for emergency/safety.
        should_send_primary = False
    payment_inline_merged = False
    if not should_send_primary:
        journey_secondary = None
        pending_journey = None
    if should_send_primary:
        ai_response, payment_inline_merged = _merge_payment_link_into_main_reply(
            ai_response,
            latest_reservation,
            hotel_doc,
            str(hotel_id),
            from_number,
            is_meta_channel,
        )

    if latest_reservation and latest_reservation.get("_id"):
        latest_reservation = reservations_collection.find_one({"_id": latest_reservation["_id"]}) or latest_reservation
    if not _hotel_concierge_mode(hotel_id):
        ai_response = _append_payment_pending_context(
            ai_response,
            latest_reservation or reservation,
            hotel_doc,
            hotel_id_for_link=str(hotel_id),
        )

    # Keep profile metadata synchronized with latest booking data (final outbound text).
    try:
        upsert_guest_profile(
            hotel_id=hotel_id,
            phone=from_number,
            conversation_id=from_number,
            guest_name=(extracted_data or {}).get("GuestName"),
            guest_email=(extracted_data or {}).get("GuestEmail"),
            intent=intent,
            last_user_message=message_text,
            last_bot_message=ai_response,
            reservation=latest_reservation,
        )
    except Exception as profile_sync_err:
        logger.warning(f"Profile sync (post-booking-update) failed: {profile_sync_err}")

    # Save bot response (matches what we send to WhatsApp)
    bot_message = {
        "role": "bot",
        "text": ai_response,
        "timestamp": now_ist(),
        "cx_page": cx_page,
        "intent": intent,
        "seen": False,
        "translated": False,
        "message_id": str(uuid.uuid4()),
    }
    set_doc = {
        "Category": intent,
        "LastActive": now_ist(),
    }
    # Stage 2 lead qualification score/tier update.
    try:
        lead_score, lead_tier, lead_meta = _compute_lead_score(
            hotel_id=str(hotel_id),
            customer_phone=from_number,
            intent=intent,
            message_text=message_text,
            extracted_data=extracted_data,
            conversation=conversation,
            reservation=latest_reservation,
            ai_response=ai_response,
        )
        set_doc["lead_score"] = lead_score
        set_doc["lead_tier"] = lead_tier
        set_doc["lead_signals"] = lead_meta.get("signals", [])
        set_doc["lead_updated_at"] = now_ist()
        set_doc["inquiry_status"] = lead_meta.get("inquiry_status", "Active")
    except Exception as lead_err:
        logger.warning("Lead scoring failed (non-fatal): %s", lead_err)

    # Stage 1 follow-up activation when pricing was shown and lead did not close yet.
    try:
        pricing_seen = _looks_like_pricing_turn(intent, ai_response, message_text, extracted_data)
        if pricing_seen and not _is_not_interested_text(message_text):
            n = now_ist()
            set_doc["inquiry_followup"] = {
                "active": True,
                "step": 0,
                "activated_at": n,
                "last_guest_reply_at": n,
                "next_due_at": n + timedelta(minutes=INQUIRY_FOLLOWUP_DELAYS_MINUTES[0]),
            }
    except Exception as fu_arm_err:
        logger.warning("Inquiry follow-up activation failed (non-fatal): %s", fu_arm_err)
    conversations_collection.update_one(
        {"_id": conversation["_id"]},
        {
            "$push": {"Messages": bot_message},
            "$set": set_doc,
        },
    )

    if not should_send_primary:
        if _just_confirmed:
            logger.info("📨 Template sent for confirmation — suppressing duplicate Gemini text reply")
        elif booking_details_sent:
            logger.info("📨 Template sent for booking details — suppressing duplicate CX text reply")

    # Build outbound queue with strict dedupe to prevent conflicting/irrelevant double replies.
    try:
        allow_secondary = os.getenv("ENABLE_SECONDARY_OUTBOUND", "false").lower() in ("1", "true", "yes")
    except Exception:
        allow_secondary = False
    outbound_queue = _build_outbound_queue(
        primary_text=ai_response,
        secondary_text=journey_secondary,
        should_send_primary=should_send_primary,
        allow_secondary=allow_secondary,
    )

    primary_ok = False
    secondary_ok = True
    sent_secondary_text = ""
    for idx, outbound_text in enumerate(outbound_queue):
        if not _should_send_outbound_message(conversation, outbound_text):
            logger.info("🛑 Suppressed duplicate outbound message within dedupe window")
            continue
        logger.info("📤 Sending outbound message %s/%s", idx + 1, len(outbound_queue))
        sent_ok = send_whatsapp_message(
                to_number=from_number,
                message_body=outbound_text,
                sender_id=to_number,
                hotel_doc=hotel_doc,
            )
        # sent_ok might be a message ID (string) or boolean
        provider_msg_id = sent_ok if isinstance(sent_ok, str) else None
        sent_ok = bool(sent_ok)
        if idx == 0:
            primary_ok = sent_ok
            if sent_ok:
                try:
                    push_data = {
                        "outbound_dedupe.last_fingerprint": _outbound_fingerprint(outbound_text),
                        "outbound_dedupe.last_sent_at": now_ist(),
                    }
                    update_op = {"$set": push_data}
                    if provider_msg_id:
                        update_op["$push"] = {"processed_message_ids": {"$each": [provider_msg_id], "$slice": -100}}
                    
                    conversations_collection.update_one(
                        {"_id": conversation["_id"]},
                        update_op
                    )
                    conversation.setdefault("outbound_dedupe", {})
                    conversation["outbound_dedupe"]["last_fingerprint"] = _outbound_fingerprint(outbound_text)
                    conversation["outbound_dedupe"]["last_sent_at"] = now_ist()
                except Exception as d_err:
                    logger.warning("Outbound dedupe state update failed: %s", d_err)
            if payment_inline_merged and latest_reservation and latest_reservation.get("_id"):
                try:
                    lock_id = str(latest_reservation.get("_payment_link_lock_id") or "").strip()
                    pay_url = str(latest_reservation.get("_payment_link_url") or "").strip()
                    if primary_ok and lock_id:
                        if not pay_url:
                            import re as _re_pay

                            m = _re_pay.search(r"https?://[^\s]+", outbound_text or "")
                            if m:
                                pay_url = m.group(0)
                        reservations_collection.update_one(
                            {
                                "_id": latest_reservation["_id"],
                                "PaymentLinkSendLockId": lock_id,
                            },
                            {
                                "$set": {
                                    "PaymentLinkWhatsAppSentAt": now_ist(),
                                    "LastPaymentLinkUrl": pay_url,
                                },
                                "$unset": {
                                    "PaymentLinkSendLockId": "",
                                    "PaymentLinkSendLockAt": "",
                                    "PaymentLinkSendLockBy": "",
                                },
                            },
                        )
                    elif lock_id:
                        _release_payment_link_send_lock(latest_reservation["_id"], lock_id)
                except Exception as pay_mark_err:
                    logger.warning("Payment inline DB mark failed: %s", pay_mark_err)
        else:
            secondary_ok = secondary_ok and sent_ok
            if sent_ok:
                try:
                    conversations_collection.update_one(
                        {"_id": conversation["_id"]},
                        {
                            "$set": {
                                "outbound_dedupe.last_fingerprint": _outbound_fingerprint(outbound_text),
                                "outbound_dedupe.last_sent_at": now_ist(),
                            }
                        },
                    )
                    conversation.setdefault("outbound_dedupe", {})
                    conversation["outbound_dedupe"]["last_fingerprint"] = _outbound_fingerprint(outbound_text)
                    conversation["outbound_dedupe"]["last_sent_at"] = now_ist()
                except Exception as d_err:
                    logger.warning("Outbound dedupe state update failed: %s", d_err)
                sent_secondary_text = outbound_text
                try:
                    bot_msg2 = {
                        "role": "bot",
                        "text": outbound_text,
                        "timestamp": now_ist(),
                        "cx_page": cx_page,
                        "intent": intent,
                        "seen": False,
                        "translated": False,
                        "message_id": str(uuid.uuid4()),
                        "journeyStageTemplate": True,
                    }
                    conversations_collection.update_one(
                        {"_id": conversation["_id"]},
                        {"$push": {"Messages": bot_msg2}, "$set": {"LastActive": now_ist()}},
                    )
                except Exception as j2_err:
                    logger.warning("Failed to append secondary outbound message: %s", j2_err)

    # Razorpay payment link via StayChat-Backend + optional second WhatsApp.
    try:
        allow_separate_payment = os.getenv("ENABLE_SEPARATE_PAYMENT_WHATSAPP", "true").lower() in (
            "1",
            "true",
            "yes",
        )
        pay_res = reservation
        if pay_res and pay_res.get("_id"):
            pay_res = reservations_collection.find_one({"_id": pay_res["_id"]}) or pay_res
        if allow_separate_payment and not payment_inline_merged:
            _maybe_send_whatsapp_payment_link(
                reservation=pay_res,
                hotel_id=str(hotel_id),
                hotel_doc=hotel_doc,
                from_number=from_number,
                to_number=to_number,
                is_meta_channel=is_meta_channel,
                primary_bot_text=ai_response,
            )
    except Exception as pay_wa_err:
        logger.warning(f"Payment link WhatsApp send failed (non-fatal): {pay_wa_err}")

    # Finalize guest journey template tracking + conversation stage
    try:
        if journey_res.get("updated"):
            mode = journey_res.get("journey_template_mode") or "replace"
            tpl_ok = True
            if pending_journey:
                if mode == "replace":
                    tpl_ok = bool(primary_ok)
                else:
                    tpl_ok = bool(primary_ok and secondary_ok)
            final_text = ai_response
            if sent_secondary_text and secondary_ok:
                final_text = f"{ai_response}\n\n{sent_secondary_text}"
            finalize_guest_journey_template_delivery(
                hotel_id=str(hotel_id),
                conversation_id=from_number,
                pending_template=pending_journey if pending_journey else None,
                delivery_success=tpl_ok if pending_journey else True,
                final_bot_message_text=final_text,
            )
            conversations_collection.update_one(
                {"_id": conversation["_id"]},
                {"$set": {"GuestJourneyStage": journey_res.get("stage")}},
            )
            logger.info(
                "🧭 Journey stage=%s template_mode=%s tpl_ok=%s",
                journey_res.get("stage"),
                mode,
                tpl_ok,
            )
    except Exception as journey_err:
        logger.warning(f"Guest journey finalize failed (non-fatal): {journey_err}")

    try:
        created_tasks = sync_chat_tasks_for_conversation(hotel_id, from_number)
        if created_tasks:
            logger.info(f"📋 Synced {len(created_tasks)} task(s) from chat")
    except Exception as task_sync_err:
        logger.warning(f"Task sync from chat failed (non-fatal): {task_sync_err}")

    logger.info("✅ Message processed successfully")
    logger.info("=" * 60)

    return '', 200


# ============================================
# ADMIN PANEL API ENDPOINTS
# ============================================

# ========================================
# API: Get list of chats from MongoDB (RECOMMENDED - Works on Railway)
# ========================================
@app.route('/api/hotel/<hotel_id>/chats', methods=['GET'])
def get_chats_from_db(hotel_id):
    """Get list of chats from MongoDB conversations collection"""
    try:
        logger.info(f"📋 Fetching chats from DB for hotel {hotel_id}")

        # Find all conversations for this hotel
        conversations = list(conversations_collection.find({
            "HotelID": str(hotel_id),
            "Status": "active"
        }).sort("LastActive", -1))  # Sort by most recent first

        chats = []
        for conv in conversations:
            messages = conv.get("Messages", [])

            # Get last message
            last_message = messages[-1] if messages else None
            last_message_text = ""
            last_message_time = None

            if last_message:
                last_message_text = last_message.get("text", "")
                last_message_time = last_message.get("timestamp")

            # Format timestamp
            timestamp_str = ""
            if last_message_time:
                if isinstance(last_message_time, datetime):
                    timestamp_str = last_message_time.strftime("%d %b")
                else:
                    timestamp_str = str(last_message_time)

            # Count unread messages (messages from user that came after last bot/agent message)
            unread_count = 0
            for msg in reversed(messages):
                if msg.get("role") == "user":
                    unread_count += 1
                elif msg.get("role") in ["bot", "agent"]:
                    break

            chat_obj = {
                "phone": conv.get("CustomerPhone"),
                "name": conv.get("CustomerPhone"),  # You can enhance this with actual names if stored
                "last_message": last_message_text[:50] + "..." if len(last_message_text) > 50 else last_message_text,
                "timestamp": timestamp_str,
                "unread": unread_count,
                "category": conv.get("Category", "General"),
                "last_active": conv.get("LastActive").isoformat() if conv.get("LastActive") else None
            }
            chats.append(chat_obj)

        logger.info(f"✅ Found {len(chats)} chats from DB")

        return jsonify({
            "success": True,
            "hotel_id": hotel_id,
            "chats": chats,
            "stats": {
                "chats_count": len(chats),
                "source": "mongodb"
            }
        }), 200

    except Exception as e:
        logger.error(f"Error fetching chats from DB: {e}")
        import traceback
        traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500


# ========================================
# API: Get list of chats from ComBot (May not work on Railway due to network restrictions)
# ========================================
@app.route('/api/hotel/<hotel_id>/combot/chats', methods=['GET'])
def get_combot_chats(hotel_id):
    """Fetch list of WhatsApp chats from ComBot API"""
    try:
        logger.info(f"📋 Fetching ComBot chats for hotel {hotel_id}")

        # Get hotel to find WhatsApp number
        hotel = find_by_hotel_id(hotels, str(hotel_id))

        if not hotel:
            logger.error(f"❌ Hotel {hotel_id} not found")
            return jsonify({"success": False, "error": "Hotel not found"}), 404

        whatsapp_number = normalize_field(hotel, ['WhatsAppNumber', 'whatsapp_number', 'phoneNumber', 'phone_number'])

        if not whatsapp_number:
            logger.error(f"❌ No WhatsApp number configured for hotel {hotel_id}")
            return jsonify({"success": False, "error": "No WhatsApp number configured"}), 400

        # Get ComBot credentials
        combot_api_key = os.getenv('COMBOT_API_TOKEN')
        combot_sender_id = whatsapp_number  # Use hotel's WhatsApp number as sender ID

        if not combot_api_key:
            logger.error("❌ COMBOT_API_TOKEN not configured")
            return jsonify({"success": False, "error": "ComBot API key not configured"}), 500

        # Call ComBot API
        url = f"https://api.combot.app/v1/send/whatsapp/{combot_sender_id}/stats"
        headers = {
            "Authorization": f"Bearer {combot_api_key}",
            "Content-Type": "application/json"
        }

        logger.info(f"🌐 Calling ComBot API: {url}")
        response = requests.get(url, headers=headers, timeout=10)

        if response.status_code == 200:
            data = response.json()
            logger.info(f"✅ ComBot API success: {len(data.get('chats', []))} chats found")

            return jsonify({
                "success": True,
                "hotel_id": hotel_id,
                "whatsapp_number": whatsapp_number,
                "chats": data.get("chats", []),
                "stats": {
                    "chats_count": data.get("chats_count", 0),
                    "messages_today": data.get("messages_today", 0),
                    "pin_enabled": data.get("pin_enabled", True),
                    "weekly_otp_verified": data.get("weekly_otp_verified", True),
                    "phone_number": data.get("phone_number"),
                    "verified": data.get("verified", True)
                }
            }), 200
        else:
            logger.error(f"ComBot API Error: {response.status_code} - {response.text}")
            return jsonify({
                "success": False,
                "error": f"ComBot API returned {response.status_code}"
            }), response.status_code

    except Exception as e:
        logger.error(f"Error fetching WhatsApp chats: {e}")
        import traceback
        traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chat/<phone>/messages', methods=['GET'])
def get_messages(hotel_id, phone):
    """Get chat history"""
    try:
        conversation = conversations_collection.find_one({
            "HotelID": str(hotel_id),
            "CustomerPhone": phone
        })

        if not conversation:
            return jsonify({
                "success": True,
                "messages": [],
                "total": 0,
                "phone_number": phone,
                "hotel_id": hotel_id
            }), 200

        messages = conversation.get("Messages", [])
        limit = request.args.get('limit', type=int)

        if limit:
            messages = messages[-limit:]

        return jsonify({
            "success": True,
            "messages": messages,
            "total": len(conversation.get("Messages", [])),
            "phone_number": phone,
            "hotel_id": hotel_id,
            "conversation_id": str(conversation["_id"]),
            "category": conversation.get("Category", "General"),
            "last_active": conversation.get("LastActive")
        }), 200

    except Exception as e:
        logger.error(f"Get messages error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/guest-journey/<phone>', methods=['GET'])
def get_guest_journey(hotel_id, phone):
    """Fetch journey state for a guest conversation."""
    try:
        doc = guest_journey_collection.find_one({
            "hotelId": str(hotel_id),
            "$or": [
                {"customerPhone": str(phone)},
                {"conversationId": str(phone)},
            ]
        })
        if not doc:
            return jsonify({"success": False, "error": "Journey not found"}), 404
        doc["_id"] = str(doc["_id"])
        return jsonify({"success": True, "journey": doc}), 200
    except Exception as e:
        logger.error(f"Get guest journey error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/guest-journey/<phone>/timeline', methods=['GET'])
def get_guest_journey_timeline(hotel_id, phone):
    """Fetch compact journey timeline for panel cards/charts."""
    try:
        doc = guest_journey_collection.find_one({
            "hotelId": str(hotel_id),
            "$or": [
                {"customerPhone": str(phone)},
                {"conversationId": str(phone)},
            ]
        })
        if not doc:
            return jsonify({"success": False, "error": "Journey not found"}), 404

        def _iso(v):
            return v.isoformat() if hasattr(v, "isoformat") else v

        stage_history = []
        for e in doc.get("stageHistory") or []:
            stage_history.append({
                "stage": e.get("stage"),
                "at": _iso(e.get("at")),
                "source": e.get("source"),
                "confidence": e.get("confidence"),
                "intent": e.get("intent"),
            })

        template_history = []
        for e in doc.get("templateHistory") or []:
            template_history.append({
                "stage": e.get("stage"),
                "at": _iso(e.get("at")),
                "status": e.get("status"),
                "templateId": e.get("templateId"),
                "shortcut": e.get("shortcut"),
                "name": e.get("name"),
            })

        return jsonify({
            "success": True,
            "hotelId": str(hotel_id),
            "phone": str(phone),
            "currentStage": doc.get("currentStage"),
            "stageIndex": doc.get("stageIndex"),
            "status": doc.get("status"),
            "activeBookingId": doc.get("activeBookingId"),
            "stageHistory": stage_history,
            "templateHistory": template_history,
        }), 200
    except Exception as e:
        logger.error(f"Get guest journey timeline error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/guest-journey/<phone>/recompute', methods=['POST'])
def recompute_guest_journey(hotel_id, phone):
    """
    Force recompute journey stage.
    Body:
    {
      "message": "optional custom user message",
      "intent": "optional intent (default: General)",
      "apply": true/false (default true)
    }
    """
    try:
        data = request.json or {}
        apply_changes = bool(data.get("apply", True))
        supplied_message = str(data.get("message") or "").strip()
        supplied_intent = str(data.get("intent") or "").strip() or "General"

        conv = conversations_collection.find_one({
            "HotelID": str(hotel_id),
            "CustomerPhone": str(phone),
        })

        if not conv and not supplied_message:
            return jsonify({
                "success": False,
                "error": "Conversation not found and no message provided"
            }), 404

        # Use latest user message as default probe text
        probe_message = supplied_message
        if not probe_message and conv:
            msgs = conv.get("Messages") or []
            for m in reversed(msgs):
                if str(m.get("role")) == "user" and m.get("text"):
                    probe_message = str(m.get("text"))
                    break
        if not probe_message:
            probe_message = "guest journey recompute"

        # Pick most relevant booking context
        reservation = _resolve_booking_for_action(
            action="details",
            hotel_id=str(hotel_id),
            customer_phone=str(phone),
            extracted_data={},
            message_text=probe_message,
            fallback_reservation=None,
        )

        if apply_changes:
            result = evaluate_and_track_guest_journey(
                hotel_id=str(hotel_id),
                customer_phone=str(phone),
                conversation_id=str(phone),
                user_message=probe_message,
                intent=supplied_intent,
                ai_response="",
                reservation=reservation,
                sender_id=None,
                is_escalation=False,
            )
        else:
            inferred = infer_guest_journey_stage(
                user_message=probe_message,
                intent=supplied_intent,
                reservation=reservation,
            )
            result = {
                "updated": False,
                "dryRun": True,
                "stage": inferred.get("stage"),
                "infer": inferred,
            }

        return jsonify({
            "success": True,
            "apply": apply_changes,
            "input": {
                "message": probe_message,
                "intent": supplied_intent,
                "hasReservation": bool(reservation),
                "bookingId": (reservation or {}).get("BookingID"),
            },
            "result": result,
        }), 200
    except Exception as e:
        logger.error(f"Recompute guest journey error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chat/<phone>/send', methods=['POST'])
def send_message_to_customer(hotel_id, phone):
    """Send message to customer (WhatsApp or SMS)"""
    try:
        # FIX: use force=True so it works even if Content-Type header is missing
        data = request.get_json(force=True, silent=True) or {}
        message_text = data.get('text')
        message_type = data.get('type', 'whatsapp')  # 'whatsapp' or 'sms'

        # Get hotel info (all common hotel id field names + int/string)
        hotel_doc = find_by_hotel_id(hotels, str(hotel_id))

        if not hotel_doc:
            return jsonify({"error": "Hotel not found"}), 404

        hotel_number = str(normalize_field(hotel_doc, ['WhatsAppNumber', 'whatsapp_number', 'meta_number', 'phoneNumber', 'phone_number']) or '')

        # Format phone numbers
        if not phone.startswith('+'):
            phone = '+' + phone
        if hotel_number and not hotel_number.startswith('+'):
            hotel_number = '+' + hotel_number

        # Send message based on type
        if message_type == 'sms':
            # ✅ Use the dedicated SMS number from env, NOT the WhatsApp number
            sms_from = os.getenv('TWILIO_PHONE_NUMBER', '')
            if sms_from and not sms_from.startswith('+'):
                sms_from = '+' + sms_from
            send_sms_twilio(
                to_number=phone,
                from_number=sms_from,
                message=message_text
            )
        else:
            # Send via WhatsApp (existing logic)
            from tools.whatsapp_tools import send_whatsapp_message
            sent_result = send_whatsapp_message(
                to_number=phone.replace('+', ''),
                message_body=message_text,
                sender_id=hotel_number
            )
            meta_id = sent_result if isinstance(sent_result, str) else None

        # Save to database and turn off bot for this chat (staff has taken over)
        now_ist_val = now_ist()
        message_obj = {
            "role": "agent",
            "text": message_text,
            "timestamp": now_ist_val,
            "seen": False,
            "translated": False,
            "message_id": str(uuid.uuid4())
        }

        set_op = {
                    "UpdatedAt": now_ist_val,
                    "ai_enabled": False,
                    "last_agent_message_at": now_ist_val,
                }
        push_op = {"Messages": message_obj}
        if meta_id:
            push_op["processed_message_ids"] = {"$each": [meta_id], "$slice": -100}

        conversations_collection.update_one(
            {"HotelID": hotel_id, "CustomerPhone": phone.replace('+', '')},
            {
                "$push": push_op,
                "$set": set_op
            },
            upsert=True
        )

        return jsonify({
            "success": True,
            "hotel_id": hotel_id,
            "phone_number": phone,
            "message": message_obj,
            "type": message_type
        }), 200

    except Exception as e:
        logger.error(f"Send message error: {e}")
        return jsonify({"error": str(e)}), 500



@app.route('/api/hotel/<hotel_id>/chat/<phone>/images', methods=['POST'])
def send_images_to_customer(hotel_id, phone):
    """Send hotel images to customer (WhatsApp only)"""
    try:
        data = request.json or {}
        # Allow 'query' to simulate user request (e.g. "pool", "room")
        # Default to "photos" to trigger generic photo intent
        query = data.get('query', 'photos')
        limit = data.get('limit', 3)

        # Get hotel to confirm existence & get sender ID (WhatsApp number)
        hotel_doc = find_by_hotel_id(hotels, str(hotel_id))

        if not hotel_doc:
            return jsonify({"success": False, "error": "Hotel not found"}), 404

        # Use normalized helper for finding the source number
        hotel_number = str(normalize_field(hotel_doc, ['WhatsAppNumber', 'whatsapp_number', 'phoneNumber', 'phone_number']) or '')

        # Format customer phone
        if not phone.startswith('+'):
            phone = '+' + phone

        # Call the tool
        result = send_hotel_photos(
            to_number=phone,
            hotel_id=str(hotel_id),
            user_message=query,   # acts as intent trigger
            sender_id=hotel_number,
            max_photos=limit
        )

        return jsonify({
            "success": result["sent"],
            "count": result["count"],
            "sent_photos": result["photos"],
            "intent_detected": result["intent"]
        }), 200

    except Exception as e:
        logger.error(f"Send images error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/booking/<booking_id>/notify', methods=['POST'])
def notify_booking_sms(hotel_id, booking_id):
    """Send SMS notification when booking is confirmed or cancelled"""
    try:
        from bson import ObjectId
        from tools.sms_tools import send_booking_sms

        # Prefer BookingID (public-facing), but support legacy ObjectId lookups too
        booking = reservations_collection.find_one({"BookingID": str(booking_id)})
        if not booking:
            try:
                booking = reservations_collection.find_one({"_id": ObjectId(booking_id)})
            except Exception:
                booking = None
        if not booking:
            return jsonify({"error": "Booking not found"}), 404

        hotel_doc = find_by_hotel_id(hotels, str(hotel_id))
        if not hotel_doc:
            return jsonify({"error": "Hotel not found"}), 404

        hotel_name = normalize_field(hotel_doc, ["HotelName", "hotel_name", "hotelname"]) or "the hotel"
        customer_phone = booking.get("CustomerPhone")
        booking_state = booking.get("BookingState")

        if not customer_phone:
            return jsonify({"error": "No customer phone in booking"}), 400

        send_booking_sms(
            to_number=customer_phone,
            hotel_name=hotel_name,
            booking_state=booking_state,
            check_in=str(booking.get("CheckInDate", "")),
            check_out=str(booking.get("CheckOutDate", "")),
            room_type=booking.get("RoomType")
        )

        return jsonify({"success": True, "notified": customer_phone, "state": booking_state}), 200

    except Exception as e:
        logger.error(f"Booking notify error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/booking/<booking_id>', methods=['GET'])
@app.route('/api/booking/<booking_id>', methods=['GET'])
def get_booking_by_id(booking_id, hotel_id=None):
    """Fetch booking details by BookingID."""
    try:
        query = {"BookingID": str(booking_id).upper()}
        if hotel_id is not None:
            query["HotelID"] = str(hotel_id)

        booking = reservations_collection.find_one(query)
        if not booking:
            return jsonify({"success": False, "error": "Booking not found"}), 404

        pricing = booking.get("Pricing") if isinstance(booking.get("Pricing"), dict) else None
        if not pricing:
            computed_pricing = _compute_pricing_snapshot(booking)
            if computed_pricing:
                reservations_collection.update_one(
                    {"_id": booking["_id"]},
                    {"$set": {"Pricing": computed_pricing}},
                )
                pricing = computed_pricing

        response = {
            "success": True,
            "booking": {
                "booking_id": booking.get("BookingID"),
                "hotel_id": str(booking.get("HotelID", "")),
                "customer_phone": booking.get("CustomerPhone"),
                "guest_name": booking.get("GuestName") or booking.get("guestName"),
                "guest_email": booking.get("GuestEmail") or booking.get("guest_email"),
                "check_in_date": booking.get("CheckInDate"),
                "check_out_date": booking.get("CheckOutDate"),
                "guests": booking.get("Guests"),
                "room_type": booking.get("RoomType"),
                "booking_state": booking.get("BookingState"),
                "pricing": pricing,
                "created_at": booking.get("CreatedAt").isoformat() if booking.get("CreatedAt") else None,
            }
        }
        return jsonify(response), 200
    except Exception as e:
        logger.error(f"Get booking by id error: {e}")
        return jsonify({"success": False, "error": str(e)}), 500


# ============================================
# MESSAGE STATUS APIs (seen & translated)
# ============================================

@app.route('/api/hotel/<hotel_id>/chat/<phone>/mark-seen', methods=['POST'])
def mark_messages_seen(hotel_id, phone):
    """Mark all messages in a conversation as seen"""
    try:
        result = conversations_collection.update_one(
            {"HotelID": str(hotel_id), "CustomerPhone": phone},
            {"$set": {"Messages.$[].seen": True}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "error": "Conversation not found"}), 404

        return jsonify({
            "success": True,
            "hotel_id": hotel_id,
            "phone": phone,
            "messages_updated": result.modified_count
        }), 200

    except Exception as e:
        logger.error(f"Mark seen error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chat/<phone>/mark-translated', methods=['POST'])
def mark_messages_translated(hotel_id, phone):
    """Mark all messages in a conversation as translated"""
    try:
        result = conversations_collection.update_one(
            {"HotelID": str(hotel_id), "CustomerPhone": phone},
            {"$set": {"Messages.$[].translated": True}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "error": "Conversation not found"}), 404

        return jsonify({
            "success": True,
            "hotel_id": hotel_id,
            "phone": phone,
            "messages_updated": result.modified_count
        }), 200

    except Exception as e:
        logger.error(f"Mark translated error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chat/<phone>/message/<int:msg_index>/seen', methods=['PATCH'])
def toggle_single_message_seen(hotel_id, phone, msg_index):
    """Toggle seen true/false on a single message by its index"""
    try:
        data = request.json or {}
        seen_value = data.get("seen", True)

        field = f"Messages.{msg_index}.seen"
        result = conversations_collection.update_one(
            {"HotelID": str(hotel_id), "CustomerPhone": phone},
            {"$set": {field: seen_value}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "error": "Conversation not found"}), 404

        return jsonify({
            "success": True,
            "msg_index": msg_index,
            "seen": seen_value
        }), 200

    except Exception as e:
        logger.error(f"Toggle seen error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chat/<phone>/message/<int:msg_index>/translated', methods=['PATCH'])
def toggle_single_message_translated(hotel_id, phone, msg_index):
    """Toggle translated true/false on a single message by its index"""
    try:
        data = request.json or {}
        translated_value = data.get("translated", True)

        field = f"Messages.{msg_index}.translated"
        result = conversations_collection.update_one(
            {"HotelID": str(hotel_id), "CustomerPhone": phone},
            {"$set": {field: translated_value}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "error": "Conversation not found"}), 404

        return jsonify({
            "success": True,
            "msg_index": msg_index,
            "translated": translated_value
        }), 200

    except Exception as e:
        logger.error(f"Toggle translated error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chats/unseen', methods=['GET'])
def get_unseen_conversations(hotel_id):
    """Get all conversations that have at least one unseen message"""
    try:
        convs = conversations_collection.find({
            "HotelID": str(hotel_id),
            "Messages": {"$elemMatch": {"seen": False}}
        })

        results = []
        for c in convs:
            msgs = c.get("Messages", [])
            unseen_count = sum(1 for m in msgs if not m.get("seen", True))
            results.append({
                "conversation_id": str(c["_id"]),
                "phone": c.get("CustomerPhone"),
                "unseen_count": unseen_count,
                "last_active": c.get("LastActive"),
                "category": c.get("Category")
            })

        return jsonify({
            "success": True,
            "hotel_id": hotel_id,
            "total_unseen_conversations": len(results),
            "conversations": results
        }), 200

    except Exception as e:
        logger.error(f"Unseen conversations error: {e}")
        return jsonify({"error": str(e)}), 500


# ============================================================
# AI / AUTOMATION TOGGLE ROUTES
# ============================================================

# ────────────────────────────────────────────────────────────
# GET: Full status for a hotel (used by frontend on page load)
# ────────────────────────────────────────────────────────────
@app.route('/api/hotel/<hotel_id>/ai-status', methods=['GET'])
def get_ai_status(hotel_id):
    """
    Returns current AI/Automation toggle states for a hotel.
    Frontend calls this on load to render the correct ON/OFF state.
    """
    try:
        hotel = find_by_hotel_id(hotels, str(hotel_id))

        if not hotel:
            return jsonify({"success": False, "error": "Hotel not found"}), 404

        return jsonify({
            "success":           True,
            "hotel_id":          hotel_id,
            "AIEnabled":         hotel.get("AIEnabled",         True),
            "AutomationEnabled": hotel.get("AutomationEnabled", True),
        }), 200

    except Exception as e:
        logger.error(f"get_ai_status error: {e}")
        return jsonify({"error": str(e)}), 500


# ────────────────────────────────────────────────────────────
# POST: Toggle hotel-level AI (kills Gemini for ALL chats)
# Body: { "enabled": true } or { "enabled": false }
# ────────────────────────────────────────────────────────────
@app.route('/api/hotel/<hotel_id>/ai', methods=['POST'])
def toggle_hotel_ai(hotel_id):
    """
    Toggle AI on/off for the entire hotel.
    When OFF: messages are saved to DB but Gemini never replies.
    Staff must reply manually from the chat panel.
    """
    try:
        data    = request.json or {}
        enabled = bool(data.get("enabled", True))

        result = hotels.update_one(
            {
                "$or": [
                    {"HotelID": int(hotel_id)},
                    {"hotel_id": int(hotel_id)},
                    {"HotelID": str(hotel_id)},
                    {"hotel_id": str(hotel_id)}
                ]
            },
            {"$set": {"AIEnabled": enabled}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "error": "Hotel not found"}), 404

        logger.info(f"🤖 Hotel {hotel_id} AIEnabled → {enabled}")
        return jsonify({
            "success":    True,
            "hotel_id":   hotel_id,
            "AIEnabled":  enabled,
            "message":    f"AI {'enabled' if enabled else 'disabled'} for hotel {hotel_id}"
        }), 200

    except Exception as e:
        logger.error(f"toggle_hotel_ai error: {e}")
        return jsonify({"error": str(e)}), 500


# ────────────────────────────────────────────────────────────
# POST: Toggle hotel-level Automation (auto-reply on/off)
# Body: { "enabled": true } or { "enabled": false }
# ────────────────────────────────────────────────────────────
@app.route('/api/hotel/<hotel_id>/automation', methods=['POST'])
def toggle_automation(hotel_id):
    """
    Toggle automation on/off for the hotel.
    When OFF: incoming messages are saved but NO reply is sent at all
    (not even Gemini). Pure manual mode — staff handles everything.
    """
    try:
        data    = request.json or {}
        enabled = bool(data.get("enabled", True))

        result = hotels.update_one(
            {
                "$or": [
                    {"HotelID": int(hotel_id)},
                    {"hotel_id": int(hotel_id)},
                    {"HotelID": str(hotel_id)},
                    {"hotel_id": str(hotel_id)}
                ]
            },
            {"$set": {"AutomationEnabled": enabled}}
        )

        if result.matched_count == 0:
            return jsonify({"success": False, "error": "Hotel not found"}), 404

        logger.info(f"⚙️ Hotel {hotel_id} AutomationEnabled → {enabled}")
        return jsonify({
            "success":            True,
            "hotel_id":           hotel_id,
            "AutomationEnabled":  enabled,
            "message":            f"Automation {'enabled' if enabled else 'disabled'} for hotel {hotel_id}"
        }), 200

    except Exception as e:
        logger.error(f"toggle_automation error: {e}")
        return jsonify({"error": str(e)}), 500


@app.route('/api/hotel/<hotel_id>/chat/<phone>/ai', methods=['GET', 'POST'])
def toggle_chat_ai(hotel_id, phone):
    try:
        phone_with    = phone if phone.startswith('+') else '+' + phone
        phone_without = phone.lstrip('+')

        conv = conversations_collection.find_one({
            "HotelID": str(hotel_id),
            "CustomerPhone": {"$in": [phone_with, phone_without, phone]}
        })

        if not conv:
            return jsonify({"success": False, "error": f"No conversation found for hotel={hotel_id} phone={phone}"}), 404

        # ── GET: return current state ──
        if request.method == 'GET':
            return jsonify({
                "success":    True,
                "hotel_id":   hotel_id,
                "phone":      phone,
                "ai_enabled": conv.get("ai_enabled", True),
                "bot_paused": bool(conv.get("bot_paused")),
                "human_takeover": bool(conv.get("human_takeover")),
            }), 200

        # ── POST: update state ──
        data    = request.json or {}
        enabled = bool(data.get("enabled", True))
        set_fields: dict = {"ai_enabled": enabled}
        if "bot_paused" in data:
            set_fields["bot_paused"] = bool(data.get("bot_paused"))
        if "human_takeover" in data:
            set_fields["human_takeover"] = bool(data.get("human_takeover"))
        if enabled and "bot_paused" not in data and "human_takeover" not in data:
            set_fields["bot_paused"] = False
            set_fields["human_takeover"] = False

        conversations_collection.update_one(
            {"_id": conv["_id"]},
            {"$set": set_fields}
        )

        logger.info(
            "💬 Chat %s/%s ai_enabled=%s bot_paused=%s human_takeover=%s",
            hotel_id,
            phone,
            enabled,
            set_fields.get("bot_paused", conv.get("bot_paused")),
            set_fields.get("human_takeover", conv.get("human_takeover")),
        )
        conv2 = conversations_collection.find_one({"_id": conv["_id"]}) or conv
        return jsonify({
            "success":    True,
            "hotel_id":   hotel_id,
            "phone":      phone,
            "ai_enabled": conv2.get("ai_enabled", True),
            "bot_paused": bool(conv2.get("bot_paused")),
            "human_takeover": bool(conv2.get("human_takeover")),
            "message":    f"AI {'enabled' if enabled else 'disabled'} for this chat",
        }), 200

    except Exception as e:
        logger.error(f"toggle_chat_ai error: {e}")
        return jsonify({"error": str(e)}), 500


# ============================================================
# TEMPLATE MANAGEMENT ROUTES
# ============================================================

@app.route('/api/templates', methods=['GET'])
def api_list_templates():
    """
    GET /api/templates
    GET /api/templates?status=APPROVED

    Returns all WhatsApp templates from Meta for your WABA.
    """
    status = request.args.get("status")           # optional filter
    templates = list_templates(status_filter=status)
    return jsonify({
        "success": True,
        "count"  : len(templates),
        "templates": templates
    }), 200


@app.route('/api/templates', methods=['POST'])
def api_create_template():
    """
    POST /api/templates
    Body:
    {
      "name"      : "booking_confirmed",
      "language"  : "en",
      "category"  : "UTILITY",
      "components": [
        {
          "type": "BODY",
          "text": "Hi {{1}}, your booking at {{2}} is confirmed! Check-in: {{3}}",
          "example": {"body_text": [["Ayush", "StayChat Inn", "15 Feb"]]}
        },
        {
          "type": "FOOTER",
          "text": "StayChat AI"
        }
      ]
    }
    """
    data = request.json or {}

    name       = data.get("name")
    language   = data.get("language", "en")
    category   = data.get("category", "UTILITY")
    components = data.get("components", [])

    if not name or not components:
        return jsonify({"success": False, "error": "name and components are required"}), 400

    result = create_template(name, language, category, components)

    if result:
        return jsonify({"success": True, "template": result}), 201
    else:
        return jsonify({"success": False, "error": "Template creation failed – check logs"}), 500


@app.route('/api/templates/<template_id>', methods=['PUT'])
def api_update_template(template_id):
    """
    PUT /api/templates/<template_id>
    Body:
    {
      "components": [
        {"type": "BODY", "text": "Updated text {{1}}",
         "example": {"body_text": [["Ayush"]]}}
      ]
    }
    NOTE: You cannot change name/category – Meta limitation.
    """
    data       = request.json or {}
    components = data.get("components", [])

    if not components:
        return jsonify({"success": False, "error": "components required"}), 400

    result = update_template(template_id, components)

    if result:
        return jsonify({"success": True, "result": result}), 200
    else:
        return jsonify({"success": False, "error": "Update failed – check logs"}), 500


@app.route('/api/templates/<template_name>', methods=['DELETE'])
def api_delete_template(template_name):
    """
    DELETE /api/templates/booking_confirmed
    Deletes template from Meta (and ComBot after next sync).
    """
    success = delete_template(template_name)

    if success:
        return jsonify({"success": True, "deleted": template_name}), 200
    else:
        return jsonify({"success": False, "error": "Delete failed – check logs"}), 500


@app.route('/api/templates/send', methods=['POST'])
def api_send_template():
    """
    POST /api/templates/send
    Body:
    {
      "to"           : "918127067630",
      "template_name": "booking_confirmed",
      "lang_code"    : "en",
      "body_params"  : ["Ayush", "StayChat Inn", "15 Feb", "17 Feb", "Deluxe"],
      "header_params": [],
      "button_params": []
    }
    """
    data = request.json or {}

    to            = data.get("to")
    template_name = data.get("template_name")
    lang_code     = data.get("lang_code", "en")
    body_params   = data.get("body_params", [])
    header_params = data.get("header_params", [])
    button_params = data.get("button_params", [])

    if not to or not template_name:
        return jsonify({"success": False, "error": "to and template_name are required"}), 400

    if whatsapp_templates_paused():
        return jsonify(
            {
                "success": False,
                "error": "Template sends are paused (WHATSAPP_TEMPLATES_PAUSED)",
                "paused": True,
            }
        ), 503

    success = send_template_message(
        to_number     = to,
        template_name = template_name,
        lang_code     = lang_code,
        body_params   = body_params   or None,
        header_params = header_params or None,
        button_params = button_params or None
    )

    if success:
        return jsonify({"success": True, "sent_to": to, "template": template_name}), 200
    else:
        return jsonify({"success": False, "error": "Send failed – check logs"}), 500


@app.route('/test', methods=['GET'])
def test():
    """
    Ops / diagnostics. For load balancers use GET /health instead.
    Set HEALTH_CHECK_VERBOSE=1 to include DB counts and service flags.
    """
    verbose = os.getenv("HEALTH_CHECK_VERBOSE", "").lower() in ("1", "true", "yes")
    if not verbose:
        return jsonify({"status": "ok"}), 200
    try:
        hotel_count = hotels.count_documents({})
        reservation_count = reservations_collection.count_documents({})

        return jsonify({
            "status": "Running",
            "hotels": hotel_count,
            "reservations": reservation_count,
            "gemini": gemini_service.enabled,
        }), 200
    except Exception as e:
        logger.exception("Health check verbose failed")
        return jsonify({"error": "unavailable"}), 500


# ============================================
# RUN APP
# ============================================

if __name__ == '__main__':
    logger.info("=" * 60)
    logger.info("🚀 STAYCHAT BOT STARTING")
    logger.info(f"🔌 Port: {os.getenv('PORT', 10000)}")
    logger.info(f"🤖 Gemini: {'✓ Enabled' if gemini_service.enabled else '✗ Disabled'}")
    logger.info("=" * 60)

    port = int(os.getenv('PORT', 10000))
    _start_reminder_worker()
    # Production: use gunicorn (see Procfile). Local dev only — keep debug off unless FLASK_DEBUG=1.
    _debug = os.getenv("FLASK_DEBUG", "false").lower() in ("1", "true", "yes")
    app.run(host="0.0.0.0", port=port, debug=_debug, use_reloader=_debug)