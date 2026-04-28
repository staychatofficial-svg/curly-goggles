# 🏨 StayChat AI - Intelligent Hotel Concierge Bot

<div align="center">

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Flask](https://img.shields.io/badge/Flask-3.1-green)
![MongoDB](https://img.shields.io/badge/MongoDB-Atlas-brightgreen)
![Gemini](https://img.shields.io/badge/Gemini-2.5%20Flash-orange)
![RAG](https://img.shields.io/badge/RAG-FAISS%20%2B%20SentenceTransformers-purple)
![Status](https://img.shields.io/badge/Status-Production%20Ready-success)

**A modular, multi-agent hotel concierge chatbot powered by Google Gemini, a real vector-search RAG pipeline, and omnichannel messaging (WhatsApp, SMS, Email).**

[Features](#-key-features) • [Tech Stack](#-tech-stack) • [Architecture](#-architecture) • [Project Structure](#-project-structure) • [Installation](#-installation) • [Deployment](#-deployment)

</div>

---

## 🌟 Key Features

### 🤖 Multi-Agent Fulfillment System
- **Intelligent Routing** — messages are routed to specialized agents based on intent (Booking, Maintenance, Complaints, Reviews, etc.).
- **Agent Handlers** — `multi_agent_tools.py` provides robust orchestration for complex guest requests.
- **Real-Time Escalations** — automatic creation of staff tickets for high-priority issues (maintenance, complaints).

### 🔍 Advanced Pre-Sales & RAG
- **FAISS Vector Search** — hotel context (rooms, amenities, policies) embedded using `SentenceTransformers`.
- **Pre-Sales Tools** — `presales_tools.py` enables dynamic inventory search, availability checking, and detailed quote generation.
- **Pricing Engine** — automated nightly rate calculation and pricing breakdown including seasonal modifiers.

### 📱 Omnichannel Messaging
- **Dual WhatsApp Channels** — support for Meta WhatsApp Business API (via ComBot) and Twilio WhatsApp Sandbox.
- **Smart SMS & Email** — automated notifications via Twilio SMS and Gmail API (OAuth2) with professional HTML templates.
- **Messaging Provider Routing** — `whatsapp_tools.py` automatically detects and replies through the guest's preferred channel.

### 🏨 End-to-End Booking Flow
- **Booking State Machine**: `New → Awaiting Dates → Awaiting Guests → Showing Rooms → Awaiting Confirmation → Confirmed / Cancelled`.
- **Auto Data Extraction** — Gemini extracts booking parameters (`CheckInDate`, `GuestName`, etc.) directly from natural conversation.
- **Triggered Notifications** — simultaneous delivery of WhatsApp templates, SMS confirmation, and guest emails upon booking.

### 📸 Multimedia Intelligence
- **Gemini Vision** — analyzes guest-uploaded photos (e.g., room issues, identification).
- **Hotel Media Sending** — proactively sends property photos and room images to guest WhatsApp on request.

---

## 🏗️ Architecture

```
Guest Message Arrival
        ↓
Flask Webhook (main.py)
  ├── /webhook/whatsapp  ← Meta/ComBot
  └── /webhook/twilio    ← Twilio/SMS
        ↓
Identify HotelContext   ← identifies hotel_id and credentials
        ↓
Process Message (Hybrid Flow)
  ├── Dialogflow CX (if enabled)
  └── Gemini Pro/Flash (Default)
        ↓
    1. RAG Retrieval    ← rag/rag_model.py (Context extraction)
    2. Agent Dispatch    ← multi_agent_tools.py (Specialized fulfillment)
    3. Tool Execution    ← presales_tools.py (Inventory, Availability, Quotes)
        ↓
Generate Response (JSON)
  { intent, response, extractedData, bookingID }
        ↓
Persistence & Notification
  ├── Update MongoDB Chat_Sessions & Booking
  └── Trigger Omnichannel Notifications (WhatsApp/SMS/Email)
```

---

## 📁 Project Structure

```
StayChat/
├── main.py                      # Core entry point, webhooks, orchestration
├── Procfile                     # Deployment manifest (Gateway & Bot)
├── .env                         # Master configuration (Local)
├── railwaybot.env               # Production configuration (Bot)
├── railwayweb.env               # Production configuration (Web Panel Proxy)
│
├── rag/
│   └── rag_model.py             # FAISS RAG, SentenceTransformers, Vector index
│
├── utils/
│   ├── db_helpers.py            # MongoDB collections & hotel normalization
│   ├── gemini_service.py        # Gemini API client & model fallback logic
│   ├── dialogflowcx_service.py  # Dialogflow CX integration
│   └── datetime_ist.py          # IST time utilities
│
└── tools/
    ├── multi_agent_tools.py     # Fulfillment agents (Booking, Maintenance, Review)
    ├── presales_tools.py        # Pre-booking agents (Availability, Quotes, Offers)
    ├── hotel_tools.py           # Hotel context & RAG wrapper
    ├── whatsapp_tools.py        # Omnichannel routing logic
    ├── whatsapp_templates.py    # Meta Graph API template manager
    ├── gmail_sender.py          # Gmail OAuth2 professional emailing
    ├── email_tools.py           # SendGrid/SMTP fallback
    ├── sms_tools.py             # Twilio SMS sender
    ├── image_tools.py           # Photo override & sending logic
    └── media_tools.py           # Multimedia/Voice processing
```

---

## ⚙️ Key Configurations

| Variable | Description |
|----------|-------------|
| `COMBOT_BASE` | URL of the bot API (used for proxying and automation). |
| `GMAIL_TOKEN_JSON` | OAuth2 token for Gmail API delivery (Staff notifications). |
| `GEMINI_API_KEY` | Core AI credentials. |
| `MONGODB_URI` | Atlas connection string. |

---

## 🚀 Getting Started

### Local Setup
1. **Prepare Environment**: `python -m venv venv` and `pip install -r requirements.txt`.
2. **Configure Config**: Rename `.env.example` to `.env` and populate your credentials.
3. **Run Bot**: `python main.py`. Default port is `10000`.
4. **Expose Tunnel**: Use `ngrok http 10000` to receive webhooks from Meta/Twilio.

### Deployment (Railway)
- Use **railwaybot.env** for the backend bot deployment.
- Ensure all environment variables match the production credentials in the Railway Dashboard.

### Example `.env` Snippet
```env
# Gemini
GEMINI_API_KEY=your_key
GEMINI_ENABLED=true

# Twilio
TWILIO_ACCOUNT_SID=ACxxx
TWILIO_AUTH_TOKEN=xxx
TWILIO_WHATSAPP_NUMBER=14155238886
TWILIO_PHONE_NUMBER=+1xxx

# Meta / ComBot
META_ACCESS_TOKEN=xxx
META_COM_API_URL=https://crmdemo.com.bot/api/meta
META_COM_PHONE_NUMBER_ID=xxx
META_COM_PHONE_ID=xxx
COMBOT_API_TOKEN=xxx
COMBOT_WABA_ID=xxx

# Room photo API (for /api/photos/room integration)
# Use either the full URL OR a base URL:
ROOM_PHOTOS_API_URL=https://your-backend.com/api/photos/room
# ROOM_PHOTOS_API_BASE_URL=https://your-backend.com

# SendGrid
SENDGRID_API_KEY=xxx
SENDGRID_FROM_EMAIL=you@example.com
SENDGRID_FROM_NAME=StayChat

# Dialogflow CX
DIALOGFLOW_ENABLED=true

# Server
PORT=10000
```

---

## 📡 API Endpoints (Gateway)

| Method | Route | Description |
|--------|-------|-------------|
| `POST` | `/webhook/whatsapp` | Main Meta/ComBot Webhook |
| `POST` | `/webhook/twilio` | Twilio WhatsApp/SMS Webhook |
| `GET` | `/api/hotel/<id>/chats` | Fetch all active chats for a hotel |
| `POST` | `/api/hotel/<id>/automation` | Toggle Hotel-level AI |
| `POST` | `/api/templates/send` | Forced template dispatch |

---

## 🧪 Testing Locally

```bash
# Send a test WhatsApp message via Twilio sandbox
# Or use curl to simulate a webhook:

curl -X POST http://localhost:10000/webhook/twilio \
  -d "Body=Hello&From=whatsapp:+91XXXXXXXXXX&To=whatsapp:+14155238886"

# Health check
curl http://localhost:10000/test
```