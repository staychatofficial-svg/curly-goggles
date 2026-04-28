# MongoDB Schema Reference for StayChat Bot

The bot connects to your MongoDB using `MONGODB_URI` and `MONGODB_DATABASE` (default: `StayChat`).

## Collections Used

| Collection | Purpose | Read/Write |
|------------|---------|------------|
| **Hotel-Details** | Hotel info, phone numbers for routing | Read |
| **Room-Ratesplan** | Room types, capacity, prices | Read |
| **Hotel-Policies** | Check-in/out times, policies | Read |
| **Hotel-Amenities** | Amenities, services | Read |
| **Hotel-Cancellation-Policies** | Cancellation rules | Read |
| **Chat_Sessions** | Conversations, messages | Read + Write |
| **Booking** | Reservations | Read + Write |
| **Complaints** | Guest complaints | Read + Write |
| **Templates** | WhatsApp templates | Read |
| **AI-Configurations** | Per-hotel AI settings | Read |
| **Seasons** | Seasonal pricing | Read |
| **Promotions** | Offers (multi_agent_tools) | Read |
| **Knowledge-Base** | FAQs (multi_agent_tools) | Read |
| **Tasks** | Maintenance requests | Write |
| **Reviews** | Stay reviews | Write |
| **Payments** | Payment records | Read + Write |
| **Reminders** | Stay reminders | Write |
| **Guest** | Guest segments (campaigns) | Read + Write |
| **Hotel_Photos** | Hotel images (image_tools) | Read |

## Required for hotel routing

To route WhatsApp messages to the right hotel, **Hotel-Details** must have one of:

- `WhatsAppNumber` or `whatsapp_number` — phone number
- `PhoneNumber` or `phoneNumber` — for SMS
- `SMSNumber` — for SMS
- `HotelID` or `hotel_id` or `hotelId` — hotel identifier

## Hotel document example

```json
{
  "HotelID": 1,
  "HotelName": "My Hotel",
  "WhatsAppNumber": "15558869826",
  "PhoneNumber": "15558869826",
  "address": "123 Main St",
  "description": "A nice hotel"
}
```

## Booking document (created by bot)

```json
{
  "HotelID": "1",
  "CustomerPhone": "918127067630",
  "CheckInDate": "2026-03-15",
  "CheckOutDate": "2026-03-17",
  "RoomType": "Deluxe",
  "Guests": 2,
  "BookingState": "confirmed",
  "BookingID": "ABC12345",
  "CreatedAt": "...",
  "PaymentStatus": "pending"
}
```

## Field name variants

The bot supports multiple field names across collections:

- Hotel ID: `HotelID`, `hotel_id`, `hotelId`
- Hotel name: `HotelName`, `hotel_name`, `hotelName`
- Phone: `WhatsAppNumber`, `whatsapp_number`, `PhoneNumber`, `phoneNumber`
