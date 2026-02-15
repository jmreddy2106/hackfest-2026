from kafka import KafkaProducer
import json
import time
import random
import uuid
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:29092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

departments = ["ER", "ICU", "General Ward", "Surgery", "Pediatrics"]
event_types = [
    "admission", "discharge", "wait_start", "wait_end",
    "staff_checkin", "staff_checkout", "equipment_used", "equipment_status_change",
    "incident"
]

# For generating location names
locations = ["Wing A", "Wing B", "Room 101", "Room 202", "ICU Bay 1", "ER Bay 3", "Surgery Suite 5"]

while True:
    now = time.time()
    dt_now = datetime.utcnow().isoformat()

    event = {
        "id": str(uuid.uuid4()),
        "event_time": dt_now,
        "ingest_time": dt_now,
        "department": random.choice(departments),
        "event_type": random.choice(event_types),
        "location": random.choice(locations),               # always present
        "source_system": "simulator"                         # constant
    }

    # Add conditional fields based on event type
    if event["event_type"] in ["admission", "discharge", "wait_start", "wait_end"]:
        event["patient_id"] = f"P{random.randint(10000, 99999)}"
        event["bed_id"] = f"BED-{random.randint(100, 999)}"      # added bed_id
        event["bed_occupancy"] = random.randint(45, 98)
        if event["event_type"] in ["wait_start", "wait_end"]:
            event["wait_duration"] = random.randint(120, 5400) if event["event_type"] == "wait_end" else 0  # seconds

    if "staff" in event["event_type"]:
        event["staff_id"] = f"S{random.randint(100, 999)}"
        event["staff_count"] = random.randint(2, 12)
        event["patient_load"] = random.randint(8, 35)

    if "equipment" in event["event_type"]:
        event["equipment_type"] = random.choice(["Ventilator", "MRI", "Defibrillator", "Monitor", "Infusion Pump"])
        event["equipment_id"] = f"EQ-{random.randint(100, 999)}"
        event["equipment_status"] = random.choice(["available", "in_use", "maintenance", "failed"])

    if event["event_type"] == "incident":
        event["incident_type"] = random.choice(["fall", "medication_error", "infection_risk", "pressure_ulcer"])
        event["severity"] = random.choice(["low", "medium", "high"])

    # Generic numeric value (e.g., temperature, heart rate) – optional
    if random.random() > 0.7:
        event["value"] = round(random.uniform(35.0, 180.0), 1)

    producer.send('raw-hospital-data', event)
    print(f"→ {event['event_type']} @ {event['department']} (location: {event['location']})")

    time.sleep(random.uniform(0.4, 1.8))   # ~40–150 events per minute