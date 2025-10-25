import json, uuid, time, random, datetime, os
from kafka import KafkaProducer

bootstrap = os.getenv("KAFKA_BOOTSTRAP","kafka:9092")
producer = KafkaProducer(bootstrap_servers=bootstrap,
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))

def sample_event():
    return {
        "ride_id": str(uuid.uuid4()),
        "ts": datetime.datetime.utcnow().isoformat()+"Z",
        "client_id": f"C{random.randint(100,999)}",
        "driver_id": f"D{random.randint(100,999)}",
        "start_lat": 48.8566, "start_lon": 2.3522,
        "end_lat": 48.9022,   "end_lon": 2.2553
    }

while True:
    producer.send("rides_raw", sample_event()); producer.flush(); time.sleep(2)
