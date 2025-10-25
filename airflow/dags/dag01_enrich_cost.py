from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.operators.produce import ProduceToTopicOperator
import math, json

def haversine_km(lat1, lon1, lat2, lon2):
    R=6371
    dlat=math.radians(lat2-lat1); dlon=math.radians(lon2-lon1)
    a=math.sin(dlat/2)**2 + math.cos(math.radians(lat1))*math.cos(math.radians(lat2))*math.sin(dlon/2)**2
    return 2*R*math.asin(math.sqrt(a))

def enrich_batch(messages, **context):
    out=[]
    for m in messages:
        msg = json.loads(m.value())
        d = haversine_km(msg["start_lat"], msg["start_lon"], msg["end_lat"], msg["end_lon"])
        duration_min = 60 * d / 23.0
        base, km_p, min_p, surge = 2.0, 1.1, 0.25, 0.0
        cost = round(base + km_p*d + min_p*duration_min + surge, 2)
        out.append({
            "ride_id": msg["ride_id"], "ts": msg["ts"],
            "client_id": msg["client_id"], "driver_id": msg["driver_id"],
            "distance_km": round(d,3), "duration_min": round(duration_min,1),
            "cost_eur": cost, "pricing_version":"v1",
            "start": {"lat":msg["start_lat"],"lon":msg["start_lon"]},
            "end": {"lat":msg["end_lat"],"lon":msg["end_lon"]}
        })
    return out

with DAG("dag01_enrich_cost", start_date=days_ago(1), schedule_interval="@once", catchup=False) as dag:
    consume = ConsumeFromTopicOperator(
        task_id="consume_raw",
        topics=["rides_raw"],
        kafka_config_id="kafka_default",
        max_messages=200,
        apply_function=enrich_batch,
        commit_cadence="end_of_operator"
    )
    produce = ProduceToTopicOperator(
        task_id="produce_result",
        topic="rides_result",
        kafka_config_id="kafka_default",
        producer_function=lambda: consume.output
    )
    consume >> produce
