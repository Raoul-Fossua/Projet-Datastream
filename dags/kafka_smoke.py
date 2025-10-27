# dags/kafka_smoke_dag.py
from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

# On utilise directement confluent_kafka pour être 100% sûr,
# sans dépendre d'opérateurs spécifiques au provider.
from confluent_kafka import Producer, Consumer, KafkaException, KafkaError


KAFKA_CONN_ID = "kafka_default"
TOPIC = "test-topic"


def _get_kafka_conf() -> dict:
    """
    Récupère la conf Kafka depuis la connexion Airflow (extra).
    Exemple d'extra attendu :
      {"bootstrap.servers": "kafka:9092", "group.id": "airflow-smoke"}
    """
    conn = BaseHook.get_connection(KAFKA_CONN_ID)
    extra = conn.extra_dejson or {}
    if not extra.get("bootstrap.servers"):
        raise ValueError(
            f"Il manque 'bootstrap.servers' dans extra de la connexion {KAFKA_CONN_ID}"
        )
    return extra


def produce_messages(**context):
    conf = _get_kafka_conf()
    # Producer n'a pas besoin de group.id
    prod_conf = {"bootstrap.servers": conf["bootstrap.servers"]}

    producer = Producer(prod_conf)
    payloads = ["hello", "from", "airflow"]

    def _delivery_report(err, msg):
        if err is not None:
            raise KafkaException(err)

    for value in payloads:
        producer.produce(TOPIC, value.encode("utf-8"), callback=_delivery_report)

    producer.flush(timeout=10)
    print(f"Produced {len(payloads)} messages to topic '{TOPIC}'.")


def consume_messages(**context):
    conf = _get_kafka_conf()
    # On force quelques options pratiques pour le smoke test
    cons_conf = {
        "bootstrap.servers": conf["bootstrap.servers"],
        "group.id": conf.get("group.id", "airflow-smoke"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(cons_conf)
    consumer.subscribe([TOPIC])

    received = []
    max_to_read = 3
    deadline_ms = 10000  # 10s max au total

    import time
    start = time.time()

    while len(received) < max_to_read and (time.time() - start) * 1000 < deadline_ms:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(msg.error())
            continue
        received.append(msg.value().decode("utf-8"))

    consumer.close()

    print(f"Consumed {len(received)} messages: {received}")
    if len(received) < max_to_read:
        raise RuntimeError(
            f"Attendu {max_to_read} messages, reçu {len(received)}. "
            "Vérifie le topic et les offsets."
        )


default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="kafka_smoke_dag",
    description="Produce/consume rapide sur Kafka via Airflow",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,  # déclenchement manuel
    catchup=False,
    tags=["kafka", "smoke"],
) as dag:
    t1 = PythonOperator(
        task_id="produce",
        python_callable=produce_messages,
    )

    t2 = PythonOperator(
        task_id="consume",
        python_callable=consume_messages,
    )

    t1 >> t2
