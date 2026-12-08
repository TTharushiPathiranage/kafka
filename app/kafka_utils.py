"""Shared Kafka helpers: connection settings, waiting for the broker, topics, clients."""
import json
import logging
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

from app import config

log = logging.getLogger(__name__)


def security() -> dict:
    """SASL settings for cloud Kafka. Empty for local Docker Kafka."""
    if config.KAFKA_SASL_USERNAME and config.KAFKA_SASL_PASSWORD:
        return dict(
            security_protocol="SASL_SSL",
            sasl_mechanism="PLAIN",
            sasl_plain_username=config.KAFKA_SASL_USERNAME,
            sasl_plain_password=config.KAFKA_SASL_PASSWORD,
        )
    return {}


def _retry(make, what: str, attempts: int = 30, wait: float = 2.0):
    """Kafka can take a few seconds to accept connections after it starts."""
    for i in range(1, attempts + 1):
        try:
            return make()
        except NoBrokersAvailable:
            log.info("Waiting for Kafka at %s (%s, attempt %d/%d)",
                     config.KAFKA_BOOTSTRAP_SERVERS, what, i, attempts)
            time.sleep(wait)
    raise SystemExit(f"Kafka is not reachable at {config.KAFKA_BOOTSTRAP_SERVERS}")


def ensure_topics(*names: str) -> None:
    admin = _retry(lambda: KafkaAdminClient(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS, **security()), "admin")
    try:
        existing = set(admin.list_topics())
        for name in names:
            if name in existing:
                continue
            try:
                admin.create_topics([NewTopic(name, num_partitions=config.TOPIC_PARTITIONS,
                                              replication_factor=1)])
                log.info("Created topic %s", name)
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def make_producer() -> KafkaProducer:
    return _retry(lambda: KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        retries=5,
        linger_ms=50,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
        **security(),
    ), "producer")


def make_consumer(*topics: str, group_id: str) -> KafkaConsumer:
    return _retry(lambda: KafkaConsumer(
        *topics,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",   # a brand-new group reads the topic from the start
        enable_auto_commit=False,       # commit only after the data is safely stored
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        **security(),
    ), "consumer")


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
