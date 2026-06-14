from prometheus_client import Counter, Gauge, Histogram

events_processed_total = Counter(
    "events_processed_total",
    "Total number of successfully processed warehouse events",
    ["event_type"],
)

event_processing_duration_seconds = Histogram(
    "event_processing_duration_seconds",
    "Time spent processing a single warehouse event",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

cassandra_write_errors_total = Counter(
    "cassandra_write_errors_total",
    "Total number of Cassandra write failures",
)

consumer_lag = Gauge(
    "consumer_lag",
    "Difference between latest topic offset and committed consumer offset",
    ["topic", "partition"],
)

_health_status = Gauge(
    "consumer_health_status",
    "1 when consumer dependencies are healthy, otherwise 0",
)


def set_health_status(healthy: bool) -> None:
    _health_status.set(1 if healthy else 0)
