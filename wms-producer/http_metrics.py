import time

from flask import Flask, request
from prometheus_client import Counter, Histogram

http_requests_total = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "endpoint", "status"],
)

http_request_errors_total = Counter(
    "http_request_errors_total",
    "Total HTTP request errors",
    ["method", "endpoint", "error_type"],
)

http_request_duration_seconds = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)


def register_http_metrics(app: Flask) -> None:
    @app.before_request
    def _start_timer() -> None:
        request.start_time = time.perf_counter()

    @app.after_request
    def _record_metrics(response):
        if not hasattr(request, "start_time"):
            return response

        endpoint = request.url_rule.rule if request.url_rule else request.path
        duration = time.perf_counter() - request.start_time
        status = str(response.status_code)

        http_requests_total.labels(request.method, endpoint, status).inc()
        http_request_duration_seconds.labels(request.method, endpoint).observe(duration)

        if response.status_code >= 400:
            error_type = "client_error" if response.status_code < 500 else "server_error"
            http_request_errors_total.labels(request.method, endpoint, error_type).inc()

        return response

    @app.errorhandler(Exception)
    def _handle_exception(exc):
        endpoint = request.url_rule.rule if request.url_rule else request.path
        http_request_errors_total.labels(request.method, endpoint, type(exc).__name__).inc()
        raise exc
