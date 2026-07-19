"""
Task type registry.

Each task is a plain Python function:
    def handler(payload: dict) -> dict

Register new tasks with @register("task_name").
The executor looks up the handler by job_type at runtime.
"""

from __future__ import annotations

import logging
import random
import time
from typing import Callable, Dict

logger = logging.getLogger(__name__)

# Maps job_type string → handler callable
_REGISTRY: Dict[str, Callable[[dict], dict]] = {}


def register(task_type: str) -> Callable:
    """Decorator that registers a function as a task handler."""

    def decorator(fn: Callable[[dict], dict]) -> Callable[[dict], dict]:
        _REGISTRY[task_type] = fn
        logger.debug("task_registered", extra={"task_type": task_type})
        return fn

    return decorator


def get_handler(task_type: str) -> Callable[[dict], dict]:
    """
    Returns the handler for the given task type.
    Raises KeyError if the task type is not registered.
    """
    if task_type not in _REGISTRY:
        raise KeyError(f"Unknown task type: '{task_type}'. Registered: {list(_REGISTRY)}")
    return _REGISTRY[task_type]


def list_registered_tasks() -> list[str]:
    return list(_REGISTRY.keys())


# ---------------------------------------------------------------------------
# Built-in task implementations
# ---------------------------------------------------------------------------

@register("send_email")
def send_email(payload: dict) -> dict:
    """
    Simulates sending a transactional email.

    Expected payload keys:
        to        (str)  — recipient address
        subject   (str)  — email subject
        body      (str)  — plain-text body
    """
    to = payload.get("to", "user@example.com")
    subject = payload.get("subject", "(no subject)")

    # Simulate SMTP round-trip latency (50–300 ms)
    latency = random.uniform(0.05, 0.30)
    time.sleep(latency)

    # Simulate 5% transient failure (connection timeout, rate limit)
    if random.random() < 0.05:
        raise RuntimeError(f"SMTP connection timed out sending to {to}")

    message_id = f"msg_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"
    logger.info("email_sent", extra={"to": to, "subject": subject, "message_id": message_id})

    return {
        "message_id": message_id,
        "to": to,
        "subject": subject,
        "latency_ms": round(latency * 1000, 2),
    }


@register("process_image")
def process_image(payload: dict) -> dict:
    """
    Simulates image resizing / thumbnail generation.

    Expected payload keys:
        image_url  (str)  — source image URL
        width      (int)  — target width in pixels
        height     (int)  — target height in pixels
        format     (str)  — output format (jpeg|png|webp)
    """
    image_url = payload.get("image_url", "https://example.com/img.jpg")
    width = int(payload.get("width", 800))
    height = int(payload.get("height", 600))
    fmt = payload.get("format", "jpeg")

    # Simulate CPU-intensive work: ~200ms–1s depending on dimensions
    work_time = (width * height) / (1920 * 1080) * random.uniform(0.8, 1.2)
    time.sleep(min(work_time, 2.0))  # cap at 2 s for tests

    output_key = f"thumbnails/{int(time.time())}_{width}x{height}.{fmt}"
    logger.info(
        "image_processed",
        extra={"source": image_url, "output": output_key, "dimensions": f"{width}x{height}"},
    )

    return {
        "output_key": output_key,
        "width": width,
        "height": height,
        "format": fmt,
        "size_bytes": random.randint(50_000, 500_000),
    }


@register("generate_report")
def generate_report(payload: dict) -> dict:
    """
    Simulates generating a PDF / CSV report from a data query.

    Expected payload keys:
        report_type  (str)  — e.g. "sales", "inventory"
        start_date   (str)  — ISO date string
        end_date     (str)  — ISO date string
        format       (str)  — "pdf" | "csv"
    """
    report_type = payload.get("report_type", "generic")
    start_date = payload.get("start_date", "2024-01-01")
    end_date = payload.get("end_date", "2024-12-31")
    fmt = payload.get("format", "pdf")

    # Simulate DB query + PDF rendering: 500ms–3s
    time.sleep(random.uniform(0.5, 3.0))

    # Simulate 3% chance of data unavailability
    if random.random() < 0.03:
        raise ValueError(f"No data available for {report_type} between {start_date} and {end_date}")

    rows = random.randint(100, 10_000)
    report_id = f"report_{report_type}_{int(time.time())}"
    logger.info(
        "report_generated",
        extra={"report_id": report_id, "rows": rows, "format": fmt},
    )

    return {
        "report_id": report_id,
        "report_type": report_type,
        "start_date": start_date,
        "end_date": end_date,
        "format": fmt,
        "row_count": rows,
        "download_url": f"https://reports.example.com/{report_id}.{fmt}",
    }


@register("http_webhook")
def http_webhook(payload: dict) -> dict:
    """
    Delivers an HTTP POST webhook to an external URL.

    Expected payload keys:
        url      (str)   — target webhook URL
        body     (dict)  — JSON body to send
        headers  (dict)  — additional HTTP headers
        timeout  (int)   — request timeout in seconds (default 10)
    """
    import json
    import urllib.request

    url = payload.get("url", "https://httpbin.org/post")
    body = payload.get("body", {})
    headers = payload.get("headers", {})
    timeout = int(payload.get("timeout", 10))

    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={
        "Content-Type": "application/json",
        **headers,
    })

    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            response_body = resp.read().decode("utf-8")[:1024]  # truncate large responses
            status_code = resp.status
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Webhook delivery failed: HTTP {exc.code} from {url}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Webhook delivery failed: {exc.reason}") from exc

    logger.info("webhook_delivered", extra={"url": url, "status_code": status_code})

    return {
        "url": url,
        "status_code": status_code,
        "response_preview": response_body,
    }
