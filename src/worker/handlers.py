from __future__ import annotations

import asyncio
import random
import uuid
from collections.abc import Awaitable, Callable


class WebhookFailedError(Exception):
    """Raised by handle_webhook to simulate the 20% delivery failure rate."""


# ---------------------------------------------------------------------------
# email — 1–3 s, 100% success
# ---------------------------------------------------------------------------

async def handle_email(payload: dict) -> dict:
    await asyncio.sleep(random.uniform(1.0, 3.0))
    return {
        "message_id": f"msg-{uuid.uuid4()}",
        "recipient":  payload.get("recipient", ""),
    }


# ---------------------------------------------------------------------------
# webhook — 1–2 s, 80% success / 20% failure
# ---------------------------------------------------------------------------

async def handle_webhook(payload: dict) -> dict:
    await asyncio.sleep(random.uniform(1.0, 2.0))
    if random.random() < 0.20:
        raise WebhookFailedError(
            f"Simulated delivery failure to '{payload.get('url', '<unknown>')}'"
        )
    return {"status_code": 200, "url": payload.get("url", "")}


# ---------------------------------------------------------------------------
# report — 3–5 s, 100% success
# ---------------------------------------------------------------------------

async def handle_report(payload: dict) -> dict:
    await asyncio.sleep(random.uniform(3.0, 5.0))
    return {"file_url": f"https://reports.example.com/{uuid.uuid4()}.pdf"}


# ---------------------------------------------------------------------------
# batch — 0.1 s/item, per-item error isolation, progress callbacks
#
# Accepts two optional callbacks injected by the processor:
#   progress_callback(pct: int) — called after each item to persist progress
#   cancel_check() -> bool      — returns True if the job has been cancelled
#
# Individual item failures are isolated: one bad item does not abort the
# batch.  The result includes a full breakdown of successes and failures.
# ---------------------------------------------------------------------------

async def handle_batch(
    payload: dict,
    progress_callback: Callable[[int], Awaitable[None]] | None = None,
    cancel_check: Callable[[], Awaitable[bool]] | None = None,
) -> dict:
    items = payload.get("items", [])
    total = len(items)
    summary: list[str] = []
    errors: list[dict] = []

    for idx, item in enumerate(items):
        # Check for external cancellation before each item.
        if cancel_check is not None and await cancel_check():
            raise asyncio.CancelledError()

        try:
            await asyncio.sleep(0.1)   # simulate per-item work
            summary.append(str(item))
        except Exception as exc:
            # Isolate the failure — record it and continue with remaining items.
            errors.append({"index": idx, "item": item, "error": str(exc)})

        if progress_callback is not None and total > 0:
            pct = int((idx + 1) / total * 100)
            await progress_callback(pct)

    return {
        "processed": total,
        "successful": len(summary),
        "failed": len(errors),
        "summary": summary,
        "errors": errors,
    }


# ---------------------------------------------------------------------------
# Registry — maps job_type strings to handler coroutine functions
# ---------------------------------------------------------------------------

HANDLER_REGISTRY: dict[str, Callable[..., Awaitable[dict]]] = {
    "email":           handle_email,
    "send_email":      handle_email,
    "webhook":         handle_webhook,
    "report":          handle_report,
    "generate_report": handle_report,
    "batch":           handle_batch,
}
