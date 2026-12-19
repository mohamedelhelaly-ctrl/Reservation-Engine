from fastapi import APIRouter, Request
from fastapi.concurrency import run_in_threadpool

from app.schemas.webhook import WebhookIntakeResponse, WebhookPayload
from app.services import payments

router = APIRouter(prefix="/webhooks", tags=["webhooks"])


@router.post(
    "/payments",
    response_model=WebhookIntakeResponse,
    # The route takes the raw request, so FastAPI cannot infer the body shape. Document it
    # by hand; this is documentation only and is never enforced at intake.
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": WebhookPayload.model_json_schema()}},
        }
    },
    responses={
        200: {"description": "Stored ('received') or already stored ('duplicate'). Sent for ANY body."},
        500: {"description": "Could not store the event (database trouble). The gateway should retry."},
    },
)
async def receive_payment_webhook(request: Request) -> WebhookIntakeResponse:
    # NO Pydantic body model here: a validation failure would answer 422 and the payment
    # notification would be lost. We read the raw bytes and store them whatever they are.
    raw_body = await request.body()
    # The service blocks on the database, so it runs in a worker thread, not on the event loop.
    result = await run_in_threadpool(payments.record_webhook_event, raw_body)
    return WebhookIntakeResponse(status="duplicate" if result.duplicate else "received")
