import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Literal, Self

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

from personas import NonEmptyText, PersonaConfig


logger = logging.getLogger(__name__)

MAX_ORDER_ID = 2**63 - 1

SYSTEM_PROMPT = """Each request contains persona_instructions, user_message, and response_mode.
Use persona_instructions for your role and answer user_message in its own language.
For a greeting alone, respond with a short greeting in the same language and ask how you can help.
Return a plain text answer when response_mode is text.

When response_mode is order_decision, return one JSON object. The application performs the lookup.
Set language to "tr" for Turkish and "en" otherwise.
For a specific order's status, use lookup_order, copy the order ID, and set message to null.
If the ID is missing or no lookup is needed, use reply, set order_id to null, and put the answer in message.
Example: Where is order 42? -> {"action":"lookup_order","language":"en","order_id":42,"message":null}
Example: Sipariş 42 nerede? -> {"action":"lookup_order","language":"tr","order_id":42,"message":null}
Example: Where is my order? -> {"action":"reply","language":"en","order_id":null,"message":"What is your order number?"}"""

TURKISH_ORDER_STATUSES = {
    "pending": "beklemede",
    "completed": "tamamlandı",
    "failed": "başarısız",
    "compensating": "geri alma işlemi sürüyor",
}


class OrderLookup(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    order_id: int = Field(ge=1, le=MAX_ORDER_ID)
    status: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,31}$")


class ChatResult(BaseModel):
    persona_id: str
    answer: str
    model: str | None = None
    used_fallback: bool = False
    lookup: OrderLookup | None = None


class ChatServiceError(Exception):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class SupportDecision(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    action: Literal["lookup_order", "reply"] # literal hangi değerlerin kabul edileceğinin tek tek yazılmasını sağlar
    language: Literal["tr", "en"]
    order_id: int | None = Field(ge=1, le=MAX_ORDER_ID)
    message: NonEmptyText | None

    @model_validator(mode="after")
    def validate_action_fields(self) -> Self:
        if self.action == "lookup_order":
            if self.order_id is None or self.message is not None:
                raise ValueError("A lookup requires an order ID and no reply text")
        elif self.order_id is not None or self.message is None:
            raise ValueError("A reply requires text and no order ID")
        return self


class ModelMessage(BaseModel):
    content: str


class ModelResponse(BaseModel):
    message: ModelMessage
    done_reason: str | None = None


class ChatService:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client
        self.ollama_url = os.getenv("OLLAMA_URL", "http://host.docker.internal:11434").rstrip("/")
        self.orders_url = os.getenv("ORDERS_URL", "http://orders:8000").rstrip("/")
        self.orders_token_file = Path("/run/secrets/assistant_orders_token")
        self.slots = asyncio.Semaphore(2)

    async def answer(
        self,
        persona: PersonaConfig,
        message: str,
        customer_id: int,
    ) -> ChatResult:
        can_lookup = "get_order_status" in persona.tools

        try:
            async with asyncio.timeout(1):
                await self.slots.acquire()
        except TimeoutError:
            raise ChatServiceError(503, "The assistant is busy. Please try again.") from None

        try:
            model, reply = await self._ask_model(persona, message, can_lookup)
            lookup = None

            if isinstance(reply, SupportDecision) and reply.order_id is not None:
                lookup = await self._get_order_status(reply.order_id, customer_id)
                answer = self._format_order_answer(lookup, reply.language)
            elif isinstance(reply, SupportDecision):
                answer = reply.message or ""
            else:
                answer = reply

            return ChatResult(
                persona_id=persona.id,
                answer=answer,
                model=model,
                used_fallback=model != persona.model,
                lookup=lookup,
            )
        finally:
            self.slots.release()

    async def _ask_model(
        self,
        persona: PersonaConfig,
        message: str,
        can_lookup: bool,
    ) -> tuple[str, str | SupportDecision]:
        request_content = json.dumps(
            {
                "persona_instructions": persona.system_prompt,
                "user_message": message,
                "response_mode": "order_decision" if can_lookup else "text",
            },
            ensure_ascii=False,
        )
        response_format = {"format": SupportDecision.model_json_schema()} if can_lookup else {}

        for model in [persona.model, *persona.fallback_models]:
            try:
                async with asyncio.timeout(10):
                    response = await self.client.post(
                        f"{self.ollama_url}/api/chat",
                        json={
                            "model": model,
                            "messages": [
                                {"role": "system", "content": SYSTEM_PROMPT},
                                {"role": "user", "content": request_content},
                            ],
                            "stream": False,
                            "think": False,
                            "options": persona.options.model_dump(),
                            **response_format,
                        },
                        timeout=httpx.Timeout(10, connect=2),
                    )
                    response.raise_for_status() # http yanıtını bekliyor
                    result = ModelResponse.model_validate_json(response.content) # gelen cevabın format kontrolü
                    content = result.message.content.strip()
                    if not content or (can_lookup and result.done_reason == "length"): # token sınıra dayanmış mı kontrol et
                        raise ValueError("Model did not complete a response")
                    reply = SupportDecision.model_validate_json(content) if can_lookup else content
            except httpx.ConnectError:
                raise ChatServiceError(503, "The model service is unavailable.") from None
            except (httpx.HTTPError, TimeoutError, ValueError) as exc:
                logger.warning("Model attempt failed for %s: %s", model, type(exc).__name__)
            else:
                return model, reply

        raise ChatServiceError(503, "No model completed the request. Please try again.")

    @staticmethod
    def _format_order_answer(lookup: OrderLookup | None, language: Literal["tr", "en"]) -> str:
        if language == "tr":
            if lookup is None:
                return "Hesabında bu siparişi bulamadım."
            status = TURKISH_ORDER_STATUSES.get(lookup.status, lookup.status)
            return f"{lookup.order_id} numaralı siparişin durumu: {status}."

        if lookup is None:
            return "I could not find that order for your account."
        return f"Order {lookup.order_id} status: {lookup.status}."

    async def _get_order_status(self, order_id: int, customer_id: int) -> OrderLookup | None:
        try:
            async with asyncio.timeout(3):
                token = await asyncio.to_thread(self.orders_token_file.read_text, encoding="utf-8")
                token = token.strip()
                if not token:
                    raise ValueError("Assistant Orders token is empty")

                response = await self.client.get(
                    f"{self.orders_url}/internal/orders/{order_id}/status",
                    headers={
                        "X-Assistant-Token": token,
                        "X-Consumer-Custom-ID": str(customer_id),
                    },
                    timeout=httpx.Timeout(3, connect=1), # bağlantı kurmak için 1 sn , toplam sorgu bloğu 3 sn
                )

                if response.status_code == 404:
                    return None

                response.raise_for_status()
                lookup = OrderLookup.model_validate_json(response.content)
                if lookup.order_id != order_id:
                    raise ValueError("Orders returned an unexpected order ID")

                return lookup
        except (OSError, httpx.HTTPError, TimeoutError, ValueError):
            raise ChatServiceError(503, "Order status is temporarily unavailable.") from None
