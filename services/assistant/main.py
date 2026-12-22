import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool

from chat import ChatResult, ChatService, ChatServiceError
from personas import NonEmptyText, PersonaCatalog


class ChatRequest(BaseModel):
    model_config = ConfigDict(extra="forbid") # model içindeki ayarlar, yanlıi bir alan gelirse reddet

    persona_id: NonEmptyText
    message: NonEmptyText = Field(max_length=4000)


class PersonaSummary(BaseModel):
    id: str
    name: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    directory = Path(os.getenv("PERSONA_CONFIG_DIR", "/config/personas"))
    catalog = PersonaCatalog(directory)
    await run_in_threadpool(catalog.refresh)

    async with httpx.AsyncClient(trust_env=False) as client:
        app.state.catalog = catalog
        app.state.chat = ChatService(client)
        yield


app = FastAPI(title="Acme Assistant", lifespan=lifespan)


def get_customer_id(request: Request) -> int:
    raw_customer_id = request.headers.get("X-Consumer-Custom-ID", "")

    try:
        customer_id = int(raw_customer_id)
    except ValueError:
        raise HTTPException(status_code=401, detail="Customer identity required") from None

    if not 1 <= customer_id <= 2**63 - 1:
        raise HTTPException(status_code=401, detail="Customer identity required")

    return customer_id


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/personas", dependencies=[Depends(get_customer_id)])
def list_personas(request: Request) -> list[PersonaSummary]:
    personas = request.app.state.catalog.refresh()
    return [
        PersonaSummary(id=persona.id, name=persona.name)
        for persona in personas.values()
    ]


@app.post("/chat")
async def chat(
    body: ChatRequest,
    request: Request,
    customer_id: int = Depends(get_customer_id),
) -> ChatResult:
    try:
        async with asyncio.timeout(25):
            personas = await run_in_threadpool(request.app.state.catalog.refresh)
            persona = personas.get(body.persona_id)

            if persona is None:
                raise HTTPException(status_code=404, detail="Persona not found")

            return await request.app.state.chat.answer(
                persona=persona,
                message=body.message,
                customer_id=customer_id,
            )
    except TimeoutError:
        raise HTTPException(
            status_code=504,
            detail="The assistant took too long to respond. Please try again.",
        ) from None
    except ChatServiceError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from None