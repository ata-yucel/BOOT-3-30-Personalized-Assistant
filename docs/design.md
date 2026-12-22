# Acme Assistant — Design Document

**Scope** · Local Docker Compose prototype

Acme's order platform already tracks each order through inventory and payment. The Assistant adds a conversational entry point for questions such as “Where is order 123?” and runs Customer Support, DevOps Advisor, and Technical Coach in the same service. The prototype reads order status. Order changes, cancellations, and returns remain outside the chat workflow. [Architecture diagram](architecture.md)

## 1. Why Assistant is a separate service

Kong forwards `POST /assistant/chat` to Assistant. Assistant selects the persona, calls Ollama over HTTP, and calls Orders when a validated decision requires a lookup. The client gets a single response on the same HTTP request. Assistant uses asynchronous I/O while waiting for both dependencies. Orders continues to process inventory and payment events asynchronously through RabbitMQ.

Putting this orchestration inside Orders would tie the order API's release cycle and resource budget to model behavior. A separate service lets Jenkins build and replace Assistant independently and gives model calls their own timeouts and concurrency limits. The extra service adds HTTP hops and its own availability concerns. It also lets `/orders` and the order workers continue when Ollama is down. [Assistant API](../services/assistant/main.py) · [Compose services](../compose.yml)

## 2. Persona configuration and ownership

Each YAML file under `config/personas/` holds a name, instructions, a primary model, ordered fallback models, generation parameters, and allowed tools. Assistant uses a common system prompt and sends the selected persona's instructions with the user's message. Compose mounts the YAML directory read-only inside Assistant. The host files remain editable, so a valid change takes effect on the next persona-list or chat request without an image rebuild or service restart.

Assistant validates the catalog at startup and checks for file changes when serving those requests. It validates the full candidate catalog, including duplicate IDs, before replacing the active one. A bad edit while the service is running logs the file and validation error and leaves the last valid catalog in use. A bad initial catalog stops startup. To roll back a change, the maintainer restores the previous YAML in the mounted directory.

Platform maintainers own changes to prompts, model choices, and tool access. Team members can propose changes in Git. In this prototype, the ability to edit the live catalog comes from write access to the host checkout. The chat API lets clients select loaded personas and exposes no configuration-write endpoint. [Catalog loader](../services/assistant/personas.py) · [Persona files](../config/personas/)

## 3. Order access is enforced by the application

For a status question, the Support persona can propose `lookup_order` with a positive integer order ID. The other valid action is `reply`. Pydantic rejects unknown actions and invalid fields, and Assistant only enables the lookup path for personas configured with `get_order_status`. This leaves a single callable Orders operation, `GET /internal/orders/{id}/status`. There is no cancellation, address change, or refund operation in the Assistant's action set.

Kong derives the customer ID from the authenticated API key. Assistant sends that ID and a separate Compose service token to Orders. Orders verifies the token and selects the row using both the order ID and customer ID. An order owned by another customer and an absent order both get the same account-scoped reply. For a successful lookup, Assistant formats the answer using the returned status and includes the original status in `lookup.status`. The model supplies the proposed action and ID. It receives neither the lookup credential nor the database result. [Decision validation and lookup](../services/assistant/chat.py) · [Orders ownership check](../services/orders/main.py)

## 4. Slow, wrong, or unavailable models

| Condition | Current behavior |
|---|---|
| Slow model or busy Assistant | Assistant processes up to two chats at a time per process. It returns a busy `503` if a slot stays unavailable for one second. Each model attempt gets up to 10 seconds, and the chat handler has a 25-second deadline before returning `504`. |
| Missing model or invalid decision | Assistant tries the next configured model after a model-level failure or a rejected structured response. Exhausting the list returns `503`. |
| Ollama cannot be reached | A connection error returns `503` with a model-service message. The configured models share the same Ollama endpoint, so model fallback covers an individual model failure. |
| Valid decision with the wrong meaning | A valid decision can still select the wrong order ID or return an inaccurate free-text reply. Orders enforces ownership for every lookup, and a successful lookup's reported status comes from the matching row. |

The response target is 30 seconds. The Orders lookup has a three-second budget within the chat deadline. Jenkins checks the deployed path by asking about a known test order and comparing `lookup.order_id` and `lookup.status` with Orders. Comparing those fields allows the answer wording to vary. Timing and outage behavior require a separate check with Ollama paused or stopped while `/orders` remains reachable. [Timeouts and fallback](../services/assistant/chat.py) · [Post-deployment check](../scripts/smoke-assistant.py)

*Design-writing references* · [Software Engineering at Google — Design Docs](https://abseil.io/resources/swe-book/html/ch10.html#design_docs) · [AWS Prescriptive Guidance — Architectural decision records](https://docs.aws.amazon.com/prescriptive-guidance/latest/architectural-decision-records/adr-process.html)
