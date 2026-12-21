# Event-Driven Order Platform

## 1. Layered Architecture

```mermaid
%%{init: {"theme":"base","themeVariables":{"background":"#ffffff","primaryTextColor":"#1e293b","lineColor":"#64748b","clusterBkg":"#f8fafc","clusterBorder":"#cbd5e1","edgeLabelBackground":"#ffffff","fontFamily":"Inter, Arial","fontSize":"15px"},"flowchart":{"curve":"basis","nodeSpacing":40,"rankSpacing":60,"padding":16,"useMaxWidth":true}}}%%
flowchart TB
    subgraph CLIENT["01  CLIENT LAYER"]
        UI["Browser · Acme Store / Portfolio"]
    end
    subgraph EDGE["02  GATEWAY LAYER"]
        K["Kong Gateway · HTTPS :8443<br/>API routing · Key auth · Rate limiting · Correlation ID"]
    end
    subgraph APP["03  APPLICATION SERVICES LAYER"]
        direction LR
        O["Orders<br/>FastAPI · Consumer · Outbox worker"]
        I["Inventory<br/>FastAPI · Consumer · Outbox worker"]
        P["Payments<br/>FastAPI · Consumer · Outbox worker"]
        N["Notifications<br/>FastAPI · Consumer"]
        A["Analytics<br/>FastAPI · Consumer"]
    end
    subgraph DATA["04  DATA LAYER · Private SQLite databases"]
        direction LR
        OD[("orders.db<br/>orders · outbox<br/>processed_events")]
        ID[("inventory.db<br/>products · stock_reservations<br/>outbox · processed_events")]
        PD[("payments.db<br/>payments · outbox<br/>processed_events")]
        ND[("notifications.db<br/>notifications · processed_events")]
        AD[("analytics.db<br/>events")]
    end
    UI -->|"HTTPS · Sync"| K
    K -->|"HTTP · Sync<br/>/orders"| O
    K -->|"HTTP · Sync<br/>/inventory"| I
    K -->|"HTTP · Sync<br/>/payments"| P
    K -->|"HTTP · Sync<br/>/notifications"| N
    K -->|"HTTP · Sync<br/>/analytics"| A
    O -->|Read / write| OD
    I -->|Read / write| ID
    P -->|Read / write| PD
    N -->|Read / write| ND
    A -->|Read / write| AD

    classDef entry fill:#bfdbfe,stroke:#2563eb,color:#1e3a8a,stroke-width:1.5px;
    classDef service fill:#dbeafe,stroke:#3b82f6,color:#1e3a8a;
    classDef data fill:#f1f5f9,stroke:#94a3b8,color:#334155;
    class UI,K entry;
    class O,I,P,N,A service;
    class OD,ID,PD,ND,AD data;
    style CLIENT fill:#f8fafc,stroke:#cbd5e1,color:#334155
    style EDGE fill:#f8fafc,stroke:#cbd5e1,color:#334155
    style APP fill:#f8fafc,stroke:#cbd5e1,color:#334155
    style DATA fill:#f8fafc,stroke:#cbd5e1,color:#334155
    linkStyle 0,1,2,3,4,5 stroke:#2563eb,stroke-width:2.5px;
    linkStyle 6,7,8,9,10 stroke:#94a3b8,stroke-width:2px;
```

## 2. Messaging Layer — Publish and Consume

The following view expands the asynchronous RabbitMQ connections of the application layer. Producer and consumer nodes represent roles within the same five services, not additional containers. Each publication originates from a committed outbox record.

```mermaid
%%{init: {"theme":"base","themeVariables":{"background":"#ffffff","primaryTextColor":"#1e293b","lineColor":"#6366f1","clusterBkg":"#f8fafc","clusterBorder":"#cbd5e1","edgeLabelBackground":"#ffffff","fontFamily":"Inter, Arial","fontSize":"15px"},"flowchart":{"curve":"basis","nodeSpacing":50,"rankSpacing":80,"padding":16,"useMaxWidth":true}}}%%
flowchart TB
    subgraph PUB["01  PRODUCER ROLES · Outbox workers"]
        direction LR
        OP["Orders publisher<br/>OrderPlaced · ReleaseStock · RefundPayment"]
        IP["Inventory publisher<br/>StockReserved · StockRejected · StockReleased"]
        PP["Payments publisher<br/>PaymentCompleted · PaymentFailed · PaymentRefunded"]
    end
    subgraph BROKER["02  MESSAGING LAYER · RabbitMQ"]
        X["order.events<br/>Topic exchange · Durable"]
        OQ["orders.queue<br/>Quorum"]
        IQ["inventory.queue<br/>Quorum"]
        PQ["payments.queue<br/>Quorum"]
        NQ["notifications.queue<br/>Quorum"]
        AQ["analytics.queue<br/>Quorum"]
        X -.->|"stock.reserved<br/>stock.rejected<br/>stock.released<br/>payment.completed<br/>payment.failed<br/>payment.refunded"| OQ
        X -.->|"order.placed<br/>stock.release"| IQ
        X -.->|"order.placed<br/>payment.refund"| PQ
        X -.->|order.placed| NQ
        X -.->|"#"| AQ
    end
    subgraph SUB["03  CONSUMER ROLES · Manual ACK · Prefetch 1"]
        direction LR
        OC["Orders consumer<br/>Status lifecycle · Saga decisions"]
        IC["Inventory consumer<br/>Reserve / release stock"]
        PC["Payments consumer<br/>Process / refund payment"]
        NC["Notifications consumer<br/>Record notification"]
        AC["Analytics consumer<br/>Persist event envelope"]
    end
    OP -.->|"AMQP publish · Async"| X
    IP -.->|"AMQP publish · Async"| X
    PP -.->|"AMQP publish · Async"| X
    OQ -.->|"AMQP delivery · Async"| OC
    IQ -.->|"AMQP delivery · Async"| IC
    PQ -.->|"AMQP delivery · Async"| PC
    NQ -.->|"AMQP delivery · Async"| NC
    AQ -.->|"AMQP delivery · Async"| AC

    classDef worker fill:#dbeafe,stroke:#3b82f6,color:#1e3a8a;
    classDef exchange fill:#e0e7ff,stroke:#6366f1,color:#312e81,stroke-width:1.5px;
    classDef queue fill:#eef2ff,stroke:#818cf8,color:#312e81;
    class OP,IP,PP,OC,IC,PC,NC,AC worker;
    class X exchange;
    class OQ,IQ,PQ,NQ,AQ queue;
    style PUB fill:#f8fafc,stroke:#cbd5e1,color:#334155
    style BROKER fill:#f8fafc,stroke:#cbd5e1,color:#334155
    style SUB fill:#f8fafc,stroke:#cbd5e1,color:#334155
```

## 3. Reliability Layer — Retry and Dead Letter Routing

```mermaid
%%{init: {"theme":"base","themeVariables":{"background":"#ffffff","primaryTextColor":"#1e293b","lineColor":"#f87171","clusterBkg":"#f8fafc","clusterBorder":"#cbd5e1","edgeLabelBackground":"#ffffff","fontFamily":"Inter, Arial","fontSize":"15px"},"flowchart":{"curve":"basis","nodeSpacing":40,"rankSpacing":80,"padding":16,"useMaxWidth":true}}}%%
flowchart TB
    subgraph MAIN["01  MAIN QUEUES · Native delayed retry"]
        direction LR
        OQ["orders.queue"]
        IQ["inventory.queue"]
        PQ["payments.queue"]
        NQ["notifications.queue"]
        AQ["analytics.queue"]
    end
    X["dead.letter.exchange<br/>Direct exchange"]
    subgraph DEAD["02  DEAD LETTER QUEUES · Manual inspection"]
        direction LR
        OD["orders.dlq"]
        ID["inventory.dlq"]
        PD["payments.dlq"]
        ND["notifications.dlq"]
        AD["analytics.dlq"]
    end
    OQ -->|orders.dead| X
    IQ -->|inventory.dead| X
    PQ -->|payments.dead| X
    NQ -->|notifications.dead| X
    AQ -->|analytics.dead| X
    X -->|orders.dead| OD
    X -->|inventory.dead| ID
    X -->|payments.dead| PD
    X -->|notifications.dead| ND
    X -->|analytics.dead| AD

    classDef queue fill:#eef2ff,stroke:#818cf8,color:#312e81;
    classDef exchange fill:#fee2e2,stroke:#f87171,color:#7f1d1d,stroke-width:1.5px;
    classDef dead fill:#fef2f2,stroke:#fca5a5,color:#7f1d1d;
    class OQ,IQ,PQ,NQ,AQ queue;
    class X exchange;
    class OD,ID,PD,ND,AD dead;
    style MAIN fill:#f8fafc,stroke:#cbd5e1,color:#334155
    style DEAD fill:#f8fafc,stroke:#cbd5e1,color:#334155
    linkStyle default stroke:#f87171,stroke-width:2px,stroke-dasharray:5 4;
```

Each main queue is configured for a delivery limit of 3, native delayed retry with a 5-second minimum and 20-second maximum, and at-least-once dead lettering. Consumers reject failed deliveries with `requeue=True`. No consumer is attached to a DLQ.

## 4. Saga Compensation

```mermaid
%%{init: {"theme":"base","themeVariables":{"background":"#ffffff","primaryTextColor":"#1e293b","lineColor":"#64748b","clusterBkg":"#f8fafc","clusterBorder":"#cbd5e1","edgeLabelBackground":"#ffffff","fontFamily":"Inter, Arial","fontSize":"15px"},"flowchart":{"curve":"basis","nodeSpacing":40,"rankSpacing":60,"padding":16,"useMaxWidth":true}}}%%
flowchart TB
    A["Orders evaluates both results"] --> B{"Stock and payment outcomes"}
    B -->|Both successful| C["completed"]
    B -->|Either still pending| D["pending"]
    B -->|Both unsuccessful| E["failed"]
    B -->|Stock reserved · payment failed| F["compensating<br/>ReleaseStock via outbox"]
    B -->|Stock rejected · payment completed| G["compensating<br/>RefundPayment via outbox"]
    F -.->|"Async · ReleaseStock"| H["Inventory releases stock"]
    G -.->|"Async · RefundPayment"| I["Payments simulates refund"]
    H -.->|"Async · StockReleased"| J["failed"]
    I -.->|"Async · PaymentRefunded"| K["failed"]

    classDef step fill:#dbeafe,stroke:#3b82f6,color:#1e3a8a;
    classDef decision fill:#e0e7ff,stroke:#6366f1,color:#312e81,stroke-width:1.5px;
    classDef ok fill:#dcfce7,stroke:#4ade80,color:#14532d;
    classDef bad fill:#fee2e2,stroke:#f87171,color:#7f1d1d;
    class A,D,F,G,H,I step;
    class B decision;
    class C ok;
    class E,J,K bad;
```

All inter-service commands and events in this view travel through `order.events` and the destination queue, as shown in section 2. No direct service-to-service HTTP calls are involved in the order workflow.

## 5. Communication Model

| Communication path | Protocol | Model | Behavior |
|---|---|---|---|
| Browser → Kong | HTTPS :8443 | Synchronous | Client waits for HTTP response. |
| Kong → FastAPI services | HTTP :8000 | Synchronous | Gateway forwards API requests and returns responses. |
| Service → private SQLite | Local SQL | Synchronous | Local read/write and transaction commit. |
| Outbox worker → RabbitMQ | AMQP :5672 | Asynchronous business flow | Publishes committed events with publisher confirms. |
| RabbitMQ → consumer | AMQP :5672 | Asynchronous | Independent consumption; manual ACK after database commit. |
| RabbitMQ → DLQ | Internal broker routing | Asynchronous | Failed messages are dead-lettered via the direct exchange. |

`POST /orders` returns HTTP 202 with `pending` after committing the order and outbox record. Inventory and Payments process the order independently; Orders consumes their results and updates the order status. Clients can retrieve the updated status through `GET /orders`. Publisher confirms and ACKs confirm messaging operations, not completion of the entire business workflow.

## Notes

- Notifications record order receipt, not completion. Payments and notifications are simulated.
- Analytics consumes every event and command published to `order.events` via the `#` binding.
- Stage 32.4: all five main queues and five DLQs are quorum queues; all five consumers are connected. Final functional tests are pending. RabbitMQ CLI still reports a timeout despite returning all ten queues.
- TLS terminates at Kong; backend HTTP and AMQP use the internal Docker network without TLS.
