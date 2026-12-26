# Synapse ESB & MCP Agents

An educational Service-Oriented Architecture (SOA) project containing two standalone Python components:

1. **`synapse-esb/`** — A lightweight, zero-dependency Python implementation of the [Apache Synapse](https://synapse.apache.org/) ESB architecture.
2. **`mcp-agents/`** — A festival ticket purchase & payment workflow built with two independent [Model Context Protocol (MCP)](https://github.com/modelcontextprotocol/servers) servers (`FastMCP`) and two cooperating agents using the Saga pattern.

## Repository Structure

```text
.
├── synapse-esb/
│   ├── config/synapse.json          # Ports, QoS policies, registry, sequences, proxies
│   ├── run.py                       # Starts live HTTP (8080) and FIX (9876) transports
│   ├── demo.py                      # End-to-end test suite exercising all 6 ESB layers
│   └── synapse_esb/
│       ├── transport/               # HTTP, Mail, JMS, VFS, FIX
│       ├── message/                 # MessageContext, Builders & Formatters (POX, SOAP, Text, Binary, Hessian, JSON)
│       ├── qos/                     # Security, Caching, Throttling, Reliable Messaging
│       ├── mediation/               # Mediators, Sequences, Proxy Services, Event Sources, Endpoints, Tasks
│       ├── registry/                # Configuration & metadata registry
│       ├── management/              # SQLite persistence & JMX metrics (/jmx/metrics)
│       └── bootstrap.py             # Wires layers together from config/synapse.json
└── mcp-agents/
    ├── inventory_server.py          # FastMCP server #1 (ticket inventory & reservations)
    ├── payment_server.py            # FastMCP server #2 (simulated wallet & payments)
    ├── orchestrator.py              # Two cooperating agents over stdio_client with Saga rollback
    ├── storage.py                   # Transactional SQLite helpers
    ├── requirements.txt
    └── .env.example                 # Optional OpenRouter / AvalAI configuration for --mode llm
```

## 1. `synapse-esb`

Built with **Python 3 standard library only** (no external packages required). It mirrors the six core layers of the Apache Synapse architecture:

| Layer | Implementation |
| --- | --- |
| **Transports** | HTTP (`127.0.0.1:8080`), FIX (`127.0.0.1:9876`), Mail, JMS, VFS |
| **Message Builders & Formatters** | POX, SOAP, Text, Binary, Hessian, JSON → unified `MessageContext` |
| **QoS** | API key security (`401`), TTL response cache, rate limiting (`429`), reliable messaging retries & duplicate detection (`409`) |
| **Mediation Engine** | Mediators (`log`, `property`, `header`, `filter`, `payload`), sequences, proxy services, event sources, endpoints, periodic tasks |
| **Registry** | Dynamic key-value lookup (e.g., `local:greeting`) referenced by mediation sequences |
| **Database & JMX** | SQLite logging (`registry`, `seen_messages`, `mediation_log`, `metrics`) + live HTTP metrics endpoint at `/jmx/metrics` |

### Run the End-to-End Demo

```bash
cd synapse-esb
python3 demo.py
```

### Run the Live Server

```bash
cd synapse-esb
python3 run.py
```

Example request (default API key in `config/synapse.json` is `demo-key`):

```bash
curl -i -X POST http://127.0.0.1:8080/echo \
  -H 'Content-Type: application/json' \
  -H 'X-Api-Key: demo-key' \
  -H 'X-Message-Id: msg-1' \
  -d '{"order": 1}'

curl -s http://127.0.0.1:8080/jmx/metrics
```

## 2. `mcp-agents`

Implements a **festival ticket purchase** scenario across two isolated `FastMCP` servers running over `stdio`, each backed by its own SQLite database:

- **`inventory_server.py`** — Tools: `reserve(order_id, quantity)`, `commit(order_id)`, `release(order_id)`, `inventory_status(order_id)`
- **`payment_server.py`** — Tools: `charge(order_id, amount)`, `refund(order_id)`, `payment_status(order_id)`
- **`orchestrator.py`** — Connects to both servers via `stdio_client` / `ClientSession` and executes three verified scenarios:
  1. **Success:** Reserve 2 passes (5000 cents) → charge wallet → commit reservation.
  2. **Payment declined (rollback):** Reserve 6 passes (15000 cents) → insufficient wallet balance → release reservation.
  3. **Interrupted after charge (compensation):** Reserve 1 pass (2500 cents) → charge wallet → simulated interruption before commit → refund payment & release reservation (including idempotency verification).

No real payments occur; the wallet and ledger are fully simulated in SQLite.

### Setup & Run (Local Mode — No API Key Required)

Requires **Python 3.10+**.

```bash
cd mcp-agents
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python orchestrator.py --mode local
```

By default, temporary SQLite databases are created and cleaned up after each run. Pass `--data-dir ./data` to persist them.

### Run with an LLM (`--mode llm`)

Supports OpenAI-compatible APIs via **OpenRouter** (e.g., `deepseek/deepseek-r1:free`) or **AvalAI**:

```bash
cp .env.example .env
# Set LLM_PROVIDER, API key, and model in .env
python orchestrator.py --mode llm
```

Note: `.env` is ignored by Git and should never be committed.
