# Patient Inbox API

## Project Overview

This project implements a FastAPI endpoint that retrieves patient messages from three upstream services:

- Provider messages
- Billing messages
- System notifications

The API merges messages from all three services, resolves sender information, and returns the messages sorted by the latest timestamp.

**Endpoint:** `GET /inbox/{patient_id}`

**Technology Stack:**
- Python 3.11+
- FastAPI
- Asyncio
- Pytest
- HTTPX

## Key Features

1. **Concurrent API Calls:** Uses `asyncio.gather()` to call all three upstream services concurrently.
2. **Timeout Handling:** Uses `asyncio.wait_for()` to prevent slow or hanging upstream services from delaying the response.
3. **Partial Responses:** Returns available messages even if one or more upstream services fail.
4. **Sender Resolution:** Fetches sender details using the sender ID.
5. **TTL Caching:** Caches successfully resolved sender details for a configurable duration.
6. **Single-Flight Deduplication:** Prevents duplicate sender API calls when multiple concurrent requests require the same sender.
7. **Message Sorting:** Sorts messages by `sent_at` in descending order (newest first).
8. **Patient Isolation:** Ensures that messages belong only to the requested patient.

## Project Structure

```text
Village_md/
│
├── main.py
├── upstreams.py
├── requirement.txt
├── pytest.ini
├── README.md
│
└── tests/
    └── test_smoke.py
    └── test_inbox.py
```

## Installation

Create and activate a virtual environment:

```bash
python -m venv .venv
```

Windows:

```bash
.venv\Scripts\activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Run the Application

```bash
uvicorn main:app --reload
```

Access the endpoint:

```text
http://localhost:8000/inbox/pat-1
```

## Run Tests

```bash
pytest -q
```

## Design Decisions and Trade-offs

### 1. Asynchronous Execution

Used `asyncio.gather()` to execute the three upstream service calls concurrently instead of sequentially, reducing overall response time.

### 2. Timeout Management

Used independent timeouts for upstream message services and sender lookups to prevent hanging requests.

### 3. Partial Failure Handling

Each upstream service is handled independently. If a service fails or times out, the API returns messages from the remaining successful services and identifies the failed source.

### 4. Sender Caching

Implemented an in-memory TTL cache using `time.monotonic()` to avoid unnecessary sender directory calls.

### 5. Single-Flight Mechanism

Maintains an in-flight task dictionary to ensure concurrent requests for the same sender share one upstream lookup.

Used `asyncio.shield()` to prevent cancellation of a shared lookup by an individual waiting request.

### 6. Patient Data Isolation

Only messages returned by upstream services for the requested patient are included in the response. The sender cache stores sender information only, not patient messages.

## Notes

The `upstreams.py` file is provided as part of the exercise and is not modified.
