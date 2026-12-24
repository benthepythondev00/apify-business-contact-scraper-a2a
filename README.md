# local.ch Scraper A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [local.ch Scraper Apify Actor](https://apify.com/benthepythondev/business-contact-scraper). AI agents discover the card at `/.well-known/agent-card.json`, read its two skills, and send tasks to `POST /a2a`. The server runs the Apify Actor, maps the response to A2A task artifacts, and returns Swiss business contact rows or a deterministic contact summary.

The Actor queries local.ch, Switzerland's business directory, for a business keyword across one or more Swiss cities or cantons and returns one row per business with `name`, `phone`, `email`, `website`, `address`, `street`, `city`, `postal_code`, `country`, `category`, `latitude`, `longitude`, `source`, `source_url` and `scraped_at`. No local.ch account or API key is required. local.ch blocks datacenter IPs, so the Actor defaults to Apify residential proxy.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the local.ch Scraper agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/business-contact-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, text intent parsing, summary math and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-business-contact-scraper-a2a.git
cd apify-business-contact-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at `http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for searches | Apify API token used to run `benthepythondev/business-contact-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~business-contact-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-business-contact-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl` and skill links: the live product page on apify.com, https://apify.com/benthepythondev/business-contact-scraper.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `localch.search_businesses` and `localch.contact_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).
- `iconUrl`: the live Actor icon from the Store snapshot.

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Skills

### `localch.search_businesses`

Searches local.ch through the Apify Actor and returns one structured row per business. The input maps directly to the Apify Actor input:

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `source` | string | `localch` | Directory to scrape. Only `localch` is supported. |
| `searchQuery` | string | `restaurant` | Business type or keyword such as `Zahnarzt`, `hotel`, `Treuhand`, `Coiffeur` or `Garage`. Up to 200 characters. |
| `cities` | array of strings | `["zurich"]` | Up to 50 Swiss city or canton slugs such as `zurich`, `geneva`, `basel`, `bern`, `lausanne`, `lucerne`, `lugano` or `st-gallen`. Values are lowercased and spaces become hyphens. A comma-separated string is also accepted. |
| `maxResults` | integer | `3` | 1 to 1000. Cap on returned rows. The server collects at most 1000 dataset rows; the Actor itself accepts up to 50000. |
| `maxPages` | integer | `1` | 1 to 200 result pages per city. Each local.ch page holds roughly 20 businesses. |
| `includeContactDetails` | boolean | `true` | When true the Actor visits each detail page to extract phone, email and website. When false it returns search-page fields only. |
| `useApifyProxy` | boolean | `true` | Route requests through Apify residential proxy. local.ch blocks datacenter IPs. |
| `minDelay` | number | `1.5` | Minimum seconds between paginated requests, 0 to 30. |
| `maxDelay` | number | `3.5` | Maximum seconds between paginated requests, 0 to 60. |

Output artifact: JSON with `skill`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part. Row fields:

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Business display name on local.ch. |
| `phone` | string or null | Primary Swiss phone number from the listing or detail page. |
| `email` | string or null | Business email address when published on the detail page. |
| `website` | string or null | Business website URL when published on the detail page. |
| `address` | string or null | Formatted full address, for example `Stampfenbachstrasse 38, 8006 Zürich`. |
| `street` | string or null | Street and house number. |
| `city` | string or null | Municipality or city name. |
| `postal_code` | string or null | 4-digit Swiss postal code (PLZ / NPA). |
| `country` | string | ISO country code, `CH`. |
| `category` | string or null | Business category derived from the local.ch listing path, for example `Restaurant` or `Zahnarzt`. |
| `latitude` | string or null | WGS84 latitude coordinate. |
| `longitude` | string or null | WGS84 longitude coordinate. |
| `source` | string | Source identifier, `localch`. |
| `source_url` | string | Canonical local.ch detail page URL. |
| `scraped_at` | string | UTC ISO 8601 extraction timestamp. |

Notes from the Actor's documented behavior:

- Each search page is parsed for embedded schema.org `LocalBusiness` records; detail pages supply typed phone, email and website fields when `includeContactDetails` is true.
- When a run finds no rows, the Actor ends `SUCCEEDED` with an empty dataset. The server completes the task with `count: 0`, `items: []` and a `note` explaining that no business rows came back.
- A run that ends `FAILED`, `ABORTED` or `TIMED-OUT` produces a failed task carrying the Apify run status message; no rows are invented.
- Listings that do not publish an email address or website return `null` for those fields. Ratings, reviews and opening hours are not extracted.
- Rows reflect public local.ch listings at run time. Names, phone numbers and emails are personal data under the Swiss FADP and GDPR; the caller is the controller of the data and needs a lawful basis.

### `localch.contact_summary`

Runs the same local.ch search and computes aggregates from the returned rows only:

- `business_count`, `unique_business_count`, `city_count`, `category_count`
- `by_city`, `by_category`, `by_postal_code`, `by_country` and `by_source` counts (top 15 each, sorted by count then name)
- `with_phone_count`, `with_email_count`, `with_website_count`, `with_address_count`, `with_street_count`, `with_postal_code_count`, `with_city_count`, `with_category_count`, `with_coordinates_count`, `with_source_url_count`
- `phone_coverage_pct`, `email_coverage_pct`, `website_coverage_pct`
- `note` reminding that counts are returned rows, that missing fields stay null, and that contact fields are personal data under FADP and GDPR

No figure is estimated or invented. Missing values are counted under `unknown` in the distribution maps and are excluded from the non-null coverage counts.

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented:
`SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes:
`-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"searchQuery": "restaurant", "cities": ["zurich"], "maxResults": 10}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `Search local.ch for Zahnarzt in bern, maxResults 20` maps to `searchQuery="Zahnarzt"`, `cities=["bern"]` and `maxResults=20`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "localch.contact_summary"` in the data part, or write a request such as `Summarize local.ch businesses for restaurant in zurich` or `Contact coverage stats for Treuhand in basel, maxResults 25`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t localch-business-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  localch-business-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/business-contact-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## Pricing and terms

The local.ch Scraper Actor is pay-per-event on Apify. In the committed snapshot of the live Store metadata (Actor version 1.0.18, 239 total runs, 2 users all time, 0 users in the last 30 days), the Actor Start event is $0.00005 per event on the Free plan (one event per GB of memory, minimum one) and each dataset item is $0.002 on the Free plan; paid Apify plans receive tiered discounts ($0.000045 and $0.0018 on Bronze, $0.0000425 and $0.0017 on Silver, $0.00004 and $0.0016 on Gold). Each returned row is pushed as one dataset item. Live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/business-contact-scraper

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or by local.ch. The Actor page on apify.com is the authoritative source for pricing and terms. Business data comes from public local.ch listings; names, phone numbers and emails are personal data under the Swiss FADP and GDPR, and the caller is responsible for a lawful basis and for local.ch terms.

## License

MIT. See `LICENSE`.
