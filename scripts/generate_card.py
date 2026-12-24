#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for local.ch Scraper.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~business-contact-scraper

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/business-contact-scraper-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "business-contact-scraper-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "business-contact-scraper"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-business-contact-scraper-a2a"
DEFAULT_BASE_URL = "https://apify-business-contact-scraper-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_SEARCH_ID = "localch.search_businesses"
SKILL_SUMMARY_ID = "localch.contact_summary"

MAX_SEARCH_QUERY_LENGTH = 200
MAX_CITIES = 50
MAX_CITY_LENGTH = 100
MAX_RESULTS = 1000
MAX_PAGES = 200
MAX_MIN_DELAY = 30
MAX_MAX_DELAY = 60
DEFAULT_SOURCE = "localch"
DEFAULT_SEARCH_QUERY = "restaurant"
DEFAULT_CITIES = ["zurich"]
DEFAULT_MAX_RESULTS = 3
DEFAULT_MAX_PAGES = 1
DEFAULT_INCLUDE_CONTACT_DETAILS = True
DEFAULT_USE_APIFY_PROXY = True
DEFAULT_MIN_DELAY = 1.5
DEFAULT_MAX_DELAY = 3.5


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "localch-a2a-generator/1.0", "X-IE-Probe": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "source": {
                "type": "string",
                "enum": [DEFAULT_SOURCE],
                "default": DEFAULT_SOURCE,
                "description": "Directory to scrape. Only localch (local.ch, Switzerland) is supported.",
            },
            "searchQuery": {
                "type": "string",
                "maxLength": MAX_SEARCH_QUERY_LENGTH,
                "default": DEFAULT_SEARCH_QUERY,
                "description": (
                    "Business type or keyword, for example restaurant, Zahnarzt, hotel, Treuhand, Coiffeur "
                    "or Garage. 1 to 200 characters. Omitted or blank uses restaurant, matching the Actor "
                    "schema default."
                ),
            },
            "cities": {
                "type": "array",
                "maxItems": MAX_CITIES,
                "items": {"type": "string", "maxLength": MAX_CITY_LENGTH},
                "default": DEFAULT_CITIES,
                "description": (
                    "One or more Swiss cities or cantons as slugs, for example zurich, geneva, basel, bern, "
                    "lausanne, lucerne, lugano or st-gallen. Up to 50 entries. Omitted or empty uses zurich."
                ),
            },
            "maxResults": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_RESULTS,
                "default": DEFAULT_MAX_RESULTS,
                "description": (
                    "Maximum business rows returned, 1 to 1000, default 3. The server caps collection at "
                    "1000 dataset rows; the Actor itself accepts up to 50000."
                ),
            },
            "maxPages": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_PAGES,
                "default": DEFAULT_MAX_PAGES,
                "description": (
                    "Result pages scraped per city, 1 to 200, default 1. Each local.ch page holds roughly "
                    "20 businesses."
                ),
            },
            "includeContactDetails": {
                "type": "boolean",
                "default": DEFAULT_INCLUDE_CONTACT_DETAILS,
                "description": (
                    "When true (default) the Actor visits each business detail page to extract phone, email "
                    "and website. When false it returns search-page fields only, so email and website are "
                    "null."
                ),
            },
            "useApifyProxy": {
                "type": "boolean",
                "default": DEFAULT_USE_APIFY_PROXY,
                "description": (
                    "Route requests through Apify residential proxy (default true). local.ch blocks "
                    "datacenter IPs."
                ),
            },
            "minDelay": {
                "type": "number",
                "minimum": 0,
                "maximum": MAX_MIN_DELAY,
                "default": DEFAULT_MIN_DELAY,
                "description": "Minimum delay in seconds between paginated requests, 0 to 30, default 1.5.",
            },
            "maxDelay": {
                "type": "number",
                "minimum": 0,
                "maximum": MAX_MAX_DELAY,
                "default": DEFAULT_MAX_DELAY,
                "description": "Maximum delay in seconds between paginated requests, 0 to 60, default 3.5.",
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _search_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "description": (
                        "One Swiss business row with fields name, phone, email, website, address, street, "
                        "city, postal_code, country, category, latitude, longitude, source, source_url and "
                        "scraped_at. Missing fields are null; source is localch and source_url is the "
                        "canonical local.ch detail page URL."
                    ),
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": {"type": "object"}},
            "summary": {
                "type": "object",
                "properties": {
                    "business_count": {"type": "integer"},
                    "unique_business_count": {"type": "integer"},
                    "city_count": {"type": "integer"},
                    "by_city": {"type": "object"},
                    "category_count": {"type": "integer"},
                    "by_category": {"type": "object"},
                    "by_postal_code": {"type": "object"},
                    "by_country": {"type": "object"},
                    "by_source": {"type": "object"},
                    "with_phone_count": {"type": "integer"},
                    "with_email_count": {"type": "integer"},
                    "with_website_count": {"type": "integer"},
                    "with_address_count": {"type": "integer"},
                    "with_street_count": {"type": "integer"},
                    "with_postal_code_count": {"type": "integer"},
                    "with_city_count": {"type": "integer"},
                    "with_category_count": {"type": "integer"},
                    "with_coordinates_count": {"type": "integer"},
                    "with_source_url_count": {"type": "integer"},
                    "phone_coverage_pct": {"type": ["number", "null"]},
                    "email_coverage_pct": {"type": ["number", "null"]},
                    "website_coverage_pct": {"type": ["number", "null"]},
                    "note": {"type": "string"},
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_SEARCH_ID,
            "name": "Search local.ch Swiss business directory and return business contact rows",
            "description": (
                "Run the local.ch Scraper Apify Actor for a business keyword and one or more Swiss cities "
                "or cantons and return one structured row per business. Maps to the Actor input schema: "
                "searchQuery (business type such as restaurant, Zahnarzt, hotel, Treuhand or Garage, "
                "default restaurant, up to 200 characters), cities (up to 50 Swiss city or canton slugs, "
                "default zurich), maxResults (1 to 1000, default 3), maxPages (1 to 200, default 1), "
                "includeContactDetails (default true), useApifyProxy (default true), minDelay and maxDelay. "
                "Rows carry name, phone, email, website, address, street, city, postal_code, country, "
                "category, latitude, longitude, source, source_url and scraped_at."
            ),
            "tags": [
                "localch",
                "local-ch",
                "swiss-business",
                "switzerland",
                "yellow-pages",
                "b2b-leads",
                "business-contacts",
                "lead-generation",
                "local-business",
                "directory",
                "apify",
                "web-scraping",
            ],
            "examples": [
                "Find restaurants in zurich, maxResults 10",
                "Search local.ch for Zahnarzt in bern, maxResults 20",
                "{\"searchQuery\": \"hotel\", \"cities\": [\"lucerne\", \"zurich\"], \"maxResults\": 10}",
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize local.ch Swiss business rows by city, category, postal code and contact coverage",
            "description": (
                "Run the same local.ch search and return deterministic aggregates computed only from the "
                "returned rows: business_count, unique_business_count, city_count, category_count, by_city, "
                "by_category, by_postal_code, by_country, by_source (top 15 each), contact and field "
                "coverage counts for phone, email, website, address, street, postal code, city, category, "
                "coordinates and source URL, and phone, email and website coverage percentages. No figure "
                "is estimated or invented; counts are returned rows, not total local.ch listings, and "
                "contact fields are personal data under FADP and GDPR."
            ),
            "tags": [
                "localch",
                "swiss-business",
                "business-statistics",
                "contact-coverage",
                "lead-generation",
                "market-research",
                "city-breakdown",
                "category-breakdown",
                "apify",
            ],
            "examples": [
                "Summarize local.ch businesses for restaurant in zurich",
                "Contact coverage stats for Treuhand in basel, maxResults 25",
                "{\"skill\": \"localch.contact_summary\", \"searchQuery\": \"treuhand\", \"cities\": [\"basel\"], \"maxResults\": 25}",
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "search_businesses",
                    "description": (
                        "Search local.ch for a Swiss business keyword and city list and return business "
                        "rows with name, phone, email, website, address, postal code, category and "
                        "coordinates."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _search_output_schema(),
                },
                {
                    "name": "contact_summary",
                    "description": (
                        "Aggregate returned local.ch business rows into city, category, postal code and "
                        "country counts, field coverage counts and contact coverage percentages."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for local.ch Scraper")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/business-contact-scraper-actor.json for "
        f"{snapshot['title']} (v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
