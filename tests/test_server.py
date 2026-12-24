import http.server
import json
import pathlib
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import generate_card  # noqa: E402
import server  # noqa: E402

PRODUCT_URL = "https://apify.com/benthepythondev/business-contact-scraper"
FAILURE_QUERY = "force-failure"
EMPTY_QUERY = "no-such-business-xyz"
SLOW_QUERY = "slow-search"

FIXTURE_ROWS = [
    {
        "name": "Casa Ferlin AG",
        "phone": "+41443623523",
        "email": "info@casaferlin.com",
        "website": "http://www.casaferlin.ch",
        "address": "Stampfenbachstrasse 38, 8006 Zürich",
        "street": "Stampfenbachstrasse 38",
        "city": "Zürich",
        "postal_code": "8006",
        "country": "CH",
        "category": "Restaurant",
        "latitude": "47.379847",
        "longitude": "8.543391",
        "source": "localch",
        "source_url": "https://www.local.ch/en/d/zurich/8006/restaurant/casa-ferlin-ag-GXvPAor1ifNfpF0U5PTG0w",
        "scraped_at": "2026-11-25T00:06:17.046679+00:00",
    },
    {
        "name": "Zunfthaus zur Waag",
        "phone": "+41442161500",
        "email": "info@zunfthaus-zur-waag.ch",
        "website": "https://www.zunfthaus-zur-waag.ch",
        "address": "Münsterhof 8, 8001 Zürich",
        "street": "Münsterhof 8",
        "city": "Zürich",
        "postal_code": "8001",
        "country": "CH",
        "category": "Restaurant",
        "latitude": "47.370244",
        "longitude": "8.54045",
        "source": "localch",
        "source_url": "https://www.local.ch/en/d/zurich/8001/restaurant/zunfthaus-zur-waag-abc123",
        "scraped_at": "2026-11-25T00:06:18.046679+00:00",
    },
    {
        "name": "Praxis Dr. med. Anna Meier",
        "phone": "+41442501234",
        "email": None,
        "website": "https://praxis-meier.example.ch",
        "address": "Bahnhofstrasse 10, 8001 Zürich",
        "street": "Bahnhofstrasse 10",
        "city": "Zürich",
        "postal_code": "8001",
        "country": "CH",
        "category": "Zahnarzt",
        "latitude": "47.371",
        "longitude": "8.538",
        "source": "localch",
        "source_url": "https://www.local.ch/en/d/zurich/8001/zahnarzt/praxis-anna-meier-def456",
        "scraped_at": "2026-11-25T00:06:19.046679+00:00",
    },
    {
        "name": "Hotel Bellevue Bern",
        "phone": "+41313110000",
        "email": None,
        "website": None,
        "address": "Bahnhofplatz 1, 3000 Bern",
        "street": "Bahnhofplatz 1",
        "city": "Bern",
        "postal_code": "3000",
        "country": "CH",
        "category": "Hotel",
        "latitude": None,
        "longitude": None,
        "source": "localch",
        "source_url": "https://www.local.ch/en/d/bern/3000/hotel/hotel-bellevue-bern-ghi789",
        "scraped_at": "2026-11-25T00:06:20.046679+00:00",
    },
]

DEFAULT_INPUT = {
    "source": "localch",
    "searchQuery": "restaurant",
    "cities": ["zurich"],
    "maxResults": 3,
    "maxPages": 1,
    "includeContactDetails": True,
    "useApifyProxy": True,
    "minDelay": 1.5,
    "maxDelay": 3.5,
}


class MockApify(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address):
        super().__init__(address, MockApifyHandler)
        self.lock = threading.Lock()
        self.actor_inputs = []
        self.runs = {}
        self.aborts = []
        self.counter = 0
        self.token = "test-token"


class MockApifyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return query.get("token", [""])[0] == self.server.token

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        query = str(body.get("searchQuery") or "")
        if path == "/v2/acts/benthepythondev~business-contact-scraper/runs":
            with self.server.lock:
                self.server.counter += 1
                run_id = f"run-{self.server.counter}"
                dataset_id = f"ds-{self.server.counter}"
                status = "RUNNING"
                message = "Done. Pushed 4 local.ch business result(s)."
                empty = False
                if query == FAILURE_QUERY:
                    status = "FAILED"
                    message = "Simulated actor failure"
                elif query == EMPTY_QUERY:
                    status = "SUCCEEDED"
                    message = "Done. Pushed 0 local.ch business result(s)."
                    empty = True
                run = {
                    "id": run_id,
                    "status": status,
                    "defaultDatasetId": dataset_id,
                    "statusMessage": message,
                    "slow": query == SLOW_QUERY,
                    "empty": empty,
                }
                self.server.runs[run_id] = run
                self.server.actor_inputs.append(body)
            return self._send(200, {"data": run})
        if path.startswith("/v2/actor-runs/") and path.endswith("/abort"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if run:
                    run["status"] = "ABORTED"
                self.server.aborts.append(run_id)
            return self._send(200, {"data": run or {}})
        return self._send(404, {"error": {"type": "record-not-found"}})

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/v2/actor-runs/"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if not run:
                    return self._send(404, {"error": {"type": "record-not-found"}})
                if run["status"] == "RUNNING" and not run.get("slow"):
                    run["status"] = "SUCCEEDED"
                payload = {
                    "id": run["id"],
                    "status": run["status"],
                    "defaultDatasetId": run["defaultDatasetId"],
                    "statusMessage": run["statusMessage"],
                }
            return self._send(200, {"data": payload})
        if path.startswith("/v2/datasets/") and path.endswith("/items"):
            dataset_id = path.split("/")[3]
            with self.server.lock:
                empty = any(
                    run.get("defaultDatasetId") == dataset_id and run.get("empty") for run in self.server.runs.values()
                )
            return self._send(200, [] if empty else FIXTURE_ROWS)
        return self._send(404, {"error": {"type": "record-not-found"}})


def request(url, method="GET", payload=None, headers=None, raw=None):
    data = None
    request_headers = {"X-IE-Probe": "1"}
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        request_headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


class A2AServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.mock_thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.mock_thread.start()
        client = server.ApifyClient(
            token="test-token",
            base_url=cls.mock_url,
            actor="benthepythondev~business-contact-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        cls.httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token="")
        cls.base = f"http://127.0.0.1:{cls.httpd.server_address[1]}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.mock.shutdown()
        cls.mock.server_close()

    def rpc(self, method, params=None, headers=None, request_id=1):
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            payload["params"] = params
        status, resp_headers, body = request(self.base + "/a2a", "POST", payload, headers)
        self.assertEqual(status, 200)
        return json.loads(body.decode("utf-8"))

    def message(self, data=None, text=None, context_id=None, task_id=None):
        parts = []
        if data is not None:
            parts.append({"data": data, "mediaType": "application/json"})
        if text is not None:
            parts.append({"text": text, "mediaType": "text/plain"})
        message = {"messageId": "msg-" + str(time.time_ns()), "role": "ROLE_USER", "parts": parts}
        if context_id:
            message["contextId"] = context_id
        if task_id:
            message["taskId"] = task_id
        return message

    def last_actor_input(self):
        with self.mock.lock:
            return self.mock.actor_inputs[-1]

    # ---- discovery files -------------------------------------------------------------------------------------------

    def test_card_is_valid_a2a_v1(self):
        status, headers, body = request(self.base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        self.assertTrue(headers.get("ETag"))
        card = json.loads(body)
        committed = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(committed), [])
        self.assertEqual(card["supportedInterfaces"][0]["url"], self.base + "/a2a")
        self.assertEqual(card["skills"], committed["skills"])
        self.assertEqual(card["provider"], committed["provider"])
        self.assertEqual(card["capabilities"], committed["capabilities"])
        self.assertEqual(card["documentationUrl"], PRODUCT_URL)
        self.assertEqual(
            card["provider"], {"organization": "benthepythondev", "url": "https://apify.com/benthepythondev"}
        )
        self.assertEqual(len(card["skills"]), 2)
        self.assertEqual(
            {s["id"] for s in card["skills"]},
            {"localch.search_businesses", "localch.contact_summary"},
        )
        etag = headers["ETag"]
        status2, headers2, body2 = request(
            self.base + "/.well-known/agent-card.json", headers={"If-None-Match": etag}
        )
        self.assertEqual(status2, 304)
        self.assertEqual(body2, b"")

    def test_card_uses_configured_public_url(self):
        card = self.httpd.a2a.card_for("https://agent.example.org")
        self.assertEqual(card["supportedInterfaces"][0]["url"], "https://agent.example.org/a2a")
        catalog = self.httpd.a2a.agents_for("https://agent.example.org")
        self.assertEqual(catalog[0]["url"], "https://agent.example.org/a2a")
        self.assertEqual(catalog[0]["agent_card_url"], "https://agent.example.org/.well-known/agent-card.json")

    def test_agents_catalog_is_valid_array(self):
        status, _, body = request(self.base + "/.well-known/agents.json")
        self.assertEqual(status, 200)
        catalog = json.loads(body)
        self.assertIsInstance(catalog, list)
        self.assertEqual(len(catalog), 1)
        agent = catalog[0]
        for key in ("name", "description", "url", "version", "capabilities", "authentication"):
            self.assertIn(key, agent)
        self.assertEqual(agent["url"], self.base + "/a2a")
        self.assertEqual([c["name"] for c in agent["capabilities"]], ["search_businesses", "contact_summary"])
        for cap in agent["capabilities"]:
            self.assertEqual(cap["input_schema"]["type"], "object")
            props = cap["input_schema"]["properties"]
            self.assertEqual(props["source"]["enum"], ["localch"])
            self.assertEqual(props["searchQuery"]["type"], "string")
            self.assertEqual(props["searchQuery"]["maxLength"], generate_card.MAX_SEARCH_QUERY_LENGTH)
            self.assertEqual(props["searchQuery"]["default"], generate_card.DEFAULT_SEARCH_QUERY)
            self.assertEqual(props["cities"]["type"], "array")
            self.assertEqual(props["cities"]["maxItems"], generate_card.MAX_CITIES)
            self.assertEqual(props["cities"]["default"], generate_card.DEFAULT_CITIES)
            self.assertEqual(props["maxResults"]["type"], "integer")
            self.assertEqual(props["maxResults"]["minimum"], 1)
            self.assertEqual(props["maxResults"]["maximum"], generate_card.MAX_RESULTS)
            self.assertEqual(props["maxResults"]["default"], generate_card.DEFAULT_MAX_RESULTS)
            self.assertEqual(props["maxPages"]["default"], generate_card.DEFAULT_MAX_PAGES)
            self.assertTrue(props["includeContactDetails"]["default"])
            self.assertTrue(props["useApifyProxy"]["default"])
            self.assertEqual(props["minDelay"]["default"], generate_card.DEFAULT_MIN_DELAY)
            self.assertEqual(props["maxDelay"]["default"], generate_card.DEFAULT_MAX_DELAY)
            self.assertEqual(cap["input_schema"]["required"], [])
            self.assertFalse(cap["input_schema"]["additionalProperties"])

    def test_health_index_aliases_and_404(self):
        status, _, body = request(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "healthy")
        status, _, body = request(self.base + "/")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["product_url"], PRODUCT_URL)
        status, _, _ = request(self.base + "/agent-card.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/agents.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/does-not-exist")
        self.assertEqual(status, 404)
        status, _, _ = request(self.base + "/a2a")
        self.assertEqual(status, 405)
        status, _, _ = request(self.base + "/", "OPTIONS")
        self.assertEqual(status, 204)

    def test_committed_files_match_snapshot(self):
        snapshot = json.loads(
            (ROOT / "data" / "business-contact-scraper-actor.json").read_text(encoding="utf-8")
        )
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        agents = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        base = card["supportedInterfaces"][0]["url"][: -len("/a2a")]
        self.assertEqual(card, generate_card.build_card(snapshot, base))
        self.assertEqual(agents, generate_card.build_agents(snapshot, base))
        self.assertEqual(card["name"], snapshot["title"])
        self.assertEqual(card["description"], snapshot["description"])
        self.assertEqual(card["version"], snapshot["version"])
        self.assertEqual(card["iconUrl"], snapshot["picture_url"])
        self.assertEqual(snapshot["actor"], "benthepythondev/business-contact-scraper")
        self.assertEqual(snapshot["store_url"], PRODUCT_URL)
        self.assertEqual(snapshot["actor_id"], "m17Jw39opmFhRLX2S")
        self.assertEqual(
            snapshot["example_input"],
            {
                "source": "localch",
                "searchQuery": "restaurant",
                "cities": ["zurich"],
                "maxResults": 3,
                "maxPages": 1,
                "includeContactDetails": True,
                "useApifyProxy": True,
            },
        )
        self.assertEqual(snapshot["pricing"]["model"], "PAY_PER_EVENT")
        self.assertEqual(
            [e["key"] for e in snapshot["pricing"]["events"]],
            ["apify-actor-start", "apify-default-dataset-item"],
        )
        self.assertEqual(snapshot["pricing"]["events"][1]["price_usd_free"], 0.002)
        self.assertEqual(snapshot["pricing"]["events"][0]["price_usd_free"], 0.00005)

    def test_prose_and_catalog_policy(self):
        snapshot = json.loads(
            (ROOT / "data" / "business-contact-scraper-actor.json").read_text(encoding="utf-8")
        )
        for name in ("README.md", "llms.txt"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("\u2014", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("github.io", text, name)
        for name in ("agent-card.json", "agents.json"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("github.io", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("\u2014", text.replace(snapshot["title"], ""), name)
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn(PRODUCT_URL, readme)
        policy_files = ("README.md", "llms.txt", "agent-card.json", "agents.json")
        for name in policy_files:
            lowered = (ROOT / name).read_text(encoding="utf-8").lower()
            for forbidden in (
                "gumroad.com",
                "rapidapi.com",
                "api.market",
                "mcpize",
                "zyla",
                "apilayer",
                "apihub",
                "listingrail",
                "whop.com",
                "stripe.com",
                "paddle.com",
                "lemonsqueezy",
                "paypal",
            ):
                self.assertNotIn(forbidden, lowered, f"{forbidden} in {name}")

    # ---- JSON-RPC core ---------------------------------------------------------------------------------------------

    def test_send_message_search_completed(self):
        data = {
            "searchQuery": "  Zahnarzt   Praxis ",
            "cities": ["Zürich", "  Basel  "],
            "maxResults": "10",
            "maxPages": "2",
            "includeContactDetails": False,
            "useApifyProxy": "false",
            "minDelay": 0.5,
            "maxDelay": "5",
        }
        response = self.rpc("SendMessage", {"message": self.message(data=data)})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(len(task["artifacts"]), 1)
        artifact = task["artifacts"][0]
        payload = artifact["parts"][0]["data"]
        self.assertEqual(payload["skill"], "localch.search_businesses")
        self.assertEqual(payload["count"], len(FIXTURE_ROWS))
        self.assertEqual(payload["items"], FIXTURE_ROWS)
        self.assertEqual(payload["source"], PRODUCT_URL)
        expected_input = {
            "source": "localch",
            "searchQuery": "Zahnarzt Praxis",
            "cities": ["zürich", "basel"],
            "maxResults": 10,
            "maxPages": 2,
            "includeContactDetails": False,
            "useApifyProxy": False,
            "minDelay": 0.5,
            "maxDelay": 5.0,
        }
        self.assertEqual(payload["input"], expected_input)
        self.assertIn(PRODUCT_URL, artifact["parts"][1]["text"])
        self.assertEqual([m["role"] for m in task["history"]], ["ROLE_USER", "ROLE_AGENT"])
        self.assertEqual(task["status"]["message"]["role"], "ROLE_AGENT")
        self.assertEqual(self.last_actor_input(), expected_input)

    def test_send_message_text_intent(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Search local.ch for Zahnarzt in bern, maxResults 20")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "localch.search_businesses")
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "Zahnarzt", "cities": ["bern"], "maxResults": 20})
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Find restaurants in zurich, maxResults 10")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "restaurants", "cities": ["zurich"], "maxResults": 10})
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="List 10 hotels in lucerne and zurich, maxResults 15")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "hotels", "cities": ["lucerne", "zurich"], "maxResults": 15})
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="searchQuery: Treuhand cities: basel, zurich maxResults 25")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "Treuhand", "cities": ["basel", "zurich"], "maxResults": 25})
        self.assertEqual(self.last_actor_input(), expected)

    def test_send_message_default_input(self):
        response = self.rpc("SendMessage", {"message": self.message(data={})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "localch.search_businesses")
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

        response = self.rpc("SendMessage", {"message": self.message(text="List businesses")})
        self.assertNotIn("error", response)
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

    def test_send_message_summary_skill(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"skill": "localch.contact_summary", "searchQuery": "restaurant", "maxResults": 25}
                )
            },
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        summary = payload["summary"]
        self.assertEqual(summary["business_count"], 4)
        self.assertEqual(summary["unique_business_count"], 4)
        self.assertEqual(summary["city_count"], 2)
        self.assertEqual(summary["by_city"], {"Zürich": 3, "Bern": 1})
        self.assertEqual(summary["category_count"], 3)
        self.assertEqual(summary["by_category"], {"Restaurant": 2, "Hotel": 1, "Zahnarzt": 1})
        self.assertEqual(summary["by_postal_code"], {"8001": 2, "3000": 1, "8006": 1})
        self.assertEqual(summary["by_country"], {"CH": 4})
        self.assertEqual(summary["by_source"], {"localch": 4})
        self.assertEqual(summary["with_phone_count"], 4)
        self.assertEqual(summary["with_email_count"], 2)
        self.assertEqual(summary["with_website_count"], 3)
        self.assertEqual(summary["with_address_count"], 4)
        self.assertEqual(summary["with_street_count"], 4)
        self.assertEqual(summary["with_postal_code_count"], 4)
        self.assertEqual(summary["with_city_count"], 4)
        self.assertEqual(summary["with_category_count"], 4)
        self.assertEqual(summary["with_coordinates_count"], 3)
        self.assertEqual(summary["with_source_url_count"], 4)
        self.assertEqual(summary["phone_coverage_pct"], 100.0)
        self.assertEqual(summary["email_coverage_pct"], 50.0)
        self.assertEqual(summary["website_coverage_pct"], 75.0)
        self.assertIn("returned rows", summary["note"])
        self.assertIn("no figure is estimated", summary["note"])
        self.assertIn("FADP", summary["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("Summary of 4 business row(s) (4 unique business(es), 2 city/cities, 3 category(ies))", text)
        self.assertIn("phone 4 (100.0%)", text)
        self.assertIn("By city: Zürich (3), Bern (1)", text)
        self.assertIn("By category: Restaurant (2), Hotel (1), Zahnarzt (1)", text)
        self.assertIn("returned rows, not total local.ch listings", text)
        self.assertIn(PRODUCT_URL, text)

    def test_send_message_summary_from_text(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Summarize local.ch businesses for restaurant in zurich")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "localch.contact_summary")
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "restaurant", "cities": ["zurich"]})
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Contact coverage stats for Treuhand in basel, maxResults 25")},
        )
        self.assertNotIn("error", response)
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "localch.contact_summary")
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "Treuhand", "cities": ["basel"], "maxResults": 25})
        self.assertEqual(self.last_actor_input(), expected)

    def test_accepts_wrapped_input_and_arguments(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={
                        "skill": "localch.search_businesses",
                        "input": {"searchQuery": "hotel", "cities": ["lucerne"], "maxResults": 7},
                    }
                )
            },
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "hotel", "cities": ["lucerne"], "maxResults": 7})
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"arguments": {"searchQuery": "garage", "maxResults": "10", "includeContactDetails": False}}
                )
            },
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected.update({"searchQuery": "garage", "maxResults": 10, "includeContactDetails": False})
        self.assertEqual(self.last_actor_input(), expected)

    def test_invalid_params_errors(self):
        cases = [
            {"maxResults": -1},
            {"maxResults": 1001},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"maxPages": 0},
            {"maxPages": 201},
            {"searchQuery": 123},
            {"searchQuery": "x" * 201},
            {"searchQuery": "bad\x00query"},
            {"cities": 123},
            {"cities": ["zurich", 1]},
            {"cities": ["x" * 101]},
            {"cities": ["c" + str(i) for i in range(51)]},
            {"includeContactDetails": "maybe"},
            {"includeContactDetails": 1},
            {"useApifyProxy": "maybe"},
            {"minDelay": -1},
            {"minDelay": 31},
            {"minDelay": "abc"},
            {"minDelay": True},
            {"maxDelay": 61},
            {"source": "google"},
            {"unknown": 1},
            {"skill": "localch.nope"},
        ]
        for data in cases:
            response = self.rpc("SendMessage", {"message": self.message(data=data)})
            self.assertEqual(response["error"]["code"], -32602, data)
            self.assertEqual(response["error"]["data"][0]["reason"], "INVALID_PARAMS")

    def test_invalid_message_shapes(self):
        response = self.rpc("SendMessage", {})
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc(
            "SendMessage", {"message": {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hi"}]}}
        )
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc("SendMessage", {"message": {"messageId": "m2", "role": "ROLE_USER", "parts": []}})
        self.assertEqual(response["error"]["code"], -32602)

    def test_task_lifecycle_and_listing(self):
        context_id = "ctx-lifecycle-1"
        sent = self.rpc(
            "SendMessage",
            {"message": self.message(data={"maxResults": 3}, context_id=context_id)},
        )
        task = sent["result"]["task"]
        task_id = task["id"]
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["id"], task_id)
        self.assertEqual(got["result"]["contextId"], context_id)
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_COMPLETED")
        listed = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 10, "includeArtifacts": False})
        result = listed["result"]
        self.assertEqual(result["totalSize"], 1)
        self.assertEqual(result["tasks"][0]["id"], task_id)
        self.assertNotIn("artifacts", result["tasks"][0])
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_COMPLETED"})
        self.assertEqual(filtered["result"]["totalSize"], 1)
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_FAILED"})
        self.assertEqual(filtered["result"]["totalSize"], 0)

    def test_get_and_cancel_unknown_and_terminal(self):
        missing = self.rpc("GetTask", {"id": "nope"})
        self.assertEqual(missing["error"]["code"], -32001)
        self.assertEqual(missing["error"]["data"][0]["reason"], "TASK_NOT_FOUND")
        cancel_missing = self.rpc("CancelTask", {"id": "nope"})
        self.assertEqual(cancel_missing["error"]["code"], -32001)
        sent = self.rpc("SendMessage", {"message": self.message(data={"maxResults": 3})})
        task_id = sent["result"]["task"]["id"]
        cancel_done = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(cancel_done["error"]["code"], -32002)
        self.assertEqual(cancel_done["error"]["data"][0]["reason"], "TASK_NOT_CANCELABLE")

    def test_unknown_method_and_unsupported_capabilities(self):
        response = self.rpc("NopeMethod", {})
        self.assertEqual(response["error"]["code"], -32601)
        for method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            response = self.rpc(method, {})
            self.assertEqual(response["error"]["code"], -32004, method)
            self.assertEqual(response["error"]["data"][0]["reason"], "UNSUPPORTED_OPERATION")
        response = self.rpc("CreateTaskPushNotificationConfig", {})
        self.assertEqual(response["error"]["code"], -32003)

    def test_version_header(self):
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "0.3"})
        self.assertEqual(response["error"]["code"], -32009)
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "1.0"})
        self.assertNotIn("error", response)

    def test_return_immediately_and_cancel(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"searchQuery": SLOW_QUERY, "maxResults": 3}),
                "configuration": {"returnImmediately": True},
            },
        )
        task = response["result"]["task"]
        task_id = task["id"]
        self.assertIn(task["status"]["state"], ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"))
        deadline = time.time() + 3
        while time.time() < deadline:
            with self.mock.lock:
                if self.mock.actor_inputs and self.mock.actor_inputs[-1].get("searchQuery") == SLOW_QUERY:
                    break
            time.sleep(0.01)
        canceled = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        deadline = time.time() + 3
        while time.time() < deadline and not self.mock.aborts:
            time.sleep(0.01)
        self.assertTrue(self.mock.aborts)
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_CANCELED")

    def test_return_immediately_completes(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"maxResults": 4}),
                "configuration": {"returnImmediately": True},
            },
        )
        task_id = response["result"]["task"]["id"]
        deadline = time.time() + 3
        state = None
        got = None
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task_id})
            state = got["result"]["status"]["state"]
            if state in ("TASK_STATE_COMPLETED", "TASK_STATE_FAILED"):
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_COMPLETED")
        self.assertEqual(got["result"]["artifacts"][0]["parts"][0]["data"]["count"], len(FIXTURE_ROWS))

    def test_actor_failure_becomes_failed_task(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"searchQuery": FAILURE_QUERY})})
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("FAILED", task["status"]["message"]["parts"][0]["text"])
        self.assertEqual(task["artifacts"], [])

    def test_empty_actor_run_completes_with_zero_rows(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"searchQuery": EMPTY_QUERY})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertTrue(payload["runId"])
        self.assertIn("found no business rows", payload["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("no business rows", text)
        self.assertIn(PRODUCT_URL, text)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(data={"skill": "localch.contact_summary", "searchQuery": EMPTY_QUERY})},
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["summary"]["business_count"], 0)
        self.assertEqual(payload["items"], [])

    def test_json_rpc_protocol_errors(self):
        status, _, body = request(self.base + "/a2a", "POST", raw="{not json")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32700)
        status, _, body = request(self.base + "/a2a", "POST", {"jsonrpc": "1.0", "id": 1, "method": "ListTasks"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32600)
        status, _, body = request(self.base + "/a2a", "POST", [])
        self.assertEqual(json.loads(body)["error"]["code"], -32600)

    def test_batch_requests(self):
        batch = [
            {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {"pageSize": 5}},
            {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": "missing"}},
        ]
        status, _, body = request(self.base + "/a2a", "POST", batch)
        self.assertEqual(status, 200)
        results = json.loads(body)
        self.assertEqual(len(results), 2)
        self.assertIn("result", results[0])
        self.assertEqual(results[1]["error"]["code"], -32001)

    def test_notification_returns_no_content(self):
        status, _, body = request(
            self.base + "/a2a",
            "POST",
            {"jsonrpc": "2.0", "method": "ListTasks", "params": {}},
        )
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")

    def test_task_history_length_and_pagination(self):
        context_id = "ctx-page-1"
        ids = []
        for idx in range(3):
            sent = self.rpc(
                "SendMessage",
                {
                    "message": self.message(
                        data={"maxResults": idx + 1}, context_id=context_id
                    )
                },
            )
            ids.append(sent["result"]["task"]["id"])
        page1 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2})
        self.assertEqual(len(page1["result"]["tasks"]), 2)
        self.assertEqual(page1["result"]["totalSize"], 3)
        self.assertTrue(page1["result"]["nextPageToken"])
        page2 = self.rpc(
            "ListTasks", {"contextId": context_id, "pageSize": 2, "pageToken": page1["result"]["nextPageToken"]}
        )
        self.assertEqual(len(page2["result"]["tasks"]), 1)
        self.assertEqual(page2["result"]["nextPageToken"], "")
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 1})
        self.assertEqual(len(got["result"]["history"]), 1)
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 0})
        self.assertNotIn("history", got["result"])


class AuthAndConfigTests(unittest.TestCase):
    def setUp(self):
        self.mock = MockApify(("127.0.0.1", 0))
        self.mock_thread = threading.Thread(target=self.mock.serve_forever, daemon=True)
        self.mock_thread.start()
        self.mock_url = f"http://127.0.0.1:{self.mock.server_address[1]}"
        self.httpds = []

    def tearDown(self):
        for httpd in self.httpds:
            httpd.shutdown()
            httpd.server_close()
        self.mock.shutdown()
        self.mock.server_close()

    def make_server(self, token="test-token", bearer_token=""):
        client = server.ApifyClient(
            token=token,
            base_url=self.mock_url,
            actor="benthepythondev~business-contact-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token=bearer_token)
        self.httpds.append(httpd)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        return httpd, f"http://127.0.0.1:{httpd.server_address[1]}"

    def test_bearer_token_protects_rpc_and_card_declares_scheme(self):
        httpd, base = self.make_server(bearer_token="s3cret")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        status, _, _ = request(base + "/a2a", "POST", payload)
        self.assertEqual(status, 401)
        status, _, _ = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401)
        status, _, body = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer s3cret"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["task"]["status"]["state"], "TASK_STATE_COMPLETED")
        status, _, card_body = request(base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        card = json.loads(card_body)
        self.assertIn("bearerAuth", card["securitySchemes"])
        self.assertEqual(card["securitySchemes"]["bearerAuth"]["httpAuthSecurityScheme"]["scheme"], "Bearer")
        self.assertEqual(card["securityRequirements"], [{"schemes": {"bearerAuth": {"list": []}}}])

    def test_missing_apify_token_fails_task_with_actionable_message(self):
        _, base = self.make_server(token="")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("APIFY_TOKEN", task["status"]["message"]["parts"][0]["text"])

    def test_bad_apify_token_is_failed_not_crash(self):
        _, base = self.make_server(token="wrong-token")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("401", task["status"]["message"]["parts"][0]["text"])


class HelperTests(unittest.TestCase):
    def test_build_actor_input_defaults_and_validation(self):
        self.assertEqual(server.build_actor_input({}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input(
                {
                    "searchQuery": "  Zahnarzt   Praxis ",
                    "cities": ["Zürich", "  Basel  "],
                    "maxResults": "10",
                }
            ),
            {
                "source": "localch",
                "searchQuery": "Zahnarzt Praxis",
                "cities": ["zürich", "basel"],
                "maxResults": 10,
                "maxPages": 1,
                "includeContactDetails": True,
                "useApifyProxy": True,
                "minDelay": 1.5,
                "maxDelay": 3.5,
            },
        )
        self.assertEqual(
            server.build_actor_input(
                {
                    "cities": "zurich, geneva",
                    "maxPages": 2,
                    "includeContactDetails": False,
                    "useApifyProxy": False,
                    "minDelay": 0.5,
                    "maxDelay": 5,
                }
            ),
            {
                "source": "localch",
                "searchQuery": "restaurant",
                "cities": ["zurich", "geneva"],
                "maxResults": 3,
                "maxPages": 2,
                "includeContactDetails": False,
                "useApifyProxy": False,
                "minDelay": 0.5,
                "maxDelay": 5.0,
            },
        )
        self.assertEqual(server.build_actor_input({"city": "Bern"})["cities"], ["bern"])
        self.assertEqual(
            server.build_actor_input({"searchQuery": None, "cities": None, "maxResults": None}),
            DEFAULT_INPUT,
        )
        self.assertEqual(server.build_actor_input({"searchQuery": "", "cities": []}), DEFAULT_INPUT)
        self.assertEqual(server.build_actor_input({"searchQuery": "   "}), DEFAULT_INPUT)
        self.assertEqual(server.build_actor_input({"searchQuery": "x" * 200})["searchQuery"], "x" * 200)
        for bad in (
            {"maxResults": -1},
            {"maxResults": 1001},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"maxPages": 0},
            {"maxPages": 201},
            {"searchQuery": 123},
            {"searchQuery": ["restaurant"]},
            {"searchQuery": "x" * 201},
            {"searchQuery": "bad\x00query"},
            {"cities": 123},
            {"cities": "zurich", "unknown": 1},
            {"cities": ["a", 1]},
            {"cities": ["x" * 101]},
            {"cities": ["c" + str(i) for i in range(51)]},
            {"includeContactDetails": "maybe"},
            {"includeContactDetails": 1},
            {"useApifyProxy": "maybe"},
            {"minDelay": -1},
            {"minDelay": 31},
            {"minDelay": "abc"},
            {"minDelay": True},
            {"maxDelay": 61},
            {"source": "google"},
            {"unknown": 1},
        ):
            with self.assertRaises(server.InvalidParams):
                server.build_actor_input(bad)

    def test_parse_text_extracts_terms_and_limits(self):
        self.assertEqual(
            server._parse_text("Search local.ch for Zahnarzt in bern, maxResults 20"),
            {"searchQuery": "Zahnarzt", "cities": ["bern"], "maxResults": 20},
        )
        self.assertEqual(
            server._parse_text("Find restaurants in zurich, maxResults 10"),
            {"searchQuery": "restaurants", "cities": ["zurich"], "maxResults": 10},
        )
        self.assertEqual(
            server._parse_text("List 10 hotels in lucerne and zurich, maxResults 15"),
            {"searchQuery": "hotels", "cities": ["lucerne", "zurich"], "maxResults": 15},
        )
        self.assertEqual(
            server._parse_text("Find 50 restaurants in geneva"),
            {"searchQuery": "restaurants", "cities": ["geneva"], "maxResults": 50},
        )
        self.assertEqual(
            server._parse_text("searchQuery: Treuhand cities: basel, zurich maxResults 25"),
            {"searchQuery": "Treuhand", "cities": ["basel", "zurich"], "maxResults": 25},
        )
        self.assertEqual(
            server._parse_text("Restaurants in bern, maxPages 2"),
            {"searchQuery": "Restaurants", "cities": ["bern"], "maxPages": 2},
        )
        self.assertEqual(
            server._parse_text("Find hotels in lucerne without contact details"),
            {"searchQuery": "hotels", "cities": ["lucerne"], "includeContactDetails": False},
        )
        self.assertEqual(
            server._parse_text("Search local.ch for hotels"),
            {"searchQuery": "hotels"},
        )
        self.assertEqual(server._parse_text("List businesses"), {})
        self.assertEqual(server._parse_text("Search local.ch"), {})

    def test_wants_summary(self):
        self.assertTrue(server._wants_summary("Summarize local.ch businesses for restaurant in zurich"))
        self.assertTrue(server._wants_summary("Contact coverage stats for Treuhand in basel"))
        self.assertTrue(server._wants_summary("What is the category breakdown?"))
        self.assertTrue(server._wants_summary("How many businesses came back?"))
        self.assertFalse(server._wants_summary("Find restaurants in zurich"))
        self.assertFalse(server._wants_summary("Search local.ch for Zahnarzt in bern"))

    def test_summarize_businesses_handles_empty_and_malformed_rows(self):
        summary = server.summarize_businesses([{"status": "no_results", "message": "no rows"}])
        self.assertEqual(summary["business_count"], 0)
        self.assertEqual(summary["unique_business_count"], 0)
        self.assertEqual(summary["city_count"], 0)
        self.assertEqual(summary["by_city"], {})
        self.assertEqual(summary["category_count"], 0)
        self.assertEqual(summary["by_category"], {})
        self.assertEqual(summary["with_phone_count"], 0)
        self.assertEqual(summary["with_email_count"], 0)
        self.assertEqual(summary["with_website_count"], 0)
        self.assertEqual(summary["with_coordinates_count"], 0)
        self.assertIsNone(summary["phone_coverage_pct"])
        self.assertIsNone(summary["email_coverage_pct"])
        self.assertIsNone(summary["website_coverage_pct"])

        summary = server.summarize_businesses(
            [
                "not a row",
                {"status": "no_results", "message": "x"},
                {"source": "localch"},
                {
                    "name": "Acme AG",
                    "city": "Zürich",
                    "category": "Restaurant",
                    "postal_code": "8001",
                    "country": "CH",
                    "phone": "+41",
                    "email": "",
                    "website": "",
                    "address": "Addr",
                    "street": "St",
                    "latitude": "1",
                    "longitude": "2",
                    "source_url": "https://x/1",
                    "source": "localch",
                },
                {
                    "name": "acme ag",
                    "city": " Zürich ",
                    "category": "",
                    "postal_code": None,
                    "country": "",
                    "phone": None,
                    "email": None,
                    "website": None,
                    "address": "",
                    "street": None,
                    "latitude": "1",
                    "longitude": None,
                    "source_url": "HTTPS://X/1",
                    "source": " localch ",
                },
                {
                    "name": "Beta GmbH",
                    "city": None,
                    "category": "Hotel",
                    "source_url": None,
                    "source": "localch",
                    "phone": "+41",
                    "address": "A",
                },
            ]
        )
        self.assertEqual(summary["business_count"], 3)
        self.assertEqual(summary["unique_business_count"], 2)
        self.assertEqual(summary["city_count"], 2)
        self.assertEqual(summary["by_city"], {"Zürich": 2, "unknown": 1})
        self.assertEqual(summary["category_count"], 3)
        self.assertEqual(summary["by_category"], {"Hotel": 1, "Restaurant": 1, "unknown": 1})
        self.assertEqual(summary["by_postal_code"], {"unknown": 2, "8001": 1})
        self.assertEqual(summary["by_country"], {"unknown": 2, "CH": 1})
        self.assertEqual(summary["by_source"], {"localch": 3})
        self.assertEqual(summary["with_phone_count"], 2)
        self.assertEqual(summary["with_email_count"], 0)
        self.assertEqual(summary["with_website_count"], 0)
        self.assertEqual(summary["with_address_count"], 2)
        self.assertEqual(summary["with_street_count"], 1)
        self.assertEqual(summary["with_postal_code_count"], 1)
        self.assertEqual(summary["with_city_count"], 2)
        self.assertEqual(summary["with_category_count"], 2)
        self.assertEqual(summary["with_coordinates_count"], 1)
        self.assertEqual(summary["with_source_url_count"], 2)
        self.assertEqual(summary["phone_coverage_pct"], 66.7)
        self.assertEqual(summary["email_coverage_pct"], 0.0)
        self.assertEqual(summary["website_coverage_pct"], 0.0)

    def test_business_rows_drops_markers_and_empty_rows(self):
        rows = server._business_rows(
            [
                {"status": "no_results", "message": "x"},
                "bad",
                {"name": "  "},
                {"phone": "+41"},
                {"name": " Acme AG ", "city": "Zürich"},
                {"name": "Beta GmbH", "city": "Bern"},
            ]
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual([row["name"] for row in rows], [" Acme AG ", "Beta GmbH"])

    def test_validate_card(self):
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(card), [])
        broken = json.loads(json.dumps(card))
        broken["supportedInterfaces"][0]["protocolBinding"] = "REST"
        broken["skills"] = []
        errors = generate_card.validate_card(broken)
        self.assertTrue(any("protocolBinding" in e for e in errors))
        self.assertTrue(any("skills" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
