import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from main import make_request, process_one, deliver, TelegramError
from gateway import Gateway, GatewayError
from storage import Store


def update(i=1, user=123, text="В Грузию на неделю"):
    return {"update_id": i, "message": {"from": {"id": user}, "chat": {"id": user, "type": "private"}, "text": text}}


class Telegram:
    def __init__(self):
        self.sent = []
        self.fail_after = None

    async def send(self, user, text):
        if self.fail_after is not None and len(self.sent) == self.fail_after:
            self.fail_after = None
            raise TelegramError(429, 10)
        self.sent.append((user, text))


class FakeGateway:
    def __init__(self):
        self.calls = []
        self.acks = []
        self.reply = {"requestId": "r", "text": "День 1: Тбилиси", "kind": "itinerary"}
        self.error = None

    def send(self, request):
        self.calls.append(request)
        if self.error:
            raise self.error
        return self.reply

    def delivered(self, request_id):
        self.acks.append(request_id)


class BotTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "travel.db"
        self.store = Store(self.path)
        self.gateway = FakeGateway()
        self.telegram = Telegram()

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_private_sender_and_chat_must_match(self):
        for change in [
            {"chat": {"id": -1, "type": "group"}},
            {"chat": {"id": 456, "type": "private"}},
            {"from": {"id": -1}},
        ]:
            value = update()
            value["message"].update(change)
            self.assertIsNone(make_request(value))

    def test_commands_and_deep_links_never_become_arbitrary_model_input(self):
        self.assertEqual(make_request(update(text="/start travel_campaign_1"))["source"], "campaign_1")
        self.assertEqual(make_request(update(text="/start bind_" + "a" * 43))["setupCode"], "a" * 43)
        self.assertEqual(make_request(update(text="/trip"))["action"], "trip")
        self.assertIn("_local", make_request(update(text="/help")))
        media = update()
        del media["message"]["text"]
        self.assertIn("_local", make_request(media))
        self.assertIn("_local", make_request(update(text="x" * 1501)))

    async def test_help_does_not_use_gateway(self):
        self.store.enqueue(update(text="/help"))
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.assertEqual(self.gateway.calls, [])
        self.assertIn("OpenRouter", self.telegram.sent[0][1])

    async def test_reply_is_persisted_before_delivery_and_reused_after_restart(self):
        self.store.enqueue(update())
        self.telegram.fail_after = 0
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.assertEqual(len(self.gateway.calls), 1)
        self.assertEqual(self.gateway.acks, [])
        self.store.close()
        self.store = Store(self.path)
        await process_one(self.store, self.gateway, self.telegram, self.store.pending(now=10**12)[0])
        self.assertEqual(len(self.gateway.calls), 1)
        self.assertEqual(self.gateway.acks, ["r"])
        self.assertEqual(self.telegram.sent, [("123", "День 1: Тбилиси")])

    async def test_failed_second_chunk_never_resends_first_chunk(self):
        self.gateway.reply = {"requestId": "r", "kind": "itinerary", "text": "x" * 7001}
        self.store.enqueue(update())
        self.telegram.fail_after = 1
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        await process_one(self.store, self.gateway, self.telegram, self.store.pending(now=10**12)[0])
        self.assertEqual([len(text) for _, text in self.telegram.sent], [3500, 3500, 1])
        self.assertEqual(len(self.gateway.calls), 1)
        self.assertEqual(self.gateway.acks, ["r"])

    async def test_network_retry_preserves_update_id_and_payload(self):
        self.store.enqueue(update())
        self.gateway.error = GatewayError(0, retry_after=5)
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.gateway.error = None
        await process_one(self.store, self.gateway, self.telegram, self.store.pending(now=10**12)[0])
        self.assertEqual(self.gateway.calls[0], self.gateway.calls[1])

    async def test_personal_denial_is_delivered_without_retry_and_telegram_block_is_terminal(self):
        self.store.enqueue(update())
        self.gateway.error = GatewayError(403, text="Это личный бот другого владельца.", terminal=True)
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.assertIn("другого владельца", self.telegram.sent[0][1])
        self.assertEqual(self.store.pending(now=10**12), [])

    async def test_two_users_have_distinct_requests_and_delivery(self):
        self.store.enqueue(update())
        self.store.enqueue(update(2, 456))
        for row in self.store.pending():
            await process_one(self.store, self.gateway, self.telegram, row)
        self.assertEqual({request["telegramUserId"] for request in self.gateway.calls}, {"123", "456"})
        self.assertEqual({user for user, _ in self.telegram.sent}, {"123", "456"})

    async def test_delivery_shutdown_cancels_workers_before_the_store_is_closed(self):
        started = asyncio.Event()
        cancelled = asyncio.Event()

        class BlockingTelegram:
            async def send(self, user, text):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()

        self.store.enqueue(update(text="/help"))
        parent = asyncio.create_task(deliver(self.store, self.gateway, BlockingTelegram()))
        await asyncio.wait_for(started.wait(), 2)
        parent.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await parent
        self.assertTrue(cancelled.is_set(), "worker must finish before main closes SQLite")


class HttpGatewayTests(unittest.TestCase):
    def test_local_http_contract_and_auth_header(self):
        received = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                received.append((self.path, self.headers["Authorization"], body))
                response = {"requestId": "r1", "kind": "itinerary", "text": "День 1"} if self.path.endswith("message") else {"ok": True}
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(response).encode())

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            gateway = Gateway(f"http://127.0.0.1:{server.server_port}", "a" * 43)
            response = gateway.send(make_request(update()))
            gateway.delivered(response["requestId"])
            self.assertEqual(received[0][0], "/api/travel/message")
            self.assertEqual(received[0][1], "Bearer " + "a" * 43)
            self.assertEqual(received[0][2]["telegramUserId"], "123")
            self.assertEqual(received[1][0], "/api/travel/delivered")
        finally:
            server.shutdown()
            server.server_close()
            worker.join()

    def test_non_https_external_origins_and_credentials_are_rejected(self):
        for url in ["http://example.org", "https://user:pass@example.org", "https://example.org/path", "https://example.org?key=secret"]:
            with self.assertRaises(ValueError):
                Gateway(url, "a" * 43)
