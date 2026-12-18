import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread, Event
from unittest.mock import patch

from main import make_request, process_one, deliver, reply_chunks, TelegramError, Telegram as TelegramApi
from gateway import Gateway, GatewayError
from storage import Store


def update(i=1, user=123, text="В Грузию на неделю"):
    return {"update_id": i, "message": {"from": {"id": user}, "chat": {"id": user, "type": "private"}, "text": text}}


class Telegram:
    def __init__(self):
        self.sent = []
        self.fail_after = None
        self.actions = []

    def call(self, method, **payload):
        self.actions.append((method, payload))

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

    async def test_only_last_welcome_chunk_offers_three_plain_text_starters(self):
        labels = ["🎲 Куда-нибудь на выходные", "🗺 Составить маршрут", "🔎 Найти билеты или жильё"]
        telegram = TelegramApi("test")
        sent = []

        def call(method, **payload):
            if method == "sendMessage":
                sent.append(payload)
                return {"message_id": len(sent)}

        telegram.call = call
        for i, extra in enumerate([{"kind": "welcome", "starters": labels}, {"kind": "welcome"},
                                   {"kind": "notice", "starters": labels},
                                   {"kind": "welcome", "starters": ["/delete", "x", "y"]}], 1):
            self.gateway.reply = {"requestId": str(i), "text": "а" * 3501 if i == 1 else "Ответ", **extra}
            self.store.enqueue(update(i, text="/start"))
            await process_one(self.store, self.gateway, telegram, self.store.pending()[0])
        self.assertEqual(len(sent), 5)
        self.assertEqual([i for i, payload in enumerate(sent) if "reply_markup" in payload], [1])
        markup = sent[1]["reply_markup"]
        self.assertTrue(markup["one_time_keyboard"])
        self.assertTrue(markup["resize_keyboard"])
        self.assertEqual(markup["keyboard"], [[{"text": label}] for label in labels])
        for row in markup["keyboard"]:
            press = make_request(update(text=row[0]["text"]))
            self.assertEqual(press["action"], "message")
            self.assertEqual(press["text"], row[0]["text"])
        self.assertEqual(self.gateway.acks, ["1", "2", "3", "4"])

    async def test_rejected_keyboard_still_delivers_notice_before_ack(self):
        telegram = TelegramApi("test")
        attempts = []

        def call(method, **payload):
            if method == "sendMessage":
                attempts.append(payload)
                if "reply_markup" in payload:
                    raise TelegramError(400)
                return {"message_id": 42}

        telegram.call = call
        self.gateway.reply = {"requestId": "w", "kind": "welcome", "text": "Уведомление",
                              "starters": ["🎲 Выходные", "🗺 Маршрут", "🔎 Поиск"]}
        self.store.enqueue(update(text="/start"))
        await process_one(self.store, self.gateway, telegram, self.store.pending()[0])
        self.assertEqual([p["text"] for p in attempts], ["Уведомление", "Уведомление"])
        self.assertNotIn("reply_markup", attempts[1])
        self.assertEqual(self.gateway.acks, ["w"])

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
        help_text = self.telegram.sent[0][1]
        self.assertNotIn("openai", help_text.lower())
        for command in ("/trip", "/new", "/delete"):
            self.assertIn(command, help_text)
        self.assertIn("https://botdepo.ru/privacy", help_text)
        self.assertEqual(self.telegram.actions, [])

    async def test_typing_renews_until_answer_and_stops_before_delivery_retry(self):
        self.store.enqueue(update())
        ready = Event()
        stopped = asyncio.Event()

        def slow(request):
            ready.wait(1)
            return self.gateway.reply

        async def tick(seconds):
            if len(self.telegram.actions) == 1:
                return
            ready.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        self.gateway.send = slow
        self.telegram.fail_after = 0
        with patch("main.asyncio.sleep", tick):
            await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        expected = [("sendChatAction", {"chat_id": 123, "action": "typing"})] * 2
        self.assertEqual(self.telegram.actions, expected)
        self.assertTrue(stopped.is_set())
        await process_one(self.store, self.gateway, self.telegram, self.store.pending(now=10**12)[0])
        self.store.enqueue(update(2, text="/trip"))
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.assertEqual(self.telegram.actions, expected)
        self.assertEqual(len(self.telegram.sent), 2)

    async def test_typing_failure_is_not_a_delivery_failure(self):
        self.store.enqueue(update())
        attempted = Event()

        def blocked(method, **body):
            attempted.set()
            raise TelegramError(429, 30)

        self.telegram.call = blocked
        self.gateway.send = lambda req: (attempted.wait(1), self.gateway.reply)[1]
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.assertTrue(attempted.is_set())
        self.assertEqual(self.telegram.sent, [("123", "День 1: Тбилиси")])
        self.assertEqual(self.gateway.acks, ["r"])

    async def test_cancelling_search_stops_typing_without_sending_a_reply(self):
        self.store.enqueue(update())
        release = Event()
        started = asyncio.Event()
        stopped = asyncio.Event()

        def slow(request):
            release.wait(2)
            return self.gateway.reply

        async def tick(seconds):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        self.gateway.send = slow
        with patch("main.asyncio.sleep", tick):
            worker = asyncio.create_task(process_one(self.store, self.gateway, self.telegram, self.store.pending()[0]))
            try:
                await asyncio.wait_for(started.wait(), 1)
                worker.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await worker
                self.assertTrue(stopped.is_set())
                self.assertEqual(self.telegram.sent, [])
                self.assertEqual(self.gateway.acks, [])
            finally:
                release.set()

    async def test_clickable_source_uses_telegram_utf16_offsets_after_emoji(self):
        url = "https://museum.example/price?lang=ru&year=2026"
        text = "🎟 450 RUB\n" + url + "\n\nИтого"
        api = TelegramApi("test")
        api.call = lambda method, **payload: payload
        sent = await api.send("123", text)
        self.assertNotIn(url, sent["text"])
        self.assertIn("Итого", sent["text"])
        link, = sent["entities"]
        self.assertEqual(link["url"], url)
        self.assertEqual(link["type"], "text_link")
        self.assertEqual(link["offset"], 11)
        self.assertIn("museum.example", sent["text"].splitlines()[1])

    async def test_rejected_format_retries_plain_saved_text_before_ack(self):
        api = TelegramApi("test")
        sent = []

        def call(method, **payload):
            if method == "sendMessage":
                sent.append(payload)
                if "entities" in payload:
                    raise TelegramError(400)
                self.assertEqual(self.gateway.acks, [])

        api.call = call
        self.store.enqueue(update())
        self.gateway.reply["text"] = "Поезд\nhttps://tickets.example/train/"
        await process_one(self.store, self.gateway, api, self.store.pending()[0])
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[1]["text"], self.gateway.reply["text"])
        self.assertEqual(self.gateway.acks, ["r"])
        self.assertEqual(len(self.gateway.calls), 1)

    async def test_blocked_delivery_logs_code_only_and_never_acknowledges_success(self):
        api = TelegramApi("test")

        def call(method, **payload):
            if method == "sendMessage":
                raise TelegramError(403)

        api.call = call
        self.store.enqueue(update())
        with self.assertLogs(level="WARNING") as warnings:
            await process_one(self.store, self.gateway, api, self.store.pending()[0])
        self.assertEqual([r.getMessage() for r in warnings.records if r.name == "root"],
                         ["milestone=delivery_rejected code=403"])
        self.assertEqual(self.gateway.acks, [])
        self.assertEqual(self.store.pending(now=10**12), [])

    async def test_train_links_and_bold_survive_shortening_previous_links(self):
        api = TelegramApi("test")
        api.call = lambda method, **payload: payload
        url = "https://tickets.example/long?train=742"
        booking = "https://rasp.yandex.ru/search/train/?when=2026-12-17"
        sent = await api.send("123", f"🚆 Москва\nДешевле всего из найденных: №742В · от 808 ₽\n{url}\n{booking}")
        encoded = sent["text"].encode("utf-16-le")
        labels = {}
        for entity in sent["entities"]:
            start = entity["offset"] * 2
            labels[entity.get("url", entity["type"])] = encoded[start:start + 2 * entity["length"]].decode("utf-16-le")
        self.assertIn("742В", labels["bold"])
        self.assertIn("tickets.example", labels[url])
        self.assertIn("билет", labels[booking].lower())

    async def test_text_sent_before_welcome_never_reaches_ai_even_after_restart_and_late_poll(self):
        class WelcomeTelegram(Telegram):
            async def send(self, user, text):
                await super().send(user, text)
                return {"message_id": 50}

        telegram = WelcomeTelegram()
        self.gateway.reply = {"kind": "welcome", "text": "Уведомление", "requestId": "w"}
        self.store.enqueue(update(1, text="/start"))
        self.store.enqueue(update(2, text="до уведомления"))
        await process_one(self.store, self.gateway, telegram, self.store.pending()[0])
        self.store.close()
        self.store = Store(self.path)
        for i, message_id, text in [(3, 49, "задержка"), (4, 51, "/trip"), (5, 52, "после уведомления")]:
            value = update(i, text=text)
            value["message"]["message_id"] = message_id
            self.store.enqueue(value)
        self.gateway.reply = {"kind": "notice", "text": "Ответ", "requestId": "r"}
        for _ in range(4):
            for row in self.store.pending():
                await process_one(self.store, self.gateway, telegram, row)
        self.assertEqual([r.get("text", r["action"]) for r in self.gateway.calls],
                         ["start", "trip", "после уведомления"])
        self.assertTrue(any("ещё раз" in text for _, text in telegram.sent))
        self.assertFalse(self.store.pending(now=10**12))

    async def test_source_links_are_intact_across_delivery_retry(self):
        url = "https://museum.example/" + "a" * 400
        text = "П" * 3480 + "\n" + url + "\nИтог: 700 RUB"
        self.gateway.reply["text"] = text
        self.store.enqueue(update())
        self.telegram.fail_after = 1
        await process_one(self.store, self.gateway, self.telegram, self.store.pending()[0])
        self.store.close()
        self.store = Store(self.path)
        await process_one(self.store, self.gateway, self.telegram, self.store.pending(now=10**12)[0])
        parts = [s for _, s in self.telegram.sent]
        self.assertEqual("".join(parts), text)
        self.assertTrue(any(url in part for part in parts))
        self.assertEqual(len(self.gateway.calls), 1)
        self.assertEqual(self.gateway.acks, ["r"])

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

    async def test_restart_does_not_forward_expired_inbox_text_to_the_gateway(self):
        self.store.enqueue(update())
        self.store.db.execute("UPDATE inbox SET created=created-?", (31 * 86400,))
        self.store.db.commit()
        self.store.close()
        self.store = Store(self.path)
        stale = self.store.pending()[0]
        await process_one(self.store, self.gateway, self.telegram, stale)
        self.assertEqual(self.gateway.calls, [], "expired copied payload must never reach the provider")
        self.assertEqual(self.telegram.sent, [])

    async def test_cancelled_copied_row_is_not_submitted_to_the_gateway(self):
        self.store.enqueue(update())
        stale = self.store.pending()[0]
        self.store.enqueue(update(2, text="/delete"))
        await process_one(self.store, self.gateway, self.telegram, stale)
        self.assertEqual(self.gateway.calls, [])


class HttpGatewayTests(unittest.TestCase):
    def test_disabled_ai_releases_trip_and_help_but_proxy_failure_keeps_delete(self):
        deletes = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                status, result = 200, {"ok": True}
                if body.get("action") == "message":
                    status, result = 503, {"code": "disabled", "error": "ИИ отключён. Используйте /trip."}
                if body.get("action") == "trip":
                    result = {"kind": "saved_trip", "text": "Казань", "requestId": "t"}
                if body.get("action") == "delete":
                    deletes.append(body["updateId"])
                    if len(deletes) == 1:
                        status, result = 502, None
                    else:
                        result = {"kind": "deleted", "text": "Удалено", "requestId": "d"}
                self.send_response(status)
                self.end_headers()
                self.wfile.write(json.dumps(result).encode() if result else b"Bad Gateway")

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        gateway = Gateway(f"http://127.0.0.1:{server.server_port}", "a" * 43)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "travel.db"
            with self.subTest("disabled"):
                store, telegram = Store(path), Telegram()
                try:
                    for i, text in enumerate(["Маршрут", "/trip", "/help"], 1):
                        store.enqueue(update(i, text=text))
                    for _ in range(3):
                        for row in store.pending():
                            asyncio.run(process_one(store, gateway, telegram, row))
                    self.assertEqual(len(telegram.sent), 3)
                    self.assertIn("отключён", telegram.sent[0][1])
                    self.assertEqual(telegram.sent[1][1], "Казань")
                    self.assertIn("/help", telegram.sent[2][1])
                finally:
                    store.close()
            with self.subTest("delete"):
                store, telegram = Store(path), Telegram()
                store.enqueue(update(4, text="/delete"))
                asyncio.run(process_one(store, gateway, telegram, store.pending()[0]))
                store.close()
                store = Store(path)
                try:
                    for row in store.pending(now=10**12):
                        asyncio.run(process_one(store, gateway, telegram, row))
                    self.assertEqual(deletes, ["4", "4"])
                    self.assertEqual(telegram.sent, [("123", "Удалено")])
                    self.assertFalse(store.pending(now=10**12))
                finally:
                    store.close()

    def test_long_saved_plan_and_price_are_delivered_together(self):
        url = "https://museum.example/tickets"
        plan = "Я" * 7980 + "День 9. Поезд домой."
        text = plan + "\n\nЦены на 15.12.2026 (UTC)\n450 RUB\n" + url
        gateway = Gateway("http://127.0.0.1", "a" * 43)
        gateway._call = lambda path, body: {"requestId": "r", "kind": "saved_trip", "text": text}
        answer = gateway.send(make_request(update(text="/trip")))
        parts = list(reply_chunks({**answer, "link_chunks": True}))
        self.assertEqual("".join(parts), text)
        self.assertTrue(all(len(part) <= 3500 for part in parts))

    def test_transient_ack_failure_retries_ack_without_resending_telegram_or_generation(self):
        counts = {"message": 0, "ack": 0}

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                if self.path.endswith("/message"):
                    counts["message"] += 1
                    self.send_response(200)
                    data = {"requestId": "r", "kind": "itinerary", "text": "День 1: Тбилиси"}
                else:
                    counts["ack"] += 1
                    failed = counts["ack"] == 1
                    self.send_response(503 if failed else 200)
                    data = {"error": "Временно недоступно"} if failed else {"ok": True}
                self.end_headers()
                self.wfile.write(json.dumps(data).encode())

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()

        async def check():
            with tempfile.TemporaryDirectory() as folder:
                store = Store(Path(folder) / "travel.db")
                gateway = Gateway(f"http://127.0.0.1:{server.server_port}", "a" * 43)
                telegram = Telegram()
                try:
                    store.enqueue(update())
                    await process_one(store, gateway, telegram, store.pending()[0])
                    self.assertEqual(len(telegram.sent), 1)
                    self.assertEqual(len(store.pending(now=10**12)), 1)
                    await process_one(store, gateway, telegram, store.pending(now=10**12)[0])
                    self.assertEqual(len(telegram.sent), 1)
                    self.assertEqual(store.pending(now=10**12), [])
                    self.assertEqual(counts, {"message": 1, "ack": 2})
                finally:
                    store.close()

        try:
            asyncio.run(check())
        finally:
            server.shutdown()
            server.server_close()
            worker.join()

    def test_cyrillic_and_emoji_boundaries_fit_the_real_eight_kib_body_limit(self):
        accepted = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                size = int(self.headers["Content-Length"])
                raw = self.rfile.read(size)
                if size > 8192:
                    self.send_error(400)
                    return
                body = json.loads(raw)
                accepted.append(body["text"])
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"requestId": "r", "kind": "clarification", "text": "Уточните даты"}).encode())

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            gateway = Gateway(f"http://127.0.0.1:{server.server_port}", "a" * 43)
            for index, text in enumerate(["я" * 1500, "🚗" * 1500], 1):
                self.assertEqual(gateway.send(make_request(update(index, text=text)))["kind"], "clarification")
            self.assertEqual(accepted, ["я" * 1500, "🚗" * 1500])
        finally:
            server.shutdown()
            server.server_close()
            worker.join()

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
