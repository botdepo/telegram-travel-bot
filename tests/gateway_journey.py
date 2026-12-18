"""Contract journey run by the throwaway-Postgres Node test against its HTTP API."""
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path
from gateway import Gateway
from storage import Store
from main import process_one, TelegramError, Telegram as TelegramApi


class Telegram:
    def __init__(self):
        self.sent = []
        self.fail = False

    def call(self, method, **payload):
        assert method == "sendChatAction" and payload["action"] == "typing"
        return True

    async def send(self, user, text):
        if self.fail:
            self.fail = False
            raise TelegramError(429, 1)
        self.sent.append((user, text))
        return {"message_id": len(self.sent)}


async def journey():
    gateway = Gateway(os.environ["TRAVEL_GATEWAY_URL"], os.environ["TRAVEL_ACCESS_TOKEN"])
    telegram = Telegram()
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "travel.db"
        store = Store(path)
        seq = 9000000

        async def step(text, user=789):
            nonlocal seq
            seq += 1
            store.enqueue({"update_id": seq, "message": {"message_id": seq, "from": {"id": user}, "chat": {"id": user, "type": "private"}, "text": text}})
            row = next(r for r in store.pending(now=10**12) if r["id"] == str(seq))
            await process_one(store, gateway, telegram, row)
            return row

        if sys.argv[1:] == ["starters"]:
            telegram = TelegramApi("test")
            sent = []

            def capture(method, **payload):
                if method == "sendMessage":
                    sent.append(payload)
                    return {"message_id": len(sent)}

            telegram.call = capture
            await step("/start travel_python_contract", 800)
            await step("Поезд до Москвы 17 декабря", 800)
            assert "с какой станции" in sent[-1]["text"], sent[-1]["text"]
            for i, question in enumerate(["Из какого города", "Куда", "билет"]):
                await step("/start travel_python_contract", 800 + i)
                assert "OpenAI" in sent[-1]["text"]
                buttons = sent[-1]["reply_markup"]["keyboard"]
                await step(buttons[i][0]["text"], 800 + i)
                assert question.lower() in sent[-1]["text"].lower()
            await step("Калуга", 800)
            assert "Из Калуги на выходные" in sent[-1]["text"] and "Тарусу" in sent[-1]["text"], sent[-1]["text"]
            store.close()
            print(json.dumps({"starters": len(buttons)}))
            return

        await step("/start travel_python_contract")
        assert "OpenAI" in telegram.sent[-1][1]
        await step("/start", 790)
        telegram.fail = True
        original = await step("В Грузию на неделю")
        store.close()
        store = Store(path)
        await process_one(store, gateway, telegram, store.pending(now=10**12)[0])
        assert "День 1" in telegram.sent[-1][1]
        await step("Теперь без машины")
        latest = telegram.sent[-1][1]
        await step("/trip")
        assert telegram.sent[-1][1] == latest
        await step("/trip", 790)
        assert "День 1" not in telegram.sent[-1][1]
        await step("/delete")
        assert "удалены" in telegram.sent[-1][1]
        assert "День 1" not in gateway.send(original["request"])["text"]
        assert not store.pending(now=10**12)
        store.close()
    print(json.dumps({"route": True, "restartRetry": True, "revision": True, "savedTrip": True, "isolation": True, "delete": True}))


asyncio.run(journey())
