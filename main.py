"""Polling travel template. No incoming ports or external Python dependencies."""
import asyncio
import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from gateway import Gateway, GatewayError, NoRedirect
from protocol import make_request
from storage import Store, QueueFull


class TelegramError(Exception):
    def __init__(self, code=0, retry_after=5):
        super().__init__("Telegram delivery error")
        self.code, self.retry_after = code, retry_after


class Telegram:
    def __init__(self, token):
        self.url = "https://api.telegram.org/bot" + token + "/"
        self.opener = urllib.request.build_opener(NoRedirect)

    def call(self, method, **body):
        request = urllib.request.Request(self.url + method, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        try:
            with self.opener.open(request, timeout=3 if method == "sendChatAction" else 35) as response:
                data = json.loads(response.read(2_000_000))
        except urllib.error.HTTPError as error:
            try:
                data = json.loads(error.read(8192))
            except (OSError, ValueError):
                data = {}
            retry = data.get("parameters", {}).get("retry_after", 5)
            raise TelegramError(error.code, retry if isinstance(retry, (int, float)) else 5) from None
        except (urllib.error.URLError, TimeoutError, OSError, ValueError):
            raise TelegramError() from None
        if not data.get("ok"):
            raise TelegramError(data.get("error_code", 0))
        return data["result"]

    async def send(self, user, text, starters=None):
        # Format after chunking so a delivery retry still uses the saved offsets.
        lines, entities, offset = [], [], 0
        for line in text.split("\n"):
            entity = None
            if re.fullmatch(r"https://\S+", line):
                link = urllib.parse.urlsplit(line)
                entity = {"type": "text_link", "url": line}
                if link.hostname == "rasp.yandex.ru" and link.path == "/search/train/":
                    line = "Выбрать билет на Яндекс Расписаниях"
                elif line == "https://botdepo.ru/privacy":
                    line = "Политика конфиденциальности"
                else:
                    line = f"Источник: {link.hostname}"
            elif re.match(r"^(?:Дешевле всего из найденных|Днём без раннего подъёма): №", line):
                entity = {"type": "bold"}
            length = len(line.encode("utf-16-le")) // 2
            if entity:
                entities.append({**entity, "offset": offset, "length": length})
            offset += length + 1
            lines.append(line)
        formatted = "\n".join(lines)
        options = {"entities": entities, "link_preview_options": {"is_disabled": True}} if entities else {}
        if (isinstance(starters, list) and len(starters) == 3 and
                all(isinstance(s, str) and 0 < len(s) <= 64 and s.strip() and
                    not s.lstrip().startswith("/") and "\n" not in s for s in starters)):
            options["reply_markup"] = {
                "keyboard": [[{"text": label}] for label in starters],
                "resize_keyboard": True, "one_time_keyboard": True,
            }
        try:
            return await asyncio.to_thread(self.call, "sendMessage", chat_id=int(user), text=formatted, **options)
        except TelegramError as error:
            if error.code != 400 or not options:
                raise
            # Telegram explicitly rejected the formatted chunk. Retry the saved original once.
            return await asyncio.to_thread(self.call, "sendMessage", chat_id=int(user), text=text,
                                           link_preview_options={"is_disabled": True})


def reply_chunks(answer):
    text = answer["text"]
    # Persist the splitting rule with the reply: old outboxes use fixed offsets.
    while len(text) > 3500:
        end = 3500
        if answer.get("link_chunks"):
            start = text.rfind("\nhttps://", 0, end + 8) + 1
            if 0 < start < end and not any(c.isspace() for c in text[start:end + 1]):
                end = start
        yield text[:end]
        text = text[end:]
    if text:
        yield text


async def show_typing(store, telegram, row):
    # Telegram clears the action on delivery or after five seconds.
    while store.active(row["id"]):
        try:
            await asyncio.to_thread(telegram.call, "sendChatAction", chat_id=int(row["user"]), action="typing")
        except TelegramError:
            return
        await asyncio.sleep(4)


async def process_one(store, gateway, telegram, row):
    i, request = row["id"], row["request"]
    if not store.active(i):
        return
    try:
        answer = row["reply"]
        if answer is None:
            if "_local" in request:
                answer = {"text": request["_local"], "kind": "notice", "requestId": None}
            else:
                typing = asyncio.create_task(show_typing(store, telegram, row)) if request["action"] == "message" else None
                try:
                    answer = await asyncio.to_thread(gateway.send, request)
                except GatewayError as error:
                    if error.code == 401:
                        raise RuntimeError("Travel access rejected; provision and redeploy the bot") from None
                    if not error.terminal:
                        store.retry(i, error.retry_after)
                        return
                    answer = {"text": error.text, "kind": "notice", "requestId": None}
                finally:
                    if typing:
                        typing.cancel()
                        await asyncio.gather(typing, return_exceptions=True)
            answer = {**answer, "link_chunks": True}
            if not store.save_reply(i, answer):
                return
        chunks = list(reply_chunks(answer))
        for index in range(row["chunk"], len(chunks)):
            if not store.active(i):
                return
            starters = answer.get("starters") if answer["kind"] == "welcome" and index == len(chunks) - 1 else None
            options = {"starters": starters} if starters else {}
            sent = await telegram.send(row["user"], chunks[index], **options)
            welcome_id = None
            if answer["kind"] == "welcome":
                welcome_id = sent.get("message_id") if isinstance(sent, dict) else None
                if type(welcome_id) is not int or welcome_id <= 0:
                    raise TelegramError()
            store.mark_chunk_sent(i, index, welcome_id)
        if answer.get("requestId"):
            await asyncio.to_thread(gateway.delivered, answer["requestId"])
        store.mark_acked(i)
        logging.info("milestone=reply_delivered kind=%s", answer["kind"])
    except TelegramError as error:
        if error.code in (400, 403):
            logging.warning("milestone=delivery_rejected code=%s", error.code)
            store.mark_acked(i)
        elif error.code == 401:
            raise RuntimeError("Telegram token rejected") from None
        else:
            store.retry(i, max(5, error.retry_after))
    except GatewayError as error:
        if error.code == 401:
            raise RuntimeError("Travel access rejected") from None
        if error.terminal:
            store.mark_acked(i)
        else:
            store.retry(i, error.retry_after)


async def poll(store, telegram):
    while True:
        try:
            updates = await asyncio.to_thread(telegram.call, "getUpdates", offset=store.offset(), timeout=25, allowed_updates=["message"])
            for update in updates:
                store.enqueue(update)
        except QueueFull:
            await asyncio.sleep(5)
        except TelegramError as error:
            if error.code in (401, 409):
                raise RuntimeError("Telegram polling stopped: " + str(error.code)) from None
            await asyncio.sleep(max(5, min(600, error.retry_after)))


async def deliver(store, gateway, telegram):
    tasks = {}
    last_prune = 0
    try:
        while True:
            if time.time() - last_prune > 3600:
                store.prune()
                last_prune = time.time()
            for user, task in list(tasks.items()):
                if task.done():
                    task.result()
                    del tasks[user]
            for row in store.pending():
                if len(tasks) >= 4:
                    break
                if row["user"] not in tasks:
                    tasks[row["user"]] = asyncio.create_task(process_one(store, gateway, telegram, row))
            await asyncio.sleep(0.25)
    finally:
        for task in tasks.values():
            task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)


async def main():
    token = os.environ.get("BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Задайте BOT_TOKEN")
    gateway = Gateway(os.environ.get("TRAVEL_GATEWAY_URL", ""), os.environ.get("TRAVEL_ACCESS_TOKEN", ""))
    store = Store(Path(os.environ.get("DATA_DIR", "/data")) / "travel.db")
    telegram = Telegram(token)
    tasks = [asyncio.create_task(poll(store, telegram)), asyncio.create_task(deliver(store, gateway, telegram))]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        store.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
