"""Pure Telegram input rules shared by polling and the durable inbox."""
import re

HELP = (
    "Куда и когда едете? Помогу выбрать билеты, найти жильё и составить маршрут.\n\n"
    "Например: «Едем вдвоём в Москву на выходные. Где погулять и переночевать до 7 000 ₽?»\n\n"
    "/trip — показать поездку без обновления цен\n"
    "/new — начать новую поездку\n"
    "/delete — удалить данные поездки\n"
    "/help — помощь\n\n"
    "Бронирование — на сайте продавца. Не присылайте данные паспорта и карты.\n\n"
    "Как обрабатываются данные:\nhttps://botdepo.ru/privacy"
)


def make_request(update):
    message = update.get("message", {})
    chat, sender = message.get("chat", {}), message.get("from", {})
    user = sender.get("id")
    if chat.get("type") != "private" or not isinstance(user, int) or isinstance(user, bool) or user <= 0 or chat.get("id") != user:
        return None
    i = update.get("update_id")
    if not isinstance(i, int) or isinstance(i, bool) or i <= 0:
        return None
    request = {"updateId": str(i), "telegramUserId": str(user), "action": "message"}
    raw = message.get("text")
    if not isinstance(raw, str):
        return {**request, "_local": "Пока понимаю только текст. Опишите поездку сообщением. /help — помощь."}
    text = raw.strip()
    command, _, argument = text.partition(" ")
    command = command.split("@")[0]
    if command == "/start":
        request["action"] = "start"
        if re.fullmatch(r"bind_[A-Za-z0-9_-]{43}", argument):
            request.update(action="bind", setupCode=argument[5:])
        elif re.fullmatch(r"travel_[A-Za-z0-9_-]{1,57}", argument):
            request["source"] = argument[7:]
    elif command in ("/trip", "/new", "/delete"):
        request["action"] = command[1:]
    elif command == "/help":
        request["_local"] = HELP
    elif command.startswith("/"):
        request["_local"] = "Не знаю такую команду. /help — помощь."
    elif not text or len(text) > 1500:
        request["_local"] = "Напишите текст до 1500 символов. /help — помощь."
    else:
        request["text"] = text
    return request
