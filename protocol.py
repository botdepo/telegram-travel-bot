"""Pure Telegram input rules shared by polling and the durable inbox."""
import re

HELP = (
    "Планировщик путешествий\n\n"
    "Опишите, куда и на сколько дней едете, бюджет и пожелания. "
    "Бот уточнит детали, составит маршрут и изменит его по вашей просьбе.\n\n"
    "/trip — сохранённый маршрут\n/new — новая поездка\n/delete — удалить данные\n/help — помощь\n\n"
    "Если доступен поиск цен в интернете, попросите «Проверь стоимость билетов на двоих» или «Найди дешевле». "
    "Для рейса укажите направление и дату, для отеля — даты и число гостей. "
    "Параметры услуги могут передаваться поисковым партнёрам OpenAI. "
    "У проверенной цены есть ссылка и дата. Без них цена не подтверждена. /trip не обновляет цены. "
    "Бот не бронирует. Наличие мест, цены, расписания, визы и правила проверяйте "
    "по официальным источникам. Текст поездки передаётся ИИ-провайдеру OpenAI "
    "и хранится до 30 дней неактивности. Не отправляйте паспортные и платёжные данные. "
    "Финансовый учёт без текста сохраняется отдельно. "
    "В тесте до 30 ИИ-запросов в сутки UTC, возможен общий лимит.\n"
    "Личного бота привяжите по ссылке из кабинета Botdepo."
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
