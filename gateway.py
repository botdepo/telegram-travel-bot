"""The container gets only a scoped travel token, never a provider API key."""
import json
import re
import urllib.error
import urllib.request
from urllib.parse import urlsplit


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class GatewayError(Exception):
    def __init__(self, code=0, text="Шлюз временно недоступен.", retry_after=5, terminal=False):
        super().__init__("Travel gateway error")
        self.code, self.text, self.retry_after, self.terminal = code, text, retry_after, terminal


class Gateway:
    def __init__(self, origin, token):
        url = urlsplit(origin)
        if (url.scheme not in ("http", "https") or not url.hostname
                or (url.scheme != "https" and url.hostname not in ("127.0.0.1", "localhost"))
                or url.username or url.password or url.path not in ("", "/") or url.query or url.fragment):
            raise ValueError("Нужен HTTPS origin шлюза")
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
            raise ValueError("Некорректный travel-доступ")
        self.origin, self.token = origin.rstrip("/"), token
        self.opener = urllib.request.build_opener(NoRedirect)

    def _call(self, path, body):
        request = urllib.request.Request(self.origin + path, data=json.dumps(body, ensure_ascii=False).encode("utf-8"), headers={
            "Content-Type": "application/json", "Authorization": "Bearer " + self.token,
        })
        try:
            with self.opener.open(request, timeout=75) as response:
                payload = response.read(65537)
                if len(payload) > 65536:
                    raise GatewayError(502)
                data = json.loads(payload)
                if not isinstance(data, dict):
                    raise GatewayError(502)
                return data
        except urllib.error.HTTPError as error:
            try:
                data = json.loads(error.read(8192))
            except (ValueError, OSError):
                data = {}
            if not isinstance(data, dict):
                data = {}
            text = data.get("error", "Помощник временно недоступен.")
            if not isinstance(text, str):
                text = "Помощник временно недоступен."
            # A failed generation is final; a proxy 502 on /delete or ack isn't.
            model_request = body.get("action") == "message"
            terminal = (
                error.code in (400, 403, 404)
                or (error.code == 502 and model_request)
                or (error.code == 503 and model_request and data.get("code") == "disabled")
                or (error.code == 409 and data.get("code") == "conflict")
                or (error.code == 429 and data.get("code") in ("limit", "budget"))
            )
            retry = data.get("retryAfter", 5)
            if not isinstance(retry, (float, int)) or isinstance(retry, bool):
                retry = 5
            raise GatewayError(error.code, text[:1000], max(1, min(3600, retry)), terminal) from None
        except (urllib.error.URLError, TimeoutError, OSError, ValueError):
            # Never expose request headers, URLs or exception text containing credentials.
            raise GatewayError() from None

    def send(self, request):
        data = self._call("/api/travel/message", request)
        if (not isinstance(data.get("requestId"), str) or len(data["requestId"]) > 40
                or data.get("kind") not in ("welcome", "clarification", "itinerary", "saved_trip", "reset", "deleted", "notice")
                # The 8000-character plan and its bounded source block travel together.
                or not isinstance(data.get("text"), str) or not data["text"] or len(data["text"]) > 12000):
            raise GatewayError(502)
        return data

    def delivered(self, request_id):
        if self._call("/api/travel/delivered", {"requestId": request_id}).get("ok") is not True:
            raise GatewayError(502)
