"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

# Small HTTPS client. Network exceptions never include a token or a response body.

import http.client
import json
import uuid


class TelegramError(Exception):
    def __init__(self, code=None, *, unchanged=False):
        self.code = code
        self.unchanged = unchanged
        super().__init__(f"Telegram request failed ({code or 'network'})")


class Telegram:
    def __init__(self, token):
        self.token = token

    def call(self, method, data=None, *, attachment=None):
        timeout = 8
        if attachment is None:
            body = json.dumps(data or {}).encode()
            headers = {"Content-Type": "application/json"}
        else:
            filename, content = attachment
            boundary = uuid.uuid4().hex
            prefix = (
                f'--{boundary}\r\nContent-Disposition: form-data; name="chat_id"\r\n\r\n'
                f'{data["chat_id"]}\r\n--{boundary}\r\n'
                f'Content-Disposition: form-data; name="document"; filename="{filename}"\r\n'
                'Content-Type: application/octet-stream\r\n\r\n'
            ).encode()
            body = b"".join((prefix, content, f"\r\n--{boundary}--\r\n".encode()))
            headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
            timeout = 25
        connection = http.client.HTTPSConnection("api.telegram.org", timeout=timeout)
        try:
            connection.request("POST", f"/bot{self.token}/{method}", body=body, headers=headers)
            response = connection.getresponse()
            payload = json.loads(response.read(2_000_000))
            if not isinstance(payload, dict):
                raise TelegramError(response.status)
            if not payload.get("ok"):
                raise TelegramError(payload.get("error_code") or response.status,
                                    unchanged="message is not modified" in payload.get("description", ""))
            return payload["result"]
        except (OSError, ValueError, KeyError, http.client.HTTPException):
            raise TelegramError() from None
        finally:
            connection.close()
