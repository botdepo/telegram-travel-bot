# Travel template

Python 3.12 standard library only; read README.md. Long polling, no inbound ports.
Run `python3 -m unittest discover -s tests -v` in this directory.
Tests use fake Telegram/model and loopback HTTP, never real tokens.

BOT_TOKEN and scoped TRAVEL_ACCESS_TOKEN come from environment. Provider keys
must never reach this container. Only private chats with matching sender/chat IDs.
Personal/public authorization is enforced by the gateway; do not claim the first
/start as owner. Binding requires the owner's one-use setup link.

Persist inbox before advancing offset, response before delivery, and sent chunks
before ack. Retrying delivery must not regenerate an answer. Never log credentials,
Telegram URLs, full messages or routes. Keep files under DATA_DIR, default /data.
Never run a second poller against an existing production bot token.
