# herald

A phone fills up with notifications about things that were settled hours ago. herald lets a program say what should be shown right now: the message appears in Telegram, changes in place while the situation changes, and disappears when it is over.

The sender decides when something is worth a notification. herald keeps the message ids, retries, respects Telegram's limits and removes what no longer applies, across restarts of either side.

## Registering a sender

A **sender** is one running program that notifies. A program that runs on two machines is two senders, since each replaces its own notifications without knowing the other's.

Register a sender once, with the token of the Telegram bot that will post for it:

```
PUT /v1/senders/{name}
Authorization: Bearer <bot token>

{"token": "<the sender's token>", "chat_id": -1000000000000}
```

You make up the sender's token: at least 32 random characters, different for every sender. The bot must be an administrator of the channel, allowed to post. herald asks Telegram about both before it accepts.

| Field | Meaning |
|---|---|
| `token` | Required. What the sender will authenticate with; herald keeps only its SHA-256 |
| `chat_id` | Required. The channel, group or private chat to post in |
| `thread_id` | A topic, in a group that has them |
| `silent_after_seconds` | Say so in the sender's messages once it has shown, updated or removed nothing for this long. Repeating a request unchanged counts as reporting; reading the list or uploading an image does not |

Register again under the same name and bot to change any of these. After a move to another channel, what is shown moves with it.

| Request, with the bot token | What it does |
|---|---|
| `PUT /v1/senders/{name}` | Registers a sender, or changes it |
| `DELETE /v1/senders/{name}` | Removes the sender and everything it shows. Do this when a project is retired |
| `GET /v1/senders` | Lists the bot's senders and where each one posts |

After revoking a bot's token, register any one of its senders with the new token. It serves all of them.

## Sending notifications

A sender's requests carry `Authorization: Bearer <the sender's token>`. A sender sees and changes only its own notifications.

| Request | What it does |
|---|---|
| `PUT /v1/notifications/{key}` | Shows a notification, or updates the one under that key |
| `DELETE /v1/notifications/{key}` | Removes it |
| `PUT /v1/notifications` | Makes the given list everything the sender shows; whatever is left out is removed |
| `GET /v1/notifications` | Lists what the sender shows, whether it was sent, and what Telegram refused |
| `POST /v1/images` | Stores the image in the request's body and returns its `id` |

Percent-encode a name or key in a path, slashes included. Names, keys and occurrences have at most 200 characters.

The body of a single notification:

```json
{
  "text": "[website] blocked: which colour?",
  "occurrence": "2026-12-29T14:02",
  "images": ["<id from /v1/images>"],
  "expires_in_seconds": 86400
}
```

Only `text` is required.

- **`text`** is shown as plain text. herald cuts it to Telegram's limit of 4,096 characters, in which most emoji count as two or more.
- **`occurrence`** decides whether the phone reacts. With the same value, changed text is edited in place, silently. With a new value the message is removed and sent again. Use something that identifies the event, such as the time it began, so that repeating a request never rings twice.
- **`images`** are fixed for one occurrence. Upload them, 10 MB each at most, within an hour before naming them.
- **`expires_in_seconds`** makes the notification an **event**, for something with no end to report. It removes itself that long after it was sent, 47 hours at most, because Telegram stops a bot from deleting a message after 48.

The body of a whole list, whose items take the same fields except `expires_in_seconds`:

```json
{
  "revision": 1767017000000,
  "notifications": [{"key": "website", "text": "blocked: which colour?", "occurrence": "14:02"}]
}
```

The `revision` must never go down; the time in milliseconds serves. herald refuses a lower one, since a request delayed on the way would bring back what a later one cleared. Events are not part of the list and stay.

### Answers

A request that succeeds is answered with status 200 and a JSON object. These carry an `outcome`:

| Request | `outcome` |
|---|---|
| `PUT /v1/senders/{name}` | `registered`, with the bot's username in `bot` |
| `DELETE /v1/senders/{name}` | `unregistered` |
| `PUT /v1/notifications/{key}` | `accepted`, or `spent` for an event that ended under this key and occurrence within the last week. It is not shown again, so stop retrying it |
| `DELETE /v1/notifications/{key}` | `cleared`, or `absent` when nothing was shown under the key |
| `PUT /v1/notifications` | `accepted` |

`GET /v1/notifications` returns what the sender shows, events included:

```json
{
  "notifications": [
    {"key": "website", "occurrence": "14:02", "text": "blocked: which colour?", "sent": true, "failure": null}
  ]
}
```

- **`sent`** is true once the text was sent and herald is done with the images. It stays true while a later change of the text is on its way.
- **`failure`** is Telegram's explanation when it refused something, otherwise null. After refused text, `sent` stays false until the text changes or the sender is registered again. Refused images are skipped, and a refused change leaves the earlier text in place, so `sent` can be true beside a failure.

### What a sender must do

- Read herald's address from configuration.
- After an outage, send the current list. Do not replay the changes that were missed.
- Retry an event until herald accepts it, under the same key and occurrence. Nothing else will report it.
- When registered with `silent_after_seconds`, send the list again within that time even if nothing changed.
- After its own restart, send a list only once it knows its state again. An incomplete list removes notifications that still apply.

### Errors

An error answer is `{"error": "<code>", "message": "<explanation>"}`. An image over the size limit is refused with status 413 and plain text instead.

| Code | Meaning |
|---|---|
| `unknown_token` | No sender is registered with this token |
| `unknown_bot` | Telegram does not accept this bot token |
| `unknown_sender` | This bot has no sender of that name |
| `name_taken` | Another bot has a sender of that name |
| `token_taken` | Another sender already uses this token |
| `telegram_unavailable` | Telegram could not be asked about the bot or the chat; try again |
| `invalid` | The request is malformed; the message says how |
| `unknown_image` | The image was never uploaded, or has been dropped since |
| `too_many` | The bot has 1,000 notifications; clear some |
| `images_full` | The stored images of all senders take the 200 MB they may; send without images |
| `images_changed` | The same occurrence was sent with other images |
| `stale_revision` | A list with a higher revision was already accepted |
| `database` | herald could not store the request; retry it |

An accepted request is stored, and Telegram may still be unreachable. The `sent` field of `GET /v1/notifications` tells whether the message was sent.

## What a reader of the channel can see

- A message that Telegram no longer lets the bot delete becomes one line, "✓ Resolved: …". Its photos stay.
- A message can appear twice after a network failure. Telegram gives a bot no way to ask whether a message arrived, so herald waits five minutes and sends it again. The first copy stays until someone deletes it.
- When a sender registered with `silent_after_seconds` stops reporting, its messages say that they may be out of date. They are not removed.
- Sending slows to 20 messages a minute in one channel.

## Running it

herald needs no configuration file and no secrets. It is one program configured by environment variables:

| Variable | Value |
|---|---|
| `HERALD_LISTEN` | Required. Address and port to serve on |
| `HERALD_DATABASE` | Required. Path of the SQLite file, created if missing |
| `HERALD_HEARTBEAT_URL` | A [healthchecks.io](https://healthchecks.io) ping address, or one that works the same way. Keep it private: whoever has it can report herald as healthy |
| `RUST_LOG` | What to log, `info` unless set |

With a heartbeat address, herald checks every five minutes that Telegram answers and accepts every registered bot, and that no channel keeps failing. It pings the address with the result, and reports a fault once two checks in a row have found it. The monitor then alerts you when herald reports a fault or goes quiet, so have it alert you by something other than herald.

`Dockerfile` builds the image. `docker-compose.yml` and `deploy/` run it behind a shared Caddy proxy that this repository does not contain; take them as an example.

**Keep it off the public internet.** Anyone who can reach it and has a Telegram bot of their own can register senders.

The database holds the tokens of the registered bots in plain text, so protect it as you would a file of passwords. A bot's token is dropped once its last sender is unregistered and its last message is removed.

Do not restore an old copy of the database: it would bring back cleared notifications. When it is lost, register the senders again. They can keep their tokens. Messages that were on screen then have to be deleted by hand.

The database holds the text and images of a notification, unencrypted, until it is cleared and its messages are dealt with. An image goes at the first check after that, once it is an hour old.

`GET /health` answers 503 while the last call to any channel failed. The log says which channel and why.

## Working on it

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The tests run against a stand-in for Telegram, so they say nothing about how Telegram itself behaves.
