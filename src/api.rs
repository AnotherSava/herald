//! The HTTP routes. Registering a sender takes a Telegram bot's token; everything a sender does
//! afterwards takes the token it was registered with, which names it.

use std::collections::HashSet;

use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, FromRequestParts, Path, State};
use axum::http::request::Parts;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::delivery::Delivery;
use crate::store::{Registration, StoreError, Wanted};
use crate::telegram::{CallError, Identity, TEXT_LIMIT, truncate};
use crate::{now_ms, sha256_hex};

/// Telegram's limit on a photo's size.
const IMAGE_LIMIT: usize = 10 * 1024 * 1024;
const NAME_LIMIT: usize = 200;
/// Under the 48 hours in which Telegram lets a bot delete its message, with an hour to retry in.
const EXPIRY_LIMIT_SECONDS: u32 = 47 * 60 * 60;

/// Long enough that nobody finds a sender's token by trying.
const TOKEN_MIN: usize = 32;

pub fn router(delivery: Delivery) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/senders", get(senders))
        .route("/v1/senders/{name}", put(register).delete(unregister))
        .route("/v1/notifications", get(list).put(replace))
        .route("/v1/notifications/{key}", put(show).delete(clear))
        .route("/v1/images", post(add_image).layer(DefaultBodyLimit::max(IMAGE_LIMIT)))
        .with_state(delivery)
}

struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError { status: StatusCode::UNPROCESSABLE_ENTITY, code: "invalid", message: message.into() }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"error": self.code, "message": self.message}))).into_response()
    }
}

impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        Self { status: rejection.status(), code: "invalid", message: rejection.body_text() }
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        let (status, code, message) = match error {
            StoreError::UnknownSender => (StatusCode::NOT_FOUND, "unknown_sender", "this bot has no sender of that name".to_owned()),
            StoreError::NameTaken => (StatusCode::CONFLICT, "name_taken", "another bot has a sender of that name".to_owned()),
            StoreError::TokenTaken => (StatusCode::CONFLICT, "token_taken", "another sender has this token; make a new one".to_owned()),
            StoreError::TooMany => {
                (StatusCode::INSUFFICIENT_STORAGE, "too_many", "this bot has too many notifications; clear some".to_owned())
            }
            StoreError::UnknownImage(id) => (StatusCode::CONFLICT, "unknown_image", format!("upload image {id} first")),
            StoreError::ImagesChanged(key) => {
                (StatusCode::CONFLICT, "images_changed", format!("{key}: the images of one occurrence are fixed; send a new occurrence"))
            }
            StoreError::ImagesFull => (
                StatusCode::INSUFFICIENT_STORAGE,
                "images_full",
                "the stored images take all the space they may; send without images".to_owned(),
            ),
            StoreError::StaleRevision(last) => (StatusCode::CONFLICT, "stale_revision", format!("revision {last} was already accepted")),
            StoreError::Database(error) => {
                tracing::error!("database: {error}");
                (StatusCode::INTERNAL_SERVER_ERROR, "database", "the database failed; see the log".to_owned())
            }
        };
        Self { status, code, message }
    }
}

fn unauthorized(code: &'static str, message: &str) -> ApiError {
    ApiError { status: StatusCode::UNAUTHORIZED, code, message: message.to_owned() }
}

fn bearer(parts: &Parts) -> Option<&str> {
    parts.headers.get(header::AUTHORIZATION)?.to_str().ok()?.strip_prefix("Bearer ")
}

/// The sender a request's token belongs to. A route is authenticated by taking this argument.
struct Sender(String);

impl FromRequestParts<Delivery> for Sender {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, delivery: &Delivery) -> Result<Self, ApiError> {
        let name = match bearer(parts) {
            Some(token) => delivery.store.sender_of_token(token)?,
            None => None,
        };
        name.map(Self).ok_or_else(|| unauthorized("unknown_token", "send a registered sender's token as Authorization: Bearer"))
    }
}

/// The bot a request's token belongs to. Telegram is asked every time, so a revoked token is
/// refused from the moment it is revoked.
struct Owner {
    token: String,
    bot: Identity,
}

impl FromRequestParts<Delivery> for Owner {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, delivery: &Delivery) -> Result<Self, ApiError> {
        let refused = || unauthorized("unknown_bot", "send a valid bot token as Authorization: Bearer");
        // The token becomes part of a URL, so only what a token is made of gets that far.
        let made_of = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-');
        let token = bearer(parts).filter(|token| !token.is_empty() && token.bytes().all(made_of)).ok_or_else(refused)?.to_owned();
        match delivery.telegram.bot(&token).identity().await {
            Ok(bot) => Ok(Self { token, bot }),
            Err(CallError::NoAccess { .. }) => Err(refused()),
            Err(error) => Err(unreachable(&error)),
        }
    }
}

fn unreachable(error: &CallError) -> ApiError {
    ApiError { status: StatusCode::SERVICE_UNAVAILABLE, code: "telegram_unavailable", message: format!("try again: {error}") }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewSender {
    token: String,
    chat_id: i64,
    thread_id: Option<i64>,
    silent_after_seconds: Option<u32>,
}

async fn register(
    owner: Owner,
    State(delivery): State<Delivery>,
    Path(name): Path<String>,
    body: Result<Json<NewSender>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(body) = body?;
    if name.is_empty() || name.chars().count() > NAME_LIMIT {
        return Err(invalid(format!("a sender's name has 1 to {NAME_LIMIT} characters")));
    }
    if body.token.len() < TOKEN_MIN {
        return Err(invalid(format!("a sender's token has at least {TOKEN_MIN} characters; make a random one")));
    }
    if body.token == owner.token {
        return Err(invalid("a sender's token is its own, not the bot's"));
    }
    if body.silent_after_seconds == Some(0) {
        return Err(invalid("silent_after_seconds must be positive; leave it out to turn it off"));
    }
    match delivery.telegram.bot(&owner.token).may_post(owner.bot.id, body.chat_id).await {
        Ok(true) => {}
        Ok(false) => return Err(invalid(format!("@{} may not post in chat {}", owner.bot.username, body.chat_id))),
        Err(CallError::NoAccess { description } | CallError::Refused { description }) => {
            return Err(invalid(format!("@{} cannot use chat {}: {description}", owner.bot.username, body.chat_id)));
        }
        Err(error) => return Err(unreachable(&error)),
    }
    let sender = Registration {
        name,
        token_sha256: sha256_hex(body.token.as_bytes()),
        chat_id: body.chat_id,
        thread_id: body.thread_id,
        silent_after_seconds: body.silent_after_seconds,
    };
    delivery.store.register(owner.bot.id, &owner.token, &sender, now_ms())?;
    delivery.changed.notify_waiters();
    tracing::info!(sender = sender.name, chat = sender.chat_id, bot = owner.bot.username, "registered");
    Ok(Json(json!({"outcome": "registered", "bot": owner.bot.username})))
}

async fn unregister(owner: Owner, State(delivery): State<Delivery>, Path(name): Path<String>) -> Result<Json<Value>, ApiError> {
    delivery.store.unregister(owner.bot.id, &owner.token, &name)?;
    delivery.changed.notify_waiters();
    tracing::info!(sender = name, bot = owner.bot.username, "unregistered");
    Ok(Json(json!({"outcome": "unregistered"})))
}

async fn senders(owner: Owner, State(delivery): State<Delivery>) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!({"bot": owner.bot.username, "senders": delivery.store.senders(owner.bot.id)?})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    text: String,
    #[serde(default)]
    occurrence: String,
    #[serde(default)]
    images: Vec<String>,
    expires_in_seconds: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
    key: String,
    text: String,
    #[serde(default)]
    occurrence: String,
    #[serde(default)]
    images: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Set {
    revision: i64,
    notifications: Vec<Item>,
}

fn checked(mut wanted: Wanted) -> Result<Wanted, ApiError> {
    let key = &wanted.key;
    if key.is_empty() || key.chars().count() > NAME_LIMIT {
        return Err(invalid(format!("a key has 1 to {NAME_LIMIT} characters")));
    }
    if wanted.occurrence.chars().count() > NAME_LIMIT {
        return Err(invalid(format!("{key}: an occurrence has at most {NAME_LIMIT} characters")));
    }
    if wanted.text.trim().is_empty() {
        return Err(invalid(format!("{key}: the text is empty")));
    }
    // What Telegram will not show is not kept either.
    wanted.text = truncate(&wanted.text, TEXT_LIMIT);
    Ok(wanted)
}

async fn show(
    Sender(sender): Sender,
    State(delivery): State<Delivery>,
    Path(key): Path<String>,
    body: Result<Json<Body>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(body) = body?;
    if body.expires_in_seconds.is_some_and(|seconds| seconds == 0 || seconds > EXPIRY_LIMIT_SECONDS) {
        return Err(invalid(format!("expires_in_seconds is 1 to {EXPIRY_LIMIT_SECONDS}")));
    }
    let expires_in_ms = body.expires_in_seconds.map(|seconds| i64::from(seconds) * 1000);
    let wanted = checked(Wanted { key, text: body.text, occurrence: body.occurrence, images: body.images, expires_in_ms })?;
    let outcome = delivery.store.show(&sender, &wanted, now_ms())?;
    delivery.changed.notify_waiters();
    Ok(Json(json!({"outcome": outcome})))
}

async fn clear(Sender(sender): Sender, State(delivery): State<Delivery>, Path(key): Path<String>) -> Result<Json<Value>, ApiError> {
    let cleared = delivery.store.clear(&sender, &key, now_ms())?;
    delivery.changed.notify_waiters();
    Ok(Json(json!({"outcome": if cleared { "cleared" } else { "absent" }})))
}

async fn replace(
    Sender(sender): Sender,
    State(delivery): State<Delivery>,
    set: Result<Json<Set>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(set) = set?;
    let mut keys = HashSet::new();
    if let Some(item) = set.notifications.iter().find(|item| !keys.insert(&item.key)) {
        return Err(invalid(format!("{}: the key appears twice", item.key)));
    }
    let wanted: Vec<Wanted> = set
        .notifications
        .into_iter()
        .map(|item| {
            checked(Wanted { key: item.key, text: item.text, occurrence: item.occurrence, images: item.images, expires_in_ms: None })
        })
        .collect::<Result<_, _>>()?;
    delivery.store.replace(&sender, set.revision, &wanted, now_ms())?;
    delivery.changed.notify_waiters();
    Ok(Json(json!({"outcome": "accepted"})))
}

async fn list(Sender(sender): Sender, State(delivery): State<Delivery>) -> Result<Json<Value>, ApiError> {
    Ok(Json(json!({"notifications": delivery.store.list(&sender)?})))
}

async fn add_image(_: Sender, State(delivery): State<Delivery>, bytes: Bytes) -> Result<Json<Value>, ApiError> {
    if bytes.is_empty() {
        return Err(invalid("the image is empty"));
    }
    Ok(Json(json!({"id": delivery.store.add_image(&bytes, now_ms())?})))
}

/// 503 while the last call to any chat failed. The chat and the reason are only in the log, since
/// this route takes no token.
async fn health(State(delivery): State<Delivery>) -> (StatusCode, Json<Value>) {
    let failing = delivery.problems.current().len();
    let status = if failing == 0 { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (status, Json(json!({"service": "herald", "ok": failing == 0, "failing_chats": failing})))
}
