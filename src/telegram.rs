//! The Telegram Bot API calls the service makes, and what each failure says about delivery.

use std::time::Duration;

use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};

pub const API: &str = "https://api.telegram.org";
/// Telegram's limit on a message's text, in UTF-16 code units.
pub const TEXT_LIMIT: usize = 4096;
/// Telegram's limit on the photos of one album.
pub const ALBUM_LIMIT: usize = 10;

/// Short, because a failure to connect proves nothing was delivered and can be retried at once.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Long, because a call that timed out after connecting may have been delivered: a slow answer is
/// worth waiting for.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// Telegram did not act on the call; it can be made again, after the wait Telegram named if any.
    Temporary { retry_after: Option<Duration>, reason: String },
    /// Telegram may have acted on the call and only its answer was lost.
    MaybeDone { reason: String },
    /// Telegram refused this call and will refuse it again.
    Refused { description: String },
    /// The bot has no access: a wrong token, or a chat it is not in or may not post to.
    NoAccess { description: String },
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Temporary { retry_after: Some(wait), reason } => write!(f, "{reason} (retry after {} s)", wait.as_secs()),
            Self::Temporary { reason, .. } => write!(f, "{reason}"),
            Self::MaybeDone { reason } => write!(f, "no answer, may have been delivered: {reason}"),
            Self::Refused { description } => write!(f, "refused: {description}"),
            Self::NoAccess { description } => write!(f, "no access: {description}"),
        }
    }
}

impl From<reqwest::Error> for CallError {
    fn from(error: reqwest::Error) -> Self {
        let never_sent = error.is_connect() || error.is_builder();
        // The URL holds the bot token, and the error's text would repeat it.
        let reason = error.without_url().to_string();
        if never_sent { Self::Temporary { retry_after: None, reason } } else { Self::MaybeDone { reason } }
    }
}

/// Where in Telegram a sender's notifications are shown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Destination {
    pub chat_id: i64,
    /// A topic, in a group that has them.
    pub thread_id: Option<i64>,
}

pub struct Telegram {
    client: reqwest::Client,
    api: String,
}

/// The calls made as one bot.
pub struct Bot<'a> {
    client: &'a reqwest::Client,
    base: String,
}

/// Who a bot token belongs to, by Telegram's own answer.
pub struct Identity {
    pub id: i64,
    pub username: String,
}

impl Telegram {
    pub fn new(api: &str) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder().connect_timeout(CONNECT_TIMEOUT).timeout(CALL_TIMEOUT).build()?;
        Ok(Self { client, api: api.to_owned() })
    }

    pub fn bot(&self, token: &str) -> Bot<'_> {
        Bot { client: &self.client, base: format!("{}/bot{token}", self.api) }
    }
}

impl Bot<'_> {
    /// Asks Telegram whose token this is, which proves it is valid now.
    pub async fn identity(&self) -> Result<Identity, CallError> {
        let me = self.call("getMe", json!({})).await?;
        let id = me["id"].as_i64().ok_or_else(|| CallError::MaybeDone { reason: "the answer holds no bot id".to_owned() })?;
        Ok(Identity { id, username: me["username"].as_str().unwrap_or_default().to_owned() })
    }

    /// Whether the bot may post in a chat.
    pub async fn may_post(&self, bot_id: i64, chat_id: i64) -> Result<bool, CallError> {
        let chat = self.call("getChat", json!({"chat_id": chat_id})).await?;
        if chat["type"] == "private" {
            return Ok(true);
        }
        let member = self.call("getChatMember", json!({"chat_id": chat_id, "user_id": bot_id})).await?;
        Ok(match member["status"].as_str() {
            Some("administrator") => chat["type"] != "channel" || member["can_post_messages"] == true,
            Some("creator" | "member") => true,
            Some("restricted") => member["can_send_messages"] == true,
            _ => false,
        })
    }

    /// Sends `text` and returns the message's id.
    pub async fn send_text(&self, to: Destination, text: &str) -> Result<i64, CallError> {
        let mut body = json!({"chat_id": to.chat_id, "text": text});
        if let Some(thread) = to.thread_id {
            body["message_thread_id"] = thread.into();
        }
        let sent = self.call("sendMessage", body).await?;
        message_id(&sent)
    }

    /// Sends one to `ALBUM_LIMIT` photos and returns the id of each one's message.
    pub async fn send_photos(&self, to: Destination, photos: Vec<Vec<u8>>) -> Result<Vec<i64>, CallError> {
        let single = photos.len() == 1;
        let mut form = Form::new().text("chat_id", to.chat_id.to_string());
        if let Some(thread) = to.thread_id {
            form = form.text("message_thread_id", thread.to_string());
        }
        // `sendMediaGroup` takes two photos or more.
        if single {
            form = form.text("photo", "attach://photo0");
        } else {
            let media: Vec<Value> = (0..photos.len()).map(|i| json!({"type": "photo", "media": format!("attach://photo{i}")})).collect();
            form = form.text("media", Value::from(media).to_string());
        }
        for (i, photo) in photos.into_iter().enumerate() {
            form = form.part(format!("photo{i}"), Part::bytes(photo).file_name(format!("photo{i}")));
        }
        let method = if single { "sendPhoto" } else { "sendMediaGroup" };
        let request = self.client.post(format!("{}/{method}", self.base)).multipart(form).timeout(UPLOAD_TIMEOUT);
        let sent = answer(request).await?;
        match sent.as_array() {
            Some(messages) => messages.iter().map(message_id).collect(),
            None => Ok(vec![message_id(&sent)?]),
        }
    }

    pub async fn edit_text(&self, chat_id: i64, message_id: i64, text: &str) -> Result<(), CallError> {
        self.call("editMessageText", json!({"chat_id": chat_id, "message_id": message_id, "text": text})).await.map(drop)
    }

    pub async fn delete(&self, chat_id: i64, message_id: i64) -> Result<(), CallError> {
        self.call("deleteMessage", json!({"chat_id": chat_id, "message_id": message_id})).await.map(drop)
    }

    async fn call(&self, method: &str, body: Value) -> Result<Value, CallError> {
        answer(self.client.post(format!("{}/{method}", self.base)).json(&body)).await
    }
}

/// Makes the call and returns the `result` of Telegram's answer.
async fn answer(request: reqwest::RequestBuilder) -> Result<Value, CallError> {
    let response = request.send().await?;
    let status = response.status();
    let mut body: Value = match response.json().await {
        Ok(body) => body,
        // A gateway's error page, or an answer cut short.
        Err(error) => return Err(CallError::MaybeDone { reason: format!("HTTP {status}, {}", error.without_url()) }),
    };
    if status.is_success() && body["ok"] == true {
        return Ok(body["result"].take());
    }
    let description = body["description"].as_str().unwrap_or("no description").to_owned();
    Err(match status.as_u16() {
        429 => {
            CallError::Temporary { retry_after: body["parameters"]["retry_after"].as_u64().map(Duration::from_secs), reason: description }
        }
        401 | 403 | 404 => CallError::NoAccess { description },
        400 if ["chat not found", "not enough rights", "need administrator rights"].iter().any(|text| description.contains(text)) => {
            CallError::NoAccess { description }
        }
        400..=499 => CallError::Refused { description },
        _ => CallError::MaybeDone { reason: format!("HTTP {status}, {description}") },
    })
}

fn message_id(message: &Value) -> Result<i64, CallError> {
    message["message_id"].as_i64().ok_or_else(|| CallError::MaybeDone { reason: "the answer holds no message id".to_owned() })
}

/// `text` cut to `limit` UTF-16 code units, ending in an ellipsis when something was cut.
pub fn truncate(text: &str, limit: usize) -> String {
    if text.encode_utf16().count() <= limit {
        return text.to_owned();
    }
    let mut used = 1; // The ellipsis.
    let kept: String = text
        .chars()
        .take_while(|c| {
            used += c.len_utf16();
            used <= limit
        })
        .collect();
    kept + "…"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn no_error_repeats_the_token() {
        // One address refuses the connection; the other accepts it and closes it without an answer.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closing = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                drop(connection);
            }
        });
        for api in ["http://127.0.0.1:1", &closing, "not a url"] {
            let telegram = Telegram::new(api).unwrap();
            let Err(error) = telegram.bot("123:SECRET").identity().await else { panic!("{api} answered") };
            assert!(!format!("{error} {error:?}").contains("SECRET"), "{error:?}");
        }
    }

    #[test]
    fn truncation_counts_utf16_units() {
        assert_eq!(truncate("abcd", 4), "abcd");
        assert_eq!(truncate("abcde", 4), "abc…");
        // An emoji is two units, and is never cut in half.
        assert_eq!(truncate("😀😀", 4), "😀😀");
        assert_eq!(truncate("😀😀😀", 4), "😀…");
    }
}
