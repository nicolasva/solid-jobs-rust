//! What goes to the sidecar and what comes back: one JSON object per line. A request is pure ASCII, whatever the locale of the
//! sidecar is, and carries any bytes.

use super::base64;
use crate::error::{Error, RedisFailure, Result};
use serde_json::Value;

/// One argument of a command: any bytes.
#[derive(Clone, Debug)]
pub(crate) struct Arg(Vec<u8>);

impl From<&str> for Arg {
    fn from(text: &str) -> Self {
        Self(text.as_bytes().to_vec())
    }
}

impl From<&String> for Arg {
    fn from(text: &String) -> Self {
        text.as_str().into()
    }
}

impl From<String> for Arg {
    fn from(text: String) -> Self {
        Self(text.into_bytes())
    }
}

impl From<&[u8]> for Arg {
    fn from(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

impl From<&Vec<u8>> for Arg {
    fn from(bytes: &Vec<u8>) -> Self {
        Self(bytes.clone())
    }
}

macro_rules! numbers {
    ($($kind:ty)*) => {
        $(impl From<$kind> for Arg {
            fn from(number: $kind) -> Self {
                Self(number.to_string().into_bytes())
            }
        })*
    };
}
numbers!(i64 u64 usize f64);

#[derive(Clone, Debug)]
pub(crate) struct Command {
    name: String,
    args: Vec<Arg>,
    idempotent: bool,
}

impl Command {
    pub(crate) fn new(name: &str) -> Self {
        Self { name: name.to_string(), args: Vec::new(), idempotent: false }
    }

    pub(crate) fn arg(mut self, arg: impl Into<Arg>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub(crate) fn args<A: Into<Arg>>(mut self, args: impl IntoIterator<Item = A>) -> Self {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// It may run twice: SolidRedis sends it again when its reply is lost. The commands of a pipeline are only sent again
    /// together, if all of them may.
    pub(crate) fn idempotent(mut self) -> Self {
        self.idempotent = true;
        self
    }

    fn write(&self, line: &mut String) {
        line.push_str("{\"command\":");
        write_text(line, &self.name);
        line.push_str(",\"args\":[");
        for (index, Arg(bytes)) in self.args.iter().enumerate() {
            if index > 0 {
                line.push(',');
            }
            match std::str::from_utf8(bytes) {
                Ok(text) => write_text(line, text),
                Err(_) => {
                    line.push_str("{\"base64\":\"");
                    line.push_str(&base64::encode(bytes));
                    line.push_str("\"}");
                }
            }
        }
        line.push(']');
        if self.idempotent {
            line.push_str(",\"idempotent\":true");
        }
    }
}

/// `command!("SET", key, value, "PX", 10_000u64)`
macro_rules! command {
    ($name:expr $(, $arg:expr)* $(,)?) => {
        $crate::redis::value::Command::new($name)$(.arg($arg))*
    };
}
pub(crate) use command;

pub(crate) fn request(command: &Command) -> String {
    let mut line = String::new();
    command.write(&mut line);
    line.push_str(",\"exact\":true}\n");
    line
}

pub(crate) fn pipeline_request(commands: &[Command]) -> String {
    let mut line = String::from("{\"pipeline\":[");
    for (index, command) in commands.iter().enumerate() {
        if index > 0 {
            line.push(',');
        }
        command.write(&mut line);
        line.push('}');
    }
    line.push_str("],\"exact\":true}\n");
    line
}

fn write_text(line: &mut String, text: &str) {
    line.push('"');
    for character in text.chars() {
        match character {
            '"' => line.push_str("\\\""),
            '\\' => line.push_str("\\\\"),
            ' '..='~' => line.push(character),
            _ => {
                for unit in character.encode_utf16(&mut [0; 2]) {
                    line.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    line.push('"');
}

/// What Redis has answered.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Reply {
    Nil,
    Int(i64),
    /// The exact bytes of a text or of a number that is not an integer.
    Bytes(Vec<u8>),
    List(Vec<Reply>),
}

impl Reply {
    /// The reply of the sidecar: `{"status": "OK", "data": …}`, or the error of Redis or of SolidRedis.
    pub(crate) fn read(line: &[u8]) -> Result<Self> {
        let unreadable = || Error::redis(RedisFailure::Connection, "the sidecar gave an unreadable reply", true);
        let mut reply: Value = serde_json::from_slice(line).map_err(|_| unreadable())?;
        if reply["status"] == "OK" {
            return Self::from_json(reply["data"].take()).ok_or_else(unreadable);
        }
        let error = &reply["error"];
        let failure = match error["class"].as_str() {
            Some("ConnectionError" | "TimeoutError" | "FailoverError" | "CheckoutTimeoutError") => RedisFailure::Connection,
            Some("ProtocolError") => RedisFailure::Protocol,
            _ => RedisFailure::Command,
        };
        let message = error["message"].as_str().unwrap_or("unknown error of the sidecar");
        Err(Error::redis(failure, message, error["outcome_unknown"] == true))
    }

    fn from_json(value: Value) -> Option<Self> {
        Some(match value {
            Value::Null => Reply::Nil,
            Value::Bool(yes) => Reply::Int(yes.into()),
            Value::Number(number) => match number.as_i64() {
                Some(integer) => Reply::Int(integer),
                None => Reply::Bytes(number.to_string().into_bytes()),
            },
            Value::String(text) => Reply::Bytes(text.into_bytes()),
            Value::Array(items) => Reply::List(items.into_iter().map(Self::from_json).collect::<Option<_>>()?),
            Value::Object(fields) => match fields.get("base64") {
                Some(encoded) => Reply::Bytes(base64::decode(encoded.as_str()?)?),
                None => Reply::List(
                    fields
                        .into_iter()
                        .flat_map(|(name, value)| [Some(Reply::Bytes(name.into_bytes())), Self::from_json(value)])
                        .collect::<Option<_>>()?,
                ),
            },
        })
    }

    pub(crate) fn is_nil(&self) -> bool {
        *self == Reply::Nil
    }

    pub(crate) fn int(&self) -> Option<i64> {
        match self {
            Reply::Int(number) => Some(*number),
            Reply::Bytes(_) => self.text()?.parse().ok(),
            _ => None,
        }
    }

    pub(crate) fn number(&self) -> Option<f64> {
        match self {
            Reply::Int(number) => Some(*number as f64),
            _ => self.text()?.parse().ok(),
        }
    }

    pub(crate) fn text(&self) -> Option<&str> {
        match self {
            Reply::Bytes(bytes) => std::str::from_utf8(bytes).ok(),
            _ => None,
        }
    }

    pub(crate) fn bytes(self) -> Option<Vec<u8>> {
        match self {
            Reply::Bytes(bytes) => Some(bytes),
            Reply::Int(number) => Some(number.to_string().into_bytes()),
            _ => None,
        }
    }

    /// The items of a list, none for nil.
    pub(crate) fn list(self) -> Option<Vec<Reply>> {
        match self {
            Reply::List(items) => Some(items),
            Reply::Nil => Some(Vec::new()),
            _ => None,
        }
    }

    /// The texts of a list. Names that are not valid UTF-8 are left out: no key or channel of this library has one.
    pub(crate) fn texts(self) -> Option<Vec<String>> {
        Some(self.list()?.iter().filter_map(|item| item.text().map(str::to_string)).collect())
    }

    /// `[a, 1, b, 2]` as `[(a, 1), (b, 2)]`.
    pub(crate) fn pairs(self) -> Option<Vec<(Vec<u8>, Reply)>> {
        let mut items = self.list()?.into_iter();
        let mut pairs = Vec::with_capacity(items.len() / 2);
        while let (Some(first), Some(second)) = (items.next(), items.next()) {
            pairs.push((first.bytes()?, second));
        }
        Some(pairs)
    }
}

/// The reply does not have the shape that the command always gives. It is not quoted: it could be the data of someone else.
pub(crate) fn unexpected(command: &str) -> Error {
    Error::redis(RedisFailure::Protocol, format!("the reply does not fit the command {command}"), true)
}

/// `reply?.int().fits("HLEN")?`
pub(crate) trait Fits<T> {
    fn fits(self, command: &str) -> Result<T>;
}

impl<T> Fits<T> for Option<T> {
    fn fits(self, command: &str) -> Result<T> {
        self.ok_or_else(|| unexpected(command))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_is_one_line_of_ascii() {
        let command = command!("SET", "clé", "\"\\\n\u{7f}😀", 1.5, 3u64).idempotent();
        assert_eq!(
            request(&command),
            "{\"command\":\"SET\",\"args\":[\"cl\\u00e9\",\"\\\"\\\\\\u000a\\u007f\\ud83d\\ude00\",\"1.5\",\"3\"],\
             \"idempotent\":true,\"exact\":true}\n"
        );
        let binary = pipeline_request(&[command!("GET", &b"\xff\xfe"[..]), command!("PING")]);
        assert_eq!(
            binary,
            "{\"pipeline\":[{\"command\":\"GET\",\"args\":[{\"base64\":\"//4=\"}]},{\"command\":\"PING\",\"args\":[]}],\
             \"exact\":true}\n"
        );
    }

    #[test]
    fn a_reply_keeps_its_bytes_and_an_error_says_whether_the_command_may_have_run() {
        let reply = Reply::read(br#"{"status":"OK","data":[null,3,"\u00e9",{"base64":"//4="},1.5]}"#).unwrap();
        assert_eq!(
            reply,
            Reply::List(vec![
                Reply::Nil,
                Reply::Int(3),
                Reply::Bytes("é".into()),
                Reply::Bytes(vec![0xff, 0xfe]),
                Reply::Bytes("1.5".into())
            ])
        );
        let lost = br#"{"status":"ERROR","error":{"class":"TimeoutError","message":"late","outcome_unknown":true}}"#;
        let refused = br#"{"status":"ERROR","error":{"class":"CommandError","message":"ERR no"}}"#;
        let failure = |line: &[u8]| match Reply::read(line) {
            Err(Error::Redis { failure, outcome_unknown, .. }) => (failure, outcome_unknown),
            other => panic!("{other:?}"),
        };
        assert_eq!(failure(lost), (RedisFailure::Connection, true));
        assert_eq!(failure(refused), (RedisFailure::Command, false));
        assert_eq!(failure(b"cut"), (RedisFailure::Connection, true));
    }
}
