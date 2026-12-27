//! The document of a job as it is stored: its fields keep their exact text. Other languages write numbers and fields that Rust
//! does not know, and they get them back unchanged.

use crate::envelope::Envelope;
use crate::error::{Error, Result};
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde::Serialize;
use serde_json::value::RawValue;
use serde_json::Value;
use std::borrow::Cow;

/// Redis does not read a document that is nested more deeply.
pub(crate) const MAX_DEPTH: usize = 1_000;

#[derive(Clone, Debug, Default)]
pub(crate) struct Job {
    fields: Vec<(String, Box<RawValue>)>,
}

impl<'de> Deserialize<'de> for Job {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = Job;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Job, A::Error> {
                let mut job = Job::default();
                while let Some((name, value)) = map.next_entry::<String, Box<RawValue>>()? {
                    job.put(&name, value);
                }
                Ok(job)
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

impl Job {
    /// The job of these bytes, or why they are none, as a fixed code. Bytes that are not valid UTF-8 are replaced: the job can
    /// run, and what is stored is left as it is.
    pub(crate) fn read(payload: &[u8]) -> std::result::Result<Self, &'static str> {
        let job = Self::object(payload)?;
        let id = job.value("id");
        if !matches!(id, Some(Value::String(_) | Value::Number(_))) {
            return Err("missing_id");
        }
        Ok(job)
    }

    pub(crate) fn object(payload: &[u8]) -> std::result::Result<Self, &'static str> {
        let text = text_of(payload);
        if depth(&text) > MAX_DEPTH {
            return Err("invalid_json");
        }
        serde_json::from_str(&text).map_err(|_| match serde_json::from_str::<&RawValue>(&text) {
            Ok(value) if !value.get().starts_with('{') => "not_an_object",
            _ => "invalid_json",
        })
    }

    pub(crate) fn of(envelope: &Envelope) -> Result<Self> {
        let mut job = Self::default();
        let fields = serde_json::to_value(envelope)?;
        let arguments = &envelope.arguments;
        for name in ["id", "task", "arguments", "channel", "max_failures", "retry_within", "created_ms", "queued_ms"] {
            match name {
                "arguments" => job.set(name, arguments),
                _ if !fields[name].is_null() => job.set(name, &fields[name]),
                _ => {}
            }
        }
        Ok(job)
    }

    fn put(&mut self, name: &str, value: Box<RawValue>) {
        match self.fields.iter_mut().find(|(known, _)| known == name) {
            Some((_, old)) => *old = value,
            None => self.fields.push((name.to_string(), value)),
        }
    }

    /// The exact text of a field.
    pub(crate) fn raw(&self, name: &str) -> Option<&str> {
        self.fields.iter().find(|(known, _)| known == name).map(|(_, value)| value.get())
    }

    /// The value of a field, None if it is absent or null.
    pub(crate) fn value(&self, name: &str) -> Option<Value> {
        serde_json::from_str(self.raw(name)?).ok().filter(|value: &Value| !value.is_null())
    }

    pub(crate) fn text(&self, name: &str) -> Option<String> {
        serde_json::from_str(self.raw(name)?).ok()
    }

    pub(crate) fn number(&self, name: &str) -> Option<f64> {
        serde_json::from_str(self.raw(name)?).ok()
    }

    pub(crate) fn set<T: Serialize + ?Sized>(&mut self, name: &str, value: &T) {
        // Texts, numbers and what was read from JSON always have a JSON form.
        if let Ok(value) = serde_json::value::to_raw_value(value) {
            self.put(name, value);
        }
    }

    pub(crate) fn remove(&mut self, name: &str) {
        self.fields.retain(|(known, _)| known != name);
    }

    /// The id as a text: another language may have given a number.
    pub(crate) fn id(&self) -> String {
        self.text("id").or_else(|| self.raw("id").map(str::to_string)).unwrap_or_default()
    }

    pub(crate) fn to_json(&self) -> String {
        let mut json = String::from("{");
        for (index, (name, value)) in self.fields.iter().enumerate() {
            if index > 0 {
                json.push(',');
            }
            json.push_str(&Value::from(name.as_str()).to_string());
            json.push(':');
            json.push_str(value.get());
        }
        json.push('}');
        json
    }

    /// What tasks and interceptors see of it.
    pub(crate) fn envelope(&self, channel: &str) -> Result<Envelope> {
        let arguments = self.raw("arguments").unwrap_or("null");
        let milliseconds = |name| self.number(name).map_or(0, |milliseconds| milliseconds as u64);
        let envelope = Envelope {
            id: self.id(),
            task: self.text("task").unwrap_or_default(),
            arguments: serde_json::from_str(arguments).map_err(|error| Error::InvalidJob(format!("arguments: {error}")))?,
            channel: channel.to_string(),
            max_failures: self.number("max_failures").map(|count| count as u32),
            retry_within: self.number("retry_within"),
            created_ms: milliseconds("created_ms"),
            queued_ms: milliseconds("queued_ms"),
        };
        envelope.validate()?;
        Ok(envelope)
    }
}

pub(crate) fn text_of(payload: &[u8]) -> Cow<'_, str> {
    String::from_utf8_lossy(payload)
}

/// How deeply a JSON text is nested.
pub(crate) fn depth(json: &str) -> usize {
    let (mut depth, mut deepest, mut in_text, mut escaped) = (0usize, 0, false, false);
    for byte in json.bytes() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if in_text => escaped = true,
            b'"' => in_text = !in_text,
            _ if in_text => {}
            b'[' | b'{' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// Whether an escape stands for one half of a character: Redis does not read it, and it has no UTF-8 form.
pub(crate) fn has_half_of_a_character(json: &str) -> bool {
    let unit = |at: usize| json.get(at..at + 4).and_then(|digits| u16::from_str_radix(digits, 16).ok());
    let bytes = json.as_bytes();
    let mut at = 0;
    while let Some(found) = bytes[at..].iter().position(|byte| *byte == b'\\') {
        at += found + 2;
        if bytes.get(at - 1) != Some(&b'u') {
            continue;
        }
        let first = unit(at).unwrap_or_default();
        at += 4;
        match first {
            0xd800..=0xdbff => {
                let second = bytes.get(at..at + 2).filter(|escape| *escape == b"\\u").and_then(|_| unit(at + 2));
                if !matches!(second, Some(0xdc00..=0xdfff)) {
                    return true;
                }
                at += 6;
            }
            0xdc00..=0xdfff => return true,
            _ => {}
        }
        if at >= bytes.len() {
            break;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_fields_of_other_languages_come_back_unchanged() {
        let json = r#"{"id":"n","big":12345678901234567890123,"odd":1.0,"list":[],"é":{"a":[1, 2]},"text":"\u00e9\/"}"#;
        let mut job = Job::read(json.as_bytes()).unwrap();
        assert_eq!(job.to_json(), json);
        job.set("odd", &2);
        job.remove("list");
        job.set("new", "é");
        assert_eq!(job.to_json(), r#"{"id":"n","big":12345678901234567890123,"odd":2,"é":{"a":[1, 2]},"text":"\u00e9\/","new":"é"}"#);
    }

    #[test]
    fn what_is_not_a_job_has_a_reason() {
        let deep = |levels: usize| format!(r#"{{"id":1,"arguments":{}{}}}"#, "[".repeat(levels), "]".repeat(levels));
        for (payload, reason) in [
            ("{broken", "invalid_json"),
            ("", "invalid_json"),
            ("{\"id\":\"line\",\"arguments\":[\"a\nb\"]}", "invalid_json"),
            ("[1,", "invalid_json"),
            ("{} {}", "invalid_json"),
            (deep(1_000).as_str(), "invalid_json"),
            (deep(1_000_000).as_str(), "invalid_json"),
            ("[1]", "not_an_object"),
            (" null", "not_an_object"),
            (r#"{"task":"X"}"#, "missing_id"),
            (r#"{"id":null}"#, "missing_id"),
            (r#"{"id":[1]}"#, "missing_id"),
            (r#"{"id":true}"#, "missing_id"),
        ] {
            assert_eq!(Job::read(payload.as_bytes()).err(), Some(reason), "{}", &payload[..payload.len().min(40)]);
        }
        assert!(Job::read(deep(999).as_bytes()).is_ok());
        assert_eq!(Job::read(b"{\"id\":\"bytes\",\"arguments\":[\"\xff\"]}").unwrap().id(), "bytes");
        assert_eq!(Job::read(br#"{"id":12}"#).unwrap().id(), "12");
    }

    #[test]
    fn half_of_a_character_is_found() {
        for (json, found) in [
            (r#""\ud83d\ude00""#, false),
            (r#""\ud83d""#, true),
            (r#""\ude00""#, true),
            (r#""\ud83d\n""#, true),
            (r#""\\ud83d""#, false),
            (r#""\u00e9\\\u0041""#, false),
            (r#""\ud83d\ud83d\ude00""#, true),
            ("\"é\"", false),
        ] {
            assert_eq!(has_half_of_a_character(json), found, "{json}");
        }
    }

    #[test]
    fn a_job_without_all_its_fields_can_run() {
        let job = Job::read(br#"{"id":7,"task":"T","arguments":[1.5]}"#).unwrap();
        let envelope = job.envelope("here").unwrap();
        assert_eq!((envelope.id.as_str(), envelope.channel.as_str(), envelope.created_ms), ("7", "here", 0));
        for bad in [r#"{"id":7,"arguments":[]}"#, r#"{"id":7,"task":"T"}"#, r#"{"id":7,"task":"T","arguments":{}}"#] {
            assert!(matches!(Job::read(bad.as_bytes()).unwrap().envelope("here"), Err(Error::InvalidJob(_))), "{bad}");
        }
    }
}
