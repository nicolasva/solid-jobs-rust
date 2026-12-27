//! The address of a Redis: `redis://[user[:password]@]host[:port][/database]`, `rediss://` with TLS, or
//! `redis+unix:///path/to.sock[?db=database]`.

use crate::error::{Error, Result};

const UNIX: &str = "redis+unix://";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RedisUrl {
    url: String,
}

impl RedisUrl {
    pub(crate) fn is_one(url: &str) -> bool {
        ["redis://", "rediss://", UNIX].iter().any(|scheme| url.starts_with(scheme))
    }

    pub(crate) fn new(url: &str) -> Result<Self> {
        let url = Self { url: url.to_string() };
        match url.problem() {
            Some(problem) => Err(Error::Config(format!("the address of the Redis {problem}"))),
            None => Ok(url),
        }
    }

    /// Why SolidRedis would not take it. Its own message quotes the address, with the password; this one does not.
    fn problem(&self) -> Option<&'static str> {
        if !Self::is_one(&self.url) {
            return Some("must start with redis://, rediss:// or redis+unix://");
        }
        let (_, authority, rest) = self.parts();
        let is_allowed = |byte: u8| byte.is_ascii_alphanumeric() || b"-._~:/?#[]@!$&'()*+,;=%".contains(&byte);
        let is_escape = |rest: &str| rest.bytes().take(2).filter(u8::is_ascii_hexdigit).count() == 2;
        if !self.url.bytes().all(is_allowed)
            || !self.url.split('%').skip(1).all(is_escape)
            || authority.matches('@').count() > 1
        {
            return Some("has a character that must be percent-encoded (in its password?)");
        }
        if self.url.starts_with(UNIX) {
            return (!authority.is_empty() || rest.len() < 2).then_some("has no path of a socket");
        }
        let (host, port) = self.host();
        if host.is_empty() {
            return Some("has no host"); // SolidRedis would take this machine
        }
        if port.is_some_and(|port| port.parse::<u16>().is_err()) {
            return Some("has a port that is not a number (or a password that must be percent-encoded)");
        }
        let database = self.database();
        (!database.bytes().all(|digit| digit.is_ascii_digit())).then_some("has a database that is not a number")
    }

    /// As SolidRedis writes it.
    pub(crate) fn for_ruby(&self) -> String {
        match self.url.strip_prefix(UNIX) {
            Some(path) => format!("unix://{path}"),
            None => self.url.clone(),
        }
    }

    /// To show it: without the user and the password.
    pub(crate) fn public(&self) -> String {
        let (scheme, authority, rest) = self.parts();
        format!("{scheme}://{}{rest}", authority.rsplit('@').next().unwrap_or_default())
    }

    /// The server and the database. Two addresses with the same one lead to the same jobs. Two others can as well
    /// (`localhost` and `127.0.0.1`).
    pub(crate) fn server(&self) -> String {
        if self.url.starts_with(UNIX) {
            return self.url.clone();
        }
        let ((scheme, _, _), (host, port)) = (self.parts(), self.host());
        let database = Some(self.database()).filter(|database| !database.is_empty()).unwrap_or("0");
        format!("{scheme}://{}:{}/{database}", host.to_ascii_lowercase(), port.unwrap_or("6379"))
    }

    fn host(&self) -> (&str, Option<&str>) {
        let host = self.parts().1.rsplit('@').next().unwrap_or_default();
        match host.rsplit_once(':') {
            // An address in brackets has colons of its own.
            Some((name, port)) if !port.contains(']') => (name, Some(port)),
            _ => (host, None),
        }
    }

    fn database(&self) -> &str {
        self.parts().2.split(['?', '#']).next().unwrap_or_default().trim_matches('/')
    }

    /// Scheme, authority, and what follows.
    fn parts(&self) -> (&str, &str, &str) {
        let (scheme, rest) = self.url.split_once("://").unwrap_or(("redis", &self.url));
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        (scheme, &rest[..end], &rest[end..])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(url: &str) -> RedisUrl {
        RedisUrl::new(url).unwrap()
    }

    #[test]
    fn a_password_is_not_shown() {
        assert_eq!(url("redis://user:p%40ss@host:1/2?a=b").public(), "redis://host:1/2?a=b");
        assert_eq!(url("redis://host").public(), "redis://host");
        assert_eq!(url("redis+unix:///run/redis.sock?db=2").public(), "redis+unix:///run/redis.sock?db=2");
    }

    #[test]
    fn addresses_of_one_database_are_equal() {
        let same = ["redis://host", "redis://HOST:6379", "redis://:secret@host/0", "redis://user:secret@host:6379/0?x=1"];
        for each in same {
            assert_eq!(url(each).server(), "redis://host:6379/0", "{each}");
        }
        assert_eq!(url("redis://[::1]/3").server(), "redis://[::1]:6379/3");
        assert_eq!(url("redis://[::1]:7000").server(), "redis://[::1]:7000/0");
        assert_ne!(url("redis://host/1").server(), url("redis://host/2").server());
    }

    #[test]
    fn solid_redis_gets_its_own_form_of_a_socket() {
        assert_eq!(url("redis+unix:///run/redis.sock?db=2").for_ruby(), "unix:///run/redis.sock?db=2");
        assert_eq!(url("rediss://host/1").for_ruby(), "rediss://host/1");
    }

    #[test]
    fn a_wrong_address_is_refused_without_its_password() {
        for (wrong, reason) in [
            ("http://host", "must start with"),
            ("redis://", "no host"),
            ("redis://:secret@/1", "no host"),
            ("redis://:6379", "no host"),
            ("redis://user:sec ret@host", "percent-encoded"),
            ("redis://user:sec^ret@host", "percent-encoded"),
            ("redis://user:sécret@host", "percent-encoded"),
            ("redis://user:secret%zz@host", "percent-encoded"),
            ("redis://user:secret%2", "percent-encoded"),
            ("redis://user:sec@ret@host", "percent-encoded"),
            ("redis://user:sec/ret@host", "a port"),
            ("redis://user:secret@host:port", "a port"),
            ("redis://user:secret@host:70000", "a port"),
            ("redis://user:secret@host/first", "a database"),
            ("redis+unix://run/redis.sock", "no path"),
            ("redis+unix://", "no path"),
        ] {
            let message = RedisUrl::new(wrong).unwrap_err().to_string();
            assert!(message.contains(reason) && !message.contains("sec"), "{wrong}: {message}");
        }
        for right in ["redis://user:s%40cret@my_redis.internal:6380/15?timeout=1", "rediss://[::1]", "redis://host/"] {
            assert!(RedisUrl::new(right).is_ok(), "{right}");
        }
    }
}
