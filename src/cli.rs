use crate::redis::RedisUrl;
use crate::{BackendOptions, ChannelOrder, Client, Conductor, Config, Error, Registry, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const USAGE: &str = "usage: solid-jobs [--url URL] [--concurrency N] [--channel NAME[,WEIGHT]]...
                  [--channel-order weighted|priority|shuffle] [--lease-ms MS]
                  [--shutdown-timeout SECONDS] [--auth-token TOKEN]
                  [--backend redis|solid_engine] [--redis-url URL] [--engine-url URL]
                  [--channel-backend CHANNEL=NAME]...

URL defaults to $SOLID_JOBS_URL (redis://host:port/database, unix:///path.sock, tcp://host:port or memory://).

With two backends: --redis-url (or $REDIS_URL) is the one called redis, --engine-url (or $SOLID_ENGINE_URL) the one
called solid_engine. --backend chooses the one of all channels, and --channel-backend another one for a channel.";

/// How often the server looks for a signal, and for one that comes through Redis.
const LOOK_EVERY: Duration = Duration::from_millis(100);
const LOOK_IN_REDIS_EVERY: Duration = Duration::from_millis(500);

type Environment<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Builds a `Config` from command-line arguments (without the program name).
pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<Config> {
    apply_args(Config::default(), args)
}

/// Like [`parse_args`], on top of what the program has configured. The addresses of the environment only count if `config`
/// has the default one.
pub fn apply_args<I: IntoIterator<Item = String>>(config: Config, args: I) -> Result<Config> {
    apply(config, args, &|name| std::env::var(name).ok())
}

fn apply(mut config: Config, args: impl IntoIterator<Item = String>, environment: Environment) -> Result<Config> {
    let mut args = args.into_iter();
    let mut url = None;
    let mut concurrency = None;
    let mut channels: Vec<(String, u32)> = Vec::new();
    let mut order = None;
    let mut lease_ms = None;
    let mut shutdown = None;
    let mut token = environment("SOLID_JOBS_AUTH_TOKEN");
    let mut backend = None;
    let mut redis_url = None;
    let mut engine_url = None;

    while let Some(arg) = args.next() {
        let mut value = |name: &str| args.next().ok_or_else(|| Error::Config(format!("{name} needs a value")));
        match arg.as_str() {
            "--url" => url = Some(value("--url")?),
            "--concurrency" => concurrency = Some(number::<usize>("--concurrency", &value("--concurrency")?)?),
            "--channel" => {
                let spec = value("--channel")?;
                let (name, weight) = match spec.split_once(',') {
                    Some((n, w)) => (n.to_string(), number::<u32>("--channel weight", w)?),
                    None => (spec, 1),
                };
                channels.push((name, weight));
            }
            "--channel-order" => order = Some(value("--channel-order")?.parse::<ChannelOrder>()?),
            "--lease-ms" => lease_ms = Some(number::<u32>("--lease-ms", &value("--lease-ms")?)?),
            "--shutdown-timeout" => shutdown = Some(number::<f64>("--shutdown-timeout", &value("--shutdown-timeout")?)?),
            "--auth-token" => token = Some(value("--auth-token")?),
            "--backend" => backend = Some(value("--backend")?),
            "--redis-url" => redis_url = Some(value("--redis-url")?),
            "--engine-url" => engine_url = Some(value("--engine-url")?),
            "--channel-backend" => {
                let spec = value("--channel-backend")?;
                let (channel, name) = spec
                    .rsplit_once('=')
                    .ok_or_else(|| Error::Config(format!("--channel-backend: expected CHANNEL=NAME: {spec}")))?;
                config = config.channel_backend(channel, name);
            }
            "-h" | "--help" => return Err(Error::Config(USAGE.to_string())),
            other => return Err(Error::Config(format!("unknown option: {other}\n{USAGE}"))),
        }
    }

    config = place(config, url, backend, redis_url, engine_url, token, environment)?;
    if let Some(n) = concurrency {
        config = config.concurrency(n);
    }
    if !channels.is_empty() {
        config = config.channels(channels);
    }
    if let Some(o) = order {
        config = config.channel_order(o);
    }
    if let Some(ms) = lease_ms {
        config = config.lease_ms(ms);
    }
    if let Some(s) = shutdown {
        let timeout = Duration::try_from_secs_f64(s);
        config = config.shutdown_timeout(timeout.map_err(|e| Error::Config(format!("--shutdown-timeout: {e}")))?);
    }
    config.validate()?;
    Ok(config)
}

/// The addresses of the backends. An address says by itself what it is for.
fn place(
    mut config: Config,
    url: Option<String>,
    backend: Option<String>,
    redis_url: Option<String>,
    engine_url: Option<String>,
    token: Option<String>,
    environment: Environment,
) -> Result<Config> {
    let is_open = config.url == Config::default().url;
    let environment = |name| environment(name).filter(|value| is_open && !value.is_empty());
    let own = (!is_open).then(|| config.url.clone());
    let main = url.or_else(|| environment("SOLID_JOBS_URL")).or(own);

    let given = [("redis", redis_url), ("solid_engine", engine_url)];
    if let Some((name, _)) = given.iter().find(|(name, given)| {
        backend.is_none() && given.is_some() && main.is_some() && main != *given && kind(main.as_deref()) == *name
    }) {
        return Err(Error::Config(format!("two addresses for the backend {name}: the one of all channels, and another one")));
    }
    let [redis, engine] =
        given.map(|(name, given)| given.or_else(|| main.clone().filter(|main| kind(Some(main)) == name)));
    let has_channels = |config: &Config, name: &str| config.channel_backends.values().any(|used| used == name);
    let missing = |what: &str| Error::Config(format!("missing {what}\n{USAGE}"));
    config.url = match backend.as_deref() {
        Some("redis") => {
            redis.clone().or_else(|| environment("REDIS_URL")).ok_or_else(|| missing("--redis-url or REDIS_URL"))?
        }
        Some("solid_engine") => engine
            .clone()
            .or_else(|| environment("SOLID_ENGINE_URL"))
            .ok_or_else(|| missing("--engine-url or SOLID_ENGINE_URL"))?,
        Some(other) => return Err(Error::Config(format!("unknown backend: {other}\n{USAGE}"))),
        // The variables may be there for another program: an option counts more.
        None => main
            .or_else(|| redis.clone())
            .or_else(|| engine.clone().filter(|_| !has_channels(&config, "solid_engine")))
            .or_else(|| environment("REDIS_URL"))
            .or_else(|| engine.clone())
            .or_else(|| environment("SOLID_ENGINE_URL"))
            .ok_or_else(|| missing("--url or SOLID_JOBS_URL"))?,
    };
    if token.is_some() {
        config.auth_token.clone_from(&token);
    }
    let default = config.default_backend();
    let others = [("redis", redis, "REDIS_URL", None), ("solid_engine", engine, "SOLID_ENGINE_URL", token)];
    for (name, given, variable, token) in others.into_iter().filter(|(name, ..)| *name != default) {
        let needs_one = has_channels(&config, name) && !config.backends.contains_key(name);
        if let Some(url) = given.or_else(|| environment(variable).filter(|_| needs_one)) {
            config.backends.insert(name.into(), BackendOptions { url, auth_token: token });
        }
    }
    Ok(config)
}

fn kind(url: Option<&str>) -> &'static str {
    match url {
        Some(url) if RedisUrl::is_one(url) => "redis",
        Some(url) if !url.starts_with("memory://") => "solid_engine",
        _ => "",
    }
}

fn number<T: std::str::FromStr>(name: &str, raw: &str) -> Result<T> {
    raw.trim().parse().map_err(|_| Error::Config(format!("{name}: invalid number: {raw}")))
}

/// Entry point for a worker binary: parse the CLI, run until SIGINT/SIGTERM, stop gracefully.
/// A binary must call this with its own registry because tasks are compiled in.
pub fn run(registry: Registry) -> std::process::ExitCode {
    run_with(Config::default(), std::env::args().skip(1), registry)
}

/// Like [`run`], for a program that has its own interceptors, subscribers, backends or subcommands. The arguments have the last
/// word.
pub fn run_with<I: IntoIterator<Item = String>>(config: Config, args: I, registry: Registry) -> std::process::ExitCode {
    let config = match apply_args(config, args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return std::process::ExitCode::from(2);
        }
    };
    match serve(config, registry) {
        Ok(clean) => std::process::ExitCode::from(if clean { 0 } else { 1 }),
        Err(e) => {
            eprintln!("solid-jobs: {e}");
            std::process::ExitCode::from(1)
        }
    }
}

static PAUSE_ASKED: AtomicBool = AtomicBool::new(false);
static STATUS_ASKED: AtomicBool = AtomicBool::new(false);

extern "C" fn ask(signal: libc::c_int) {
    let asked = if signal == libc::SIGTSTP { &PAUSE_ASKED } else { &STATUS_ASKED };
    asked.store(true, Ordering::SeqCst);
}

/// Returns what becomes true with the first signal that ends the server.
///
/// The handlers stay until the end of the process: a second signal changes nothing, and cuts no job.
fn listen() -> Result<Arc<AtomicBool>> {
    let ended = Arc::new(AtomicBool::new(false));
    let flag = ended.clone();
    ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst)).map_err(|e| Error::Config(e.to_string()))?;
    let handler = ask as extern "C" fn(libc::c_int) as libc::sighandler_t;
    for signal in [
        libc::SIGTSTP,
        libc::SIGTTIN,
        #[cfg(target_os = "macos")]
        libc::SIGINFO,
    ] {
        // SAFETY: the handler only writes to an atomic.
        unsafe { libc::signal(signal, handler) };
    }
    Ok(ended)
}

/// Returns whether all jobs have ended in time.
fn serve(config: Config, registry: Registry) -> Result<bool> {
    // Before anything else: a signal that comes during the start ends the server as soon as it has started.
    let ended = listen()?;
    let names = config.channels.iter().map(|channel| {
        let backend = config.channel_backends.get(&channel.name).map_or(config.default_backend(), String::as_str);
        format!("{} ({backend})", channel.name)
    });
    let names = names.collect::<Vec<_>>().join(", ");
    let conductor = match Client::connect(config).and_then(|client| Conductor::start(client, registry)) {
        // The signal may have reached its Ruby process too, which ignores it only once it is ready.
        Err(_) if ended.load(Ordering::SeqCst) => return Ok(true),
        started => started?,
    };
    eprintln!("solid-jobs {} started: channels {names}", env!("CARGO_PKG_VERSION"));
    let mut looked_at = Instant::now();
    while !ended.load(Ordering::SeqCst) {
        let mut remote = None;
        if looked_at.elapsed() >= LOOK_IN_REDIS_EVERY {
            remote = conductor.remote_signal();
            looked_at = Instant::now();
        }
        let remote = remote.as_deref();
        if remote == Some("TERM") {
            break;
        }
        if PAUSE_ASKED.swap(false, Ordering::SeqCst) || remote == Some("TSTP") {
            conductor.pause();
            eprintln!("solid-jobs: takes no more jobs");
        }
        if STATUS_ASKED.swap(false, Ordering::SeqCst) || remote == Some("TTIN") {
            eprintln!("solid-jobs: {}", conductor.status());
        }
        std::thread::sleep(LOOK_EVERY);
    }
    eprintln!("solid-jobs: shutting down");
    let clean = conductor.stop();
    if !clean {
        eprintln!("solid-jobs: ends although some jobs still run, they will be delivered again");
    }
    Ok(clean)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Config> {
        parse_args(args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn parses_options() {
        let c = parse(&["--url", "memory://", "--concurrency", "3", "--channel", "critical,5", "--channel", "default"]).unwrap();
        assert_eq!(c.concurrency, 3);
        assert_eq!(c.channels.len(), 2);
        assert_eq!(c.channels[0].weight, 5);
        assert_eq!(c.channels[1].weight, 1);
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse(&["--url", "memory://", "--concurrency", "x"]).is_err());
        assert!(parse(&["--url", "memory://", "--bogus"]).is_err());
        assert!(parse(&["--url"]).is_err());
    }

    #[test]
    fn an_address_says_which_backend_it_is_for() {
        let redis = parse(&["--url", "redis://a", "--engine-url", "tcp://b:1", "--channel-backend", "bulk=solid_engine"]).unwrap();
        assert_eq!((redis.default_backend(), redis.backends["solid_engine"].url.as_str()), ("redis", "tcp://b:1"));
        assert_eq!(redis.channel_backends["bulk"], "solid_engine");

        let engine = parse(&["--url", "tcp://b:1", "--redis-url", "redis://a", "--auth-token", "t"]).unwrap();
        assert_eq!((engine.default_backend(), engine.auth_token.as_deref()), ("solid_engine", Some("t")));
        assert!(engine.backends["redis"].auth_token.is_none());

        let chosen = ["--redis-url", "redis://a", "--engine-url", "tcp://b:1", "--auth-token", "t"];
        assert_eq!(parse(&chosen).unwrap().url, "redis://a");
        assert_eq!(parse(&chosen).unwrap().backends["solid_engine"].auth_token.as_deref(), Some("t"));
        assert_eq!(parse(&[&chosen[..], &["--backend", "solid_engine"]].concat()).unwrap().url, "tcp://b:1");
    }

    #[test]
    fn an_option_counts_more_than_the_environment() {
        let both = [("REDIS_URL", "redis://a"), ("SOLID_ENGINE_URL", "tcp://b:1")];
        let place = |config: Config, args: &[&str], variables: &[(&str, &str)]| {
            let environment = |name: &str| variables.iter().find(|(known, _)| *known == name).map(|(_, value)| value.to_string());
            let config = apply(config, args.iter().map(|arg| arg.to_string()), &environment).unwrap();
            let named = config.backends.iter().map(|(name, options)| format!("{name} {}", options.url));
            [config.url.clone()].into_iter().chain(named).collect::<Vec<_>>()
        };
        let default = Config::default;
        assert_eq!(place(default(), &[], &both), ["redis://a"]);
        assert_eq!(place(default(), &[], &both[1..]), ["tcp://b:1"]);
        assert_eq!(place(default(), &["--backend", "solid_engine"], &both), ["tcp://b:1"]);
        // These addresses may be there for another program, and need not be good ones.
        assert_eq!(place(default(), &["--engine-url", "tcp://c:1"], &both), ["tcp://c:1"]);
        assert_eq!(place(default(), &["--url", "tcp://c:1"], &[("REDIS_URL", "redis://")]), ["tcp://c:1"]);
        assert_eq!(place(default(), &["--redis-url", "redis://c"], &both), ["redis://c"]);
        // A channel needs one of them.
        let bulk = ["--engine-url", "tcp://c:1", "--channel-backend", "bulk=solid_engine"];
        assert_eq!(place(default(), &bulk, &both), ["redis://a", "solid_engine tcp://c:1"]);
        let critical = ["--engine-url", "tcp://c:1", "--channel-backend", "critical=redis"];
        assert_eq!(place(default(), &critical, &both), ["tcp://c:1", "redis redis://a"]);
        // The program has chosen its own ones.
        let own = default().backend("redis", "redis://own").channel_backend("critical", "redis");
        assert_eq!(place(own, &["--url", "tcp://c:1"], &both), ["tcp://c:1", "redis redis://own"]);
        assert_eq!(place(Config::new("redis://own"), &[], &both), ["redis://own"]);
    }

    #[test]
    fn addresses_that_contradict_each_other_are_refused() {
        for args in [
            &["--url", "redis://a", "--redis-url", "redis://b"][..],
            &["--url", "redis://a", "--backend", "rabbit"],
            &["--url", "redis://a", "--backend", "solid_engine"],
            &["--url", "redis://a", "--channel-backend", "bulk"],
            &["--url", "redis://a", "--channel-backend", "bulk=elsewhere"],
            &["--url", "redis://a", "--shutdown-timeout", "-1"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn the_command_line_has_the_last_word() {
        let own = Config::new("redis://a").concurrency(9).backend("bulk", "tcp://b:1").channel_backend("big", "bulk");
        let config = apply_args(own.clone(), ["--concurrency".to_string(), "2".into()]).unwrap();
        assert_eq!((config.url.as_str(), config.concurrency, config.backends.len()), ("redis://a", 2, 1));
        assert_eq!(apply_args(own, ["--url".to_string(), "redis://c".into()]).unwrap().url, "redis://c");
    }
}
