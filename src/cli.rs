use crate::{ChannelOrder, Client, Conductor, Config, Error, Registry, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const USAGE: &str = "usage: solid-jobs [--url URL] [--concurrency N] [--channel NAME[,WEIGHT]]...
                  [--channel-order weighted|priority|shuffle] [--lease-ms MS]
                  [--shutdown-timeout SECONDS] [--auth-token TOKEN]

URL defaults to $SOLID_JOBS_URL (unix:///path.sock, tcp://host:port or memory://).";

/// Builds a `Config` from command-line arguments (without the program name).
pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<Config> {
    let mut args = args.into_iter();
    let mut url = std::env::var("SOLID_JOBS_URL").ok();
    let mut concurrency = None;
    let mut channels: Vec<(String, u32)> = Vec::new();
    let mut order = None;
    let mut lease_ms = None;
    let mut shutdown = None;
    let mut token = std::env::var("SOLID_JOBS_AUTH_TOKEN").ok();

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
            "-h" | "--help" => return Err(Error::Config(USAGE.to_string())),
            other => return Err(Error::Config(format!("unknown option: {other}\n{USAGE}"))),
        }
    }

    let url = url.ok_or_else(|| Error::Config(format!("missing --url or SOLID_JOBS_URL\n{USAGE}")))?;
    let mut config = Config::new(url);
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
        config = config.shutdown_timeout(Duration::from_secs_f64(s));
    }
    if let Some(t) = token {
        config = config.auth_token(t);
    }
    config.validate()?;
    Ok(config)
}

fn number<T: std::str::FromStr>(name: &str, raw: &str) -> Result<T> {
    raw.trim().parse().map_err(|_| Error::Config(format!("{name}: invalid number: {raw}")))
}

/// Entry point for a worker binary: parse the CLI, run until SIGINT/SIGTERM, stop gracefully.
/// A binary must call this with its own registry because tasks are compiled in.
pub fn run(registry: Registry) -> std::process::ExitCode {
    let config = match parse_args(std::env::args().skip(1)) {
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

fn serve(config: Config, registry: Registry) -> Result<bool> {
    let client = Client::connect(config)?;
    let signalled = Arc::new(AtomicBool::new(false));
    let flag = signalled.clone();
    ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst)).map_err(|e| Error::Config(e.to_string()))?;
    let conductor = Conductor::start(client, registry)?;
    while !signalled.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(100));
    }
    eprintln!("solid-jobs: shutting down");
    Ok(conductor.stop())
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
}
