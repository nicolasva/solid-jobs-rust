use serde::{Deserialize, Serialize};
use solid_jobs::{Context, Registry, Task, TaskError, TaskOptions};

#[derive(Serialize, Deserialize)]
struct SendEmail {
    to: String,
}

impl Task for SendEmail {
    const NAME: &'static str = "SendEmail";

    fn options() -> TaskOptions {
        TaskOptions::default().channel("default").max_failures(5)
    }

    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        println!("sending email to {}", self.to);
        Ok(())
    }
}

// solid-engine-server --unix /tmp/solid.sock   (then)
// SOLID_JOBS_URL=unix:///tmp/solid.sock cargo run --example worker
fn main() -> std::process::ExitCode {
    solid_jobs::cli::run(Registry::new().register::<SendEmail>())
}
