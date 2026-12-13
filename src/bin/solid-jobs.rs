// Tasks are compiled into the binary, so the stock binary has none registered.
// Write your own `main` calling `solid_jobs::cli::run(registry)` (see examples/worker.rs).
fn main() -> std::process::ExitCode {
    solid_jobs::cli::run(solid_jobs::Registry::new())
}
