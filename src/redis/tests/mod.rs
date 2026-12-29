//! The jobs in Redis, with a real Redis and the real Ruby process. Each test starts its own `redis-server`; the Ruby of
//! `$SOLID_JOBS_RUBY` (or `ruby`) needs the gem `solid-redis`. A program that is missing is a failure: nothing is skipped.

mod support;

mod catalog;
mod claim;
mod command_line;
mod crash_limit;
mod gateway;
mod lost_replies;
mod recovery;
mod routes;
mod scheduler;
mod server;
