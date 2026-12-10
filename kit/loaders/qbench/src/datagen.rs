//! Deterministic synthetic log generator (`qbench gen`).
//!
//! Every batch is generated from its own ChaCha8 stream (`seed`, stream = batch index), so a
//! pool is a pure function of `(seed, rows, batch_rows)` regardless of how many threads build
//! it. Shape (SPEC.md "Dataset"):
//! - `service`: 50 names, Zipf s=1.1 by rank; a trace keeps its service with p=0.5 per span.
//! - `host`: 500 `host-NNN`; each service runs on its own host subset (10 + ~share*150 hosts),
//!   so host activity follows service popularity.
//! - `level` DEBUG 20 / INFO 65 / WARN 10 / ERROR 4 / FATAL 1 %; `status` weighted, 200 ≈ 80 %.
//! - `duration_ms` lognormal, median 25 ms, sigma 1.0, rounded to µs.
//! - `path`: 200 route templates (40 resources × 5 shapes), Zipf s=0.9.
//! - `trace_id` 32 hex; traces span 1–10 consecutive rows. `span_id` 16 hex.
//!   Uniqueness is by construction, not by luck: trace_id[8..24] is a bijective mix of
//!   (batch, trace-in-batch) and span_id[8..16] a bijective mix of the global row index, so the
//!   loader can overwrite chars [0..8] with the replay pass number and stay unique.
//! - `message`: 100 templates with injected values, clamped to 60–200 chars.
//! - `attrs`: JSON object string with 3–6 keys drawn from 16.

use std::fmt::Write as _;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, Float64Builder, RecordBatch, StringBuilder, TimestampNanosecondBuilder, UInt16Builder};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::schema::logs_schema;

pub const N_SERVICES: usize = 50;
pub const N_HOSTS: usize = 500;
pub const SERVICE_ZIPF_S: f64 = 1.1;
/// Pool-internal timestamps (rewritten at send time): 2023-11-14T22:13:20Z + 100 µs/row.
const BASE_TS_NS: i64 = 1_700_000_000_000_000_000;
const ROW_STEP_NS: i64 = 100_000;

const SERVICES: [&str; N_SERVICES] = [
    "api-gateway",
    "auth",
    "checkout",
    "cart",
    "catalog",
    "search",
    "payments",
    "orders",
    "inventory",
    "shipping",
    "notifications",
    "users",
    "recommendations",
    "pricing",
    "reviews",
    "media",
    "billing",
    "fraud-detection",
    "ledger",
    "ads",
    "analytics-ingest",
    "session",
    "profile",
    "feature-flags",
    "geo",
    "tax",
    "currency",
    "returns",
    "loyalty",
    "coupons",
    "email-sender",
    "sms-sender",
    "webhooks",
    "scheduler",
    "export",
    "import",
    "reporting",
    "audit",
    "config",
    "rate-limiter",
    "cdn-edge",
    "image-resize",
    "pdf-render",
    "chat",
    "support",
    "kyc",
    "warehouse",
    "forecasting",
    "graphql",
    "admin-portal",
];

const RESOURCES: [&str; 40] = [
    "users",
    "orders",
    "carts",
    "products",
    "payments",
    "invoices",
    "shipments",
    "refunds",
    "sessions",
    "tokens",
    "accounts",
    "addresses",
    "reviews",
    "coupons",
    "subscriptions",
    "plans",
    "teams",
    "projects",
    "files",
    "images",
    "reports",
    "exports",
    "webhooks",
    "events",
    "notifications",
    "messages",
    "tickets",
    "warehouses",
    "stock",
    "prices",
    "taxes",
    "currencies",
    "merchants",
    "customers",
    "devices",
    "feeds",
    "tags",
    "categories",
    "audit-logs",
    "settings",
];

const LEVELS: [(&str, u32); 5] = [("DEBUG", 20), ("INFO", 65), ("WARN", 10), ("ERROR", 4), ("FATAL", 1)];

/// Status code weights in tenths of a percent (sum = 1000).
const STATUSES: [(u16, u32); 13] = [
    (200, 800),
    (201, 40),
    (204, 20),
    (301, 5),
    (302, 10),
    (304, 20),
    (400, 30),
    (401, 15),
    (403, 10),
    (404, 30),
    (500, 10),
    (502, 5),
    (503, 5),
];

const REGIONS: [&str; 6] = [
    "us-east-1",
    "us-west-2",
    "eu-west-1",
    "eu-central-1",
    "ap-southeast-1",
    "ap-northeast-1",
];
const METHODS: [&str; 5] = ["GET", "POST", "PUT", "DELETE", "PATCH"];
const CLIENTS: [&str; 5] = ["web", "ios", "android", "cli", "partner-api"];
const ERRORS: [&str; 12] = [
    "connection reset by peer",
    "context deadline exceeded",
    "i/o timeout",
    "no healthy upstream",
    "too many open files",
    "deadlock detected",
    "unique constraint violation",
    "invalid token signature",
    "upstream returned 503",
    "broken pipe",
    "certificate has expired",
    "record not found",
];
const TABLES: [&str; 8] = [
    "orders",
    "users",
    "payments",
    "inventory",
    "sessions",
    "events",
    "ledger_entries",
    "carts",
];
const QUEUES: [&str; 6] = [
    "order-events",
    "email-outbox",
    "billing-jobs",
    "index-updates",
    "audit-stream",
    "webhooks",
];

/// ~100 message templates (level-agnostic pick; the level column is drawn independently).
const TEMPLATES: [&str; 100] = [
    "GET {path} completed with status {status} in {ms}ms for user {user} from {ip}",
    "POST {path} completed with status {status} in {ms}ms, request body {bytes} bytes",
    "request {uuid} handled by {host} in {ms}ms (upstream {svc}, attempt {n})",
    "user {user} logged in successfully from {ip} using client {client}",
    "user {user} failed login attempt {n} from {ip}: invalid credentials",
    "session {uuid} expired for user {user} after {n} minutes of inactivity",
    "token refresh for user {user} succeeded, new expiry in {n} seconds",
    "order {id} created for customer {user} with {n} items totalling {price} USD",
    "order {id} transitioned from PENDING to CONFIRMED after payment {uuid}",
    "order {id} cancelled by customer {user}, refund of {price} USD initiated",
    "payment {uuid} authorized for {price} USD via card ending {n4} for order {id}",
    "payment {uuid} declined by issuer: insufficient funds (order {id}, user {user})",
    "refund {uuid} processed for order {id}: {price} USD returned to original method",
    "cache miss for key {key}, loaded from {table} in {ms}ms",
    "cache hit ratio for namespace {key} is {pct}% over the last {n} seconds",
    "evicted {n} entries from local cache, current size {bytes} bytes",
    "slow query on table {table} took {ms}ms, rows examined {n}, rows returned {n2}",
    "database connection pool exhausted: {n} active, {n2} idle, waited {ms}ms",
    "transaction {uuid} committed on {table} with {n} rows affected in {ms}ms",
    "transaction {uuid} rolled back on {table}: {err}",
    "retrying call to {svc} after error: {err} (attempt {n} of 5, backoff {ms}ms)",
    "circuit breaker for {svc} opened after {n} consecutive failures",
    "circuit breaker for {svc} half-open, probing with {n} requests",
    "upstream {svc} responded with status {status} in {ms}ms for {path}",
    "rate limit exceeded for client {client} key {key}: {n} requests in window",
    "published {n} messages to queue {queue} in {ms}ms (batch {id})",
    "consumed message {uuid} from queue {queue}, lag {n} messages",
    "message {uuid} moved to dead-letter queue {queue} after {n} delivery attempts",
    "scheduled job {key} started on {host}, next run in {n} seconds",
    "scheduled job {key} finished in {ms}ms, processed {n} records",
    "scheduled job {key} failed: {err}; will retry in {n} seconds",
    "health check passed for {svc}: latency {ms}ms, {n} dependencies ok",
    "health check failed for {svc} on {host}: {err}",
    "readiness probe failed on {host}: dependency {svc} unreachable after {ms}ms",
    "configuration reloaded from {key}, {n} keys changed, version {version}",
    "feature flag {key} evaluated to true for user {user} (rollout {pct}%)",
    "deployed version {version} of {svc} to {n} replicas in region {region}",
    "autoscaler set desired replicas for {svc} from {n} to {n2} (cpu {pct}%)",
    "GC pause of {ms}ms on {host}, heap after collection {bytes} bytes",
    "memory usage on {host} at {pct}% of limit, {bytes} bytes resident",
    "disk usage on {host} reached {pct}% on volume /var/lib/{svc}",
    "file {uuid}.json uploaded by user {user}: {bytes} bytes in {ms}ms",
    "image {id} resized to {n}x{n2} in {ms}ms using {client} profile",
    "export {id} for user {user} completed: {n} rows written, {bytes} bytes",
    "import {id} rejected {n} of {n2} rows: schema validation failed on column {key}",
    "webhook delivery to merchant {id} returned {status} after {ms}ms (attempt {n})",
    "email {uuid} sent to user {user} using template {key} via provider in {ms}ms",
    "sms delivery to user {user} failed: carrier error code {n}, will retry",
    "push notification {uuid} delivered to {n} devices for user {user}",
    "search query for user {user} returned {n} hits in {ms}ms (index {key})",
    "search index {key} refreshed: {n} documents added, {n2} deleted in {ms}ms",
    "recommendations computed for user {user}: {n} candidates, model {version}",
    "price for product {id} updated from {price} to {price2} USD by rule {key}",
    "inventory for sku {id} decremented by {n}, remaining {n2} in warehouse {key}",
    "inventory reservation {uuid} expired for sku {id} after {n} seconds",
    "shipment {id} label created with carrier {key}, weight {n} grams",
    "shipment {id} status changed to IN_TRANSIT at hub {region}",
    "tax calculated for order {id}: {price} USD in jurisdiction {region}",
    "currency rates refreshed from provider: {n} pairs, max drift {pct}%",
    "fraud score {pct} for payment {uuid} (user {user}, ip {ip}) exceeds threshold",
    "kyc verification {uuid} for user {user} moved to MANUAL_REVIEW",
    "audit: user {user} changed setting {key} on account {id} from {ip}",
    "audit: admin {user} granted role {key} to user {user2}",
    "permission denied for user {user} on resource {path} (missing scope {key})",
    "invalid request to {path}: field {key} must be a positive integer, got {n}",
    "request payload too large for {path}: {bytes} bytes exceeds limit",
    "unhandled exception in handler {path}: {err}",
    "panic recovered in worker {n} on {host}: {err}",
    "TLS handshake with {ip} failed: {err}",
    "DNS lookup for {svc}.internal took {ms}ms, resolved {n} addresses",
    "connection to {svc} established in {ms}ms over pool slot {n}",
    "connection to {svc} closed by remote after {n} requests: {err}",
    "grpc call {svc}/{key} finished with code OK in {ms}ms",
    "grpc call {svc}/{key} failed with code UNAVAILABLE: {err}",
    "kafka producer flushed {n} records to topic {queue} partition {n2}",
    "kafka consumer group rebalanced: {n} partitions assigned to {host}",
    "batch {id} of {n} events written to {table} in {ms}ms",
    "compaction of segment {uuid} finished: {n} files merged into {n2}",
    "snapshot {uuid} of {table} uploaded: {bytes} bytes in {ms}ms",
    "lock {key} acquired by {host} after waiting {ms}ms",
    "lock {key} lease expired on {host}, releasing after {n} seconds",
    "leader election won by {host} for shard {n} (term {n2})",
    "cart {id} for user {user} updated: {n} items, subtotal {price} USD",
    "coupon {key} applied to order {id}: discount {price} USD",
    "loyalty points credited to user {user}: {n} points for order {id}",
    "subscription {id} renewed for user {user} on plan {key} at {price} USD",
    "subscription {id} payment failed for user {user}: {err}",
    "invoice {id} generated for account {user}: {n} line items, total {price} USD",
    "ledger entry {uuid} posted: debit {price} credit {price2} account {id}",
    "report {key} rendered as pdf in {ms}ms, {n} pages, {bytes} bytes",
    "chat message {uuid} from user {user} delivered to {n} participants",
    "support ticket {id} opened by user {user} with priority P{n1}",
    "geo lookup for ip {ip} resolved to region {region} in {ms}ms",
    "device {uuid} registered for user {user} with client {client}",
    "graphql operation {key} resolved {n} fields in {ms}ms (complexity {n2})",
    "admin portal page {path} rendered for {user} in {ms}ms",
    "warehouse {key} pick list {id} generated with {n} lines",
    "forecast model {version} produced {n} predictions in {ms}ms",
    "cdn edge cache purge for {path} completed across {n} pops in {ms}ms",
    "request {uuid} to {path} timed out after {ms}ms waiting for {svc}",
];

const ATTR_KEYS: [&str; 20] = [
    "user_id", "tenant", "region", "az", "version", "retry", "cache", "method", "client", "bytes", "pod", "k8s_ns",
    "sampled", "db", "queue", "feature", "request_id", "user_agent", "endpoint", "peer",
];

const USER_AGENTS: [&str; 6] = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148",
    "okhttp/4.12.0",
    "Go-http-client/2.0",
    "python-requests/2.31.0",
];

// ── Bijective integer mixers (used to make ids unique by construction) ─────────

/// splitmix64 finalizer: a bijection on u64.
pub fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// lowbias32: a bijection on u32.
pub fn mix32(mut x: u32) -> u32 {
    x ^= x >> 16;
    x = x.wrapping_mul(0x7feb_352d);
    x ^= x >> 15;
    x = x.wrapping_mul(0x846c_a68b);
    x ^= x >> 16;
    x
}

const HEX: &[u8; 16] = b"0123456789abcdef";

fn push_hex(out: &mut String, v: u64, digits: usize) {
    for i in (0..digits).rev() {
        out.push(HEX[((v >> (i * 4)) & 0xf) as usize] as char);
    }
}

// ── Static catalog (derived from the seed) ─────────────────────────────────────

enum Piece {
    Lit(&'static str),
    Var(&'static str),
}

pub struct Catalog {
    service_cdf: Vec<f64>,
    service_hosts: Vec<Vec<u16>>,
    paths: Vec<String>,
    path_cdf: Vec<f64>,
    templates: Vec<Vec<Piece>>,
}

fn zipf_cdf(n: usize, s: f64) -> Vec<f64> {
    let w: Vec<f64> = (1..=n).map(|k| 1.0 / (k as f64).powf(s)).collect();
    let total: f64 = w.iter().sum();
    let mut acc = 0.0;
    w.iter()
        .map(|x| {
            acc += x / total;
            acc
        })
        .collect()
}

fn sample_cdf(cdf: &[f64], u: f64) -> usize {
    cdf.partition_point(|&c| c < u).min(cdf.len() - 1)
}

fn parse_template(t: &'static str) -> Vec<Piece> {
    let mut out = Vec::new();
    let mut rest = t;
    while let Some(open) = rest.find('{') {
        if open > 0 {
            out.push(Piece::Lit(&rest[..open]));
        }
        let close = rest[open..].find('}').expect("unclosed placeholder") + open;
        out.push(Piece::Var(&rest[open + 1..close]));
        rest = &rest[close + 1..];
    }
    if !rest.is_empty() {
        out.push(Piece::Lit(rest));
    }
    out
}

impl Catalog {
    pub fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        rng.set_stream(u64::MAX);
        let service_cdf = zipf_cdf(N_SERVICES, SERVICE_ZIPF_S);
        // Host subsets: host h belongs to service h % 50 (full coverage), plus extra hosts
        // proportional to the service's traffic share.
        let mut service_hosts: Vec<Vec<u16>> = (0..N_SERVICES)
            .map(|s| (s..N_HOSTS).step_by(N_SERVICES).map(|h| h as u16).collect())
            .collect();
        let mut prev = 0.0;
        for (s, hosts) in service_hosts.iter_mut().enumerate() {
            let share = service_cdf[s] - prev;
            prev = service_cdf[s];
            let extra = (share * 150.0).round() as usize;
            for _ in 0..extra {
                let h = rng.random_range(0..N_HOSTS) as u16;
                if !hosts.contains(&h) {
                    hosts.push(h);
                }
            }
        }
        let shapes = [
            "/api/v1/{r}",
            "/api/v1/{r}/:id",
            "/api/v1/{r}/:id/history",
            "/api/v2/{r}/search",
            "/internal/{r}/batch",
        ];
        let mut paths = Vec::with_capacity(200);
        for r in RESOURCES {
            for s in shapes {
                paths.push(s.replace("{r}", r));
            }
        }
        // Shuffle so path popularity is not aligned with resource order.
        for i in (1..paths.len()).rev() {
            let j = rng.random_range(0..=i);
            paths.swap(i, j);
        }
        let path_cdf = zipf_cdf(paths.len(), 0.9);
        let templates = TEMPLATES.iter().map(|t| parse_template(t)).collect();
        Self {
            service_cdf,
            service_hosts,
            paths,
            path_cdf,
            templates,
        }
    }
}

fn weighted<T: Copy>(table: &[(T, u32)], total: u32, r: u32) -> T {
    let mut r = r % total;
    for &(v, w) in table {
        if r < w {
            return v;
        }
        r -= w;
    }
    table[table.len() - 1].0
}

struct RowCtx<'a> {
    svc: &'a str,
    host: &'a str,
    path: &'a str,
    status: u16,
}

fn render_var(out: &mut String, var: &str, ctx: &RowCtx, rng: &mut ChaCha8Rng) {
    match var {
        "path" => out.push_str(ctx.path),
        "status" => {
            let _ = write!(out, "{}", ctx.status);
        }
        "ms" => {
            let _ = write!(out, "{:.1}", rng.random_range(0.2..900.0f64));
        }
        "user" | "user2" => {
            let _ = write!(out, "u-{}", rng.random_range(100_000..999_999u32));
        }
        "ip" => {
            let _ = write!(
                out,
                "10.{}.{}.{}",
                rng.random_range(0..64u8),
                rng.random_range(0..256u16),
                rng.random_range(1..255u8)
            );
        }
        "uuid" => {
            let a: u64 = rng.random();
            let b: u64 = rng.random();
            push_hex(out, a >> 32, 8);
            out.push('-');
            push_hex(out, (a >> 16) & 0xffff, 4);
            out.push('-');
            push_hex(out, a & 0xffff, 4);
            out.push('-');
            push_hex(out, b >> 48, 4);
            out.push('-');
            push_hex(out, b & 0xffff_ffff_ffff, 12);
        }
        "id" => {
            let _ = write!(out, "{}", rng.random_range(10_000_000..99_999_999u32));
        }
        "n" | "n2" => {
            let _ = write!(out, "{}", rng.random_range(1..5000u32));
        }
        "n1" => {
            let _ = write!(out, "{}", rng.random_range(1..5u32));
        }
        "n4" => {
            let _ = write!(out, "{:04}", rng.random_range(0..10_000u32));
        }
        "bytes" => {
            let _ = write!(out, "{}", rng.random_range(128..50_000_000u64));
        }
        "price" | "price2" => {
            let _ = write!(out, "{:.2}", rng.random_range(0.5..2500.0f64));
        }
        "pct" => {
            let _ = write!(out, "{:.1}", rng.random_range(0.0..100.0f64));
        }
        "svc" => out.push_str(SERVICES[rng.random_range(0..N_SERVICES)]),
        "host" => out.push_str(ctx.host),
        "key" => {
            let _ = write!(
                out,
                "{}.{}-{}",
                ctx.svc,
                RESOURCES[rng.random_range(0..RESOURCES.len())],
                rng.random_range(0..100u32)
            );
        }
        "err" => out.push_str(ERRORS[rng.random_range(0..ERRORS.len())]),
        "table" => out.push_str(TABLES[rng.random_range(0..TABLES.len())]),
        "queue" => out.push_str(QUEUES[rng.random_range(0..QUEUES.len())]),
        "client" => out.push_str(CLIENTS[rng.random_range(0..CLIENTS.len())]),
        "region" => out.push_str(REGIONS[rng.random_range(0..REGIONS.len())]),
        "version" => {
            let _ = write!(
                out,
                "{}.{}.{}",
                rng.random_range(1..4u8),
                rng.random_range(0..30u8),
                rng.random_range(0..20u8)
            );
        }
        other => panic!("unknown template var {other}"),
    }
}

fn render_attr(out: &mut String, key: &str, ctx: &RowCtx, rng: &mut ChaCha8Rng) {
    out.push('"');
    out.push_str(key);
    out.push_str("\":");
    match key {
        "user_id" => {
            let _ = write!(out, "\"u-{}\"", rng.random_range(100_000..999_999u32));
        }
        "tenant" => {
            let _ = write!(out, "\"t-{:03}\"", rng.random_range(0..400u32));
        }
        "region" => {
            let _ = write!(out, "\"{}\"", REGIONS[rng.random_range(0..REGIONS.len())]);
        }
        "az" => {
            let _ = write!(
                out,
                "\"{}{}\"",
                REGIONS[rng.random_range(0..REGIONS.len())],
                ['a', 'b', 'c'][rng.random_range(0..3)]
            );
        }
        "version" => {
            let _ = write!(
                out,
                "\"{}.{}.{}\"",
                rng.random_range(1..4u8),
                rng.random_range(0..30u8),
                rng.random_range(0..20u8)
            );
        }
        "retry" => {
            let _ = write!(out, "{}", rng.random_range(0..4u8));
        }
        "cache" => out.push_str(if rng.random_bool(0.7) { "\"hit\"" } else { "\"miss\"" }),
        "method" => {
            let _ = write!(out, "\"{}\"", METHODS[rng.random_range(0..METHODS.len())]);
        }
        "client" => {
            let _ = write!(out, "\"{}\"", CLIENTS[rng.random_range(0..CLIENTS.len())]);
        }
        "bytes" => {
            let _ = write!(out, "{}", rng.random_range(64..2_000_000u32));
        }
        "pod" => {
            out.push('"');
            out.push_str(ctx.svc);
            out.push('-');
            push_hex(out, rng.random_range(0..0xffff_ffffu64), 8);
            out.push('-');
            push_hex(out, rng.random_range(0..0xfffffu64), 5);
            out.push('"');
        }
        "k8s_ns" => out.push_str(if rng.random_bool(0.9) { "\"prod\"" } else { "\"canary\"" }),
        "sampled" => out.push_str(if rng.random_bool(0.1) { "true" } else { "false" }),
        "db" => {
            let _ = write!(out, "\"{}-primary\"", TABLES[rng.random_range(0..TABLES.len())]);
        }
        "queue" => {
            let _ = write!(out, "\"{}\"", QUEUES[rng.random_range(0..QUEUES.len())]);
        }
        "request_id" => {
            out.push('"');
            push_hex(out, rng.random::<u64>(), 16);
            push_hex(out, rng.random::<u64>(), 16);
            out.push('"');
        }
        "user_agent" => {
            let _ = write!(out, "\"{}\"", USER_AGENTS[rng.random_range(0..USER_AGENTS.len())]);
        }
        "endpoint" => {
            let _ = write!(out, "\"{} {}\"", METHODS[rng.random_range(0..METHODS.len())], ctx.path);
        }
        "peer" => {
            let _ = write!(
                out,
                "\"10.{}.{}.{}:{}\"",
                rng.random_range(0..64u8),
                rng.random_range(0..256u16),
                rng.random_range(1..255u8),
                rng.random_range(1024..65535u16)
            );
        }
        "feature" => {
            let _ = write!(
                out,
                "\"ff_{}_{}\"",
                RESOURCES[rng.random_range(0..RESOURCES.len())],
                rng.random_range(1..40u8)
            );
        }
        _ => unreachable!(),
    }
}

/// Generate batch `batch_idx` (rows `[batch_idx*batch_rows, +rows)` of the pool).
pub fn gen_batch(cat: &Catalog, seed: u64, batch_idx: u64, batch_rows: usize, rows: usize) -> RecordBatch {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    rng.set_stream(batch_idx);

    let mut ts = TimestampNanosecondBuilder::with_capacity(rows);
    let mut service = StringBuilder::with_capacity(rows, rows * 12);
    let mut host = StringBuilder::with_capacity(rows, rows * 8);
    let mut level = StringBuilder::with_capacity(rows, rows * 5);
    let mut status = UInt16Builder::with_capacity(rows);
    let mut duration = Float64Builder::with_capacity(rows);
    let mut path = StringBuilder::with_capacity(rows, rows * 24);
    let mut trace = StringBuilder::with_capacity(rows, rows * 32);
    let mut span = StringBuilder::with_capacity(rows, rows * 16);
    let mut message = StringBuilder::with_capacity(rows, rows * 130);
    let mut attrs = StringBuilder::with_capacity(rows, rows * 110);

    let level_total: u32 = LEVELS.iter().map(|l| l.1).sum();
    let status_total: u32 = STATUSES.iter().map(|s| s.1).sum();
    let mu = 25.0f64.ln();
    let sigma = 1.0f64;

    let mut buf = String::with_capacity(256);
    let mut trace_buf = String::with_capacity(32);
    let mut trace_left = 0u32;
    let mut trace_no: u64 = 0;
    let mut trace_svc = 0usize;
    let mut keys: [usize; ATTR_KEYS.len()] = std::array::from_fn(|i| i);
    let host_names: Vec<String> = (0..N_HOSTS).map(|h| format!("host-{h:03}")).collect();

    for i in 0..rows {
        let global_row = batch_idx * batch_rows as u64 + i as u64;
        ts.append_value(BASE_TS_NS + global_row as i64 * ROW_STEP_NS);

        // Trace bookkeeping: 1–10 consecutive rows share a trace_id.
        if trace_left == 0 {
            trace_left = rng.random_range(1..=10);
            trace_buf.clear();
            push_hex(&mut trace_buf, rng.random::<u32>() as u64, 8);
            push_hex(&mut trace_buf, mix64(((batch_idx << 32) | trace_no) ^ 0x5851_f42d_4c95_7f2d), 16);
            push_hex(&mut trace_buf, rng.random::<u32>() as u64, 8);
            trace_no += 1;
            trace_svc = sample_cdf(&cat.service_cdf, rng.random());
        } else if rng.random_bool(0.5) {
            trace_svc = sample_cdf(&cat.service_cdf, rng.random());
        }
        trace_left -= 1;
        trace.append_value(&trace_buf);

        buf.clear();
        push_hex(&mut buf, rng.random::<u32>() as u64, 8);
        push_hex(&mut buf, mix32(global_row as u32 ^ 0x9e37_79b9) as u64, 8);
        span.append_value(&buf);

        let svc = SERVICES[trace_svc];
        let hosts = &cat.service_hosts[trace_svc];
        let h = &host_names[hosts[rng.random_range(0..hosts.len())] as usize];
        let p = &cat.paths[sample_cdf(&cat.path_cdf, rng.random())];
        let st = weighted(&STATUSES, status_total, rng.random());
        service.append_value(svc);
        host.append_value(h);
        level.append_value(weighted(&LEVELS, level_total, rng.random()));
        status.append_value(st);
        path.append_value(p);

        // Lognormal via Box–Muller.
        let u1: f64 = rng.random_range(f64::MIN_POSITIVE..1.0);
        let u2: f64 = rng.random();
        let z = (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos();
        duration.append_value(((mu + sigma * z).exp() * 1000.0).round() / 1000.0);

        let ctx = RowCtx {
            svc,
            host: h,
            path: p,
            status: st,
        };

        buf.clear();
        for piece in &cat.templates[rng.random_range(0..cat.templates.len())] {
            match piece {
                Piece::Lit(s) => buf.push_str(s),
                Piece::Var(v) => render_var(&mut buf, v, &ctx, &mut rng),
            }
        }
        // Structured tail most loggers append (request context).
        if rng.random_bool(0.9) {
            buf.push_str(" request_id=");
            push_hex(&mut buf, rng.random::<u64>(), 16);
            push_hex(&mut buf, rng.random::<u64>(), 16);
        }
        if rng.random_bool(0.4) {
            let _ = write!(buf, " route=\"{} {}\" status={}", METHODS[rng.random_range(0..METHODS.len())], p, st);
        }
        if rng.random_bool(0.8) {
            let _ = write!(buf, " user=u-{} tenant=t-{:03}", rng.random_range(100_000..999_999u32), rng.random_range(0..400u32));
        }
        if buf.len() < 60 {
            buf.push_str(" (svc=");
            buf.push_str(svc);
            buf.push_str(", host=");
            buf.push_str(h);
            buf.push(')');
            while buf.len() < 60 {
                buf.push('.');
            }
        }
        buf.truncate(200);
        message.append_value(&buf);

        // attrs: 3–6 distinct keys (partial Fisher–Yates), in key-table order.
        let k = rng.random_range(3..=6usize);
        for j in 0..k {
            let r = rng.random_range(j..keys.len());
            keys.swap(j, r);
        }
        let mut chosen: [usize; 6] = [0; 6];
        chosen[..k].copy_from_slice(&keys[..k]);
        chosen[..k].sort_unstable();
        buf.clear();
        buf.push('{');
        for (j, &ki) in chosen[..k].iter().enumerate() {
            if j > 0 {
                buf.push(',');
            }
            render_attr(&mut buf, ATTR_KEYS[ki], &ctx, &mut rng);
        }
        buf.push('}');
        attrs.append_value(&buf);
    }

    let cols: Vec<ArrayRef> = vec![
        Arc::new(ts.finish()),
        Arc::new(service.finish()),
        Arc::new(host.finish()),
        Arc::new(level.finish()),
        Arc::new(status.finish()),
        Arc::new(duration.finish()),
        Arc::new(path.finish()),
        Arc::new(trace.finish()),
        Arc::new(span.finish()),
        Arc::new(message.finish()),
        Arc::new(attrs.finish()),
    ];
    RecordBatch::try_new(logs_schema(), cols).expect("schema matches builders")
}

/// "Raw" bytes of a batch: the value bytes of every column (fixed-width bytes + string
/// bytes), excluding Arrow offsets/validity. This is what a row costs as plain data.
pub fn raw_value_bytes(b: &RecordBatch) -> u64 {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::DataType;
    let mut total = 0u64;
    for c in b.columns() {
        total += match c.data_type() {
            DataType::Utf8 => {
                let s = c.as_string::<i32>();
                let o = s.value_offsets();
                (o[s.len()] - o[0]) as u64
            }
            dt => (dt.primitive_width().unwrap_or(0) * c.len()) as u64,
        };
    }
    total
}

/// Arrow in-memory bytes (buffers incl. offsets), as the batch would sit in IPC uncompressed.
pub fn arrow_buffer_bytes(b: &RecordBatch) -> u64 {
    use arrow::array::Array;
    b.columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0) as u64)
        .sum()
}

#[derive(serde::Serialize)]
pub struct GenSummary {
    pub rows: u64,
    pub batches: u64,
    pub batch_rows: usize,
    pub seed: u64,
    pub raw_value_bytes: u64,
    pub raw_bytes_per_row: f64,
    pub arrow_bytes_per_row: f64,
    pub file_bytes: u64,
    pub file_bytes_per_row: f64,
    pub per_column_bytes_per_row: serde_json::Map<String, serde_json::Value>,
    pub elapsed_s: f64,
    pub out: String,
}

pub fn run_gen(rows: u64, seed: u64, batch_rows: usize, out: &str, threads: usize) -> Result<GenSummary> {
    use arrow::ipc::CompressionType;
    use arrow::ipc::writer::{FileWriter, IpcWriteOptions};
    let start = std::time::Instant::now();
    let cat = Catalog::new(seed);
    if let Some(dir) = std::path::Path::new(out).parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir).with_context(|| format!("mkdir {dir:?}"))?;
        }
    }
    let file = std::fs::File::create(out).with_context(|| format!("create {out}"))?;
    let opts = IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD))?;
    let mut w = FileWriter::try_new_with_options(std::io::BufWriter::new(file), &logs_schema(), opts)?;

    let n_batches = rows.div_ceil(batch_rows as u64);
    let threads = threads.max(1);
    let mut raw = 0u64;
    let mut arrow_bytes = 0u64;
    let mut per_col = vec![0u64; crate::schema::COLUMNS.len()];
    let mut next = 0u64;
    while next < n_batches {
        let wave: Vec<u64> = (next..(next + threads as u64).min(n_batches)).collect();
        let batches: Vec<RecordBatch> = std::thread::scope(|s| {
            let hs: Vec<_> = wave
                .iter()
                .map(|&bi| {
                    let cat = &cat;
                    let n = (rows - bi * batch_rows as u64).min(batch_rows as u64) as usize;
                    s.spawn(move || gen_batch(cat, seed, bi, batch_rows, n))
                })
                .collect();
            hs.into_iter().map(|h| h.join().expect("gen thread panicked")).collect()
        });
        for b in &batches {
            raw += raw_value_bytes(b);
            arrow_bytes += arrow_buffer_bytes(b);
            for (i, c) in b.columns().iter().enumerate() {
                let one = RecordBatch::try_from_iter([("c", c.clone())])?;
                per_col[i] += raw_value_bytes(&one);
            }
            w.write(b)?;
        }
        next += wave.len() as u64;
    }
    w.finish()?;
    drop(w);
    let file_bytes = std::fs::metadata(out)?.len();
    let r = rows.max(1) as f64;
    let mut per_column_bytes_per_row = serde_json::Map::new();
    for (i, name) in crate::schema::COLUMNS.iter().enumerate() {
        per_column_bytes_per_row.insert(
            name.to_string(),
            serde_json::json!((per_col[i] as f64 / r * 10.0).round() / 10.0),
        );
    }
    Ok(GenSummary {
        rows,
        batches: n_batches,
        batch_rows,
        seed,
        raw_value_bytes: raw,
        raw_bytes_per_row: raw as f64 / r,
        arrow_bytes_per_row: arrow_bytes as f64 / r,
        file_bytes,
        file_bytes_per_row: file_bytes as f64 / r,
        per_column_bytes_per_row,
        elapsed_s: start.elapsed().as_secs_f64(),
        out: out.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, AsArray};
    use std::collections::{HashMap, HashSet};

    fn strings(b: &RecordBatch, col: &str) -> Vec<String> {
        let a = b.column_by_name(col).unwrap().as_string::<i32>();
        (0..a.len()).map(|i| a.value(i).to_string()).collect()
    }

    #[test]
    fn deterministic_per_seed_and_batch() {
        let cat = Catalog::new(42);
        let a = gen_batch(&cat, 42, 3, 1000, 1000);
        let b = gen_batch(&Catalog::new(42), 42, 3, 1000, 1000);
        assert_eq!(a, b);
        let c = gen_batch(&Catalog::new(43), 43, 3, 1000, 1000);
        assert_ne!(strings(&a, "message"), strings(&c, "message"));
        let d = gen_batch(&cat, 42, 4, 1000, 1000);
        assert_ne!(strings(&a, "trace_id"), strings(&d, "trace_id"));
    }

    #[test]
    fn sizes_and_formats() {
        let cat = Catalog::new(7);
        let b = gen_batch(&cat, 7, 0, 20_000, 20_000);
        let per_row = raw_value_bytes(&b) as f64 / 20_000.0;
        assert!((350.0..=450.0).contains(&per_row), "raw bytes/row {per_row}");
        for m in strings(&b, "message") {
            assert!((60..=200).contains(&m.len()), "message len {}: {m}", m.len());
        }
        for t in strings(&b, "trace_id") {
            assert_eq!(t.len(), 32);
            assert!(t.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        }
        for s in strings(&b, "span_id") {
            assert_eq!(s.len(), 16);
            assert!(s.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        }
        for a in strings(&b, "attrs") {
            let v: serde_json::Value = serde_json::from_str(&a).expect("attrs is JSON");
            let n = v.as_object().unwrap().len();
            assert!((3..=6).contains(&n), "attrs keys {n}: {a}");
        }
        assert_eq!(b.column(0).null_count(), 0);
    }

    #[test]
    fn distributions_roughly_match_spec() {
        let cat = Catalog::new(1);
        let b = gen_batch(&cat, 1, 0, 100_000, 100_000);
        let n = b.num_rows() as f64;
        let count = |col: &str| {
            let mut m: HashMap<String, usize> = HashMap::new();
            for v in strings(&b, col) {
                *m.entry(v).or_default() += 1;
            }
            m
        };
        let levels = count("level");
        let share = |k: &str| *levels.get(k).unwrap_or(&0) as f64 / n;
        assert!((share("INFO") - 0.65).abs() < 0.02);
        assert!((share("DEBUG") - 0.20).abs() < 0.02);
        assert!((share("ERROR") - 0.04).abs() < 0.01);
        assert!((share("FATAL") - 0.01).abs() < 0.005);

        let svcs = count("service");
        assert_eq!(svcs.len(), N_SERVICES);
        let mut by = svcs.values().copied().collect::<Vec<_>>();
        by.sort_unstable_by(|a, b| b.cmp(a));
        // Zipf s=1.1 over 50: rank 1 ≈ 28 %, rank 10 ≈ 2 %.
        let top = by[0] as f64 / n;
        assert!((0.22..0.34).contains(&top), "top service share {top}");
        assert!(by[0] > 5 * by[9]);

        let hosts = count("host");
        assert!(hosts.len() > 450, "hosts seen {}", hosts.len());
        assert!(count("path").len() <= 200 && count("path").len() > 150);

        let st = b
            .column_by_name("status")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt16Type>();
        let ok = st.values().iter().filter(|&&s| s == 200).count() as f64 / n;
        assert!((ok - 0.80).abs() < 0.02, "200 share {ok}");

        let d = b
            .column_by_name("duration_ms")
            .unwrap()
            .as_primitive::<arrow::datatypes::Float64Type>();
        let mut v = d.values().to_vec();
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = v[v.len() / 2];
        assert!((20.0..31.0).contains(&median), "median duration {median}");

        // Traces: 1–10 consecutive rows, unique ids across traces.
        let traces = strings(&b, "trace_id");
        let mut runs = Vec::new();
        let mut run = 1;
        for w in traces.windows(2) {
            if w[0] == w[1] {
                run += 1;
            } else {
                runs.push(run);
                run = 1;
            }
        }
        assert!(runs.iter().all(|&r| (1..=10).contains(&r)));
        let distinct: HashSet<&String> = traces.iter().collect();
        assert_eq!(distinct.len(), runs.len() + 1, "trace ids reused across traces");
        let spans: HashSet<String> = strings(&b, "span_id").into_iter().collect();
        assert_eq!(spans.len(), b.num_rows());
    }

    #[test]
    fn mixers_are_bijective_on_samples() {
        let s: HashSet<u32> = (0..200_000u32).map(mix32).collect();
        assert_eq!(s.len(), 200_000);
        let s: HashSet<u64> = (0..200_000u64).map(|x| mix64(x << 32 | 7)).collect();
        assert_eq!(s.len(), 200_000);
    }
}
