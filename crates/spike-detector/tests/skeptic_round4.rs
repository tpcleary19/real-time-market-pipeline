//! Skeptic (Agent 5) round 4 probes, run against HEAD b512ed6. A FAILING test is a finding
//! (see docs/spike-detector-skeptic.md, "Round 4").
//!
//! Pure tests run by default:   cargo test -p spike-detector --test skeptic_round4
//! Broker tests are #[ignore]d: SKEPTIC_BROKERS=localhost:29092 cargo test -p spike-detector \
//!                                --test skeptic_round4 -- --ignored --test-threads=1
use chrono::{DateTime, Duration as Cd, Utc};
use market_events::Trade;
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
    message::Message,
    producer::{FutureProducer, FutureRecord},
};
use spike_detector::SpikeEvent;
use spike_detector::detector::{Config, Detector};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn t0() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2024-01-02T15:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn trade(sym: &str, id: i64, price: f64, secs: i64) -> Trade {
    Trade {
        trade_id: id,
        symbol: sym.into(),
        price,
        size: 1,
        timestamp: t0() + Cd::seconds(secs),
        exchange: None,
        tape: None,
    }
}

fn cfg(window: u64, cooldown: u64) -> Config {
    Config {
        window_seconds: window,
        threshold_percent: 5.0,
        cooldown_seconds: cooldown,
        max_symbols: 10_000,
    }
}

// ---------------------------------------------------------------- pure core

/// Two valid (positive, finite) prices whose ratio is ~1e306 give a finite `pct` (~1e308),
/// but `(pct * 1e4).round() / 1e4` overflows to +inf. serde_json writes inf as `null`, so the
/// published event breaks the contract (`percentage_change` must be a number): it cannot be
/// deserialised as `SpikeEvent` (cooldown seeding skips it; typed consumers reject it).
#[test]
fn skeptic_percentage_change_overflow_stays_a_number() {
    let mut d = Detector::new(cfg(600, 600));
    d.observe(&trade("GAP", 1, 1e-298, 0), t0());
    let ev = d.observe(&trade("GAP", 2, 1e8, 1), t0());
    // Either no event, or an event that round-trips through JSON.
    for e in &ev {
        let json = serde_json::to_string(e).unwrap();
        assert!(
            e.percentage_change.is_finite(),
            "percentage_change = {} serialises as {json}",
            e.percentage_change
        );
        assert!(
            serde_json::from_str::<SpikeEvent>(&json).is_ok(),
            "published event does not round-trip: {json}"
        );
    }
}

/// Same root cause as `skeptic_processing_stall_keeps_event_time_state`, different trigger:
/// no stall at all, just the detector host's wall clock jumping forward by more than the window
/// (the docs' own remedy for a drifted WSL2 clock, `sudo hwclock -s`, when the drift exceeds the
/// window). Records come from a producer whose clock is NOT affected, so their Kafka record
/// times stay close together, and event time continues. Every symbol whose last accepted trade
/// predates the jump must survive the next cleanup: a 6 % move against a baseline 5 s earlier
/// (event time) must still be detected, and a 3 s old cooldown must still suppress.
#[test]
fn skeptic_wall_clock_jump_forward_keeps_windows() {
    let mut d = Detector::new(cfg(600, 600));
    let before = t0() + Cd::days(1);
    let rt = |secs: i64| Some(t0() + Cd::seconds(secs));
    d.observe_at(&trade("BASE", 1, 100.0, 0), before, rt(0));
    d.observe_at(&trade("COOL", 1, 100.0, 0), before, rt(0));
    assert_eq!(
        d.observe_at(&trade("COOL", 2, 110.0, 1), before, rt(1))
            .len(),
        1
    );
    let after = before + Cd::seconds(700); // clock corrected forward by ~12 min
    for i in 0..1100 {
        d.observe_at(
            &trade(&format!("F{}", i % 50), i + 1, 50.0, 1),
            after,
            rt(1),
        );
    }
    assert!(
        d.stats().trades_accepted >= 1024,
        "a cleanup ran after the jump"
    );
    let ev = d.observe_at(&trade("BASE", 2, 106.0, 5), after, rt(5));
    assert_eq!(
        ev.len(),
        1,
        "6% move 5 s after baseline lost after a clock jump"
    );
    let mut dup = d.observe_at(&trade("COOL", 3, 100.0, 3), after, rt(3));
    dup.extend(d.observe_at(&trade("COOL", 4, 110.0, 4), after, rt(4)));
    assert!(
        dup.is_empty(),
        "COOL: second UP 3 s after the first, inside the cooldown"
    );
}

// ---------------------------------------------------------------- real service + broker

fn brokers() -> String {
    std::env::var("SKEPTIC_BROKERS").unwrap_or_else(|_| "localhost:29092".into())
}

fn admin() -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .unwrap()
}

struct Env {
    src: String,
    out: String,
    group: String,
}

impl Env {
    async fn new(tag: &str) -> Env {
        let id = format!(
            "r4-{tag}-{}-{}",
            std::process::id(),
            Utc::now().timestamp_micros()
        );
        let e = Env {
            src: format!("skeptic-src-{id}"),
            out: format!("skeptic-out-{id}"),
            group: format!("skeptic-grp-{id}"),
        };
        for t in [&e.src, &e.out] {
            let nt = NewTopic::new(t, 1, TopicReplication::Fixed(1));
            admin()
                .create_topics([&nt], &AdminOptions::new())
                .await
                .unwrap()[0]
                .as_ref()
                .unwrap();
        }
        e
    }
    async fn teardown(&self) {
        let _ = admin()
            .delete_topics(&[&self.src, &self.out], &AdminOptions::new())
            .await;
    }
    fn spawn(&self, extra: &[(&str, &str)]) -> Child {
        let mut c = Command::new(env!("CARGO_BIN_EXE_spike-detector"));
        c.env("KAFKA_BROKERS", brokers())
            .env("SPIKE_SOURCE_TOPIC", &self.src)
            .env("SPIKE_OUTPUT_TOPIC", &self.out)
            .env("SPIKE_CONSUMER_GROUP", &self.group)
            .env("SPIKE_AUTO_OFFSET_RESET", "earliest")
            .env("SPIKE_METRICS_INTERVAL_SECONDS", "3600");
        for (k, v) in extra {
            c.env(k, v);
        }
        c.stdout(Stdio::null())
            .stderr(if std::env::var("SKEPTIC_LOG").is_ok() {
                Stdio::inherit()
            } else {
                Stdio::null()
            })
            .spawn()
            .unwrap()
    }
    fn committed(&self) -> Option<i64> {
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers())
            .set("group.id", &self.group)
            .create()
            .unwrap();
        let mut l = TopicPartitionList::new();
        l.add_partition(&self.src, 0);
        match c
            .committed_offsets(l, Duration::from_secs(10))
            .unwrap()
            .elements()[0]
            .offset()
        {
            Offset::Offset(o) => Some(o),
            _ => None,
        }
    }
}

fn stop(mut c: Child) -> Option<i32> {
    let _ = Command::new("kill")
        .args(["-TERM", &c.id().to_string()])
        .status();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(40) {
        if let Some(s) = c.try_wait().unwrap() {
            return s.code();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = c.kill();
    let _ = c.wait();
    None
}

fn producer() -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("acks", "all")
        .create()
        .unwrap()
}

async fn send_rt(topic: &str, sym: &str, id: i64, price: f64, t: DateTime<Utc>, rec_ms: i64) {
    let payload = format!(
        r#"{{"i":{id},"S":"{sym}","p":{price},"s":100,"t":"{}","x":"V","z":"C"}}"#,
        t.to_rfc3339()
    );
    producer()
        .send(
            FutureRecord::to(topic)
                .key(sym)
                .partition(0)
                .timestamp(rec_ms)
                .payload(payload.as_bytes()),
            Duration::from_secs(10),
        )
        .await
        .map_err(|e| e.0)
        .expect("produce");
}

fn read_out(topic: &str, settle: Duration) -> Vec<SpikeEvent> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set(
            "group.id",
            format!(
                "skeptic-reader-{}",
                Utc::now().timestamp_nanos_opt().unwrap()
            ),
        )
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let mut got = Vec::new();
    let start = Instant::now();
    while start.elapsed() < settle {
        if let Some(Ok(m)) = c.poll(Duration::from_millis(200))
            && let Some(Ok(ev)) = m.payload().map(serde_json::from_slice)
        {
            got.push(ev);
        }
    }
    got
}

fn sleep(s: u64) {
    std::thread::sleep(Duration::from_secs(s));
}

/// Restart mid-trend (the scenario of original finding #4, which cooldown seeding fixed), but
/// the LAST committed record carries a producer-supplied Kafka timestamp 50 min in the future
/// (its trade time `t` is normal, so live processing accepts it). Warm-up and seeding both key
/// off ts(C-1): offsets_for_times(ts - lookback) returns End, so only record C-1 is replayed,
/// and the seed read finds nothing at/after since_ms. That empty read is treated as COMPLETE,
/// so `reset_cooldowns()` runs in "authoritative" mode and no WARNING is logged. The trend
/// then fires again inside the cooldown phase with different event_ids.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn skeptic_future_create_time_on_last_committed_record_keeps_restart_state() {
    let cfg = [
        ("SPIKE_WINDOW_SECONDS", "60"),
        ("SPIKE_COOLDOWN_SECONDS", "60"),
    ];
    let base = Utc::now() - Cd::seconds(1200);
    let poison_ms = (Utc::now() + Cd::minutes(50)).timestamp_millis();
    let trade = |i: i64| (100.0 * 1.01f64.powi(i as i32), base + Cd::seconds(i * 10));
    let rec = |i: i64, ts: DateTime<Utc>| {
        if i == 50 {
            poison_ms
        } else {
            ts.timestamp_millis()
        }
    };

    // Reference: uninterrupted run over the same 100 records (same record timestamps).
    let r = Env::new("ct-ref").await;
    for i in 0..100 {
        let (p, ts) = trade(i);
        send_rt(&r.src, "TRND", i + 1, p, ts, rec(i, ts)).await;
    }
    let c = r.spawn(&cfg);
    sleep(8);
    stop(c);
    let reference: Vec<String> = read_out(&r.out, Duration::from_secs(3))
        .into_iter()
        .map(|e| e.event_id)
        .collect();
    r.teardown().await;

    let e = Env::new("ct").await;
    for i in 0..51 {
        let (p, ts) = trade(i);
        send_rt(&e.src, "TRND", i + 1, p, ts, rec(i, ts)).await;
    }
    let c = e.spawn(&cfg);
    sleep(8);
    assert_eq!(stop(c), Some(0));
    let committed = e.committed();
    for i in 51..100 {
        let (p, ts) = trade(i);
        send_rt(&e.src, "TRND", i + 1, p, ts, rec(i, ts)).await;
    }
    let c = e.spawn(&cfg);
    sleep(10);
    stop(c);
    let got: Vec<String> = read_out(&e.out, Duration::from_secs(3))
        .into_iter()
        .map(|e| e.event_id)
        .collect();
    e.teardown().await;
    assert_eq!(
        committed,
        Some(51),
        "precondition: record C-1 is the poisoned one"
    );
    assert_eq!(got, reference, "event ids differ after restart");
}
