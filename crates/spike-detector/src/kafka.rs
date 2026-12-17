//! Kafka I/O: consumer/producer construction, publish-with-retry, parsing, restart warm-up.
//!
//! Delivery model (at-least-once): a source offset is stored only after every spike derived
//! from that record has been acknowledged by the broker (acks=all, idempotent producer).
use crate::config::Settings;
use crate::detector::{Detector, timestamp_in_range};
use crate::event::{Direction, SpikeEvent};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use market_events::Trade;
use rdkafka::{
    Offset, TopicPartitionList,
    config::ClientConfig,
    consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer},
    error::{KafkaError, RDKafkaErrorCode},
    message::Message,
    producer::{FutureProducer, FutureRecord, Producer},
};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use std::time::Instant;
use tokio::sync::watch;

pub fn build_consumer(s: &Settings) -> Result<StreamConsumer, KafkaError> {
    ClientConfig::new()
        .set("group.id", &s.group_id)
        .set("bootstrap.servers", &s.brokers)
        .set("auto.offset.reset", &s.auto_offset_reset)
        // Offsets are stored explicitly, only after downstream publication succeeds.
        .set("enable.auto.commit", "true")
        .set("enable.auto.offset.store", "false")
        .set("auto.commit.interval.ms", "5000")
        .create()
}

pub fn build_producer(s: &Settings) -> Result<FutureProducer, KafkaError> {
    ClientConfig::new()
        .set("bootstrap.servers", &s.brokers)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "30000")
        .create()
}

pub enum Parsed {
    Trade(Trade),
    Malformed,
    /// Timestamp too far in the future; accepting it would poison the symbol's window.
    Future,
}

/// Shorten untrusted text for log lines.
pub fn trunc(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((i, _)) => format!("{}...", &s[..i]),
        None => s.to_string(),
    }
}

pub fn parse_trade(payload: Option<&[u8]>, now: DateTime<Utc>, max_skew_secs: i64) -> Parsed {
    let Some(bytes) = payload else {
        return Parsed::Malformed;
    };
    match serde_json::from_slice::<Trade>(bytes) {
        // Garbage timestamps (year < 2000 or >= 2100) are malformed, never panic-inducing.
        Ok(t) if !timestamp_in_range(t.timestamp) => Parsed::Malformed,
        Ok(t)
            if now
                .checked_add_signed(ChronoDuration::seconds(max_skew_secs))
                .is_some_and(|limit| t.timestamp > limit) =>
        {
            Parsed::Future
        }
        Ok(t) => Parsed::Trade(t),
        Err(_) => Parsed::Malformed,
    }
}

/// Why a publish was abandoned without acknowledgement.
#[derive(Debug)]
pub enum PublishFailure {
    Serialize(serde_json::Error),
    /// Retrying cannot succeed (size, auth, fatal producer state, topic never appears).
    NonRetriable(String),
}

impl std::fmt::Display for PublishFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Serialize(e) => write!(f, "serialization failed: {e}"),
            Self::NonRetriable(m) => write!(f, "non-retriable publish error: {m}"),
        }
    }
}

impl std::error::Error for PublishFailure {}

fn non_retriable(code: RDKafkaErrorCode) -> bool {
    use RDKafkaErrorCode::*;
    matches!(
        code,
        MessageSizeTooLarge
            | InvalidMessageSize
            | TopicAuthorizationFailed
            | ClusterAuthorizationFailed
            | Authentication
            | SaslAuthenticationFailed
            | InvalidTopic
            | Fatal
            | ProducerFenced
            | TransactionCoordinatorFenced
    )
}

/// An unknown topic is retried this many consecutive times (2 s apart) before giving up.
const MAX_UNKNOWN_TOPIC_RETRIES: u32 = 30;

/// Publish one event, retrying transient failures until acknowledged.
/// Returns `Ok(true)` when delivered, `Ok(false)` if shutdown was requested first (the caller
/// must NOT store the source offset in that case) and `Err` for failures that retrying cannot
/// fix (the caller must exit non-zero without storing the offset). `errors` counts failed attempts.
pub async fn publish(
    producer: &FutureProducer,
    topic: &str,
    event: &SpikeEvent,
    shutdown: &mut watch::Receiver<bool>,
    errors: &mut u64,
) -> Result<bool, PublishFailure> {
    let payload = serde_json::to_vec(event).map_err(PublishFailure::Serialize)?;
    let mut unknown_topic = 0u32;
    loop {
        let record = FutureRecord::to(topic)
            .key(event.symbol.as_str())
            .payload(&payload);
        tokio::select! {
            _ = shutdown.changed() => return Ok(false),
            res = producer.send(record, Duration::from_secs(5)) => match res {
                Ok(_) => return Ok(true),
                Err((e, _)) => {
                    *errors += 1;
                    if let Some((code, msg)) = producer.client().fatal_error() {
                        return Err(PublishFailure::NonRetriable(format!("fatal producer error {code}: {msg}")));
                    }
                    let code = e.rdkafka_error_code();
                    if code.is_some_and(non_retriable) {
                        return Err(PublishFailure::NonRetriable(format!("{e} (event_id={})", trunc(&event.event_id, 80))));
                    }
                    if matches!(code, Some(RDKafkaErrorCode::UnknownTopic | RDKafkaErrorCode::UnknownTopicOrPartition)) {
                        unknown_topic += 1;
                        if unknown_topic > MAX_UNKNOWN_TOPIC_RETRIES {
                            return Err(PublishFailure::NonRetriable(format!("topic {topic} still unknown after {MAX_UNKNOWN_TOPIC_RETRIES} retries: {e}")));
                        }
                    } else {
                        unknown_topic = 0;
                    }
                    eprintln!("{} publish failed event_id={} err={e}; retrying in 2s",
                        chrono::Local::now(), trunc(&event.event_id, 80));
                }
            }
        }
        tokio::select! {
            _ = shutdown.changed() => return Ok(false),
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
        if *shutdown.borrow() {
            return Ok(false);
        }
    }
}

/// Outcome of startup: either ready to consume or a shutdown signal arrived first.
pub enum WarmUp {
    /// `since_ms`: Kafka timestamp (ms) from which to read `price-spikes` to seed cooldowns.
    Ready {
        since_ms: i64,
    },
    Shutdown,
}

/// How long to wait for the source topic to have partitions before giving up.
const PARTITION_DISCOVERY_DEADLINE: Duration = Duration::from_secs(60);
/// Warm-up gives up (continuing with partial state) after this long without progress.
const WARM_UP_STALL: Duration = Duration::from_secs(15);

async fn discover_partitions(
    consumer: &StreamConsumer,
    topic: &str,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<Vec<i32>>, String> {
    let started = Instant::now();
    loop {
        match consumer.fetch_metadata(Some(topic), Duration::from_secs(5)) {
            Ok(meta) => {
                let parts: Vec<i32> = meta
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .map(|t| t.partitions().iter().map(|p| p.id()).collect())
                    .unwrap_or_default();
                if !parts.is_empty() {
                    return Ok(Some(parts));
                }
                eprintln!(
                    "{} source topic {topic} has no partitions yet; retrying",
                    chrono::Local::now()
                );
            }
            Err(e) => eprintln!(
                "{} metadata fetch failed: {e}; retrying",
                chrono::Local::now()
            ),
        }
        if started.elapsed() > PARTITION_DISCOVERY_DEADLINE {
            return Err(format!(
                "source topic {topic} has no partitions (or broker unreachable) after {}s",
                PARTITION_DISCOVERY_DEADLINE.as_secs()
            ));
        }
        tokio::select! {
            _ = shutdown.changed() => return Ok(None),
            _ = tokio::time::sleep(Duration::from_secs(3)) => {}
        }
    }
}

/// Assign all partitions of the source topic (single-instance deployment) and rebuild
/// detector state after a restart.
///
/// For each partition with a committed offset `C`, replay records from roughly
/// `ts(C-1) - (window + cooldown) - 60s` up to (not including) `C` into the detector and
/// DISCARD any spikes: every record below `C` was fully handled before the offset was stored,
/// so its spikes were already delivered. Records from `C` on are then processed normally.
/// Partitions without a committed offset resolve to a concrete start (`auto_offset_reset`)
/// with empty state. Partitions not being replayed are paused during warm-up, and at the end
/// EVERY partition is re-seeked to its resume offset, so nothing read during warm-up is lost.
/// Errors if the topic has no partitions after a bounded wait.
pub async fn assign_and_warm_up(
    consumer: &StreamConsumer,
    s: &Settings,
    detector: &mut Detector,
    next_offsets: &mut BTreeMap<i32, i64>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<WarmUp, String> {
    let topic = s.source_topic.as_str();
    let t10 = Duration::from_secs(10);
    let e = |what: &str, err: KafkaError| format!("{what}: {err}");

    let Some(partitions) = discover_partitions(consumer, topic, shutdown).await? else {
        return Ok(WarmUp::Shutdown);
    };
    let mut all = TopicPartitionList::new();
    for p in &partitions {
        all.add_partition(topic, *p);
    }
    let committed = consumer
        .committed_offsets(all, t10)
        .map_err(|x| e("committed offsets", x))?;

    // partition -> offset at which normal processing resumes
    let mut resume: BTreeMap<i32, i64> = BTreeMap::new();
    // partition -> committed offset C (exclusive end of the replay range)
    let mut pending: HashMap<i32, i64> = HashMap::new();
    let mut assign = TopicPartitionList::new();
    // Resolved starts of partitions that had no committed offset; committed below.
    let mut fresh = TopicPartitionList::new();
    // Kafka timestamps (ms) of the last committed record per partition.
    let mut ref_ts: Vec<i64> = Vec::new();
    let lookback_ms = ((s.window_seconds + s.cooldown_seconds + 60) * 1000) as i64;
    for el in committed.elements() {
        let p = el.partition();
        let Offset::Offset(c) = el.offset() else {
            let (low, high) = consumer
                .fetch_watermarks(topic, p, t10)
                .map_err(|x| e("watermarks", x))?;
            let start = if s.auto_offset_reset == "earliest" {
                low
            } else {
                high
            };
            resume.insert(p, start);
            fresh
                .add_partition_offset(topic, p, Offset::Offset(start))
                .map_err(|x| e("assign", x))?;
            assign
                .add_partition_offset(topic, p, Offset::Offset(start))
                .map_err(|x| e("assign", x))?;
            continue;
        };
        resume.insert(p, c);
        let warm_start = if c > 0 {
            warm_start_offset(
                consumer,
                topic,
                p,
                c,
                lookback_ms,
                s.max_future_skew_seconds,
                &mut ref_ts,
            )
            .await
        } else {
            None
        };
        match warm_start {
            Some(w) if w < c => {
                pending.insert(p, c);
                assign.add_partition_offset(topic, p, Offset::Offset(w))
            }
            _ => assign.add_partition_offset(topic, p, Offset::Offset(c)),
        }
        .map_err(|x| e("assign", x))?;
    }
    consumer.assign(&assign).map_err(|x| e("assign", x))?;
    *next_offsets = resume.clone();
    // Commit the resolved start of never-committed partitions so `latest` means "from the
    // first start", not "from every restart" (records produced while down are not skipped).
    if fresh.count() > 0
        && let Err(x) = consumer.commit(&fresh, CommitMode::Sync)
    {
        eprintln!(
            "{} WARNING could not commit initial offsets: {x}",
            chrono::Local::now()
        );
    }
    let since_ms = ref_ts
        .iter()
        .min()
        .copied()
        .unwrap_or_else(|| Utc::now().timestamp_millis())
        - lookback_ms;
    if pending.is_empty() {
        return Ok(WarmUp::Ready { since_ms });
    }
    // Only replayed partitions should deliver records during warm-up.
    let mut idle = TopicPartitionList::new();
    for p in resume.keys().filter(|p| !pending.contains_key(p)) {
        idle.add_partition(topic, *p);
    }
    if idle.count() > 0 {
        consumer.pause(&idle).map_err(|x| e("pause", x))?;
    }
    eprintln!(
        "{} warm-up: replaying {} partition(s) up to {:?}",
        chrono::Local::now(),
        pending.len(),
        pending
    );

    let mut replayed = 0u64;
    let mut last_progress = Instant::now();
    while !pending.is_empty() {
        let received = tokio::select! {
            _ = shutdown.changed() => return Ok(WarmUp::Shutdown),
            r = tokio::time::timeout(WARM_UP_STALL, consumer.recv()) => r,
        };
        let msg = match received {
            Ok(Ok(m)) => {
                last_progress = Instant::now();
                m
            }
            Ok(Err(err)) => {
                eprintln!("{} warm-up recv error: {err}", chrono::Local::now());
                if last_progress.elapsed() > WARM_UP_STALL {
                    eprintln!(
                        "{} WARNING warm-up stalled with partitions pending {pending:?}; continuing with partial state",
                        chrono::Local::now()
                    );
                    break;
                }
                tokio::select! {
                    _ = shutdown.changed() => return Ok(WarmUp::Shutdown),
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
                continue;
            }
            Err(_) => {
                eprintln!(
                    "{} WARNING warm-up timed out with partitions pending {pending:?}; continuing with partial state",
                    chrono::Local::now()
                );
                break;
            }
        };
        let (p, off) = (msg.partition(), msg.offset());
        let Some(&c) = pending.get(&p) else {
            continue; // re-seeked below
        };
        if off < c {
            let reference = Utc::now();
            if let Parsed::Trade(t) =
                parse_trade(msg.payload(), reference, s.max_future_skew_seconds)
            {
                let rec = msg
                    .timestamp()
                    .to_millis()
                    .and_then(DateTime::from_timestamp_millis);
                detector.observe_at(&t, Utc::now(), rec); // events intentionally discarded
            }
            replayed += 1;
        }
        if off + 1 >= c {
            pending.remove(&p);
            let mut one = TopicPartitionList::new();
            one.add_partition(topic, p);
            consumer.pause(&one).map_err(|x| e("pause", x))?;
        }
    }
    // Put EVERY partition back at its resume offset and unpause, whatever was read meanwhile.
    let mut every = TopicPartitionList::new();
    for (&p, &r) in &resume {
        consumer
            .seek(topic, p, Offset::Offset(r), t10)
            .map_err(|x| e("seek", x))?;
        every.add_partition(topic, p);
    }
    consumer.resume(&every).map_err(|x| e("resume", x))?;
    eprintln!(
        "{} warm-up complete: replayed={replayed} symbols={} retained_trades={}",
        chrono::Local::now(),
        detector.symbol_count(),
        detector.retained_trades()
    );
    Ok(WarmUp::Ready { since_ms })
}

/// Offset to start replaying from for partition `p` whose committed offset is `c`.
/// Logs a warning and returns `None` (start at `c` with empty state) on any failure.
async fn warm_start_offset(
    consumer: &StreamConsumer,
    topic: &str,
    p: i32,
    c: i64,
    lookback_ms: i64,
    max_skew_secs: i64,
    ref_ts: &mut Vec<i64>,
) -> Option<i64> {
    let warn = |why: String| {
        eprintln!(
            "{} WARNING warm-up skipped for partition {p} (committed {c}): {why}; starting with empty state",
            chrono::Local::now()
        );
    };
    let mut one = TopicPartitionList::new();
    if let Err(x) = one.add_partition_offset(topic, p, Offset::Offset(c - 1)) {
        warn(x.to_string());
        return None;
    }
    if let Err(x) = consumer.assign(&one) {
        warn(format!("assign: {x}"));
        return None;
    }
    let msg = match tokio::time::timeout(Duration::from_secs(10), consumer.recv()).await {
        Ok(Ok(m)) => m,
        Ok(Err(x)) => {
            warn(format!("cannot read record {}: {x}", c - 1));
            return None;
        }
        Err(_) => {
            warn(format!("timed out reading record {}", c - 1));
            return None;
        }
    };
    let Some(ts) = msg.timestamp().to_millis() else {
        warn("record has no timestamp".into());
        return None;
    };
    let (clamped, future) = clamp_record_ts(ts, Utc::now().timestamp_millis(), max_skew_secs);
    let ts = if future {
        // A bogus future CreateTime: clamping to now would still land on this very record
        // (the only one at or after now - lookback). Its own trade time is the better
        // reference for "when did this record really happen"; fall back to now if unreadable.
        let trade_ms = msg
            .payload()
            .and_then(|b| serde_json::from_slice::<Trade>(b).ok())
            .map(|t| t.timestamp.timestamp_millis())
            .filter(|t| *t <= clamped);
        eprintln!(
            "{} WARNING partition {p}: Kafka timestamp of committed record {} is in the future; using {} for the warm-up lookback",
            chrono::Local::now(),
            c - 1,
            if trade_ms.is_some() {
                "its trade time"
            } else {
                "wall-clock now"
            }
        );
        trade_ms.unwrap_or(clamped)
    } else {
        clamped
    };
    ref_ts.push(ts);
    let mut q = TopicPartitionList::new();
    if let Err(x) = q.add_partition_offset(topic, p, Offset::Offset(ts - lookback_ms)) {
        warn(x.to_string());
        return None;
    }
    let res = match consumer.offsets_for_times(q, Duration::from_secs(10)) {
        Ok(r) => r,
        Err(x) => {
            warn(format!("offsets_for_times: {x}"));
            return None;
        }
    };
    match res.elements().first().map(|el| el.offset()) {
        Some(Offset::Offset(w)) => Some(w.min(c)),
        // No record at/after the target time: nothing earlier to replay beyond the last one.
        Some(Offset::End) => Some(c - 1),
        other => {
            warn(format!("unexpected offsets_for_times result {other:?}"));
            None
        }
    }
}

/// Clamp a Kafka record timestamp (ms) used as a lookback reference to at most `now_ms`.
/// Returns the clamped value and whether the input was more than `max_skew_secs` ahead of now
/// (a bogus CreateTime on the last committed record would otherwise move both the warm-up
/// start and the seed-read start into the future).
pub fn clamp_record_ts(ts_ms: i64, now_ms: i64, max_skew_secs: i64) -> (i64, bool) {
    (
        ts_ms.min(now_ms),
        ts_ms > now_ms.saturating_add(max_skew_secs.saturating_mul(1000)),
    )
}

/// One already-published event; `at` is its `current_timestamp`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedEvent {
    pub symbol: String,
    pub direction: Direction,
    pub at: DateTime<Utc>,
}

/// What to do with the cooldown table after reading published events (see [`plan_seeds`]).
#[derive(Debug, Clone, Default)]
pub struct SeedPlan {
    /// Per pair with at least one valid event: the newest valid `at`.
    pub apply: Vec<(String, Direction, DateTime<Utc>)>,
    /// Pairs with at least one event dropped as bogus (valid ones or not).
    pub dropped_pairs: std::collections::HashSet<(String, Direction)>,
    /// Number of individual events ignored.
    pub ignored: usize,
}

/// Result of reading the tail of the output topic.
pub struct SeedRead {
    /// Every published event read (symbol, direction, `current_timestamp`), unfiltered.
    pub seeds: Vec<SeedEvent>,
    /// True only if everything from `since_ms` to the high watermark was read. A partial read
    /// (tail cap or time budget) must only be MERGED into existing cooldowns, never replace them.
    pub complete: bool,
    /// True if the read reached the high watermark of every partition (only older records
    /// may have been skipped by the tail cap), so for any pair that appears in `seeds` the
    /// value is the newest published event and is exact.
    pub reached_end: bool,
    /// Events skipped because their `schema_version` is not ours.
    pub foreign_schema: u64,
}

const SEED_BUDGET: Duration = Duration::from_secs(10);
/// Only the newest this-many records per partition are read, so any shortfall skips OLD events.
const SEED_TAIL_RECORDS: i64 = 100_000;

/// Read the tail of the output topic (records with Kafka timestamp >= `since_ms`, at most the
/// newest [`SEED_TAIL_RECORDS`] per partition, up to the high watermark at the time of the
/// call) and return every published event's `(symbol, direction, current_timestamp)`; the
/// caller filters them with [`plan_seeds`], which keeps the newest usable one per pair. Never publishes. Bounded by [`SEED_BUDGET`]. `Err` means nothing
/// usable was read (e.g. the topic does not exist) and the caller keeps existing cooldowns.
pub fn read_cooldown_seeds(s: &Settings, since_ms: i64) -> Result<SeedRead, String> {
    let topic = s.output_topic.as_str();
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &s.brokers)
        .set("group.id", format!("{}-cooldown-seed", s.group_id))
        .set("enable.auto.commit", "false")
        .create()
        .map_err(|x| format!("seed consumer: {x}"))?;
    let t5 = Duration::from_secs(5);
    let meta = consumer
        .fetch_metadata(Some(topic), t5)
        .map_err(|x| format!("metadata for {topic}: {x}"))?;
    let parts: Vec<i32> = meta
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .filter(|t| t.error().is_none())
        .map(|t| t.partitions().iter().map(|p| p.id()).collect())
        .unwrap_or_default();
    if parts.is_empty() {
        return Err(format!("output topic {topic} does not exist yet"));
    }
    let mut q = TopicPartitionList::new();
    for p in &parts {
        q.add_partition_offset(topic, *p, Offset::Offset(since_ms.max(0)))
            .map_err(|x| x.to_string())?;
    }
    let starts = consumer
        .offsets_for_times(q, t5)
        .map_err(|x| format!("offsets_for_times: {x}"))?;
    // A start later than wall time can only mean a bogus reference: finding nothing there
    // proves nothing, so the read must not be treated as authoritative.
    let future_start = since_ms > Utc::now().timestamp_millis();
    if future_start {
        eprintln!(
            "{} WARNING cooldown seed read starts in the future (since_ms={since_ms}); treating it as incomplete",
            chrono::Local::now()
        );
    }
    let mut complete = !future_start;
    let mut reached_end = !future_start;
    let mut assign = TopicPartitionList::new();
    // partition -> exclusive end offset to read up to
    let mut ends: HashMap<i32, i64> = HashMap::new();
    for el in starts.elements() {
        let p = el.partition();
        let (low, high) = consumer
            .fetch_watermarks(topic, p, t5)
            .map_err(|x| format!("watermarks: {x}"))?;
        let from_time = match el.offset() {
            Offset::Offset(o) => o.max(low),
            _ => continue, // nothing at or after `since_ms`
        };
        let start = from_time.max(high - SEED_TAIL_RECORDS);
        if start > from_time {
            complete = false;
            eprintln!(
                "{} WARNING cooldown seeding reads only the newest {SEED_TAIL_RECORDS} records of partition {p} ({} older skipped)",
                chrono::Local::now(),
                start - from_time
            );
        }
        if start < high {
            assign
                .add_partition_offset(topic, p, Offset::Offset(start))
                .map_err(|x| x.to_string())?;
            ends.insert(p, high);
        }
    }
    let mut events: Vec<SeedEvent> = Vec::new();
    let mut foreign_schema = 0u64;
    if !ends.is_empty() {
        consumer
            .assign(&assign)
            .map_err(|x| format!("assign: {x}"))?;
        let started = Instant::now();
        while !ends.is_empty() {
            if started.elapsed() > SEED_BUDGET {
                complete = false;
                reached_end = false;
                eprintln!(
                    "{} WARNING cooldown seeding hit its {}s budget with {} partition(s) unread; merging what was read",
                    chrono::Local::now(),
                    SEED_BUDGET.as_secs(),
                    ends.len()
                );
                break;
            }
            match consumer.poll(Duration::from_millis(200)) {
                Some(Ok(m)) => {
                    if let Some(Ok(ev)) = m.payload().map(serde_json::from_slice::<SpikeEvent>) {
                        if ev.schema_version != crate::event::SCHEMA_VERSION {
                            foreign_schema += 1;
                        } else {
                            // Every event is kept: the future-skew filter must judge them one
                            // at a time, because the newest of a pair may be unusable while
                            // an older one is valid.
                            events.push(SeedEvent {
                                symbol: ev.symbol,
                                direction: ev.direction,
                                at: ev.current_timestamp,
                            });
                        }
                    }
                    if ends
                        .get(&m.partition())
                        .is_some_and(|&h| m.offset() + 1 >= h)
                    {
                        ends.remove(&m.partition());
                    }
                }
                Some(Err(x)) => {
                    eprintln!("{} cooldown seeding read error: {x}", chrono::Local::now())
                }
                None => {}
            }
        }
    }
    Ok(SeedRead {
        seeds: events,
        complete,
        reached_end,
        foreign_schema,
    })
}

/// Judge published events one at a time. An event is valid iff its `at` is not later than
/// `reference + max_skew_secs`; later ones would suppress real spikes for that pair and are
/// ignored. Filtering is per event, never per pair: the newest event of a pair may be bogus
/// while an older one is valid (for example after a crash during fast catch-up).
pub fn plan_seeds(events: &[SeedEvent], reference: DateTime<Utc>, max_skew_secs: i64) -> SeedPlan {
    let limit = reference.checked_add_signed(ChronoDuration::seconds(max_skew_secs));
    let mut newest: HashMap<(String, Direction), DateTime<Utc>> = HashMap::new();
    let mut plan = SeedPlan::default();
    for e in events {
        if limit.is_none_or(|l| e.at <= l) {
            let slot = newest
                .entry((e.symbol.clone(), e.direction))
                .or_insert(e.at);
            if e.at > *slot {
                *slot = e.at;
            }
        } else {
            plan.ignored += 1;
            plan.dropped_pairs.insert((e.symbol.clone(), e.direction));
        }
    }
    plan.apply = newest.into_iter().map(|((s, d), t)| (s, d, t)).collect();
    plan
}

#[cfg(test)]
mod tests {
    use super::clamp_record_ts;

    #[test]
    fn future_record_timestamp_is_clamped_to_now() {
        assert_eq!(clamp_record_ts(1_000, 5_000, 300), (1_000, false));
        // Slightly ahead (within skew): clamped, not flagged.
        assert_eq!(clamp_record_ts(5_200, 5_000, 300), (5_000, false));
        // 50 minutes ahead: clamped and flagged.
        assert_eq!(
            clamp_record_ts(5_000 + 3_000_000, 5_000, 300),
            (5_000, true)
        );
    }
}
