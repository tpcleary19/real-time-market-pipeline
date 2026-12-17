# R1/R2 fix: API contract (lead-defined, binding for Implementation and Testing)

Findings: see `docs/spike-detector-skeptic.md` (R1: processing-time eviction after a stall; R2: seed filtering after a crash during catch-up).
Existing public API (`Detector::new`, `Detector::observe`, `seed_cooldown`, `override_cooldown`, `reset_cooldowns`, `filter_seeds`) keeps working; the items below are ADDITIVE unless stated.

## R1: idle eviction uses processing time AND Kafka record time

```rust
impl Detector {
    /// `observe(t, d)` is now exactly `observe_at(t, d, None)`.
    pub fn observe_at(
        &mut self,
        trade: &Trade,
        detected_at: DateTime<Utc>,          // processing time (wall clock), injected
        record_time: Option<DateTime<Utc>>,  // Kafka record timestamp of this trade's record, if known
    ) -> Vec<SpikeEvent>;
}
```

Semantics:
- Per symbol, remember `last_accepted_proc` (detected_at of the last ACCEPTED trade) and `last_accepted_record` (record_time of that trade, if any). Late/duplicate/invalid trades refresh neither.
- The detector tracks `latest_record_time` = max record_time seen across all calls.
- A symbol is IDLE (eligible for eviction in the periodic/at-capacity cleanup) iff
  `detected_at_now - last_accepted_proc > window` AND
  (`latest_record_time - last_accepted_record > window`, evaluated only when BOTH values exist; if either is missing, this second condition counts as satisfied, i.e. processing-time-only behaviour as today).
- Cleanup still runs every 1024 observed trades or when at `max_symbols` (unchanged, private).
- Cooldown entries are pruned with the same idle rule for their symbol (a symbol still retained keeps its cooldown entries).
- Poisoned-symbol recovery must still work: a symbol with a far-future event time but normal record times becomes idle after a window of real processing time AND record time with no accepted trade.
- Stall scenario that must work: processing time jumps by more than the window (consumer stall), the backlog's record times are close together (so `latest_record_time - last_accepted_record <= window`), event time continues from before the stall: no eviction, baselines and cooldowns survive.

## R2: per-event seed filtering and per-pair reset

New pure items (in `kafka.rs`, public, no I/O):

```rust
pub struct SeedEvent { pub symbol: String, pub direction: Direction, pub at: DateTime<Utc> } // `at` = event.current_timestamp

pub struct SeedPlan {
    /// For each pair with at least one VALID seed event: the max `at` among its valid events.
    pub apply: Vec<(String, Direction, DateTime<Utc>)>,
    /// Pairs that had at least one event dropped as bogus (later than reference + skew), whether or not they also had valid ones.
    pub dropped_pairs: std::collections::HashSet<(String, Direction)>,
    /// Number of individual events ignored.
    pub ignored: usize,
}

/// An event is valid iff `at <= reference + skew_secs`. Filtering is PER EVENT, never per pair.
pub fn plan_seeds(events: &[SeedEvent], reference: DateTime<Utc>, skew_secs: i64) -> SeedPlan;

impl Detector {
    /// Applies the plan to the cooldown table:
    ///  - every pair in `plan.apply` is set (override) to its `at`;
    ///  - if `complete` (the topic tail was read to the high watermark): every OTHER pair that is neither in `plan.apply` nor in `plan.dropped_pairs` is removed (replay artifacts of events that were never published);
    ///  - if not `complete`: no removal at all; `apply` pairs get max(existing, at)... see below;
    ///  - a pair in `dropped_pairs` but not in `apply` keeps its replay-derived value in both modes;
    ///  - a pair in BOTH `apply` and `dropped_pairs` (valid older seed, newer one beyond reference + skew) is treated like any apply pair: on a complete read it is set EXACTLY to `at`. RULING CHANGE (review R1/R2): the newer event lies after the committed record, so at that offset the real cooldown state is the newest VALID `at`; the replay will regenerate the later event with the same event_id. A replay-derived value later than `at` is a cold-start artifact and must not survive.
    pub fn apply_seed_plan(&mut self, plan: &SeedPlan, complete: bool);
}
```

Partial-read rule (`complete == false`): for `apply` pairs use max(existing replay-derived, seed `at`) as today, EXCEPT where the read reached the high watermark (`reached_end`): then every apply pair, including mixed pairs, is overridden exactly to `at`; dropped-only pairs keep the replay value. Complete-read rule: for `apply` pairs use exactly `at`.

## Record-time sanity (review R1/R2, finding 2)
`record_time` values later than `detected_at + max_future_skew` (config, default 300 s) must be ignored for `latest_record_time` (they must not advance it), so one bogus future CreateTime cannot disable the R1 protection for the process lifetime. Count/log ignored record times (rate-limited).

## Known limitation (review finding 3)
`latest_record_time` is a global max across partitions; after a stall longer than the window a partition that drains late can see its symbols evicted early. Document; per-partition record time is a possible follow-up.

`filter_seeds` may be kept as a thin wrapper or removed; `main.rs` must use `plan_seeds` + `apply_seed_plan`. The old global `reset_cooldowns()` call in `main.rs` goes away.

## Test seams the Testing agent can rely on
Stats counters and `symbol_count()`/`retained_trades()` are unchanged. To observe cooldown state, tests call `observe`/`observe_at` and check for suppression (`Stats::suppressed_by_cooldown`) or emitted events.

## Exact API additions (round 3)
```rust
impl Detector {
    /// Record times later than `detected_at + secs` do not advance `latest_record_time`. Default 300 when never called.
    /// (A setter, NOT a new field on `Config`, so existing struct-literal `Config {..}` fixtures keep compiling.)
    pub fn set_max_future_skew_seconds(&mut self, secs: i64);

    /// Partial read (budget hit or tail-capped) that DID reach the high watermark: override every `plan.apply`
    /// pair exactly to its `at` (mixed pairs included); dropped-only pairs keep the replay value; NO removals.
    /// Replaces the `override_cooldown` loop currently in main.rs.
    pub fn apply_seed_plan_reached_end(&mut self, plan: &SeedPlan);
}
```
`apply_seed_plan(&SeedPlan, complete: bool)` keeps its signature. `main.rs` calls `set_max_future_skew_seconds(settings.max_future_skew_seconds)` after `Detector::new`.
