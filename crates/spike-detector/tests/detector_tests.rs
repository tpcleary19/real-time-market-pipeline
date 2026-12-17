//! Unit tests for the pure detection core (assignment section 8, items 1-13, 15).
mod common;
use common::*;
use spike_detector::detector::{Config, Detector};
use spike_detector::{Direction, event::event_id};

fn det() -> Detector {
    Detector::new(cfg())
}

// 1
#[test]
fn upward_spike_detected() {
    let mut d = det();
    assert!(feed(&mut d, &trade("AAPL", 1, 100.0, 0)).is_empty());
    let ev = feed(&mut d, &trade("AAPL", 2, 106.0, 30));
    assert_eq!(ev.len(), 1);
    let e = &ev[0];
    assert_eq!(e.direction, Direction::Up);
    assert_eq!(e.symbol, "AAPL");
    assert_eq!(e.baseline_price, 100.0);
    assert_eq!(e.current_price, 106.0);
    assert!((e.percentage_change - 6.0).abs() < 1e-9);
    assert_eq!(e.window_seconds, 600);
    assert_eq!(e.baseline_timestamp, at(0));
    assert_eq!(e.current_timestamp, at(30));
    assert_eq!(
        e.detected_at,
        detected(),
        "detected_at must be the injected value"
    );
    assert_eq!(e.schema_version, 1);
    assert_eq!(e.event_id, event_id("AAPL", Direction::Up, 2, at(30)));
}

// 2
#[test]
fn downward_spike_detected() {
    let mut d = det();
    feed(&mut d, &trade("AAPL", 1, 100.0, 0));
    let ev = feed(&mut d, &trade("AAPL", 2, 94.0, 30));
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].direction, Direction::Down);
    assert!((ev[0].percentage_change + 6.0).abs() < 1e-9);
}

// 3
#[test]
fn below_threshold_no_event() {
    let mut d = det();
    feed(&mut d, &trade("AAPL", 1, 100.0, 0));
    assert!(feed(&mut d, &trade("AAPL", 2, 104.99, 10)).is_empty());
    assert!(feed(&mut d, &trade("AAPL", 3, 95.01, 20)).is_empty());
}

// 4: boundary inclusive (lead decision 2)
#[test]
fn exact_threshold_is_inclusive_up_and_down() {
    let mut d = det();
    feed(&mut d, &trade("UP", 1, 100.0, 0));
    assert_eq!(
        feed(&mut d, &trade("UP", 2, 105.0, 1)).len(),
        1,
        "+5.0% exactly must fire"
    );
    let mut d = det();
    feed(&mut d, &trade("DN", 1, 100.0, 0));
    assert_eq!(
        feed(&mut d, &trade("DN", 2, 95.0, 1)).len(),
        1,
        "-5.0% exactly must fire"
    );
}

#[test]
fn just_under_threshold_does_not_fire() {
    let mut d = det();
    feed(&mut d, &trade("X", 1, 100.0, 0));
    assert!(feed(&mut d, &trade("X", 2, 104.9999, 1)).is_empty());
}

// 5: window boundary t >= current_t - window is inclusive
#[test]
fn baseline_at_exact_window_edge_still_counts() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    assert_eq!(feed(&mut d, &trade("A", 2, 110.0, 600)).len(), 1);
}

#[test]
fn expired_baseline_is_not_used() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    // 601s later the first trade has left the window; new trade is its own baseline.
    assert!(feed(&mut d, &trade("A", 2, 110.0, 601)).is_empty());
}

#[test]
fn baseline_advances_to_earliest_remaining_trade() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    feed(&mut d, &trade("A", 2, 102.0, 300));
    // At t=700 trade 1 expired; earliest remaining is trade 2 (102.0). 107.0 is +4.9% vs 102.
    assert!(feed(&mut d, &trade("A", 3, 107.0, 700)).is_empty());
    // 107.2 vs 102 = +5.098% => fires, with baseline from trade 2.
    let ev = feed(&mut d, &trade("A", 4, 107.2, 701));
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].baseline_price, 102.0);
    assert_eq!(ev[0].baseline_timestamp, at(300));
}

#[test]
fn expiry_bounds_retained_state() {
    let mut d = det();
    for i in 0..100 {
        feed(&mut d, &trade("A", i, 100.0, i));
    }
    assert!(d.retained_trades() <= 100);
    feed(&mut d, &trade("A", 1000, 100.0, 5000));
    assert!(
        d.retained_trades() <= 2,
        "old trades must be evicted, got {}",
        d.retained_trades()
    );
}

// 6
#[test]
fn spike_detected_without_full_window_elapsed() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    assert_eq!(feed(&mut d, &trade("A", 2, 120.0, 1)).len(), 1);
}

#[test]
fn single_trade_never_spikes() {
    let mut d = det();
    assert!(feed(&mut d, &trade("A", 1, 100.0, 0)).is_empty());
}

// 7
#[test]
fn symbols_are_isolated() {
    let mut d = det();
    feed(&mut d, &trade("AAA", 1, 100.0, 0));
    feed(&mut d, &trade("BBB", 1, 50.0, 0));
    // A big move in AAA must not use BBB's baseline and must not affect BBB.
    assert_eq!(feed(&mut d, &trade("AAA", 2, 110.0, 5)).len(), 1);
    assert!(feed(&mut d, &trade("BBB", 2, 50.5, 6)).is_empty());
    // Cooldown on AAA UP does not suppress BBB UP.
    let ev = feed(&mut d, &trade("BBB", 3, 55.0, 7));
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].symbol, "BBB");
    assert_eq!(d.symbol_count(), 2);
}

#[test]
fn new_symbol_at_cap_is_rejected_without_eviction() {
    let mut d = Detector::new(Config {
        max_symbols: 2,
        ..cfg()
    });
    feed(&mut d, &trade("A", 1, 100.0, 0));
    feed(&mut d, &trade("B", 1, 100.0, 1));
    assert!(feed(&mut d, &trade("C", 1, 100.0, 2)).is_empty());
    assert_eq!(d.symbol_count(), 2);
    // C was rejected, so it never got a baseline.
    assert!(feed(&mut d, &trade("C", 2, 120.0, 3)).is_empty());
    assert_eq!(d.symbol_count(), 2);
    // Existing symbols are unaffected.
    assert_eq!(feed(&mut d, &trade("A", 2, 110.0, 4)).len(), 1);
}

/// Idleness is PROCESSING time (`detected_at`), measured from the last accepted trade.
fn dp(secs: i64) -> chrono::DateTime<chrono::Utc> {
    detected() + chrono::Duration::seconds(secs)
}

#[test]
fn idle_symbols_are_cleaned_up_and_free_capacity() {
    let mut d = Detector::new(Config {
        max_symbols: 2,
        ..cfg()
    });
    d.observe(&trade("A", 1, 100.0, 0), dp(0));
    d.observe(&trade("B", 1, 100.0, 1), dp(1));
    // B stays active in processing time; A has been idle for more than the window.
    d.observe(&trade("B", 2, 100.0, 700), dp(700));
    // C arrives at capacity: cleanup evicts idle A, freeing the slot.
    d.observe(&trade("C", 1, 100.0, 701), dp(701));
    assert!(d.symbol_count() <= 2);
    assert_eq!(
        d.observe(&trade("C", 2, 110.0, 702), dp(702)).len(),
        1,
        "C must have been admitted"
    );
}

#[test]
fn symbol_is_not_idle_within_window_of_processing_time() {
    let mut d = Detector::new(Config {
        max_symbols: 2,
        ..cfg()
    });
    d.observe(&trade("A", 1, 100.0, 0), dp(0));
    d.observe(&trade("B", 1, 100.0, 1), dp(1));
    // Event time races ahead, but only 100s of processing time passed: A is not idle.
    d.observe(&trade("B", 2, 100.0, 700), dp(100));
    d.observe(&trade("C", 1, 100.0, 701), dp(101));
    assert_eq!(d.symbol_count(), 2, "A and B retained, C rejected at cap");
    assert!(d.observe(&trade("C", 2, 120.0, 702), dp(102)).is_empty());
}

#[test]
fn future_poisoned_symbol_recovers_after_a_window_of_processing_time() {
    let mut d = det();
    let filler = |d: &mut Detector, base_id: i64, at_dp: i64| {
        for i in 0..1100i64 {
            d.observe(
                &trade(&format!("F{}", i % 50), base_id + i, 50.0, 1),
                dp(at_dp),
            );
        }
    };
    d.observe(&trade("OK", 1, 100.0, 0), dp(0));
    d.observe(&trade("POIS", 1, 100.0, 0), dp(0));
    // Far-future event time pins POIS's latest timestamp ~28h ahead.
    d.observe(&trade("POIS", 2, 100.0, 100_000), dp(1));
    filler(&mut d, 1, 2); // >1024 observations: cleanup passes run
    // OK is isolated: its spike is still detected.
    assert_eq!(d.observe(&trade("OK", 2, 110.0, 5), dp(3)).len(), 1);
    // Real POIS trades are now late and dropped, even with a huge move.
    assert!(d.observe(&trade("POIS", 3, 200.0, 10), dp(4)).is_empty());
    // Only 100s of processing time later POIS is still pinned (late trades do not refresh it).
    filler(&mut d, 5000, 100);
    assert!(d.observe(&trade("POIS", 4, 200.0, 11), dp(100)).is_empty());
    // OK keeps working throughout: DOWN vs its in-window baseline.
    assert_eq!(d.observe(&trade("OK", 3, 89.0, 400), dp(300)).len(), 1);
    // A full window (+1s) of processing time after POIS's last ACCEPTED trade (dp 1):
    filler(&mut d, 9000, 602);
    assert!(d.observe(&trade("POIS", 5, 100.0, 20), dp(602)).is_empty()); // fresh baseline
    let ev = d.observe(&trade("POIS", 6, 110.0, 21), dp(602));
    assert_eq!(ev.len(), 1, "POIS recovered after eviction");
    assert_eq!(ev[0].baseline_price, 100.0);
    assert_eq!(ev[0].baseline_timestamp, at(20));
}

// 8
#[test]
fn cooldown_suppresses_repeat_same_direction() {
    let mut d = det();
    feed(&mut d, &trade("AAPL", 1, 100.0, 0));
    assert_eq!(feed(&mut d, &trade("AAPL", 2, 105.2, 10)).len(), 1);
    assert!(feed(&mut d, &trade("AAPL", 3, 105.5, 40)).is_empty());
    assert!(feed(&mut d, &trade("AAPL", 4, 108.0, 100)).is_empty());
}

#[test]
fn cooldown_is_per_direction() {
    let mut d = det();
    feed(&mut d, &trade("AAPL", 1, 100.0, 0));
    let up = feed(&mut d, &trade("AAPL", 2, 106.0, 10));
    assert_eq!(up[0].direction, Direction::Up);
    // Falls below baseline by >5% while UP cooldown is active: DOWN evaluated independently.
    let down = feed(&mut d, &trade("AAPL", 3, 94.0, 20));
    assert_eq!(down.len(), 1);
    assert_eq!(down[0].direction, Direction::Down);
}

// 9: use a wide window so the baseline survives past the (short) cooldown.
#[test]
fn cooldown_expires_in_event_time() {
    let mut d = Detector::new(Config {
        window_seconds: 10_000,
        cooldown_seconds: 100,
        ..cfg()
    });
    feed(&mut d, &trade("A", 1, 100.0, 0));
    assert_eq!(feed(&mut d, &trade("A", 2, 106.0, 10)).len(), 1);
    assert!(feed(&mut d, &trade("A", 3, 107.0, 50)).is_empty());
    let ev = feed(&mut d, &trade("A", 4, 108.0, 500));
    assert_eq!(
        ev.len(),
        1,
        "cooldown elapsed in event time; new event allowed"
    );
    assert_eq!(ev[0].current_price, 108.0);
}

#[test]
fn cooldown_ignores_wall_clock_detected_at() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    assert_eq!(d.observe(&trade("A", 2, 106.0, 10), detected()).len(), 1);
    // Wildly later detected_at must not expire the cooldown; only event time counts.
    let far = detected() + chrono::Duration::days(30);
    assert!(d.observe(&trade("A", 3, 107.0, 20), far).is_empty());
}

#[test]
fn cooldown_boundary_is_exact() {
    let c = Config {
        window_seconds: 10_000,
        cooldown_seconds: 100,
        ..cfg()
    };
    let run = |second_at: i64| {
        let mut d = Detector::new(c.clone());
        feed(&mut d, &trade("A", 1, 100.0, 0));
        assert_eq!(feed(&mut d, &trade("A", 2, 106.0, 10)).len(), 1);
        feed(&mut d, &trade("A", 3, 107.0, second_at)).len()
    };
    assert_eq!(run(10 + 99), 0, "elapsed < cooldown must suppress");
    assert_eq!(run(10 + 100), 1, "elapsed == cooldown must publish");
}

// 10
#[test]
fn duplicate_trade_is_ignored() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    let t = trade("A", 2, 106.0, 10);
    assert_eq!(feed(&mut d, &t).len(), 1);
    let before = d.retained_trades();
    assert!(feed(&mut d, &t).is_empty());
    assert_eq!(
        d.retained_trades(),
        before,
        "duplicate must not be retained twice"
    );
}

#[test]
fn duplicate_does_not_emit_even_with_no_cooldown() {
    let mut d = Detector::new(Config {
        cooldown_seconds: 0,
        ..cfg()
    });
    feed(&mut d, &trade("A", 1, 100.0, 0));
    let t = trade("A", 2, 106.0, 10);
    assert_eq!(feed(&mut d, &t).len(), 1);
    assert!(
        feed(&mut d, &t).is_empty(),
        "redelivery of same trade must not re-emit"
    );
}

#[test]
fn same_trade_id_on_different_et_date_is_not_duplicate() {
    // Wide window so the baseline survives across the date change.
    let mut d = Detector::new(Config {
        window_seconds: 200_000,
        cooldown_seconds: 0,
        ..cfg()
    });
    feed(&mut d, &trade("A", 1, 100.0, 0)); // 2024-01-02 ET
    // Same id one day later (2024-01-03 ET): a new trade, must be processed.
    assert_eq!(feed(&mut d, &trade("A", 1, 110.0, 86_400)).len(), 1);
}

#[test]
fn same_trade_id_different_symbol_is_not_duplicate() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    feed(&mut d, &trade("B", 1, 100.0, 0));
    assert_eq!(feed(&mut d, &trade("B", 2, 110.0, 1)).len(), 1);
    assert_eq!(d.symbol_count(), 2);
}

// 11
#[test]
fn out_of_order_trade_dropped() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 100));
    feed(&mut d, &trade("A", 2, 101.0, 200));
    let before = d.retained_trades();
    // Older than latest (200) and would be a huge spike if used: must be dropped.
    assert!(feed(&mut d, &trade("A", 3, 200.0, 150)).is_empty());
    assert_eq!(d.retained_trades(), before);
}

#[test]
fn out_of_order_does_not_disturb_later_detection() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 100));
    feed(&mut d, &trade("A", 2, 100.0, 200));
    feed(&mut d, &trade("A", 3, 1.0, 50)); // late, dropped
    let ev = feed(&mut d, &trade("A", 4, 106.0, 210));
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].baseline_price, 100.0);
    assert_eq!(ev[0].baseline_timestamp, at(100));
}

#[test]
fn equal_timestamp_trades_are_not_late() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 10));
    // Same event time, different id: not older than latest, must be processed.
    assert_eq!(feed(&mut d, &trade("A", 2, 110.0, 10)).len(), 1);
}

// 12
#[test]
fn invalid_trades_rejected_without_panic() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 100.0, 0));
    let before = d.retained_trades();
    let bad = [
        trade("A", 2, 0.0, 1),
        trade("A", 3, -5.0, 2),
        trade("A", 4, f64::NAN, 3),
        trade("A", 5, f64::INFINITY, 4),
        trade("A", 6, f64::NEG_INFINITY, 5),
        trade("", 7, 100.0, 6),
        trade("   ", 8, 100.0, 7),
        trade("A\u{0}B", 11, 100.0, 10),
    ];
    for t in &bad {
        assert!(
            feed(&mut d, t).is_empty(),
            "invalid trade {:?} emitted an event",
            t.symbol
        );
    }
    assert_eq!(
        d.retained_trades(),
        before,
        "invalid trades must not be retained"
    );
    assert_eq!(d.symbol_count(), 1, "invalid symbols must not create state");
}

#[test]
fn dotted_and_mixed_tickers_are_valid() {
    let mut d = det();
    feed(&mut d, &trade("BRK.B", 1, 100.0, 0));
    assert_eq!(feed(&mut d, &trade("BRK.B", 2, 106.0, 1)).len(), 1);
    assert_eq!(d.symbol_count(), 1);
}

#[test]
fn invalid_trade_does_not_poison_baseline() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 0.0, 0)); // rejected
    feed(&mut d, &trade("A", 2, 100.0, 1));
    assert_eq!(feed(&mut d, &trade("A", 3, 106.0, 2)).len(), 1);
}

#[test]
fn large_price_gap_still_single_event() {
    let mut d = det();
    feed(&mut d, &trade("A", 1, 0.01, 0));
    let ev = feed(&mut d, &trade("A", 2, 1_000_000.0, 1));
    assert_eq!(ev.len(), 1);
    assert!(ev[0].percentage_change.is_finite());
}

// 13
#[test]
fn event_id_is_stable_and_discriminating() {
    let a = event_id("AAPL", Direction::Up, 7, at(5));
    assert_eq!(a, event_id("AAPL", Direction::Up, 7, at(5)));
    assert_ne!(a, event_id("AAPL", Direction::Down, 7, at(5)));
    assert_ne!(a, event_id("AAPL", Direction::Up, 8, at(5)));
    assert_ne!(a, event_id("AAPL", Direction::Up, 7, at(6)));
    assert_ne!(a, event_id("MSFT", Direction::Up, 7, at(5)));
}

#[test]
fn event_id_independent_of_detected_at() {
    let run = |det_at| {
        let mut d = det();
        d.observe(&trade("A", 1, 100.0, 0), det_at);
        d.observe(&trade("A", 2, 106.0, 5), det_at)
    };
    let a = run(detected());
    let b = run(detected() + chrono::Duration::hours(5));
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].event_id, b[0].event_id);
}

// 15: warm-up / restart. Replay determinism is what the warm-up design relies on.
fn stream() -> Vec<market_events::Trade> {
    vec![
        trade("A", 1, 100.0, 0),
        trade("A", 2, 106.0, 10),
        trade("A", 3, 107.0, 40),
        trade("B", 1, 50.0, 5),
        trade("B", 2, 46.0, 50),
        trade("A", 4, 93.0, 80),
    ]
}

#[test]
fn replay_is_deterministic() {
    let a = feed_all(&mut det(), &stream());
    let b = feed_all(&mut det(), &stream());
    assert_eq!(a, b);
    assert_eq!(a.len(), 3); // A UP, B DOWN, A DOWN
}

#[test]
fn replay_with_different_wall_clock_yields_same_event_ids() {
    let s = stream();
    let mut d1 = det();
    let ids1: Vec<_> = s
        .iter()
        .flat_map(|t| d1.observe(t, detected()))
        .map(|e| e.event_id)
        .collect();
    let mut d2 = det();
    let later = detected() + chrono::Duration::days(1);
    let ids2: Vec<_> = s
        .iter()
        .flat_map(|t| d2.observe(t, later))
        .map(|e| e.event_id)
        .collect();
    assert_eq!(ids1, ids2);
}

#[test]
fn warm_up_restores_cooldown_so_no_duplicate_after_restart() {
    let s = stream();
    // Original process saw the whole stream.
    let full = feed_all(&mut det(), &s);
    // Restarted process replays the same history, then continues with new trades.
    let mut restarted = det();
    let replayed = feed_all(&mut restarted, &s);
    assert_eq!(full, replayed);
    // Rebuilt cooldown suppresses a same-direction spike right after warm-up.
    assert!(feed(&mut restarted, &trade("A", 5, 108.0, 90)).is_empty());
}

#[test]
fn redelivered_history_after_replay_emits_nothing() {
    let s = stream();
    let mut d = det();
    feed_all(&mut d, &s);
    // At-least-once: Kafka redelivers records after a crash before offset store.
    assert!(feed_all(&mut d, &s).is_empty());
}

// ---------------------------------------------------------------------------------------------
// R1/R2 skeptic fixes. Written against docs/spike-detector-r1-r2-contract.md (behaviour only).
// ---------------------------------------------------------------------------------------------
mod r1_r2 {
    use super::*;
    use chrono::{DateTime, Duration, Utc};
    use spike_detector::kafka::{SeedEvent, SeedPlan, plan_seeds};

    fn secs(s: i64) -> Duration {
        Duration::seconds(s)
    }

    /// `n` accepted trades spread over 50 filler symbols at event offset `ev`, with the given
    /// processing and Kafka record time. Any 1024-trade stretch triggers one cleanup pass.
    fn fill(
        d: &mut Detector,
        n: i64,
        id_base: i64,
        ev: i64,
        proc_t: DateTime<Utc>,
        rec: Option<DateTime<Utc>>,
    ) {
        for i in 0..n {
            let t = trade(&format!("F{}", i % 50), id_base + i, 50.0, ev);
            d.observe_at(&t, proc_t, rec);
        }
    }

    // ---- R1 ----

    // A consumer stall longer than the window moves processing time far ahead, but the
    // backlog's record times stay close together and event time continues where it left off.
    #[test]
    fn r1_stall_longer_than_window_keeps_baseline_and_cooldown() {
        let mut d = det();
        let p0 = detected();
        d.observe_at(&trade("A", 1, 100.0, 0), p0, Some(at(0)));
        let first = d.observe_at(&trade("A", 2, 106.0, 30), p0, Some(at(30)));
        assert_eq!(first.len(), 1, "UP fires before the stall");

        // Stall: 1 hour of processing time, record times barely move.
        let p1 = p0 + secs(3600);
        fill(&mut d, 1100, 1000, 40, p1, Some(at(40)));
        assert_eq!(d.stats().evicted_symbols, 0, "nothing idle in record time");

        // Cooldown survived: a further UP vs the old baseline is suppressed.
        let before = d.stats().suppressed_by_cooldown;
        assert!(
            d.observe_at(&trade("A", 3, 107.0, 50), p1, Some(at(50)))
                .is_empty()
        );
        assert_eq!(d.stats().suppressed_by_cooldown, before + 1);

        // Baseline survived: DOWN is measured against the pre-stall 100.0 at t0.
        let down = d.observe_at(&trade("A", 4, 94.0, 70), p1, Some(at(70)));
        assert_eq!(down.len(), 1);
        assert_eq!(down[0].direction, Direction::Down);
        assert_eq!(down[0].baseline_price, 100.0);
        assert_eq!(down[0].baseline_timestamp, at(0));
    }

    // The converse: record time racing ahead (fast replay) while processing time is flat
    // must not evict either; eviction needs idleness in BOTH clocks.
    #[test]
    fn r1_record_time_jump_alone_does_not_evict() {
        let mut d = det();
        let p0 = detected();
        d.observe_at(&trade("A", 1, 100.0, 0), p0, Some(at(0)));
        d.observe_at(&trade("A", 2, 106.0, 30), p0, Some(at(30)));
        fill(&mut d, 1100, 1000, 40, p0, Some(at(7200)));
        assert_eq!(d.stats().evicted_symbols, 0);
        let before = d.stats().suppressed_by_cooldown;
        assert!(
            d.observe_at(&trade("A", 3, 107.0, 50), p0, Some(at(7250)))
                .is_empty()
        );
        assert_eq!(d.stats().suppressed_by_cooldown, before + 1);
    }

    // A symbol poisoned by a far-future trade must not affect others, stays "late" for a
    // while, and recovers once it has been idle for a window in both processing and record time.
    #[test]
    fn r1_symbol_poisoned_by_future_trade_still_recovers() {
        let mut d = det();
        let p0 = detected();
        d.observe_at(&trade("QQQ", 1, 100.0, 0), p0, Some(at(0)));
        d.observe_at(&trade("POIS", 1, 1.0, 100_000), p0, Some(at(0)));
        fill(&mut d, 1100, 1000, 1, p0, Some(at(1)));

        assert_eq!(
            d.observe_at(&trade("QQQ", 2, 110.0, 5), p0, Some(at(5)))
                .len(),
            1,
            "other symbols are unaffected by the poisoned one"
        );
        // Real POIS trades are late; they must not refresh its idle clock.
        assert!(
            d.observe_at(&trade("POIS", 2, 100.0, 10), p0, Some(at(10)))
                .is_empty()
        );
        assert_eq!(d.stats().out_of_order, 1);

        // A window (+1s) later in both clocks, with nothing accepted for POIS: evicted.
        let p1 = p0 + secs(601);
        fill(&mut d, 1100, 5000, 700, p1, Some(at(700)));
        assert!(d.stats().evicted_symbols >= 1);

        assert!(
            d.observe_at(&trade("POIS", 3, 100.0, 800), p1, Some(at(800)))
                .is_empty()
        );
        let ev = d.observe_at(&trade("POIS", 4, 110.0, 801), p1, Some(at(801)));
        assert_eq!(ev.len(), 1, "POIS recovered with a fresh window");
        assert_eq!(ev[0].baseline_price, 100.0);
    }

    // observe(t, d) must stay equivalent to observe_at(t, d, None): processing-time only.
    #[test]
    fn r1_without_record_time_idle_eviction_uses_processing_time() {
        let mut d = det();
        let p0 = detected();
        feed(&mut d, &trade("A", 1, 100.0, 0));
        d.observe_at(&trade("A", 2, 106.0, 30), p0, None);
        let p1 = p0 + secs(3600);
        for i in 0..1100 {
            d.observe_at(
                &trade(&format!("F{}", i % 50), 1000 + i, 50.0, 40),
                p1,
                None,
            );
        }
        assert!(d.stats().evicted_symbols >= 1, "A idle in processing time");
    }

    // ---- R2 ----

    fn seed(sym: &str, dir: Direction, off: i64) -> SeedEvent {
        SeedEvent {
            symbol: sym.into(),
            direction: dir,
            at: at(off),
        }
    }

    fn find(plan: &SeedPlan, sym: &str, dir: Direction) -> Option<DateTime<Utc>> {
        plan.apply
            .iter()
            .find(|(s, d, _)| s == sym && *d == dir)
            .map(|(_, _, t)| *t)
    }

    // Several seeds for one pair, one future-dated: only that event is dropped.
    #[test]
    fn r2_plan_filters_per_event_not_per_pair() {
        let events = vec![
            seed("A", Direction::Up, 50),
            seed("A", Direction::Up, 5000), // bogus: reference 500 + skew 300 = 800
            seed("A", Direction::Up, 400),
            seed("B", Direction::Down, 5000), // only bogus
            seed("C", Direction::Up, 100),
        ];
        let plan = plan_seeds(&events, at(500), 300);
        assert_eq!(
            find(&plan, "A", Direction::Up),
            Some(at(400)),
            "newest VALID seed wins"
        );
        assert_eq!(find(&plan, "B", Direction::Down), None);
        assert_eq!(find(&plan, "C", Direction::Up), Some(at(100)));
        assert_eq!(plan.apply.len(), 2);
        assert_eq!(plan.ignored, 2);
        assert!(plan.dropped_pairs.contains(&("A".into(), Direction::Up)));
        assert!(plan.dropped_pairs.contains(&("B".into(), Direction::Down)));
        assert!(!plan.dropped_pairs.contains(&("C".into(), Direction::Up)));
        assert_eq!(plan.dropped_pairs.len(), 2);
    }

    #[test]
    fn r2_plan_boundary_reference_plus_skew_is_valid() {
        let events = vec![seed("A", Direction::Up, 800), seed("B", Direction::Up, 801)];
        let plan = plan_seeds(&events, at(500), 300);
        assert_eq!(find(&plan, "A", Direction::Up), Some(at(800)));
        assert_eq!(find(&plan, "B", Direction::Up), None);
        assert_eq!(plan.ignored, 1);
        assert!(plan.dropped_pairs.contains(&("B".into(), Direction::Up)));
    }

    #[test]
    fn r2_plan_of_nothing_is_empty() {
        let plan = plan_seeds(&[], at(0), 300);
        assert!(plan.apply.is_empty() && plan.dropped_pairs.is_empty());
        assert_eq!(plan.ignored, 0);
    }

    /// Replay-derived state for three pairs, each fired at event time 100:
    /// A UP, B DOWN, C UP. Cooldown (600 s) therefore runs to 700.
    fn replayed() -> Detector {
        let mut d = det();
        for (sym, up) in [("A", true), ("B", false), ("C", true)] {
            let p = if up { 106.0 } else { 94.0 };
            assert!(feed(&mut d, &trade(sym, 1, 100.0, 0)).is_empty());
            assert_eq!(feed(&mut d, &trade(sym, 2, p, 100)).len(), 1, "{sym} fires");
        }
        d
    }

    /// True if another same-direction spike at event time 200 is suppressed by cooldown.
    fn suppressed_at_200(d: &mut Detector, sym: &str, up: bool) -> bool {
        let price = if up { 107.0 } else { 93.0 };
        let id = 100 + sym.len() as i64 + up as i64;
        let before = d.stats().suppressed_by_cooldown;
        let ev = feed(d, &trade(sym, id, price, 200));
        let sup = d.stats().suppressed_by_cooldown == before + 1;
        assert_eq!(ev.is_empty(), sup, "{sym}: emitted XOR suppressed");
        sup
    }

    // Skeptic R2: the newest published event of a pair is dropped as bogus. The pair must not
    // be reset (it keeps its replay-derived cooldown); a pair with no seed at all (an event
    // that was never published) is cleared on a complete read.
    #[test]
    fn r2_complete_read_never_resets_pair_whose_seed_was_dropped() {
        let mut d = replayed();
        let events = vec![
            seed("A", Direction::Up, 100),
            seed("A", Direction::Up, 5000),   // dropped newest for A
            seed("B", Direction::Down, 5000), // B's only seed dropped
        ];
        let plan = plan_seeds(&events, at(500), 300);
        d.apply_seed_plan(&plan, true);
        assert!(
            suppressed_at_200(&mut d, "A", true),
            "A: valid older seed applies"
        );
        assert!(
            suppressed_at_200(&mut d, "B", false),
            "B: dropped seed must not reset the replay-derived cooldown"
        );
        assert!(
            !suppressed_at_200(&mut d, "C", true),
            "C: not published, complete read removes the replay artifact"
        );
    }

    #[test]
    fn r2_incomplete_read_removes_nothing() {
        let mut d = replayed();
        let events = vec![
            seed("A", Direction::Up, 100),
            seed("B", Direction::Down, 5000),
        ];
        let plan = plan_seeds(&events, at(500), 300);
        d.apply_seed_plan(&plan, false);
        assert!(suppressed_at_200(&mut d, "A", true));
        assert!(suppressed_at_200(&mut d, "B", false));
        assert!(suppressed_at_200(&mut d, "C", true), "partial read keeps C");
    }

    // A bogus future seed must not suppress real spikes after the real cooldown has elapsed.
    #[test]
    fn r2_dropped_future_seed_does_not_extend_cooldown() {
        for complete in [true, false] {
            let mut d = replayed();
            let events = vec![
                seed("A", Direction::Up, 100),
                seed("A", Direction::Up, 5000),
            ];
            d.apply_seed_plan(&plan_seeds(&events, at(500), 300), complete);
            // Real cooldown (100 + 600) is over at 700; baseline is then the 106 trade.
            let ev = feed(&mut d, &trade("A", 9, 120.0, 700));
            assert_eq!(
                ev.len(),
                1,
                "complete={complete}: UP allowed after cooldown"
            );
        }
    }

    // A published seed (valid) is honoured exactly even if replay produced nothing.
    #[test]
    fn r2_valid_seed_suppresses_republish_on_fresh_detector() {
        let mut d = det();
        feed(&mut d, &trade("A", 1, 100.0, 0));
        let plan = plan_seeds(&[seed("A", Direction::Up, 100)], at(500), 300);
        d.apply_seed_plan(&plan, true);
        assert!(suppressed_at_200(&mut d, "A", true));
    }

    // Mixed pair (valid older seed + dropped newer one) on a complete read: the newer event
    // lies after the committed record and is regenerated by replay with the same event_id, so
    // the real cooldown state is the newest VALID seed, exactly. A later replay-derived value is
    // a cold-start artifact and must not survive.
    #[test]
    fn r2_mixed_pair_is_set_exactly_to_newest_valid_seed_on_complete_read() {
        let mut d = replayed(); // A UP fired at event time 100 (replay-derived), cooldown to 700
        let events = vec![
            seed("A", Direction::Up, 50), // valid, earlier than the replay-derived 100
            seed("A", Direction::Up, 5000), // dropped
        ];
        d.apply_seed_plan(&plan_seeds(&events, at(500), 300), true);
        // The seed's cooldown (50..650) governs: 640 suppressed, 660 allowed.
        let before = d.stats().suppressed_by_cooldown;
        assert!(feed(&mut d, &trade("A", 9, 120.0, 640)).is_empty());
        assert_eq!(d.stats().suppressed_by_cooldown, before + 1);
        assert_eq!(feed(&mut d, &trade("A", 10, 140.0, 660)).len(), 1);
    }

    // Partial read that reached the high watermark: every apply pair (mixed included) is set
    // exactly to its newest valid seed; dropped-only pairs keep the replay value; no removals.
    #[test]
    fn r2_reached_end_overrides_apply_pairs_exactly_and_removes_nothing() {
        let mut d = replayed(); // A UP, B DOWN, C UP all fired at 100 (cooldown to 700)
        let events = vec![
            seed("A", Direction::Up, 50), // mixed: valid older + dropped newer
            seed("A", Direction::Up, 5000),
            seed("B", Direction::Down, 5000), // dropped only
        ];
        d.apply_seed_plan_reached_end(&plan_seeds(&events, at(500), 300));
        assert!(
            suppressed_at_200(&mut d, "B", false),
            "dropped-only keeps replay value"
        );
        assert!(
            suppressed_at_200(&mut d, "C", true),
            "no removals on a partial read"
        );
        // A is exactly the seed (50..650): 640 suppressed, 660 allowed.
        let before = d.stats().suppressed_by_cooldown;
        assert!(feed(&mut d, &trade("A", 9, 120.0, 640)).is_empty());
        assert_eq!(d.stats().suppressed_by_cooldown, before + 1);
        assert_eq!(feed(&mut d, &trade("A", 10, 140.0, 660)).len(), 1);
    }

    // Record-time sanity: one bogus far-future Kafka record time must not advance the record
    // clock, otherwise every symbol looks idle in record time and R1 protection is gone.
    #[test]
    fn r1_bogus_future_record_time_does_not_disable_stall_protection() {
        let mut d = det();
        d.set_max_future_skew_seconds(300);
        let p0 = detected();
        d.observe_at(&trade("A", 1, 100.0, 0), p0, Some(at(0)));
        assert_eq!(
            d.observe_at(&trade("A", 2, 106.0, 30), p0, Some(at(30)))
                .len(),
            1
        );
        d.observe_at(&trade("G", 1, 100.0, 0), p0, Some(at(0))); // will genuinely go idle
        let year_2090 = chrono::TimeZone::with_ymd_and_hms(&Utc, 2090, 1, 1, 0, 0, 0).unwrap();
        d.observe_at(&trade("F0", 1, 50.0, 0), p0, Some(year_2090));

        // Stall > window. A is still live in record time (650), the rest of the backlog is at 700.
        let p1 = p0 + secs(3600);
        d.observe_at(&trade("A", 3, 101.0, 40), p1, Some(at(650)));
        fill(&mut d, 1100, 1000, 40, p1, Some(at(700)));

        // G was idle in both clocks (proc +3600, record 700 - 0 > window): evicted. A is live
        // in record time and every filler (F0 included) was refreshed: all retained.
        assert_eq!(d.symbol_count(), 51, "A + 50 fillers retained; G evicted");
        assert!(d.stats().evicted_symbols >= 1);

        // A kept its baseline (100.0 at t0) and cooldown.
        let before = d.stats().suppressed_by_cooldown;
        assert!(
            d.observe_at(&trade("A", 4, 107.0, 50), p1, Some(at(700)))
                .is_empty()
        );
        assert_eq!(d.stats().suppressed_by_cooldown, before + 1);
        let down = d.observe_at(&trade("A", 5, 94.0, 70), p1, Some(at(700)));
        assert_eq!(down.len(), 1);
        assert_eq!(down[0].baseline_price, 100.0);
    }
}
