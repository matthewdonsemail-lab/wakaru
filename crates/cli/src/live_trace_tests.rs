use opentelemetry::trace::{SpanContext, SpanKind, Status, TraceFlags, TraceId, TraceState};
use opentelemetry::InstrumentationScope;
use std::time::SystemTime;

use super::*;

fn span(id: u64, name: &'static str, took: u64, attributes: Vec<KeyValue>) -> SpanData {
    SpanData {
        span_context: SpanContext::new(
            TraceId::from(1),
            SpanId::from(id),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        ),
        parent_span_id: SpanId::INVALID,
        parent_span_is_remote: false,
        span_kind: SpanKind::Internal,
        name: name.into(),
        start_time: SystemTime::UNIX_EPOCH,
        end_time: SystemTime::UNIX_EPOCH + Duration::from_secs(took),
        attributes,
        dropped_attributes_count: 0,
        events: Default::default(),
        links: Default::default(),
        status: Status::Unset,
        instrumentation_scope: InstrumentationScope::default(),
    }
}

fn file(id: u64, name: &'static str, took: u64) -> SpanData {
    let attributes = vec![KeyValue::new(FILE, name), KeyValue::new("bytes", 2000)];
    span(id, "module", took, attributes)
}

#[test]
fn says_what_runs_now_and_what_was_slow() {
    let mut live = Live::default();
    let thread = std::thread::current().id();
    let now = Instant::now();
    let later = now + Duration::from_secs(3);

    let count = vec![KeyValue::new("count", 2)];
    let step = span(1, "phase2_decompile_modules", 3, count);
    let rule = span(4, RULE, 2, vec![KeyValue::new("name", "UnEsm")]);
    live.start(thread, &step, now);
    live.start(thread, &file(2, "a.js", 1), now);
    assert_eq!(live.end(&file(2, "a.js", 1), now), None);
    live.start(thread, &file(3, "b.js", 2), now);
    live.start(thread, &rule, now);
    assert_eq!(live.progress(later), "rewrite 1 of 2 | b.js 3.0 s in UnEsm");

    live.end(&rule, later);
    live.end(&file(3, "b.js", 2), later);
    assert_eq!(
        live.end(&step, later).as_deref(),
        Some("rewrite done in 3.0 s")
    );
    assert_eq!(live.progress(later), "between steps");
    assert_eq!(
        live.summary(Duration::from_secs(5)),
        "trace: 5.0 s in all
     3.0 s  rewrite
     2.0 s  everything between the steps
slowest of 2 files, all steps:
     2.0 s  b.js (2 KB)
     1.0 s  a.js (2 KB)
slowest rules, added up over all workers:
     2.0 s  UnEsm (1 times)"
    );
}

#[test]
fn a_file_taken_up_inside_another_leaves_the_outer_one_running() {
    let mut live = Live::default();
    let thread = std::thread::current().id();
    let now = Instant::now();
    live.start(thread, &file(1, "outer.js", 1), now);
    live.start(thread, &file(2, "inner.js", 1), now);
    live.end(&file(2, "inner.js", 1), now);
    assert_eq!(live.progress(now), "between steps | outer.js 0.0 s");
}

#[test]
fn says_how_many_spans_the_viewer_never_got() {
    let sending = Sending::default();
    sending.ended.store(5, Ordering::Relaxed);
    sending.sent.store(5, Ordering::Relaxed);
    assert_eq!(sending.shortfall(), None);
    sending.sent.store(3, Ordering::Relaxed);
    assert_eq!(
        sending.shortfall().as_deref(),
        Some("trace: 2 of 5 spans did not reach the viewer, so its trace is incomplete")
    );
}
