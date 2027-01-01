//! OpenTelemetry tracing of a run: live progress on stderr, and export to an OTLP viewer.
//!
//! The engine marks its work with `tracing` spans. `tracing-opentelemetry` turns them into
//! OpenTelemetry spans. [`LiveProcessor`] hears of each one when it starts and when it ends, so it
//! can say what runs now, not only what has finished.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use opentelemetry::trace::{Span as _, SpanId, TracerProvider as _};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{SpanExporter as OtlpExporter, WithExportConfig as _};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, SdkTracer, SdkTracerProvider, Span, SpanData,
    SpanExporter, SpanProcessor,
};
use opentelemetry_sdk::Resource;

/// The steps of an unpack, by the name of their span.
const STEPS: &[(&str, &str)] = &[
    ("cli_unpack_intake", "read and split"),
    ("phase1a_rules_before_un_esm", "first rules"),
    ("barrier0_interface_plan", "plan the imports"),
    ("phase1b_collect_facts", "collect facts"),
    ("phase2_decompile_modules", "rewrite"),
    ("cli_write_output_files", "write the files"),
];

/// The attribute that marks a span as the work on one file or module.
const FILE: &str = "file";
/// Span name of one rule; its `name` attribute is the rule's.
const RULE: &str = "rule";

const TICK: Duration = Duration::from_secs(1);
const SHOWN_RUNNING: usize = 4;
const SHOWN_SLOWEST: usize = 10;
/// Spans that wait to be sent. Per-rule tracing makes them faster than a viewer may take them.
const EXPORT_QUEUE: usize = 1 << 18;

/// Keeps the trace open; dropping it prints the summary and sends the last spans.
pub(crate) struct TraceGuard(SdkTracerProvider);

impl Drop for TraceGuard {
    fn drop(&mut self) {
        // What could not be sent has been said by then.
        let _ = self.0.shutdown_with_timeout(Duration::from_secs(30));
    }
}

pub(crate) fn start(live: bool, otlp: Option<&str>) -> Result<Option<(SdkTracer, TraceGuard)>> {
    if !live && otlp.is_none() {
        return Ok(None);
    }
    let mut builder = SdkTracerProvider::builder()
        .with_resource(Resource::builder().with_service_name("wakaru").build());
    if live {
        builder = builder.with_span_processor(LiveProcessor::new());
    }
    if let Some(endpoint) = otlp {
        let exporter = OtlpExporter::builder()
            .with_http()
            .with_endpoint(format!("{}/v1/traces", endpoint.trim_end_matches('/')))
            .build()
            .context("failed to set up --trace-otlp")?;
        let config = BatchConfigBuilder::default()
            .with_max_queue_size(EXPORT_QUEUE)
            .with_max_export_batch_size(4096)
            .with_scheduled_delay(TICK)
            .build();
        let sending = Arc::new(Sending::default());
        let exporter = CountingExporter {
            inner: exporter,
            sending: Arc::clone(&sending),
        };
        builder = builder.with_span_processor(CountingProcessor {
            inner: BatchSpanProcessor::builder(exporter)
                .with_batch_config(config)
                .build(),
            sending,
        });
    }
    let provider = builder.build();
    Ok(Some((provider.tracer("wakaru"), TraceGuard(provider))))
}

/// How many spans ended, and how many the viewer took. The batch processor drops what its queue
/// can't hold without an error, so the two are compared at the end.
#[derive(Debug, Default)]
struct Sending {
    ended: AtomicUsize,
    sent: AtomicUsize,
    reported: AtomicBool,
}

impl Sending {
    fn shortfall(&self) -> Option<String> {
        let ended = self.ended.load(Ordering::Relaxed);
        let lost = ended.saturating_sub(self.sent.load(Ordering::Relaxed));
        (lost > 0).then(|| {
            format!("trace: {lost} of {ended} spans did not reach the viewer, so its trace is incomplete")
        })
    }
}

#[derive(Debug)]
struct CountingExporter<E> {
    inner: E,
    sending: Arc<Sending>,
}

impl<E: SpanExporter> SpanExporter for CountingExporter<E> {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let count = batch.len();
        let result = self.inner.export(batch).await;
        match &result {
            Ok(()) => {
                self.sending.sent.fetch_add(count, Ordering::Relaxed);
            }
            Err(error) => {
                if !self.sending.reported.swap(true, Ordering::Relaxed) {
                    say(&format!("trace: could not send to the viewer: {error}"));
                }
            }
        }
        result
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

#[derive(Debug)]
struct CountingProcessor<P> {
    inner: P,
    sending: Arc<Sending>,
}

impl<P: SpanProcessor> SpanProcessor for CountingProcessor<P> {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        self.inner.on_start(span, cx);
    }

    fn on_end(&self, span: SpanData) {
        self.sending.ended.fetch_add(1, Ordering::Relaxed);
        self.inner.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        let result = self.inner.shutdown_with_timeout(timeout);
        if let Some(line) = self.sending.shortfall() {
            say(&line);
        }
        result
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

/// A closed stderr must not stop the run.
fn say(line: &str) {
    let _ = writeln!(std::io::stderr(), "{line}");
}

/// Work on one file that has begun and not ended.
#[derive(Debug)]
struct Running {
    span: SpanId,
    file: String,
    began: Instant,
    rule: Option<String>,
}

#[derive(Debug)]
struct Step {
    span: SpanId,
    label: &'static str,
    began: Instant,
    total: Option<i64>,
    done: usize,
}

#[derive(Debug, Default)]
struct FileTime {
    whole: Duration,
    bytes: i64,
}

#[derive(Debug, Default)]
struct Live {
    step: Option<Step>,
    /// By thread, outermost first: a worker that waits inside one file can take up another.
    running: HashMap<ThreadId, Vec<Running>>,
    steps: Vec<(&'static str, Duration)>,
    files: HashMap<String, FileTime>,
    rules: HashMap<String, (Duration, usize)>,
}

impl Live {
    fn start(&mut self, thread: ThreadId, span: &SpanData, now: Instant) {
        let id = span.span_context.span_id();
        if let Some(file) = attribute(&span.attributes, FILE) {
            self.running.entry(thread).or_default().push(Running {
                span: id,
                file,
                began: now,
                rule: None,
            });
        } else if span.name == RULE {
            if let Some(running) = self.running.get_mut(&thread).and_then(|all| all.last_mut()) {
                running.rule = attribute(&span.attributes, "name");
            }
        } else if let Some((_, label)) = STEPS.iter().find(|(name, _)| *name == span.name) {
            self.step = Some(Step {
                span: id,
                label,
                began: now,
                total: number(&span.attributes, "count"),
                done: 0,
            });
        }
    }

    /// Returns the line to print when a step has ended.
    fn end(&mut self, span: &SpanData, now: Instant) -> Option<String> {
        let id = span.span_context.span_id();
        let took = span
            .end_time
            .duration_since(span.start_time)
            .unwrap_or_default();
        if let Some(file) = attribute(&span.attributes, FILE) {
            for stack in self.running.values_mut() {
                stack.retain(|running| running.span != id);
            }
            if let Some(step) = &mut self.step {
                step.done += 1;
            }
            let entry = self.files.entry(file).or_default();
            entry.whole += took;
            entry.bytes = number(&span.attributes, "bytes").unwrap_or(entry.bytes);
        } else if span.name == RULE {
            if let Some(rule) = attribute(&span.attributes, "name") {
                let entry = self.rules.entry(rule).or_default();
                entry.0 += took;
                entry.1 += 1;
            }
        } else if self.step.as_ref().is_some_and(|step| step.span == id) {
            let step = self.step.take()?;
            let took = now.duration_since(step.began);
            self.steps.push((step.label, took));
            return Some(format!("{} done in {}", step.label, seconds(took)));
        }
        None
    }

    fn progress(&self, now: Instant) -> String {
        let mut line = match &self.step {
            Some(step) => match step.total {
                // Not every step marks its files one by one.
                Some(total) if step.done == 0 && self.running.values().all(Vec::is_empty) => {
                    format!("{}, {total} in all", step.label)
                }
                Some(total) => format!("{} {} of {total}", step.label, step.done),
                None => format!("{} {}", step.label, step.done),
            },
            None => "between steps".to_string(),
        };
        let mut running: Vec<&Running> = self.running.values().flatten().collect();
        running.sort_by_key(|running| running.began);
        for running in running.iter().take(SHOWN_RUNNING) {
            line.push_str(&format!(
                " | {} {}",
                running.file,
                seconds(now.duration_since(running.began))
            ));
            if let Some(rule) = &running.rule {
                line.push_str(&format!(" in {rule}"));
            }
        }
        if running.len() > SHOWN_RUNNING {
            line.push_str(&format!(" | and {} more", running.len() - SHOWN_RUNNING));
        }
        line
    }

    fn summary(&self, whole: Duration) -> String {
        let mut text = format!("trace: {} in all\n", seconds(whole));
        for (label, took) in &self.steps {
            text.push_str(&format!("  {:>8}  {label}\n", seconds(*took)));
        }
        let steps: Duration = self.steps.iter().map(|(_, took)| *took).sum();
        text.push_str(&format!(
            "  {:>8}  everything between the steps\n",
            seconds(whole.saturating_sub(steps))
        ));

        let mut files: Vec<_> = self.files.iter().collect();
        files.sort_by_key(|(name, time)| (Reverse(time.whole), name.as_str()));
        if !files.is_empty() {
            text.push_str(&format!("slowest of {} files, all steps:\n", files.len()));
        }
        for (name, time) in files.iter().take(SHOWN_SLOWEST) {
            text.push_str(&format!(
                "  {:>8}  {name} ({} KB)\n",
                seconds(time.whole),
                time.bytes / 1000
            ));
        }

        let mut rules: Vec<_> = self.rules.iter().collect();
        rules.sort_by_key(|(name, (took, _))| (Reverse(*took), name.as_str()));
        if !rules.is_empty() {
            text.push_str("slowest rules, added up over all workers:\n");
        }
        for (name, (took, times)) in rules.iter().take(SHOWN_SLOWEST) {
            text.push_str(&format!(
                "  {:>8}  {name} ({times} times)\n",
                seconds(*took)
            ));
        }
        text.truncate(text.trim_end().len());
        text
    }
}

fn attribute(attributes: &[KeyValue], key: &str) -> Option<String> {
    attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.as_str().into_owned())
}

fn number(attributes: &[KeyValue], key: &str) -> Option<i64> {
    attribute(attributes, key)?.parse().ok()
}

fn seconds(time: Duration) -> String {
    format!("{:.1} s", time.as_secs_f64())
}

fn lock(live: &Mutex<Live>) -> MutexGuard<'_, Live> {
    live.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Prints what runs now, once a second, and the summary at the end.
#[derive(Debug)]
struct LiveProcessor {
    live: Arc<Mutex<Live>>,
    began: Instant,
    ticker: Mutex<Option<(Sender<()>, JoinHandle<()>)>>,
}

impl LiveProcessor {
    fn new() -> Self {
        let live = Arc::new(Mutex::new(Live::default()));
        let began = Instant::now();
        let (stop, stopped) = mpsc::channel();
        let ticked = Arc::clone(&live);
        let ticker = std::thread::spawn(move || {
            while stopped.recv_timeout(TICK) == Err(RecvTimeoutError::Timeout) {
                let now = Instant::now();
                let line = lock(&ticked).progress(now);
                say(&format!("[{}] {line}", seconds(now.duration_since(began))));
            }
        });
        Self {
            live,
            began,
            ticker: Mutex::new(Some((stop, ticker))),
        }
    }
}

impl SpanProcessor for LiveProcessor {
    fn on_start(&self, span: &mut Span, _cx: &Context) {
        if !span.is_recording() {
            return;
        }
        if let Some(data) = span.exported_data() {
            lock(&self.live).start(std::thread::current().id(), &data, Instant::now());
        }
    }

    fn on_end(&self, span: SpanData) {
        let now = Instant::now();
        let line = lock(&self.live).end(&span, now);
        if let Some(line) = line {
            say(&format!(
                "[{}] {line}",
                seconds(now.duration_since(self.began))
            ));
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        let ticker = self
            .ticker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some((stop, ticker)) = ticker {
            drop(stop);
            let _ = ticker.join();
            say(&lock(&self.live).summary(self.began.elapsed()));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "live_trace_tests.rs"]
mod tests;
