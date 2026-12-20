use std::sync::OnceLock;

use opentelemetry::{
    KeyValue, global,
    metrics::{Counter, Histogram, UpDownCounter},
};

struct Instruments {
    requests: Counter<u64>,
    request_duration: Histogram<f64>,
    cache_reloads: Counter<u64>,
    scheduler_delay: Histogram<f64>,
    executions: Counter<u64>,
    execution_duration: Histogram<f64>,
    active_executions: UpDownCounter<i64>,
    recoveries: Counter<u64>,
}

fn instruments() -> &'static Instruments {
    static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();
    INSTRUMENTS.get_or_init(|| {
        let meter = global::meter("cronferry");
        Instruments {
            requests: meter.u64_counter("cronferry.http.server.requests").build(),
            request_duration: meter
                .f64_histogram("cronferry.http.server.duration")
                .with_unit("s")
                .build(),
            cache_reloads: meter
                .u64_counter("cronferry.scheduler.cache.reloads")
                .build(),
            scheduler_delay: meter
                .f64_histogram("cronferry.scheduler.delay")
                .with_unit("s")
                .build(),
            executions: meter.u64_counter("cronferry.executions").build(),
            execution_duration: meter
                .f64_histogram("cronferry.execution.duration")
                .with_unit("s")
                .build(),
            active_executions: meter
                .i64_up_down_counter("cronferry.execution.active")
                .build(),
            recoveries: meter.u64_counter("cronferry.execution.recoveries").build(),
        }
    })
}

pub fn request(status: u16, elapsed_seconds: f64) {
    let attributes = [KeyValue::new(
        "http.response.status_class",
        format!("{}xx", status / 100),
    )];
    instruments().requests.add(1, &attributes);
    instruments()
        .request_duration
        .record(elapsed_seconds, &attributes);
}

pub fn cache_reload(success: bool) {
    instruments().cache_reloads.add(
        1,
        &[KeyValue::new(
            "result",
            if success { "success" } else { "failure" },
        )],
    );
}

pub fn scheduler_delay(seconds: f64) {
    instruments().scheduler_delay.record(seconds.max(0.0), &[]);
}

pub fn execution(outcome: &'static str, seconds: f64) {
    let attributes = [KeyValue::new("outcome", outcome)];
    instruments().executions.add(1, &attributes);
    instruments()
        .execution_duration
        .record(seconds.max(0.0), &attributes);
}

pub fn active_execution(delta: i64) {
    instruments().active_executions.add(delta, &[]);
}

pub fn recovery(kind: &'static str) {
    instruments()
        .recoveries
        .add(1, &[KeyValue::new("kind", kind)]);
}
