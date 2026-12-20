use std::{env, error::Error};

use opentelemetry::{global, trace::TracerProvider as _};
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::{
    metrics::SdkMeterProvider, propagation::TraceContextPropagator, resource::Resource,
    trace::SdkTracerProvider,
};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

pub struct TelemetryRuntime {
    trace_provider: Option<SdkTracerProvider>,
    meter_provider: Option<SdkMeterProvider>,
}

fn exporter_enabled(exporter: Option<&str>, endpoint_configured: bool) -> bool {
    endpoint_configured && exporter.is_none_or(|value| value.eq_ignore_ascii_case("otlp"))
}

fn signal_enabled(signal: &str) -> bool {
    let exporter = env::var(format!("OTEL_{signal}_EXPORTER")).ok();
    let endpoint_configured = env::var(format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT")).is_ok()
        || env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok();
    exporter_enabled(exporter.as_deref(), endpoint_configured)
}

impl TelemetryRuntime {
    pub fn initialize(node_id: uuid::Uuid) -> Result<Self, Box<dyn Error>> {
        let service_name = env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "cronferry".into());
        let resource = Resource::builder()
            .with_service_name(service_name)
            .with_attribute(opentelemetry::KeyValue::new(
                "service.instance.id",
                node_id.to_string(),
            ))
            .build();

        let trace_provider = if signal_enabled("TRACES") {
            match SpanExporter::builder().with_http().build() {
                Ok(exporter) => {
                    let provider = SdkTracerProvider::builder()
                        .with_batch_exporter(exporter)
                        .with_resource(resource.clone())
                        .build();
                    global::set_tracer_provider(provider.clone());
                    Some(provider)
                }
                Err(error) => {
                    eprintln!("warning: OpenTelemetry trace exporter disabled: {error}");
                    None
                }
            }
        } else {
            None
        };

        let meter_provider = if signal_enabled("METRICS") {
            match MetricExporter::builder().with_http().build() {
                Ok(exporter) => {
                    let provider = SdkMeterProvider::builder()
                        .with_periodic_exporter(exporter)
                        .with_resource(resource)
                        .build();
                    global::set_meter_provider(provider.clone());
                    Some(provider)
                }
                Err(error) => {
                    eprintln!("warning: OpenTelemetry metrics exporter disabled: {error}");
                    None
                }
            }
        } else {
            None
        };

        global::set_text_map_propagator(TraceContextPropagator::new());
        let local_provider = trace_provider
            .clone()
            .unwrap_or_else(|| SdkTracerProvider::builder().build());
        let otel_layer =
            tracing_opentelemetry::layer().with_tracer(local_provider.tracer("cronferry"));
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

        tracing_subscriber::registry()
            .with(filter)
            .with(otel_layer)
            .with(tracing_subscriber::fmt::layer().json())
            .try_init()?;

        Ok(Self {
            trace_provider,
            meter_provider,
        })
    }

    pub fn shutdown(self) {
        if let Some(provider) = self.meter_provider
            && let Err(error) = provider.shutdown()
        {
            tracing::warn!(%error, "OpenTelemetry metrics shutdown failed");
        }

        if let Some(provider) = self.trace_provider
            && let Err(error) = provider.shutdown()
        {
            tracing::warn!(%error, "OpenTelemetry traces shutdown failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::exporter_enabled;

    #[test]
    fn collector_is_optional_by_default() {
        assert!(!exporter_enabled(None, false));
        assert!(!exporter_enabled(Some("none"), true));
        assert!(!exporter_enabled(Some("console"), true));
        assert!(exporter_enabled(None, true));
        assert!(exporter_enabled(Some("otlp"), true));
    }
}
