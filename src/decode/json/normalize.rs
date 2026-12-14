//! JSON normalization for OTLP canonical JSON format.
//!
//! Converts enum strings to numeric values and validates trace/span IDs.
//! This ensures JSON payloads match the expected OTLP format before decoding.

use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine};
use opentelemetry_proto::tonic::{
    logs::v1::SeverityNumber,
    metrics::v1::AggregationTemporality,
    trace::v1::{span::SpanKind, status::StatusCode},
};
use serde_json::Value as JsonValue;

use super::DecodeError;

/// Counts of skipped metric data points by type.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Default, Clone, Copy)]
pub struct MetricSkipCounts {
    /// Number of histogram data points skipped
    pub histograms: usize,
    /// Number of exponential histogram data points skipped
    pub exponential_histograms: usize,
    /// Number of summary data points skipped
    pub summaries: usize,
}

pub(super) fn normalized_value(body: &[u8]) -> Result<JsonValue, DecodeError> {
    let mut value = serde_json::from_slice(body)?;
    normalise_json_value(&mut value, None)?;
    Ok(value)
}

/// Normalize canonical OTLP JSON to ensure enum strings are numeric.
///
/// This function recursively traverses JSON and converts known enum fields
/// from their string representation to numeric values.
fn normalise_json_value(value: &mut JsonValue, key_hint: Option<&str>) -> Result<(), DecodeError> {
    match value {
        JsonValue::Object(map) => {
            for (key, val) in map.iter_mut() {
                normalise_json_value(val, Some(key.as_str()))?;
            }
            Ok(())
        }
        JsonValue::Array(values) => {
            for item in values.iter_mut() {
                normalise_json_value(item, key_hint)?;
            }
            Ok(())
        }
        JsonValue::String(current) => {
            if let Some(key) = key_hint {
                if let Some(converted) = convert_string_field(key, current)? {
                    *value = converted;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Count skipped metric data points in a JSON payload.
///
/// Returns counts of histogram, exponential histogram, and summary data points
/// that will be skipped during decoding (these types are not currently supported).
#[cfg_attr(not(test), allow(dead_code))]
pub fn count_skipped_metric_data_points(value: &JsonValue) -> MetricSkipCounts {
    let mut counts = MetricSkipCounts::default();
    let resource_metrics = value
        .get("resourceMetrics")
        .or_else(|| value.get("resource_metrics"))
        .and_then(JsonValue::as_array);

    let Some(resource_metrics) = resource_metrics else {
        return counts;
    };

    for resource_metric in resource_metrics {
        let scope_metrics = resource_metric
            .get("scopeMetrics")
            .or_else(|| resource_metric.get("scope_metrics"))
            .and_then(JsonValue::as_array);
        let Some(scope_metrics) = scope_metrics else {
            continue;
        };

        for scope_metric in scope_metrics {
            let metrics = scope_metric.get("metrics").and_then(JsonValue::as_array);
            let Some(metrics) = metrics else {
                continue;
            };

            for metric in metrics {
                counts.histograms += count_metric_points(metric, "histogram", "dataPoints");
                counts.histograms += count_metric_points(metric, "histogram", "data_points");
                counts.exponential_histograms +=
                    count_metric_points(metric, "exponentialHistogram", "dataPoints");
                counts.exponential_histograms +=
                    count_metric_points(metric, "exponential_histogram", "data_points");
                counts.summaries += count_metric_points(metric, "summary", "dataPoints");
                counts.summaries += count_metric_points(metric, "summary", "data_points");
            }
        }
    }

    counts
}

#[cfg_attr(not(test), allow(dead_code))]
fn count_metric_points(metric: &JsonValue, metric_key: &str, points_key: &str) -> usize {
    metric
        .get(metric_key)
        .and_then(|entry| entry.get(points_key))
        .and_then(JsonValue::as_array)
        .map(|points| points.len())
        .unwrap_or(0)
}

/// Convert string field values to their appropriate types.
fn convert_string_field(key: &str, value: &str) -> Result<Option<JsonValue>, DecodeError> {
    if value.is_empty() {
        return Ok(None);
    }

    match key {
        "traceId" | "spanId" | "parentSpanId" | "trace_id" | "span_id" | "parent_span_id" => {
            if const_hex::decode(value).is_err() {
                let bytes = BASE64_STANDARD.decode(value).map_err(|_| {
                    DecodeError::Parse(format!("Failed to decode {key}: expected hex or base64"))
                })?;
                return Ok(Some(JsonValue::String(const_hex::encode(bytes))));
            }
            Ok(None)
        }
        "bytesValue" => {
            if let Ok(bytes) = const_hex::decode(value) {
                return Ok(Some(JsonValue::String(BASE64_STANDARD.encode(bytes))));
            }
            if BASE64_STANDARD.decode(value).is_err() {
                return Ok(Some(JsonValue::String(
                    BASE64_STANDARD.encode(value.as_bytes()),
                )));
            }
            Ok(None)
        }
        "severityNumber" | "severity_number" => {
            Ok(enum_number(value, SeverityNumber::from_str_name))
        }
        "aggregationTemporality" | "aggregation_temporality" => {
            Ok(enum_number(value, AggregationTemporality::from_str_name))
        }
        "kind" => Ok(enum_number(value, SpanKind::from_str_name)),
        "code" => Ok(enum_number(value, StatusCode::from_str_name)),
        _ => Ok(None),
    }
}

fn enum_number<T: Into<i32>>(value: &str, lookup: fn(&str) -> Option<T>) -> Option<JsonValue> {
    lookup(value)
        .map(Into::into)
        .or_else(|| value.parse().ok())
        .map(JsonValue::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_severity_number_string() {
        let json = r#"{"severityNumber": "SEVERITY_NUMBER_INFO"}"#;
        let parsed = normalized_value(json.as_bytes()).unwrap();
        assert_eq!(parsed["severityNumber"], 9);
    }

    #[test]
    fn test_normalize_severity_number_numeric_string() {
        let json = r#"{"severityNumber": "9"}"#;
        let parsed = normalized_value(json.as_bytes()).unwrap();
        assert_eq!(parsed["severityNumber"], 9);
    }

    #[test]
    fn test_normalize_span_kind() {
        let json = r#"{"kind": "SPAN_KIND_SERVER"}"#;
        let parsed = normalized_value(json.as_bytes()).unwrap();
        assert_eq!(parsed["kind"], 2);
    }

    #[test]
    fn test_normalize_status_code() {
        let json = r#"{"code": "STATUS_CODE_ERROR"}"#;
        let parsed = normalized_value(json.as_bytes()).unwrap();
        assert_eq!(parsed["code"], 2);
    }

    #[test]
    fn test_normalize_aggregation_temporality() {
        let json = r#"{"aggregationTemporality": "AGGREGATION_TEMPORALITY_CUMULATIVE"}"#;
        let parsed = normalized_value(json.as_bytes()).unwrap();
        assert_eq!(parsed["aggregationTemporality"], 2);
    }

    #[test]
    fn test_validate_hex_trace_id() {
        let json = r#"{"traceId": "0af7651916cd43dd8448eb211c80319c"}"#;
        let result = normalized_value(json.as_bytes());
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_base64_trace_id() {
        let json = r#"{"traceId": "CvdlGRbNQ92ESPshHIAxnA=="}"#;
        let result = normalized_value(json.as_bytes());
        assert!(result.is_ok());
    }

    #[test]
    fn test_invalid_trace_id() {
        let json = r#"{"traceId": "not-valid-hex-or-base64!!!"}"#;
        let result = normalized_value(json.as_bytes());
        assert!(result.is_err());
    }

    #[test]
    fn test_count_skipped_metrics() {
        let json = r#"{
            "resourceMetrics": [{
                "scopeMetrics": [{
                    "metrics": [
                        {"histogram": {"dataPoints": [1, 2, 3]}},
                        {"summary": {"dataPoints": [1]}},
                        {"exponentialHistogram": {"dataPoints": [1, 2]}}
                    ]
                }]
            }]
        }"#;
        let value: JsonValue = serde_json::from_str(json).unwrap();
        let counts = count_skipped_metric_data_points(&value);
        assert_eq!(counts.histograms, 3);
        assert_eq!(counts.summaries, 1);
        assert_eq!(counts.exponential_histograms, 2);
    }

    #[test]
    fn test_normalize_nested_object() {
        let json = r#"{
            "resourceLogs": [{
                "scopeLogs": [{
                    "logRecords": [{
                        "severityNumber": "SEVERITY_NUMBER_WARN"
                    }]
                }]
            }]
        }"#;
        let parsed = normalized_value(json.as_bytes()).unwrap();
        assert_eq!(
            parsed["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]["severityNumber"],
            13
        );
    }
}
