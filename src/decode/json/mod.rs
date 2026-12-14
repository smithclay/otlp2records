//! Decode canonical JSON directly into the generated OTLP requests.
mod common;
mod normalize;
pub use common::{looks_like_json, DecodeError};
use opentelemetry_proto::tonic::collector::{
    logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
    trace::v1::ExportTraceServiceRequest,
};
use opentelemetry_proto::tonic::metrics::v1::{metric::Data, Exemplar};
use serde::Deserialize;

// Validate before projections and filters can hide an out-of-range timestamp.
fn timestamp(nanos: u64) -> Result<(), DecodeError> {
    if nanos > i64::MAX as u64 {
        return Err(DecodeError::Unsupported(format!(
            "timestamp overflow: {nanos} exceeds i64::MAX"
        )));
    }
    Ok(())
}

// The generated types expect numeric enum values and hexadecimal identifiers.
fn normalized<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, DecodeError> {
    Ok(serde_json::from_value(normalize::normalized_value(body)?)?)
}

// Legacy bytesValue accepts hex before base64, and raw text as a last resort.
// Even valid base64 can be ambiguous. Unicode escapes can hide the key, so
// conservatively send those documents through the compatibility path too.
fn direct<T: serde::de::DeserializeOwned>(body: &[u8]) -> Option<T> {
    if memchr::memmem::find(body, b"bytesValue").is_some()
        || memchr::memmem::find(body, br"\u").is_some()
    {
        return None;
    }
    serde_json::from_slice(body).ok()
}

pub(crate) fn decode_logs_json_request(
    body: &[u8],
) -> Result<ExportLogsServiceRequest, DecodeError> {
    let request: ExportLogsServiceRequest = direct(body).map_or_else(|| normalized(body), Ok)?;
    for record in request
        .resource_logs
        .iter()
        .flat_map(|r| &r.scope_logs)
        .flat_map(|s| &s.log_records)
    {
        timestamp(record.time_unix_nano)?;
        timestamp(record.observed_time_unix_nano)?;
    }
    Ok(request)
}

pub(crate) fn decode_traces_json_request(
    body: &[u8],
) -> Result<ExportTraceServiceRequest, DecodeError> {
    let mut request: ExportTraceServiceRequest =
        direct(body).map_or_else(|| normalized(body), Ok)?;
    for span in request
        .resource_spans
        .iter_mut()
        .flat_map(|r| &mut r.scope_spans)
        .flat_map(|s| &mut s.spans)
    {
        timestamp(span.start_time_unix_nano)?;
        timestamp(span.end_time_unix_nano)?;
        for event in &span.events {
            timestamp(event.time_unix_nano)?;
        }
        // JSON has historically emitted status code 0 for an absent status.
        span.status.get_or_insert_default();
    }
    Ok(request)
}

pub(crate) fn decode_metrics_json_request(
    body: &[u8],
) -> Result<ExportMetricsServiceRequest, DecodeError> {
    let request = decode_metrics(body)?;
    for metric in request
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
    {
        match &metric.data {
            Some(Data::Gauge(g)) => {
                for p in &g.data_points {
                    point_times(p.start_time_unix_nano, p.time_unix_nano, &p.exemplars)?;
                }
            }
            Some(Data::Sum(s)) => {
                for p in &s.data_points {
                    point_times(p.start_time_unix_nano, p.time_unix_nano, &p.exemplars)?;
                }
            }
            Some(Data::Histogram(h)) => {
                for p in &h.data_points {
                    point_times(p.start_time_unix_nano, p.time_unix_nano, &p.exemplars)?;
                }
            }
            Some(Data::ExponentialHistogram(h)) => {
                for p in &h.data_points {
                    point_times(p.start_time_unix_nano, p.time_unix_nano, &p.exemplars)?;
                }
            }
            Some(Data::Summary(_)) | None => (),
        }
    }
    Ok(request)
}

fn point_times(start: u64, end: u64, exemplars: &[Exemplar]) -> Result<(), DecodeError> {
    timestamp(start)?;
    timestamp(end)?;
    for exemplar in exemplars {
        timestamp(exemplar.time_unix_nano)?;
    }
    Ok(())
}

fn decode_metrics(body: &[u8]) -> Result<ExportMetricsServiceRequest, DecodeError> {
    // A failed flattened oneof can also come back as None.
    if let Some(request) = direct::<ExportMetricsServiceRequest>(body) {
        if request
            .resource_metrics
            .iter()
            .flat_map(|r| &r.scope_metrics)
            .flat_map(|s| &s.metrics)
            .all(|m| m.data.is_some())
        {
            return Ok(request);
        }
    }
    // Serde flattens Metric.data into an optional enum. If a known variant
    // still failed after normalization, report its error instead of losing rows.
    let value = normalize::normalized_value(body)?;
    let request = ExportMetricsServiceRequest::deserialize(&value)?;
    for (i, resource) in request.resource_metrics.iter().enumerate() {
        for (j, scope) in resource.scope_metrics.iter().enumerate() {
            for (k, metric) in scope.metrics.iter().enumerate() {
                if metric.data.is_some() {
                    continue;
                }
                let raw = &value["resourceMetrics"][i]["scopeMetrics"][j]["metrics"][k];
                for key in [
                    "gauge",
                    "sum",
                    "histogram",
                    "exponentialHistogram",
                    "summary",
                ] {
                    if !raw[key].is_null() {
                        return Err(DecodeError::Parse(format!(
                            "invalid {key} for metric {}",
                            metric.name
                        )));
                    }
                }
            }
        }
    }
    Ok(request)
}

#[cfg(test)]
mod logs_tests {
    use super::decode_logs_json_request as decode_json_request;

    #[test]
    fn preserves_legacy_byte_encodings() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value;
        let request = decode_json_request(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[
            {"body":{"bytesValue":"deadbeef"}}, {"body":{"bytesValue":"SGVsbG8="}},
            {"body":{"bytesValue":"plain text"}}
        ]}]}]}"#,
        )
        .unwrap();
        let records = &request.resource_logs[0].scope_logs[0].log_records;
        assert_eq!(records.len(), 3);
        for (record, bytes) in
            records
                .iter()
                .zip([&b"\xde\xad\xbe\xef"[..], b"Hello", b"plain text"])
        {
            assert_eq!(
                record.body.as_ref().unwrap().value,
                Some(Value::BytesValue(bytes.to_vec()))
            );
        }
    }

    #[test]
    fn accepts_base64_ids_and_enum_names() {
        let request = decode_json_request(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[
            {"traceId":"CvdlGRbNQ92ESPshHIAxnA==","severityNumber":"SEVERITY_NUMBER_INFO"}
        ]}]}]}"#,
        )
        .unwrap();
        let record = &request.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(record.severity_number, 9);
        assert_eq!(
            const_hex::encode(&record.trace_id),
            "0af7651916cd43dd8448fb211c80319c"
        );
    }

    #[test]
    fn validates_log_timestamps() {
        for value in [r#""-1""#, "1.5", "9223372036854775808"] {
            let body =
                r#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":TIME}]}]}]}"#
                    .replace("TIME", value);
            assert!(decode_json_request(body.as_bytes()).is_err());
        }
    }

    #[test]
    fn decodes_json_request() {
        let body = r#"{
            "resourceLogs": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "svc" } }]},
                "scopeLogs": [{
                    "scope": { "name": "lib", "version": "1" },
                    "logRecords": [{
                        "timeUnixNano": "123",
                        "observedTimeUnixNano": "124",
                        "severityNumber": 9,
                        "severityText": "INFO",
                        "body": { "stringValue": "hello" },
                        "attributes": [{ "key": "k", "value": { "stringValue": "v" } }],
                        "traceId": "0af7651916cd43dd8448eb211c80319c",
                        "spanId": "b7ad6b7169203331",
                        "eventName": "login"
                    }]
                }]
            }]
        }"#;

        let request = decode_json_request(body.as_bytes()).unwrap();
        let record = &request.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(record.severity_number, 9);
        assert_eq!(record.trace_id.len(), 16);
        assert_eq!(record.event_name, "login");
    }
}

#[cfg(test)]
mod traces_tests {
    use super::decode_traces_json_request as decode_json_request;

    #[test]
    fn decodes_json_request() {
        let body = r#"{
            "resourceSpans": [{
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0af7651916cd43dd8448eb211c80319c",
                        "spanId": "b7ad6b7169203331",
                        "name": "test-span",
                        "kind": 2,
                        "startTimeUnixNano": "1000000000",
                        "endTimeUnixNano": "2000000000"
                    }]
                }]
            }]
        }"#;

        let request = decode_json_request(body.as_bytes()).unwrap();
        let span = &request.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(span.name, "test-span");
        assert_eq!(span.status.as_ref().unwrap().code, 0);
        assert_eq!(span.trace_id.len(), 16);
    }
}

#[cfg(test)]
mod metrics_tests {
    use super::decode_metrics_json_request as decode_json_request;

    #[test]
    fn retries_named_temporality_and_rejects_invalid_points() {
        let body = r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"sum":{
            "aggregationTemporality":"AGGREGATION_TEMPORALITY_DELTA",
            "dataPoints":[{"timeUnixNano":"123","asInt":"7"}]
        }}]}]}]}"#;
        let request = decode_json_request(body.as_bytes()).unwrap();
        let metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        let Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum)) = &metric.data
        else {
            panic!("missing sum")
        };
        assert_eq!(sum.aggregation_temporality, 1);
        assert!(decode_json_request(body.replace("123", "-1").as_bytes()).is_err());
    }

    #[test]
    fn decodes_json_gauge_request() {
        let body = r#"{
            "resourceMetrics": [{
                "scopeMetrics": [{
                    "metrics": [{
                        "name": "test.gauge",
                        "gauge": {
                            "dataPoints": [{
                                "timeUnixNano": "1000000000",
                                "asDouble": 42.5
                            }]
                        }
                    }]
                }]
            }]
        }"#;

        let request = decode_json_request(body.as_bytes()).unwrap();
        let metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        assert_eq!(metric.name, "test.gauge");
    }
}
