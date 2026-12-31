pub mod attribute;
pub mod log;
pub mod resource;
pub mod scope;
pub mod severity;
pub mod trace;

pub use attribute::{Attribute, AttributeValue, write_attributes_json_into};
pub use log::LogRecord;
pub use resource::Resource;
pub use scope::InstrumentationScope;
pub use severity::Severity;
pub use trace::{SpanEvent, SpanKind, SpanLink, SpanRecord, SpanStatus, StatusCode};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn severity_display_matches_base_levels() {
        assert_eq!(Severity::Unspecified.as_str(), "UNSPECIFIED");
        assert_eq!(Severity::Trace.to_string(), "TRACE");
        assert_eq!(Severity::Debug.to_string(), "DEBUG");
        assert_eq!(Severity::Info.to_string(), "INFO");
        assert_eq!(Severity::Warn.to_string(), "WARN");
        assert_eq!(Severity::Error.to_string(), "ERROR");
        assert_eq!(Severity::Fatal.to_string(), "FATAL");
    }

    #[test]
    fn severity_discriminants_match_otlp_numbers() {
        assert_eq!(Severity::Unspecified as u8, 0);
        assert_eq!(Severity::Trace as u8, 1);
        assert_eq!(Severity::Debug as u8, 5);
        assert_eq!(Severity::Info as u8, 9);
        assert_eq!(Severity::Warn as u8, 13);
        assert_eq!(Severity::Error as u8, 17);
        assert_eq!(Severity::Fatal as u8, 21);
        assert_eq!(Severity::Fatal4 as u8, 24);
    }

    #[test]
    fn attribute_value_accessors() {
        let value = AttributeValue::from(42_i64);
        assert_eq!(value.as_int(), Some(42));
        assert_eq!(value.as_str(), None);

        let text = AttributeValue::from("api");
        assert_eq!(text.as_str(), Some("api"));

        assert_eq!(AttributeValue::default(), AttributeValue::Null);
    }

    #[test]
    fn resource_attribute_lookup() {
        let resource = Resource::new(vec![
            ("service.name", "checkout").into(),
            ("host.name", "node-1").into(),
            ("retries", 3_i64).into(),
        ]);

        assert_eq!(resource.service_name(), "checkout");
        assert_eq!(resource.host_name(), "node-1");
        assert_eq!(
            resource.get("retries").and_then(AttributeValue::as_int),
            Some(3)
        );
        assert_eq!(Resource::default().service_name(), "");
    }

    #[test]
    fn duplicate_resource_keys_resolve_to_the_last_like_the_canonical_json() {
        let resource = Resource::new(vec![
            ("service.name", "first").into(),
            ("service.name", "last").into(),
            ("host.name", "node-a").into(),
            ("host.name", "node-b").into(),
        ]);

        assert_eq!(resource.service_name(), "last");
        assert_eq!(resource.host_name(), "node-b");

        let mut json = String::new();
        write_attributes_json_into(&resource.attributes, &mut Vec::new(), &mut json);
        assert_eq!(json, r#"{"host.name":"node-b","service.name":"last"}"#);
    }

    #[test]
    fn record_trace_context_presence() {
        let mut record = LogRecord {
            time_unix_nano: 1_000,
            observed_time_unix_nano: -2_000,
            ..LogRecord::default()
        };
        assert!(!record.has_trace_context());

        record.trace_id = [7; 16];
        assert!(record.has_trace());
        assert!(!record.has_trace_context());

        record.span_id = [9; 8];
        assert!(record.has_trace_context());
    }

    #[test]
    fn span_kind_maps_known_otlp_numbers_and_rejects_unknown_ones() {
        assert_eq!(SpanKind::from_u8(0), Some(SpanKind::Unspecified));
        assert_eq!(SpanKind::from_u8(1), Some(SpanKind::Internal));
        assert_eq!(SpanKind::from_u8(5), Some(SpanKind::Consumer));
        assert_eq!(SpanKind::from_u8(6), None);
        assert_eq!(SpanKind::Server.as_str(), "SPAN_KIND_SERVER");
    }

    #[test]
    fn status_code_maps_known_otlp_numbers_and_rejects_unknown_ones() {
        assert_eq!(StatusCode::from_u8(0), Some(StatusCode::Unset));
        assert_eq!(StatusCode::from_u8(1), Some(StatusCode::Ok));
        assert_eq!(StatusCode::from_u8(2), Some(StatusCode::Error));
        assert_eq!(StatusCode::from_u8(3), None);
        assert_eq!(StatusCode::Error.as_str(), "STATUS_CODE_ERROR");
    }

    #[test]
    fn span_record_tracks_presence_and_shares_the_empty_scope() {
        let mut record = SpanRecord::default();
        assert!(!record.has_trace());
        assert!(!record.has_span());
        assert!(!record.has_parent_span());

        let other = SpanRecord::default();
        assert!(Arc::ptr_eq(&record.scope, &other.scope));
        assert_eq!(record.scope.name(), "");
        assert_eq!(record.kind, SpanKind::Unspecified);
        assert_eq!(record.status.code, StatusCode::Unset);

        record.trace_id = [1; 16];
        record.span_id = [2; 8];
        record.parent_span_id = [3; 8];
        assert!(record.has_trace());
        assert!(record.has_span());
        assert!(record.has_parent_span());
    }

    #[test]
    fn span_events_and_links_serialize_to_canonical_json() {
        let event = SpanEvent {
            time_unix_nano: 150,
            name: "cache.miss".to_owned(),
            attributes: vec![
                ("z", 1_i64).into(),
                ("a", "x".to_owned()).into(),
                ("z", 2_i64).into(),
            ],
            dropped_attributes_count: 1,
        };
        assert_eq!(
            serde_json::to_string(&event).expect("event serializes"),
            r#"{"attributes":{"a":"x","z":2},"dropped_attributes_count":1,"name":"cache.miss","time_unix_nano":150}"#
        );

        let valid_link = SpanLink {
            trace_id: [0xab; 16],
            span_id: [0xcd; 8],
            trace_state: "v=1".to_owned(),
            attributes: vec![("rel", "follows").into()],
            dropped_attributes_count: 2,
            flags: 1,
        };
        assert_eq!(
            serde_json::to_string(&valid_link).expect("link serializes"),
            format!(
                r#"{{"attributes":{{"rel":"follows"}},"dropped_attributes_count":2,"flags":1,"span_id":"{}","trace_id":"{}","trace_state":"v=1"}}"#,
                "cd".repeat(8),
                "ab".repeat(16)
            )
        );

        let empty_link = SpanLink {
            trace_id: [0; 16],
            span_id: [0; 8],
            trace_state: String::new(),
            attributes: Vec::new(),
            dropped_attributes_count: 0,
            flags: 0,
        };
        assert_eq!(
            serde_json::to_string(&empty_link).expect("link serializes"),
            r#"{"attributes":{},"dropped_attributes_count":0,"flags":0,"span_id":null,"trace_id":null,"trace_state":""}"#
        );
    }
}
