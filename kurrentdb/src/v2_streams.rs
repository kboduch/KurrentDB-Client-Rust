//! KurrentDB v2 streams protocol: multi-stream atomic append.
use std::collections::HashMap;

use prost::Message;
use prost_types::Value;
use prost_types::value::Kind;
use tonic::Status;

use crate::commands::new_request;
use crate::event_store::client::kurrent_rpc;
use crate::event_store::client::streams_v2::{
    self, SchemaFormat, streams_service_client::StreamsServiceClient,
};
use crate::event_store::client::streams_v2_errors;
use crate::grpc::{GrpcClient, Handle, HyperClient, handle_error};
use crate::options::append_records::AppendRecordsOptions;
use crate::options::multi_stream_append::MultiStreamAppendOptions;
use crate::server_features::Features;
use crate::types::{
    AppendConsistencyViolation, AppendRecordsResult, AppendStreamRequest, AppendStreamResult,
    ConsistencyCheck, ConsistencyViolation, EventData, MultiStreamAppendResult, StreamRecord,
    StreamRevisionState, StreamState,
};

/// Wire representation of `google.rpc.Status` used to decode rich error details.
///
/// The crate's generated `google.rpc.Status` models `details` as a single `Any`,
/// while the gRPC error model uses a repeated field. This type matches the wire
/// format so v2 error details can be decoded correctly.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

pub(crate) fn stream_state_to_raw(state: StreamState) -> crate::Result<i64> {
    StreamRevisionState::from(state).to_raw()
}

pub(crate) fn event_data_to_append_record(
    event: EventData,
    stream: impl Into<String>,
) -> crate::Result<streams_v2::AppendRecord> {
    let record_id = event.id_opt.unwrap_or_else(uuid::Uuid::new_v4).to_string();
    let event_type = event.metadata.get("type").cloned().unwrap_or_default();
    let format = if event
        .metadata
        .get("content-type")
        .map(|value| value.as_str() == "application/json")
        .unwrap_or(false)
    {
        SchemaFormat::Json as i32
    } else {
        SchemaFormat::Bytes as i32
    };

    let properties = metadata_to_properties(event.custom_metadata.as_deref())?;

    Ok(streams_v2::AppendRecord {
        record_id: Some(record_id),
        properties,
        schema: Some(streams_v2::SchemaInfo {
            format,
            name: event_type,
            id: None,
        }),
        data: event.payload,
        stream: stream.into(),
    })
}

pub(crate) fn metadata_to_properties(
    metadata: Option<&[u8]>,
) -> crate::Result<HashMap<String, Value>> {
    let Some(metadata) = metadata else {
        return Ok(HashMap::new());
    };

    if metadata.is_empty() {
        return Ok(HashMap::new());
    }

    let metadata_map: HashMap<String, String> = serde_json::from_slice(metadata).map_err(|e| {
        crate::Error::InternalParsingError(format!(
            "event metadata must be a valid JSON map of string keys to string values: {e}"
        ))
    })?;

    Ok(metadata_map
        .into_iter()
        .map(|(key, value)| {
            (
                key,
                Value {
                    kind: Some(Kind::StringValue(value)),
                },
            )
        })
        .collect())
}

pub(crate) fn append_request_to_proto(
    request: AppendStreamRequest,
) -> crate::Result<streams_v2::AppendRequest> {
    let mut records = Vec::with_capacity(request.events.len());
    for event in request.events {
        records.push(event_data_to_append_record(event, "")?);
    }

    Ok(streams_v2::AppendRequest {
        stream: request.stream_name,
        records,
        expected_revision: Some(stream_state_to_raw(request.expected_stream_state)?),
    })
}

pub(crate) fn ensure_append_records_not_empty(count: usize) -> crate::Result<()> {
    if count == 0 {
        return Err(crate::Error::IllegalStateError(
            "at least one record is required".to_string(),
        ));
    }

    Ok(())
}

fn create_streams_v2_client(handle: Handle) -> StreamsServiceClient<HyperClient> {
    StreamsServiceClient::with_origin(handle.client, handle.uri)
        .max_decoding_message_size(crate::event_store::client::MAX_RECEIVE_MESSAGE_SIZE)
}

pub(crate) fn error_from_v2_status(status: Status) -> crate::Error {
    if let Some(error) = decode_v2_error_details(&status) {
        return error;
    }

    crate::Error::from_grpc(status)
}

fn decode_v2_error_details(status: &Status) -> Option<crate::Error> {
    let rpc_status = RpcStatus::decode(status.details()).ok()?;

    for detail in rpc_status.details {
        if let Some(error) = decode_detail(&detail) {
            return Some(error);
        }
    }

    None
}

fn detail_type_name(type_url: &str) -> &str {
    type_url.rsplit('/').next().unwrap_or(type_url)
}

fn decode_detail(detail: &prost_types::Any) -> Option<crate::Error> {
    match detail_type_name(&detail.type_url) {
        "kurrentdb.protocol.v2.streams.errors.StreamNotFoundErrorDetails"
        | "StreamNotFoundErrorDetails" => Some(crate::Error::ResourceNotFound),
        "kurrentdb.protocol.v2.streams.errors.StreamAlreadyExistsErrorDetails"
        | "StreamAlreadyExistsErrorDetails" => Some(crate::Error::ResourceAlreadyExists),
        "kurrentdb.protocol.v2.streams.errors.StreamDeletedErrorDetails"
        | "StreamDeletedErrorDetails" => {
            let details =
                streams_v2_errors::StreamDeletedErrorDetails::decode(detail.value.as_slice())
                    .ok()?;
            Some(crate::Error::StreamDeleted(details.stream))
        }
        "kurrentdb.protocol.v2.streams.errors.StreamTombstonedErrorDetails"
        | "StreamTombstonedErrorDetails" => {
            let details =
                streams_v2_errors::StreamTombstonedErrorDetails::decode(detail.value.as_slice())
                    .ok()?;
            Some(crate::Error::StreamTombstoned(details.stream))
        }
        "kurrentdb.protocol.v2.streams.errors.StreamRevisionConflictErrorDetails"
        | "StreamRevisionConflictErrorDetails" => {
            let details = streams_v2_errors::StreamRevisionConflictErrorDetails::decode(
                detail.value.as_slice(),
            )
            .ok()?;
            Some(crate::Error::StreamRevisionConflict {
                stream: details.stream,
                expected: StreamRevisionState::from_raw(details.expected_revision),
                actual: StreamRevisionState::from_raw(details.actual_revision),
            })
        }
        "kurrentdb.protocol.v2.streams.errors.AppendRecordSizeExceededErrorDetails"
        | "AppendRecordSizeExceededErrorDetails" => {
            let details = streams_v2_errors::AppendRecordSizeExceededErrorDetails::decode(
                detail.value.as_slice(),
            )
            .ok()?;
            Some(crate::Error::AppendRecordSizeExceeded(Box::new(
                crate::AppendRecordSizeExceeded {
                    stream: details.stream,
                    record_id: details.record_id,
                    size: details.size,
                    max_size: details.max_size,
                },
            )))
        }
        "kurrentdb.protocol.v2.streams.errors.AppendTransactionSizeExceededErrorDetails"
        | "AppendTransactionSizeExceededErrorDetails" => {
            let details = streams_v2_errors::AppendTransactionSizeExceededErrorDetails::decode(
                detail.value.as_slice(),
            )
            .ok()?;
            Some(crate::Error::AppendTransactionSizeExceeded {
                size: details.size,
                max_size: details.max_size,
            })
        }
        "kurrentdb.protocol.v2.streams.errors.StreamAlreadyInAppendSessionErrorDetails"
        | "StreamAlreadyInAppendSessionErrorDetails" => {
            let details = streams_v2_errors::StreamAlreadyInAppendSessionErrorDetails::decode(
                detail.value.as_slice(),
            )
            .ok()?;
            Some(crate::Error::StreamAlreadyInAppendSession(details.stream))
        }
        "kurrentdb.protocol.v2.streams.errors.AppendConsistencyViolationErrorDetails"
        | "AppendConsistencyViolationErrorDetails" => {
            let details = streams_v2_errors::AppendConsistencyViolationErrorDetails::decode(
                detail.value.as_slice(),
            )
            .ok()?;
            let mut violations = Vec::new();
            for violation in details.violations {
                if let Some(streams_v2_errors::consistency_violation::Type::StreamState(state)) =
                    violation.r#type
                {
                    violations.push(ConsistencyViolation {
                        check_index: violation.check_index,
                        stream: state.stream,
                        expected_state: StreamRevisionState::from_raw(state.expected_state),
                        actual_state: StreamRevisionState::from_raw(state.actual_state),
                    });
                }
            }
            Some(crate::Error::AppendConsistencyViolation(Box::new(
                AppendConsistencyViolation { violations },
            )))
        }
        "kurrent.rpc.NotLeaderNodeErrorDetails" | "NotLeaderNodeErrorDetails" => {
            let details =
                kurrent_rpc::NotLeaderNodeErrorDetails::decode(detail.value.as_slice()).ok()?;
            let leader = details.current_leader?;
            if leader.host.is_empty() || leader.port <= 0 {
                return None;
            }
            let port = u32::try_from(leader.port).ok()?;
            Some(crate::Error::NotLeaderException(crate::Endpoint {
                host: leader.host,
                port,
            }))
        }
        _ => None,
    }
}

/// Appends events to multiple streams atomically using the v2 `AppendSession` RPC.
pub async fn multi_stream_append(
    connection: &GrpcClient,
    options: &MultiStreamAppendOptions,
    requests: impl IntoIterator<Item = AppendStreamRequest>,
) -> crate::Result<MultiStreamAppendResult> {
    let proto_requests = requests
        .into_iter()
        .map(append_request_to_proto)
        .collect::<crate::Result<Vec<_>>>()?;

    let handle = connection.current_selected_node().await?;
    let handle_id = handle.id();

    if !handle.supports_feature(Features::MULTI_STREAM_APPEND) {
        return Err(crate::Error::UnsupportedFeature);
    }

    let payload = async_stream::stream! {
        for request in proto_requests {
            yield request;
        }
    };

    let req = new_request(connection.connection_settings(), options, payload);
    let mut client = create_streams_v2_client(handle);
    let resp = match client.append_session(req).await {
        Err(e) => {
            let e = error_from_v2_status(e);
            handle_error(&connection.sender, handle_id, &e);
            return Err(e);
        }
        Ok(resp) => resp.into_inner(),
    };

    Ok(MultiStreamAppendResult {
        position: resp.position,
        responses: resp
            .output
            .into_iter()
            .map(|output| AppendStreamResult {
                stream: output.stream,
                stream_revision: output.stream_revision,
            })
            .collect(),
    })
}

/// Appends records to one or more streams atomically, optionally evaluating
/// cross-stream consistency checks before commit.
pub async fn append_records(
    connection: &GrpcClient,
    options: &AppendRecordsOptions,
    records: impl IntoIterator<Item = StreamRecord>,
    checks: impl IntoIterator<Item = ConsistencyCheck>,
) -> crate::Result<AppendRecordsResult> {
    let mut proto_records = Vec::new();
    for record in records {
        proto_records.push(event_data_to_append_record(record.event, record.stream)?);
    }

    ensure_append_records_not_empty(proto_records.len())?;

    let mut proto_checks = Vec::new();
    for check in checks {
        match check {
            ConsistencyCheck::StreamState {
                stream,
                expected_state,
            } => {
                proto_checks.push(streams_v2::ConsistencyCheck {
                    r#type: Some(streams_v2::consistency_check::Type::StreamState(
                        streams_v2::consistency_check::StreamStateCheck {
                            stream,
                            expected_state: Some(expected_state.to_raw()?),
                        },
                    )),
                });
            }
        }
    }

    let handle = connection.current_selected_node().await?;
    let handle_id = handle.id();

    if !handle.supports_feature(Features::APPEND_RECORDS) {
        return Err(crate::Error::UnsupportedFeature);
    }

    let request = streams_v2::AppendRecordsRequest {
        records: proto_records,
        checks: proto_checks,
    };
    let req = new_request(connection.connection_settings(), options, request);
    let mut client = create_streams_v2_client(handle);
    let resp = match client.append_records(req).await {
        Err(e) => {
            let e = error_from_v2_status(e);
            handle_error(&connection.sender, handle_id, &e);
            return Err(e);
        }
        Ok(resp) => resp.into_inner(),
    };

    Ok(AppendRecordsResult {
        position: resp.position,
        responses: resp
            .revisions
            .into_iter()
            .map(|revision| AppendStreamResult {
                stream: revision.stream,
                stream_revision: revision.revision,
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::StreamState;
    use bytes::Bytes;
    use prost::Message;
    use tonic::Code;

    fn json_event(event_type: &str) -> EventData {
        EventData::json(event_type, &serde_json::json!({"ok": true})).unwrap()
    }

    #[test]
    fn stream_state_maps_to_v2_expected_revision_constants() {
        assert_eq!(stream_state_to_raw(StreamState::Any).unwrap(), -2);
        assert_eq!(stream_state_to_raw(StreamState::NoStream).unwrap(), -1);
        assert_eq!(stream_state_to_raw(StreamState::StreamExists).unwrap(), -4);
        assert_eq!(
            stream_state_to_raw(StreamState::StreamRevision(7)).unwrap(),
            7
        );
        assert_eq!(
            stream_state_to_raw(StreamState::StreamRevision(0)).unwrap(),
            0
        );
    }

    #[test]
    fn stream_revision_above_i64_max_is_rejected() {
        let err = stream_state_to_raw(StreamState::StreamRevision(u64::MAX)).unwrap_err();
        assert!(matches!(err, crate::Error::IllegalStateError(_)));
        let err = StreamRevisionState::StreamRevision(u64::MAX)
            .to_raw()
            .unwrap_err();
        assert!(matches!(err, crate::Error::IllegalStateError(_)));
    }

    #[test]
    fn stream_revision_state_round_trips_sentinels() {
        for value in [-6, -5, -4, -2, -1, 0, 12] {
            assert_eq!(
                StreamRevisionState::from_raw(value).to_raw().unwrap(),
                value
            );
        }
    }

    #[test]
    fn unknown_negative_revision_is_not_treated_as_a_stream_revision() {
        assert_eq!(
            StreamRevisionState::from_raw(-3),
            StreamRevisionState::Unknown(-3)
        );
        assert_eq!(
            StreamRevisionState::from_raw(-10),
            StreamRevisionState::Unknown(-10)
        );
        assert!(!matches!(
            StreamRevisionState::from_raw(-3),
            StreamRevisionState::StreamRevision(_)
        ));
    }

    #[test]
    fn empty_append_inputs_are_handled() {
        let request = AppendStreamRequest::new("orders", Vec::<EventData>::new());
        let proto = append_request_to_proto(request).unwrap();
        assert!(proto.records.is_empty());
        assert_eq!(proto.expected_revision, Some(-2));

        assert!(metadata_to_properties(None).unwrap().is_empty());
        assert!(metadata_to_properties(Some(&[])).unwrap().is_empty());

        let err = ensure_append_records_not_empty(0).unwrap_err();
        match err {
            crate::Error::IllegalStateError(message) => {
                assert_eq!(message, "at least one record is required");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert!(ensure_append_records_not_empty(1).is_ok());
    }

    #[test]
    fn json_event_maps_to_append_record_with_schema_and_id() {
        let id = uuid::Uuid::new_v4();
        let event = json_event("OrderCreated").id(id);
        let record = event_data_to_append_record(event, "orders").unwrap();

        assert_eq!(record.record_id.as_deref(), Some(id.to_string().as_str()));
        assert_eq!(record.stream, "orders");
        let schema = record.schema.expect("schema");
        assert_eq!(schema.format, SchemaFormat::Json as i32);
        assert_eq!(schema.name, "OrderCreated");
        assert!(record.properties.is_empty());
    }

    #[test]
    fn binary_event_uses_bytes_schema_format() {
        let event = EventData::binary("RawBytes", Bytes::from_static(b"abc"));
        let record = event_data_to_append_record(event, "").unwrap();
        let schema = record.schema.expect("schema");
        assert_eq!(schema.format, SchemaFormat::Bytes as i32);
        assert_eq!(schema.name, "RawBytes");
        assert_eq!(record.data.as_ref(), b"abc");
    }

    #[test]
    fn json_string_metadata_maps_to_string_properties() {
        let event = json_event("OrderCreated")
            .metadata_as_json(&serde_json::json!({"tenant": "acme", "source": "api"}))
            .unwrap();
        let record = event_data_to_append_record(event, "").unwrap();

        assert_eq!(
            record
                .properties
                .get("tenant")
                .and_then(|v| v.kind.as_ref()),
            Some(&Kind::StringValue("acme".to_string()))
        );
        assert_eq!(
            record
                .properties
                .get("source")
                .and_then(|v| v.kind.as_ref()),
            Some(&Kind::StringValue("api".to_string()))
        );
    }

    #[test]
    fn non_string_json_metadata_is_rejected() {
        let event = json_event("OrderCreated")
            .metadata_as_json(&serde_json::json!({"flag": true}))
            .unwrap();
        let err = event_data_to_append_record(event, "").unwrap_err();
        match err {
            crate::Error::InternalParsingError(message) => {
                assert!(message.contains("JSON map of string keys to string values"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn binary_metadata_is_rejected() {
        let event = json_event("OrderCreated").metadata(Bytes::from_static(&[1, 2, 3, 4]));
        let err = event_data_to_append_record(event, "").unwrap_err();
        assert!(matches!(err, crate::Error::InternalParsingError(_)));
    }

    #[test]
    fn append_stream_request_sets_expected_revision() {
        let request = AppendStreamRequest::new("orders", vec![json_event("OrderCreated")])
            .expected_stream_state(StreamState::NoStream);
        let proto = append_request_to_proto(request).unwrap();
        assert_eq!(proto.stream, "orders");
        assert_eq!(proto.expected_revision, Some(-1));
        assert_eq!(proto.records.len(), 1);
    }

    fn encode_status_with_detail(type_url: &str, value: Vec<u8>) -> Status {
        let rpc_status = RpcStatus {
            code: Code::FailedPrecondition as i32,
            message: "append failed".to_string(),
            details: vec![prost_types::Any {
                type_url: type_url.to_string(),
                value,
            }],
        };
        Status::with_details(
            Code::FailedPrecondition,
            "append failed",
            rpc_status.encode_to_vec().into(),
        )
    }

    #[test]
    fn decodes_stream_revision_conflict_details() {
        let details = streams_v2_errors::StreamRevisionConflictErrorDetails {
            stream: "orders".to_string(),
            expected_revision: -1,
            actual_revision: 9,
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.StreamRevisionConflictErrorDetails",
            details.encode_to_vec(),
        );

        match error_from_v2_status(status) {
            crate::Error::StreamRevisionConflict {
                stream,
                expected,
                actual,
            } => {
                assert_eq!(stream, "orders");
                assert_eq!(expected, StreamRevisionState::NoStream);
                assert_eq!(actual, StreamRevisionState::StreamRevision(9));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn decodes_remaining_stream_error_details() {
        let not_found = streams_v2_errors::StreamNotFoundErrorDetails {
            stream: "missing".to_string(),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.StreamNotFoundErrorDetails",
            not_found.encode_to_vec(),
        );
        assert!(matches!(
            error_from_v2_status(status),
            crate::Error::ResourceNotFound
        ));

        let exists = streams_v2_errors::StreamAlreadyExistsErrorDetails {
            stream: "orders".to_string(),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.StreamAlreadyExistsErrorDetails",
            exists.encode_to_vec(),
        );
        assert!(matches!(
            error_from_v2_status(status),
            crate::Error::ResourceAlreadyExists
        ));

        let deleted = streams_v2_errors::StreamDeletedErrorDetails {
            stream: "gone".to_string(),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.StreamDeletedErrorDetails",
            deleted.encode_to_vec(),
        );
        match error_from_v2_status(status) {
            crate::Error::StreamDeleted(stream) => assert_eq!(stream, "gone"),
            other => panic!("unexpected error: {other:?}"),
        }

        let duplicate = streams_v2_errors::StreamAlreadyInAppendSessionErrorDetails {
            stream: "orders".to_string(),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.StreamAlreadyInAppendSessionErrorDetails",
            duplicate.encode_to_vec(),
        );
        match error_from_v2_status(status) {
            crate::Error::StreamAlreadyInAppendSession(stream) => assert_eq!(stream, "orders"),
            other => panic!("unexpected error: {other:?}"),
        }

        let size = streams_v2_errors::AppendTransactionSizeExceededErrorDetails {
            size: 50,
            max_size: 10,
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.AppendTransactionSizeExceededErrorDetails",
            size.encode_to_vec(),
        );
        match error_from_v2_status(status) {
            crate::Error::AppendTransactionSizeExceeded { size, max_size } => {
                assert_eq!(size, 50);
                assert_eq!(max_size, 10);
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn decodes_not_leader_node_error_details() {
        let details = kurrent_rpc::NotLeaderNodeErrorDetails {
            current_leader: Some(kurrent_rpc::not_leader_node_error_details::NodeInfo {
                host: "leader.local".to_string(),
                port: 2113,
                node_id: Some("node-1".to_string()),
            }),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrent.rpc.NotLeaderNodeErrorDetails",
            details.encode_to_vec(),
        );
        match error_from_v2_status(status) {
            crate::Error::NotLeaderException(endpoint) => {
                assert_eq!(endpoint.host, "leader.local");
                assert_eq!(endpoint.port, 2113);
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn rejects_incomplete_not_leader_node_error_details() {
        let missing_leader = kurrent_rpc::NotLeaderNodeErrorDetails {
            current_leader: None,
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrent.rpc.NotLeaderNodeErrorDetails",
            missing_leader.encode_to_vec(),
        );
        assert!(!matches!(
            error_from_v2_status(status),
            crate::Error::NotLeaderException(_)
        ));

        let empty_host = kurrent_rpc::NotLeaderNodeErrorDetails {
            current_leader: Some(kurrent_rpc::not_leader_node_error_details::NodeInfo {
                host: String::new(),
                port: 2113,
                node_id: None,
            }),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrent.rpc.NotLeaderNodeErrorDetails",
            empty_host.encode_to_vec(),
        );
        assert!(!matches!(
            error_from_v2_status(status),
            crate::Error::NotLeaderException(_)
        ));

        let zero_port = kurrent_rpc::NotLeaderNodeErrorDetails {
            current_leader: Some(kurrent_rpc::not_leader_node_error_details::NodeInfo {
                host: "leader.local".to_string(),
                port: 0,
                node_id: None,
            }),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrent.rpc.NotLeaderNodeErrorDetails",
            zero_port.encode_to_vec(),
        );
        assert!(!matches!(
            error_from_v2_status(status),
            crate::Error::NotLeaderException(_)
        ));
    }

    #[test]
    fn decodes_tombstoned_and_size_limit_details() {
        let tombstoned = streams_v2_errors::StreamTombstonedErrorDetails {
            stream: "gone".to_string(),
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.StreamTombstonedErrorDetails",
            tombstoned.encode_to_vec(),
        );
        match error_from_v2_status(status) {
            crate::Error::StreamTombstoned(stream) => assert_eq!(stream, "gone"),
            other => panic!("unexpected error: {other:?}"),
        }

        let size = streams_v2_errors::AppendRecordSizeExceededErrorDetails {
            stream: "orders".to_string(),
            record_id: "abc".to_string(),
            size: 20,
            max_size: 10,
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.AppendRecordSizeExceededErrorDetails",
            size.encode_to_vec(),
        );
        match error_from_v2_status(status) {
            crate::Error::AppendRecordSizeExceeded(details) => {
                assert_eq!(details.stream, "orders");
                assert_eq!(details.record_id, "abc");
                assert_eq!(details.size, 20);
                assert_eq!(details.max_size, 10);
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn decodes_consistency_violation_details() {
        let details = streams_v2_errors::AppendConsistencyViolationErrorDetails {
            violations: vec![streams_v2_errors::ConsistencyViolation {
                check_index: 1,
                r#type: Some(streams_v2_errors::consistency_violation::Type::StreamState(
                    streams_v2_errors::consistency_violation::StreamStateViolation {
                        stream: "inventory".to_string(),
                        expected_state: -4,
                        actual_state: -1,
                    },
                )),
            }],
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.AppendConsistencyViolationErrorDetails",
            details.encode_to_vec(),
        );

        match error_from_v2_status(status) {
            crate::Error::AppendConsistencyViolation(error) => {
                assert_eq!(error.violations.len(), 1);
                assert_eq!(error.violations[0].check_index, 1);
                assert_eq!(error.violations[0].stream, "inventory");
                assert_eq!(
                    error.violations[0].expected_state,
                    StreamRevisionState::StreamExists
                );
                assert_eq!(
                    error.violations[0].actual_state,
                    StreamRevisionState::NoStream
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn decodes_multiple_consistency_violations() {
        let details = streams_v2_errors::AppendConsistencyViolationErrorDetails {
            violations: vec![
                streams_v2_errors::ConsistencyViolation {
                    check_index: 0,
                    r#type: Some(streams_v2_errors::consistency_violation::Type::StreamState(
                        streams_v2_errors::consistency_violation::StreamStateViolation {
                            stream: "orders".to_string(),
                            expected_state: -1,
                            actual_state: 0,
                        },
                    )),
                },
                streams_v2_errors::ConsistencyViolation {
                    check_index: 2,
                    r#type: Some(streams_v2_errors::consistency_violation::Type::StreamState(
                        streams_v2_errors::consistency_violation::StreamStateViolation {
                            stream: "inventory".to_string(),
                            expected_state: 4,
                            actual_state: -5,
                        },
                    )),
                },
            ],
        };
        let status = encode_status_with_detail(
            "type.googleapis.com/kurrentdb.protocol.v2.streams.errors.AppendConsistencyViolationErrorDetails",
            details.encode_to_vec(),
        );

        match error_from_v2_status(status) {
            crate::Error::AppendConsistencyViolation(error) => {
                assert_eq!(error.violations.len(), 2);
                assert_eq!(error.violations[0].check_index, 0);
                assert_eq!(error.violations[0].stream, "orders");
                assert_eq!(
                    error.violations[0].expected_state,
                    StreamRevisionState::NoStream
                );
                assert_eq!(
                    error.violations[0].actual_state,
                    StreamRevisionState::StreamRevision(0)
                );
                assert_eq!(error.violations[1].check_index, 2);
                assert_eq!(error.violations[1].stream, "inventory");
                assert_eq!(
                    error.violations[1].expected_state,
                    StreamRevisionState::StreamRevision(4)
                );
                assert_eq!(
                    error.violations[1].actual_state,
                    StreamRevisionState::Deleted
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn falls_back_to_generic_grpc_mapping_without_details() {
        let status = Status::new(Code::Unimplemented, "missing method");
        assert!(matches!(
            error_from_v2_status(status),
            crate::Error::UnsupportedFeature
        ));
    }
}
