use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::*;
#[cfg(feature = "spooling")]
use crate::error::Error;
#[cfg(feature = "spooling")]
use crate::spooling::{decode_inline_segment, Segment};
use crate::Trino;

/// Query result data can be either Direct (inline array) or Spooled (compressed segments)
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(untagged)]
pub enum QueryResultData<T: Trino> {
    // Spooled protocol: data is an object with encoding and segments
    Spooled(SpooledData),
    // Direct protocol: data is a simple JSON array
    #[serde(bound(deserialize = "Vec<T>: Deserialize<'de>"))]
    Direct(Vec<T>),
}

impl<T> QueryResultData<T>
where
    T: Trino,
    for<'de> T: serde::Deserialize<'de>,
{
    /// Convert into Vec for both Direct and Spooled variants
    pub fn into_vec(self) -> Vec<T> {
        match self {
            QueryResultData::Direct(data) => data,
            #[cfg(feature = "spooling")]
            QueryResultData::Spooled(spooled) => spooled.parse_segments().unwrap_or_else(|e| {
                tracing::error!("Failed to parse spooled segments: {}", e);
                Vec::new()
            }),
            #[cfg(not(feature = "spooling"))]
            QueryResultData::Spooled(_) => {
                panic!("Spooling feature not enabled")
            }
        }
    }
}

/// Spooled data contains encoding format and segment references
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SpooledData {
    pub encoding: String,
    #[cfg(feature = "spooling")]
    pub segments: Vec<Segment>,
}

#[cfg(feature = "spooling")]
impl SpooledData {
    /// Parse all segments and return the rows
    fn parse_segments<T>(&self) -> Result<Vec<T>, Error>
    where
        for<'de> T: Trino + serde::Deserialize<'de>,
    {
        let mut all_rows = Vec::new();

        for (idx, segment) in self.segments.iter().enumerate() {
            match segment {
                Segment::Inlined { data, metadata, .. } => {
                    let size = metadata
                        .uncompressed_size()
                        .and_then(|size| usize::try_from(size).ok());
                    let decompressed = decode_inline_segment(data, &self.encoding, size)?;
                    let rows: Vec<T> = serde_json::from_str(&decompressed).map_err(|e| {
                        Error::Decode(format!("Failed to parse segment {} JSON: {}", idx, e))
                    })?;
                    all_rows.reserve(rows.len());
                    for row in rows {
                        all_rows.push(row);
                    }
                }
                Segment::Spooled { .. } => {
                    return Err(Error::Protocol(
                        "Remote spooled segments not supported in this code path. Use Client::get_all() instead.".to_string(),
                    ));
                }
            }
        }

        Ok(all_rows)
    }
}

/// Metadata about spooled data segments
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DataAttributes {
    pub rows_count: Option<u64>,
    pub segment_size: Option<u64>,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

/// Trino query result
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryResult<T: Trino> {
    pub id: String,
    pub info_uri: String,
    pub partial_cancel_uri: Option<String>,
    pub next_uri: Option<String>,

    pub columns: Option<Vec<Column>>,

    #[serde(bound(deserialize = "Option<QueryResultData<T>>: Deserialize<'de>"))]
    pub data: Option<QueryResultData<T>>,

    pub error: Option<QueryError>,

    /// Both are informational, and defaulted for the reason [`Stat`] documents:
    /// a page that reports no statistics and raises no warnings still carries
    /// the rows, the error and the `nextUri` that decide what happens next.
    /// `id` and `info_uri` stay required, a page identifying no query is
    /// malformed, and `id` is what [`Client::cancel`](crate::Client::cancel)
    /// needs.
    #[serde(default)]
    pub stats: Stat,
    #[serde(default)]
    pub warnings: Vec<Warning>,

    pub update_type: Option<String>,
    pub update_count: Option<u64>,
}

#[cfg(test)]
#[cfg(feature = "spooling")]
mod tests {
    use super::*;
    use crate::Row;
    use base64::prelude::*;

    /// A minimal well-formed page: the fields that identify the query, and
    /// nothing that is only reported for observability.
    const MINIMAL_PAGE: &str = r#"{
        "id": "20260801_000000_00000_abcde",
        "infoUri": "http://coordinator/ui/query.html",
        "stats": {"state": "FINISHED", "queued": false, "scheduled": false,
                  "nodes": 0, "totalSplits": 0, "queuedSplits": 0,
                  "runningSplits": 0, "completedSplits": 0, "cpuTimeMillis": 0,
                  "wallTimeMillis": 0, "queuedTimeMillis": 0,
                  "elapsedTimeMillis": 0, "processedRows": 0,
                  "processedBytes": 0, "peakMemoryBytes": 0, "spilledBytes": 0}
    }"#;

    // `warnings` carries nothing the client acts on, so a producer that omits
    // it must not fail the whole query. Trino always sends it; a gateway,
    // proxy or test double in front of one need not.
    #[test]
    fn query_result_decodes_when_warnings_is_absent() {
        let res: QueryResult<Row> =
            serde_json::from_str(MINIMAL_PAGE).expect("a page without warnings decodes");
        assert!(res.warnings.is_empty());
    }

    // `stats` is reported for observability and read by nobody, so the same
    // applies to the whole object.
    #[test]
    fn query_result_decodes_when_stats_is_absent() {
        let json = r#"{"id": "q", "infoUri": "http://c/ui", "warnings": []}"#;
        let res: QueryResult<Row> =
            serde_json::from_str(json).expect("a page without stats decodes");
        assert_eq!(res.stats.state, "");
    }

    // A page that identifies no query is genuinely malformed: `id` is what
    // `Client::cancel` needs, so this one must keep failing.
    #[test]
    fn query_result_still_requires_the_query_id() {
        let json = r#"{"infoUri": "http://c/ui", "warnings": []}"#;
        assert!(serde_json::from_str::<QueryResult<Row>>(json).is_err());
    }

    #[test]
    fn test_parse_segments_multiple_inline() {
        let rows_json1 = r#"[["alice",1],["bob",2]]"#;
        let rows_json2 = r#"[["charlie",3]]"#;

        let encoded1 = BASE64_STANDARD.encode(rows_json1.as_bytes());
        let encoded2 = BASE64_STANDARD.encode(rows_json2.as_bytes());

        let segment1_json = format!(
            r#"{{"type":"inline","data":"{}","metadata":{{}}}}"#,
            encoded1
        );
        let segment2_json = format!(
            r#"{{"type":"inline","data":"{}","metadata":{{}}}}"#,
            encoded2
        );

        let segment1: Segment = serde_json::from_str(&segment1_json).unwrap();
        let segment2: Segment = serde_json::from_str(&segment2_json).unwrap();

        let spooled = SpooledData {
            encoding: "json".to_string(),
            segments: vec![segment1, segment2],
        };

        let rows = spooled.parse_segments::<crate::Row>().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0].value()[0],
            serde_json::Value::String("alice".to_string())
        );
        assert_eq!(rows[0].value()[1], serde_json::Value::Number(1.into()));
        assert_eq!(
            rows[1].value()[0],
            serde_json::Value::String("bob".to_string())
        );
        assert_eq!(rows[1].value()[1], serde_json::Value::Number(2.into()));
        assert_eq!(
            rows[2].value()[0],
            serde_json::Value::String("charlie".to_string())
        );
        assert_eq!(rows[2].value()[1], serde_json::Value::Number(3.into()));
    }
}
