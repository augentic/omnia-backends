//! Conversion between [`Document`] and Azure Table entity JSON.
//!
//! Azure Table stores typed entity properties rather than raw JSON blobs.
//! Top-level JSON fields are flattened into entity properties so that
//! server-side `OData` `$filter` queries work. Nested objects and arrays
//! are serialized as JSON string properties, which the `_omnia_json`
//! property lists so they read back as values. A field named after one of
//! Azure's own properties is stored under an `_omnia_` name.

use std::borrow::Cow;

use anyhow::{Context, anyhow, bail};
use omnia_wasi_docstore::{Document, Error};
use serde_json::{Map, Value};

const SYSTEM_KEYS: &[&str] = &["PartitionKey", "RowKey", "Timestamp"];

// No portable field name starts with `_`, so the backend's own names never
// collide with a guest's.
const RESERVED_PREFIX: &str = "_omnia";

// The comma-separated properties holding a nested value as JSON. A property
// name follows C# identifier rules, so it never holds a comma.
const JSON_FIELDS: &str = "_omnia_json";

// U+0000 cannot appear in a partition or row key (control characters are
// disallowed), so it never collides with either.
const ID_SEP: char = '\0';

/// Encode a partition key and row key into a document id.
///
/// An empty row key leaves the partition key as the id, so a plain id
/// round-trips unchanged. Any other pair is joined by a `\0` separator.
#[must_use]
pub fn encode_id(partition_key: &str, row_key: &str) -> String {
    if row_key.is_empty() {
        partition_key.to_owned()
    } else {
        format!("{partition_key}{ID_SEP}{row_key}")
    }
}

/// Decode a document id into `(partition_key, row_key)`.
///
/// A composite id splits at its `\0` separator. A plain id is the partition
/// key with an empty row key, so `pk` and `pk\0` name the same entity.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when either key holds a character Azure Table
/// forbids in a key: `/`, `\`, `#`, `?`, or a control character.
pub fn decode_id(id: &str) -> anyhow::Result<(&str, &str)> {
    let (pk, rk) = id.split_once(ID_SEP).unwrap_or((id, ""));
    if let Some(c) = pk.chars().chain(rk.chars()).find(|&c| is_forbidden_in_key(c)) {
        let message = format!("document id {id:?} holds {c:?}, which Azure Table forbids in a key");
        return Err(Error::Invalid(message).into());
    }
    Ok((pk, rk))
}

const fn is_forbidden_in_key(c: char) -> bool {
    matches!(c, '/' | '\\' | '#' | '?') || c.is_control()
}

/// Build the entity JSON body for `doc`, its top-level fields as typed
/// properties.
///
/// # Errors
///
/// - [`Error::Invalid`] when the id holds a character Azure Table forbids
///   in a key, the body is not a JSON object, or a field name starts with
///   `_omnia`, which the backend reserves.
/// - [`Error::Unsupported`] for an integer past the `i64` range.
pub fn flatten(doc: &Document) -> anyhow::Result<Value> {
    let (pk, rk) = decode_id(&doc.id)?;
    let body: Value = serde_json::from_slice(&doc.data)
        .map_err(|err| Error::Invalid(format!("document {:?} is not JSON: {err}", doc.id)))?;
    let src = body
        .as_object()
        .ok_or_else(|| Error::Invalid(format!("document {:?} is not a JSON object", doc.id)))?;

    let mut entity = Map::from_iter([
        ("PartitionKey".to_owned(), Value::String(pk.to_owned())),
        ("RowKey".to_owned(), Value::String(rk.to_owned())),
    ]);
    let mut json_fields = Vec::new();
    for (key, value) in src {
        if is_reserved(key) {
            bail!(Error::Invalid(format!(
                "document {:?} holds `{key}`, a field name the backend reserves",
                doc.id
            )));
        }
        if is_odata_key(key) {
            continue;
        }
        let property = property_name(key);
        if value.is_array() || value.is_object() {
            json_fields.push(property.clone().into_owned());
        }
        entity.extend(typed_property(&property, value)?);
    }
    if !json_fields.is_empty() {
        entity.insert(JSON_FIELDS.to_owned(), Value::String(json_fields.join(",")));
    }

    Ok(Value::Object(entity))
}

/// Convert an entity JSON body into a [`Document`], its id as
/// [`encode_id`] makes it.
///
/// - Azure's own properties and the `OData` annotations are stripped.
/// - `Edm.Int64` and `Edm.Double` are restored from their annotations.
/// - A nested value [`flatten`] stored as JSON reads back as the value.
/// - A field stored under an `_omnia_` name reads back under its own.
///
/// # Errors
///
/// Returns an error when the entity is not a JSON object with a
/// `PartitionKey` and `RowKey`.
pub fn unflatten(entity: &Value) -> anyhow::Result<Document> {
    let obj = entity.as_object().ok_or_else(|| anyhow!("entity must be a JSON object"))?;

    let pk = obj
        .get("PartitionKey")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("entity missing PartitionKey"))?;
    let rk = obj
        .get("RowKey")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("entity missing RowKey"))?;
    let id = encode_id(pk, rk);
    let json_fields: Vec<&str> = obj
        .get(JSON_FIELDS)
        .and_then(Value::as_str)
        .map_or_else(Vec::new, |s| s.split(',').collect());

    let mut data_map = Map::new();
    for (key, value) in obj {
        if SYSTEM_KEYS.contains(&key.as_str()) || key == JSON_FIELDS || is_odata_key(key) {
            continue;
        }
        let mut restored = restore_typed_value(obj, key, value);
        if json_fields.contains(&key.as_str()) {
            restored = parse_nested(restored);
        }
        data_map.insert(field_name(key).to_owned(), restored);
    }

    let data = serde_json::to_vec(&data_map).context("serializing document body")?;
    Ok(Document { id, data })
}

// A body field named after one of Azure's own properties is stored as
// `_omnia_<name>`.
pub(crate) fn property_name(field: &str) -> Cow<'_, str> {
    if SYSTEM_KEYS.contains(&field) {
        Cow::Owned(format!("{RESERVED_PREFIX}_{field}"))
    } else {
        Cow::Borrowed(field)
    }
}

fn field_name(property: &str) -> &str {
    property
        .strip_prefix(RESERVED_PREFIX)
        .and_then(|rest| rest.strip_prefix('_'))
        .filter(|name| SYSTEM_KEYS.contains(name))
        .unwrap_or(property)
}

pub(crate) fn is_reserved(field: &str) -> bool {
    field.starts_with(RESERVED_PREFIX)
}

fn is_odata_key(key: &str) -> bool {
    key.starts_with("odata.") || key.ends_with("@odata.type")
}

// A listed value some other program changed to text that is not an object
// or array stays the string it is.
fn parse_nested(value: Value) -> Value {
    let Value::String(json) = &value else {
        return value;
    };
    serde_json::from_str::<Value>(json)
        .ok()
        .filter(|parsed| parsed.is_array() || parsed.is_object())
        .unwrap_or(value)
}

// Annotate what the service cannot infer from raw JSON: doubles, and
// integers past the i32 range, which travel as strings.
fn typed_property(key: &str, value: &Value) -> anyhow::Result<Vec<(String, Value)>> {
    let plain = |value: Value| vec![(key.to_owned(), value)];
    let annotated = |value: Value, edm_type: &str| {
        vec![(key.to_owned(), value), (format!("{key}@odata.type"), Value::String(edm_type.into()))]
    };
    Ok(match value {
        Value::Null => Vec::new(),
        Value::Bool(_) | Value::String(_) => plain(value.clone()),
        Value::Number(n) => {
            if n.is_f64() && !n.is_i64() {
                annotated(value.clone(), "Edm.Double")
            } else if let Some(v) = n.as_i64() {
                if (i64::from(i32::MIN)..=i64::from(i32::MAX)).contains(&v) {
                    plain(value.clone())
                } else {
                    annotated(Value::String(v.to_string()), "Edm.Int64")
                }
            } else if let Some(u) = n.as_u64() {
                let v = i64::try_from(u).map_err(|_overflow| {
                    Error::Unsupported(format!(
                        "numeric value for key `{key}` exceeds Azure Table integer range"
                    ))
                })?;
                annotated(Value::String(v.to_string()), "Edm.Int64")
            } else {
                plain(value.clone())
            }
        }
        Value::Array(_) | Value::Object(_) => {
            let serialized =
                serde_json::to_string(value).context("serializing nested value to JSON string")?;
            plain(Value::String(serialized))
        }
    })
}

fn restore_typed_value(obj: &Map<String, Value>, key: &str, value: &Value) -> Value {
    let type_key = format!("{key}@odata.type");
    let Some(edm_type) = obj.get(&type_key).and_then(Value::as_str) else {
        return value.clone();
    };

    match edm_type {
        "Edm.Int64" => value
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .map_or_else(|| value.clone(), |n| Value::Number(n.into())),
        "Edm.Double" => match value {
            Value::Number(n) => n
                .as_f64()
                .map_or_else(|| value.clone(), |f| json_f64(f).unwrap_or_else(|| value.clone())),
            Value::String(s) => {
                s.parse::<f64>().ok().and_then(json_f64).unwrap_or_else(|| value.clone())
            }
            _ => value.clone(),
        },
        _ => value.clone(),
    }
}

fn json_f64(f: f64) -> Option<Value> {
    serde_json::Number::from_f64(f).map(Value::Number)
}
