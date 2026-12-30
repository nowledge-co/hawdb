// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Node-API ownership over the existing, panic-contained embedded C ABI.
//! No native pointer or foreign allocation is exposed to JavaScript.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ffi::c_char;
use std::ptr::{self, NonNull};

use hawdb_ffi as ffi;
use hawdb_ffi::direct_bridge::{
    decode_base64, query_direct as ffi_query_direct, temporal, Decimal, DirectParams,
    DirectQueryOutput, DirectValue, QueryCounters, Uuid, Vector,
};
use napi::bindgen_prelude::{
    Array, BigInt, Env, Error, FromNapiValue, JsObjectValue, JsValue, Null, Object, Result, Status,
    ToNapiValue, Unknown, ValueType,
};
use napi::{sys, JsString};
use napi_derive::napi;

const MAX_SAFE_INTEGER_F64: f64 = 9_007_199_254_740_991.0;
const MAX_SAFE_INTEGER_I64: i64 = 9_007_199_254_740_991;
const MIN_SAFE_INTEGER_I64: i64 = -9_007_199_254_740_991;
const MAX_SAFE_INTEGER_U64: u64 = 9_007_199_254_740_991;
const MAX_PARAM_DEPTH: usize = 64;

struct Buffer(ffi::HawdbBuffer);

impl Buffer {
    fn new() -> Self {
        Self(ffi::HawdbBuffer {
            ptr: ptr::null_mut(),
            len: 0,
        })
    }

    fn as_str(&self) -> Result<&str> {
        if self.0.ptr.is_null() {
            return Ok("");
        }
        // The C ABI owns this allocation until Buffer::drop, and len excludes NUL.
        let bytes = unsafe { std::slice::from_raw_parts(self.0.ptr.cast::<u8>(), self.0.len) };
        std::str::from_utf8(bytes)
            .map_err(|error| Error::new(Status::GenericFailure, error.to_string()))
    }

    fn text(&self) -> Result<String> {
        self.as_str().map(str::to_owned)
    }

    fn js_string<'env>(&self, env: &'env Env) -> Result<JsString<'env>> {
        env.create_string(self.as_str()?)
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        // This owner releases precisely the buffer returned by the C ABI.
        unsafe { ffi::hawdb_buffer_free(&mut self.0) };
    }
}

fn call_js_string<'env>(
    env: &'env Env,
    operation: impl FnOnce(*mut ffi::HawdbBuffer, *mut ffi::HawdbBuffer) -> bool,
) -> Result<JsString<'env>> {
    let mut output = Buffer::new();
    let mut error = Buffer::new();
    if operation(&mut output.0, &mut error.0) {
        output.js_string(env)
    } else {
        Err(Error::new(Status::GenericFailure, error.text()?))
    }
}

fn call_unit(
    operation: impl FnOnce(*mut ffi::HawdbBuffer, *mut ffi::HawdbBuffer) -> bool,
) -> Result<()> {
    let mut output = Buffer::new();
    let mut error = Buffer::new();
    if operation(&mut output.0, &mut error.0) {
        Ok(())
    } else {
        Err(Error::new(Status::GenericFailure, error.text()?))
    }
}

type PathReport = unsafe extern "C" fn(
    *mut ffi::HawdbDatabase,
    *const c_char,
    usize,
    *mut ffi::HawdbBuffer,
    *mut ffi::HawdbBuffer,
) -> bool;

fn check_napi(status: sys::napi_status, context: &str) -> Result<()> {
    if status == sys::Status::napi_ok {
        Ok(())
    } else {
        Err(Error::new(
            Status::from(status),
            format!("N-API call failed: {context}"),
        ))
    }
}

fn strict_equals(env: &Env, left: sys::napi_value, right: sys::napi_value) -> Result<bool> {
    let mut equal = false;
    check_napi(
        unsafe { sys::napi_strict_equals(env.raw(), left, right, &mut equal) },
        "napi_strict_equals",
    )?;
    Ok(equal)
}

fn object_prototype(env: &Env) -> Result<sys::napi_value> {
    let global = env.get_global()?;
    let object_ctor: Unknown<'_> = global.get_named_property("Object")?;
    let mut proto: sys::napi_value = ptr::null_mut();
    check_napi(
        unsafe {
            sys::napi_get_named_property(
                env.raw(),
                object_ctor.raw(),
                c"prototype".as_ptr(),
                &mut proto,
            )
        },
        "napi_get_named_property(Object.prototype)",
    )?;
    Ok(proto)
}

fn try_extract_uint8_array(env: &Env, raw: sys::napi_value) -> Result<Option<Vec<u8>>> {
    let mut is_typed = false;
    check_napi(
        unsafe { sys::napi_is_typedarray(env.raw(), raw, &mut is_typed) },
        "napi_is_typedarray",
    )?;
    if !is_typed {
        return Ok(None);
    }
    let mut array_type = 0;
    let mut length = 0usize;
    let mut data: *mut std::ffi::c_void = ptr::null_mut();
    let mut arraybuffer: sys::napi_value = ptr::null_mut();
    let mut byte_offset = 0usize;
    check_napi(
        unsafe {
            sys::napi_get_typedarray_info(
                env.raw(),
                raw,
                &mut array_type,
                &mut length,
                &mut data,
                &mut arraybuffer,
                &mut byte_offset,
            )
        },
        "napi_get_typedarray_info",
    )?;
    if array_type != sys::TypedarrayType::uint8_array {
        return Ok(None);
    }
    if length == 0 {
        return Ok(Some(Vec::new()));
    }
    // SAFETY: `napi_get_typedarray_info` returns a readable pointer for `length` bytes.
    let bytes = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), length) };
    Ok(Some(bytes.to_vec()))
}

fn is_plain_object(env: &Env, raw: sys::napi_value, obj_proto: sys::napi_value) -> Result<bool> {
    let mut proto: sys::napi_value = ptr::null_mut();
    check_napi(
        unsafe { sys::napi_get_prototype(env.raw(), raw, &mut proto) },
        "napi_get_prototype",
    )?;
    let mut proto_type = 0;
    check_napi(
        unsafe { sys::napi_typeof(env.raw(), proto, &mut proto_type) },
        "napi_typeof(prototype)",
    )?;
    if proto_type == sys::ValueType::napi_null {
        return Ok(true);
    }
    strict_equals(env, proto, obj_proto)
}

fn has_own_index(env: &Env, raw_arr: sys::napi_value, index: u32) -> Result<bool> {
    let mut digits = [0u8; 10];
    let mut n = index;
    let mut pos = digits.len();
    loop {
        pos -= 1;
        digits[pos] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    // SAFETY: `digits[pos..]` contains only ASCII `'0'..='9'`.
    let text = unsafe { std::str::from_utf8_unchecked(&digits[pos..]) };
    let key = env.create_string(text)?;
    let mut has = false;
    check_napi(
        unsafe { sys::napi_has_own_property(env.raw(), raw_arr, key.raw(), &mut has) },
        "napi_has_own_property",
    )?;
    Ok(has)
}

fn js_to_value(
    env: &Env,
    value: Unknown<'_>,
    obj_proto: sys::napi_value,
    active: &mut Vec<sys::napi_value>,
    depth: usize,
) -> Result<DirectValue> {
    match value.get_type()? {
        ValueType::Null => Ok(DirectValue::Null),
        ValueType::Undefined => Err(Error::new(
            Status::InvalidArg,
            "unsupported HawDB parameter type: undefined",
        )),
        ValueType::Boolean => {
            let item = unsafe { bool::from_napi_value(env.raw(), value.raw()) }?;
            Ok(DirectValue::Bool(item))
        }
        ValueType::Number => {
            let item = unsafe { f64::from_napi_value(env.raw(), value.raw()) }?;
            if !item.is_finite() {
                return Err(Error::new(
                    Status::InvalidArg,
                    "HawDB parameters require finite numbers",
                ));
            }
            if item.fract() == 0.0 {
                if item.abs() > MAX_SAFE_INTEGER_F64 {
                    return Err(Error::new(
                        Status::InvalidArg,
                        "unsafe integer HawDB parameters must use bigint",
                    ));
                }
                Ok(DirectValue::Int(item as i64))
            } else {
                Ok(DirectValue::Float(item))
            }
        }
        ValueType::BigInt => {
            let bigint = unsafe { BigInt::from_napi_value(env.raw(), value.raw()) }?;
            let (item, lossless) = bigint.get_i64();
            if !lossless {
                return Err(Error::new(
                    Status::InvalidArg,
                    "HawDB bigint parameter is outside the signed 64-bit range",
                ));
            }
            Ok(DirectValue::Int(item))
        }
        ValueType::String => {
            let item = unsafe { String::from_napi_value(env.raw(), value.raw()) }?;
            Ok(DirectValue::String(item))
        }
        ValueType::Object => {
            let raw = value.raw();
            if let Some(bytes) = try_extract_uint8_array(env, raw)? {
                return Ok(DirectValue::Binary(bytes));
            }
            if depth >= MAX_PARAM_DEPTH {
                return Err(Error::new(
                    Status::InvalidArg,
                    "HawDB parameter nesting exceeds limit",
                ));
            }
            for &seen in active.iter() {
                if strict_equals(env, seen, raw)? {
                    return Err(Error::new(
                        Status::InvalidArg,
                        "HawDB parameters must not contain cycles",
                    ));
                }
            }
            active.push(raw);
            let converted = if value.is_array()? {
                let array = Array::from_unknown(value)?;
                let len = array.len();
                let mut items = Vec::with_capacity(len as usize);
                for index in 0..len {
                    if !has_own_index(env, raw, index)? {
                        return Err(Error::new(
                            Status::InvalidArg,
                            "HawDB array parameters must not contain holes",
                        ));
                    }
                    let element: Unknown<'_> = array.get_element(index)?;
                    items.push(js_to_value(env, element, obj_proto, active, depth + 1)?);
                }
                Ok(DirectValue::List(items))
            } else {
                if !is_plain_object(env, raw, obj_proto)? {
                    return Err(Error::new(
                        Status::InvalidArg,
                        "HawDB map parameters must be plain objects",
                    ));
                }
                let object = Object::from_unknown(value)?;
                let keys = Object::keys(&object)?;
                if keys.len() == 1 {
                    let key = &keys[0];
                    if let Some(tagged) =
                        try_decode_tagged_object(env, &object, key, obj_proto, active, depth)?
                    {
                        Ok(tagged)
                    } else {
                        let child: Unknown<'_> = object.get_named_property(key)?;
                        let mut map = BTreeMap::new();
                        map.insert(
                            key.clone(),
                            js_to_value(env, child, obj_proto, active, depth + 1)?,
                        );
                        Ok(DirectValue::Map(map))
                    }
                } else {
                    let mut map = BTreeMap::new();
                    for key in keys {
                        let child: Unknown<'_> = object.get_named_property(&key)?;
                        let converted_child =
                            js_to_value(env, child, obj_proto, active, depth + 1)?;
                        map.insert(key, converted_child);
                    }
                    Ok(DirectValue::Map(map))
                }
            };
            active.pop();
            converted
        }
        other => Err(Error::new(
            Status::InvalidArg,
            format!("unsupported HawDB parameter type: {other:?}"),
        )),
    }
}

fn invalid_argument_envelope(message: impl std::fmt::Display) -> Error {
    let escaped = message
        .to_string()
        .replace('\\', "\\\\")
        .replace('"', "\\\"");
    Error::new(
        Status::GenericFailure,
        format!("{{\"kind\":\"invalid_argument\",\"message\":\"{escaped}\"}}"),
    )
}

fn try_decode_tagged_object(
    env: &Env,
    object: &Object<'_>,
    key: &str,
    obj_proto: sys::napi_value,
    active: &mut Vec<sys::napi_value>,
    depth: usize,
) -> Result<Option<DirectValue>> {
    match key {
        "$decimal" => {
            let child: Unknown<'_> = object.get_named_property(key)?;
            if child.get_type()? != ValueType::String {
                return Err(invalid_argument_envelope(
                    "$decimal must be a decimal string",
                ));
            }
            let encoded = unsafe { String::from_napi_value(env.raw(), child.raw()) }?;
            let decimal = encoded.parse::<Decimal>().map_err(|error| {
                invalid_argument_envelope(format!("invalid $decimal parameter: {error}"))
            })?;
            Ok(Some(DirectValue::Decimal(decimal)))
        }
        "$vector" => {
            let child: Unknown<'_> = object.get_named_property(key)?;
            if !child.is_array()? {
                return Err(invalid_argument_envelope("$vector must be a numeric array"));
            }
            let array = Array::from_unknown(child)?;
            let raw_arr = array.raw();
            let len = array.len();
            let mut coords = Vec::with_capacity(len as usize);
            for index in 0..len {
                if !has_own_index(env, raw_arr, index)? {
                    return Err(Error::new(
                        Status::InvalidArg,
                        "HawDB array parameters must not contain holes",
                    ));
                }
                let element: Unknown<'_> = array.get_element(index)?;
                let coord = match js_to_value(env, element, obj_proto, active, depth + 1)? {
                    DirectValue::Int(v) => v as f32,
                    DirectValue::Float(v) => v as f32,
                    _ => {
                        return Err(invalid_argument_envelope("$vector must contain numbers"));
                    }
                };
                coords.push(coord);
            }
            let vector = Vector::new(&coords).map_err(invalid_argument_envelope)?;
            Ok(Some(DirectValue::Vector(vector)))
        }
        "$binary" => {
            let child: Unknown<'_> = object.get_named_property(key)?;
            if child.get_type()? != ValueType::String {
                return Ok(None);
            }
            let encoded = unsafe { String::from_napi_value(env.raw(), child.raw()) }?;
            let bytes = decode_base64(&encoded).map_err(invalid_argument_envelope)?;
            Ok(Some(DirectValue::Binary(bytes)))
        }
        "$uuid" => {
            let child: Unknown<'_> = object.get_named_property(key)?;
            if child.get_type()? != ValueType::String {
                return Ok(None);
            }
            let encoded = unsafe { String::from_napi_value(env.raw(), child.raw()) }?;
            let uuid = encoded.parse::<Uuid>().map_err(|error| {
                invalid_argument_envelope(format!("invalid $uuid parameter: {error}"))
            })?;
            Ok(Some(DirectValue::Uuid(uuid)))
        }
        tag if temporal::JSON_TAGS.contains(&tag) => {
            let child: Unknown<'_> = object.get_named_property(tag)?;
            if child.get_type()? != ValueType::String {
                return Err(invalid_argument_envelope(format!(
                    "{tag} must be an ISO 8601 string"
                )));
            }
            let encoded = unsafe { String::from_napi_value(env.raw(), child.raw()) }?;
            let value = temporal::from_json_tag(tag, &encoded)
                .expect("checked temporal tag")
                .map_err(|error| {
                    invalid_argument_envelope(format!("invalid {tag} parameter: {error}"))
                })?;
            Ok(Some(value))
        }
        _ => Ok(None),
    }
}

fn extract_params(env: &Env, parameters: Unknown<'_>, sql: bool) -> Result<DirectParams> {
    let obj_proto = object_prototype(env)?;
    let mut active = Vec::new();
    if sql {
        if !parameters.is_array()? {
            return Err(Error::new(
                Status::InvalidArg,
                "SQL parameters must be an array",
            ));
        }
        let raw = parameters.raw();
        active.push(raw);
        let array = Array::from_unknown(parameters)?;
        let len = array.len();
        let mut values = Vec::with_capacity(len as usize);
        for index in 0..len {
            if !has_own_index(env, raw, index)? {
                return Err(Error::new(
                    Status::InvalidArg,
                    "HawDB array parameters must not contain holes",
                ));
            }
            let element: Unknown<'_> = array.get_element(index)?;
            values.push(js_to_value(env, element, obj_proto, &mut active, 1)?);
        }
        Ok(DirectParams::Sql(values))
    } else {
        if parameters.get_type()? != ValueType::Object || parameters.is_array()? {
            return Err(Error::new(
                Status::InvalidArg,
                "Cypher parameters must be an object",
            ));
        }
        let raw = parameters.raw();
        if !is_plain_object(env, raw, obj_proto)? {
            return Err(Error::new(
                Status::InvalidArg,
                "HawDB map parameters must be plain objects",
            ));
        }
        active.push(raw);
        let object = Object::from_unknown(parameters)?;
        let keys = Object::keys(&object)?;
        let mut values = BTreeMap::new();
        for key in keys {
            let child: Unknown<'_> = object.get_named_property(&key)?;
            let converted = js_to_value(env, child, obj_proto, &mut active, 1)?;
            values.insert(key, converted);
        }
        Ok(DirectParams::Cypher(values))
    }
}

fn create_uint8_array<'env>(env: &'env Env, bytes: &[u8]) -> Result<Unknown<'env>> {
    let mut data: *mut std::ffi::c_void = ptr::null_mut();
    let mut arraybuffer: sys::napi_value = ptr::null_mut();
    check_napi(
        unsafe {
            sys::napi_create_arraybuffer(env.raw(), bytes.len(), &mut data, &mut arraybuffer)
        },
        "napi_create_arraybuffer",
    )?;
    if !bytes.is_empty() {
        // SAFETY: `napi_create_arraybuffer` allocated `bytes.len()` writable bytes at `data`.
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), data.cast::<u8>(), bytes.len()) };
    }
    let mut typed: sys::napi_value = ptr::null_mut();
    check_napi(
        unsafe {
            sys::napi_create_typedarray(
                env.raw(),
                sys::TypedarrayType::uint8_array,
                bytes.len(),
                arraybuffer,
                0,
                &mut typed,
            )
        },
        "napi_create_typedarray",
    )?;
    Ok(unsafe { Unknown::from_raw_unchecked(env.raw(), typed) })
}

fn create_u64_js<'env>(env: &'env Env, value: u64) -> Result<Unknown<'env>> {
    if value <= MAX_SAFE_INTEGER_U64 {
        Ok(env.create_double(value as f64)?.to_unknown())
    } else {
        BigInt::from(value).into_unknown(env)
    }
}

fn value_to_js<'env>(env: &'env Env, value: &DirectValue) -> Result<Unknown<'env>> {
    match value {
        DirectValue::Null => Null.into_unknown(env),
        DirectValue::Bool(item) => (*item).into_unknown(env),
        DirectValue::Int(item) => {
            if (*item >= MIN_SAFE_INTEGER_I64) && (*item <= MAX_SAFE_INTEGER_I64) {
                Ok(env.create_double(*item as f64)?.to_unknown())
            } else {
                BigInt::from(*item).into_unknown(env)
            }
        }
        DirectValue::Float(item) if item.is_finite() => Ok(env.create_double(*item)?.to_unknown()),
        DirectValue::Float(_) => Null.into_unknown(env),
        DirectValue::String(item) => Ok(env.create_string(item)?.to_unknown()),
        DirectValue::Binary(item) => create_uint8_array(env, item),
        DirectValue::Uuid(item) => {
            let mut obj = Object::new(env)?;
            obj.set_named_property("$uuid", item.to_string())?;
            Ok(obj.to_unknown())
        }
        DirectValue::Decimal(item) => {
            let mut obj = Object::new(env)?;
            obj.set_named_property("$decimal", item.to_string())?;
            Ok(obj.to_unknown())
        }
        DirectValue::Vector(item) => {
            let coords = item.as_ref().coordinates();
            let mut arr = env.create_array(item.as_ref().dimension().get())?;
            for (index, coord) in coords.enumerate() {
                arr.set(index as u32, env.create_double(coord as f64)?)?;
            }
            let mut obj = Object::new(env)?;
            obj.set_named_property("$vector", arr)?;
            Ok(obj.to_unknown())
        }
        DirectValue::Date(_)
        | DirectValue::LocalTime(_)
        | DirectValue::LocalDateTime(_)
        | DirectValue::DateTime(_)
        | DirectValue::Duration(_) => {
            let tag = temporal::json_tag(value).expect("temporal value");
            let mut obj = Object::new(env)?;
            obj.set_named_property(tag, value.to_string())?;
            Ok(obj.to_unknown())
        }
        DirectValue::List(items) => {
            let mut arr = env.create_array(items.len() as u32)?;
            for (index, item) in items.iter().enumerate() {
                arr.set(index as u32, value_to_js(env, item)?)?;
            }
            Ok(arr.to_unknown())
        }
        DirectValue::Map(items) => {
            let mut obj = Object::new(env)?;
            for (key, item) in items {
                define_own_data_property(env, &mut obj, key, value_to_js(env, item)?)?;
            }
            Ok(obj.to_unknown())
        }
    }
}

fn define_own_data_property<'env>(
    env: &'env Env,
    obj: &mut Object<'env>,
    key: &str,
    value: Unknown<'env>,
) -> Result<()> {
    let key_js = env.create_string(key)?;
    let descriptor = sys::napi_property_descriptor {
        utf8name: std::ptr::null(),
        name: key_js.raw(),
        method: None,
        getter: None,
        setter: None,
        value: value.raw(),
        attributes: sys::PropertyAttributes::writable
            | sys::PropertyAttributes::enumerable
            | sys::PropertyAttributes::configurable,
        data: std::ptr::null_mut(),
    };
    let status = unsafe { sys::napi_define_properties(env.raw(), obj.raw(), 1, &descriptor) };
    if status != sys::Status::napi_ok {
        return Err(Error::from_status(napi::Status::from(status)));
    }
    Ok(())
}

fn counters_to_js<'env>(env: &'env Env, counters: &QueryCounters) -> Result<Object<'env>> {
    let QueryCounters {
        nodes_created,
        nodes_deleted,
        relationships_created,
        relationships_deleted,
        properties_set,
        labels_added,
        labels_removed,
        indexes_added,
        indexes_removed,
        constraints_added,
        constraints_removed,
    } = *counters;
    let mut obj = Object::new(env)?;
    obj.set_named_property("nodesCreated", create_u64_js(env, nodes_created)?)?;
    obj.set_named_property("nodesDeleted", create_u64_js(env, nodes_deleted)?)?;
    obj.set_named_property(
        "relationshipsCreated",
        create_u64_js(env, relationships_created)?,
    )?;
    obj.set_named_property(
        "relationshipsDeleted",
        create_u64_js(env, relationships_deleted)?,
    )?;
    obj.set_named_property("propertiesSet", create_u64_js(env, properties_set)?)?;
    obj.set_named_property("labelsAdded", create_u64_js(env, labels_added)?)?;
    obj.set_named_property("labelsRemoved", create_u64_js(env, labels_removed)?)?;
    obj.set_named_property("indexesAdded", create_u64_js(env, indexes_added)?)?;
    obj.set_named_property("indexesRemoved", create_u64_js(env, indexes_removed)?)?;
    obj.set_named_property("constraintsAdded", create_u64_js(env, constraints_added)?)?;
    obj.set_named_property(
        "constraintsRemoved",
        create_u64_js(env, constraints_removed)?,
    )?;
    Ok(obj)
}

fn output_to_js<'env>(env: &'env Env, output: &DirectQueryOutput) -> Result<Object<'env>> {
    let schema_columns = output.schema().columns();
    let mut columns = env.create_array(schema_columns.len() as u32)?;
    for (index, name) in schema_columns.iter().enumerate() {
        columns.set(index as u32, env.create_string(name)?)?;
    }
    let mut rows = env.create_array(output.rows.len() as u32)?;
    for (row_index, row) in output.value_rows().enumerate() {
        let mut js_row = env.create_array(row.len() as u32)?;
        for (col_index, cell) in row.iter().enumerate() {
            js_row.set(col_index as u32, value_to_js(env, cell)?)?;
        }
        rows.set(row_index as u32, js_row)?;
    }
    let counters = counters_to_js(env, &output.counters)?;
    let mut envelope = Object::new(env)?;
    envelope.set_named_property("columns", columns)?;
    envelope.set_named_property("rows", rows)?;
    envelope.set_named_property("counters", counters)?;
    Ok(envelope)
}

/// A native object owns one handle. Calls are synchronous; no handle is shared
/// between JavaScript environments or handed to an asynchronous worker.
#[napi]
pub struct NativeDatabase {
    handle: Cell<Option<NonNull<ffi::HawdbDatabase>>>,
}

impl NativeDatabase {
    fn from_handle(handle: *mut ffi::HawdbDatabase, error: &Buffer) -> Result<Self> {
        NonNull::new(handle)
            .map(|handle| Self {
                handle: Cell::new(Some(handle)),
            })
            .ok_or_else(|| {
                Error::new(
                    Status::GenericFailure,
                    error.text().unwrap_or_else(|error| error.to_string()),
                )
            })
    }

    fn handle(&self) -> Result<*mut ffi::HawdbDatabase> {
        self.handle.get().map(NonNull::as_ptr).ok_or_else(|| {
            Error::new(
                Status::GenericFailure,
                r#"{"kind":"closed","message":"HawDB database is closed"}"#,
            )
        })
    }

    fn path_report<'env>(
        &self,
        env: &'env Env,
        path: &str,
        operation: PathReport,
    ) -> Result<JsString<'env>> {
        let handle = self.handle()?;
        // The owned string and handle remain live for this synchronous call.
        call_js_string(env, |output, error| unsafe {
            operation(handle, path.as_ptr().cast(), path.len(), output, error)
        })
    }
}

#[napi]
impl NativeDatabase {
    #[napi(factory)]
    pub fn open(path: String, options: String) -> Result<Self> {
        let mut error = Buffer::new();
        // Strings and output storage live until the C ABI has copied them.
        let handle = unsafe {
            ffi::hawdb_open(
                path.as_ptr().cast(),
                path.len(),
                options.as_ptr().cast(),
                options.len(),
                &mut error.0,
            )
        };
        Self::from_handle(handle, &error)
    }

    #[napi(factory)]
    pub fn open_in_memory() -> Result<Self> {
        let mut error = Buffer::new();
        let handle = unsafe { ffi::hawdb_open_in_memory(&mut error.0) };
        Self::from_handle(handle, &error)
    }

    #[napi]
    pub fn query<'env>(
        &self,
        env: &'env Env,
        statement: String,
        parameters: String,
        sql: bool,
        transaction: bool,
    ) -> Result<JsString<'env>> {
        let handle = self.handle()?;
        let operation = match (sql, transaction) {
            (false, false) => ffi::hawdb_query,
            (true, false) => ffi::hawdb_query_sql,
            (false, true) => ffi::hawdb_transaction_query,
            (true, true) => ffi::hawdb_transaction_query_sql,
        };
        call_js_string(env, |output, error| unsafe {
            operation(
                handle,
                statement.as_ptr().cast(),
                statement.len(),
                parameters.as_ptr().cast(),
                parameters.len(),
                output,
                error,
            )
        })
    }

    /// Execute a parameterized SQL or Cypher statement directly over N-API
    /// values without JSON serialization or JavaScript result reparsing.
    #[napi]
    pub fn query_direct<'env>(
        &self,
        env: &'env Env,
        statement: String,
        parameters: Unknown<'env>,
        sql: bool,
        transaction: bool,
    ) -> Result<Object<'env>> {
        // Extract parameters first: JavaScript property getters can reenter
        // and close this handle before dispatch.
        let params = extract_params(env, parameters, sql)?;
        let handle = self.handle()?;
        let output = unsafe { ffi_query_direct(handle, &statement, params, transaction) }
            .map_err(|error| Error::new(Status::GenericFailure, error))?;
        output_to_js(env, &output)
    }

    #[napi]
    pub fn begin(&self) -> Result<()> {
        let handle = self.handle()?;
        call_unit(|_, error| unsafe { ffi::hawdb_begin_transaction(handle, error) })
    }

    #[napi]
    pub fn commit(&self) -> Result<()> {
        let handle = self.handle()?;
        call_unit(|output, error| unsafe { ffi::hawdb_commit_transaction(handle, output, error) })
    }

    #[napi]
    pub fn rollback(&self) -> Result<()> {
        let handle = self.handle()?;
        call_unit(|_, error| unsafe { ffi::hawdb_rollback_transaction(handle, error) })
    }

    #[napi]
    pub fn checkpoint(&self) -> Result<()> {
        let handle = self.handle()?;
        call_unit(|_, error| unsafe { ffi::hawdb_checkpoint(handle, error) })
    }

    #[napi]
    pub fn backup<'env>(&self, env: &'env Env, path: String) -> Result<JsString<'env>> {
        self.path_report(env, &path, ffi::hawdb_backup)
    }

    #[napi]
    pub fn export<'env>(&self, env: &'env Env, path: String) -> Result<JsString<'env>> {
        self.path_report(env, &path, ffi::hawdb_export)
    }

    #[napi]
    pub fn scrub<'env>(&self, env: &'env Env) -> Result<JsString<'env>> {
        let handle = self.handle()?;
        call_js_string(env, |output, error| unsafe {
            ffi::hawdb_scrub(handle, output, error)
        })
    }

    #[napi]
    pub fn close(&self) {
        if let Some(handle) = self.handle.take() {
            // Taking the unique owner makes explicit close and finalization idempotent.
            unsafe { ffi::hawdb_close(handle.as_ptr()) };
        }
    }
}

impl Drop for NativeDatabase {
    fn drop(&mut self) {
        self.close();
    }
}

#[napi]
pub fn version<'env>(env: &'env Env) -> Result<JsString<'env>> {
    let mut output = Buffer::new();
    unsafe { ffi::hawdb_version(&mut output.0) };
    output.js_string(env)
}

#[napi]
pub fn format_version() -> u32 {
    ffi::hawdb_format_version()
}

#[napi]
pub fn dump_format_version() -> u32 {
    ffi::hawdb_dump_format_version()
}

#[napi]
pub fn restore<'env>(
    env: &'env Env,
    source: String,
    destination: String,
    logical: bool,
) -> Result<JsString<'env>> {
    let operation = if logical {
        ffi::hawdb_import
    } else {
        ffi::hawdb_restore
    };
    call_js_string(env, |output, error| unsafe {
        operation(
            source.as_ptr().cast(),
            source.len(),
            destination.as_ptr().cast(),
            destination.len(),
            output,
            error,
        )
    })
}

#[napi]
pub fn verify_dump<'env>(env: &'env Env, path: String) -> Result<JsString<'env>> {
    call_js_string(env, |output, error| unsafe {
        ffi::hawdb_verify_dump(path.as_ptr().cast(), path.len(), output, error)
    })
}

#[napi]
pub fn confirm_dump_publication(path: String) -> Result<()> {
    call_unit(|_, error| unsafe {
        ffi::hawdb_confirm_dump_publication(path.as_ptr().cast(), path.len(), error)
    })
}
