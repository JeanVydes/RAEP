//! Allowlisted WebSocket header validation and browser/Node handshake construction.
use super::SUBPROTOCOL;
use crate::WebError;
use wasm_bindgen::{JsCast, JsValue};
use web_sys::WebSocket;

const MAX_HEADER_BYTES: usize = 4096;

pub(super) fn validate_headers(
    headers: &[(String, String)],
) -> Result<Vec<(String, String)>, WebError> {
    let mut total_bytes = 0usize;
    let mut seen: Vec<String> = Vec::with_capacity(headers.len());
    let mut out = Vec::with_capacity(headers.len());
    for (raw_name, value) in headers {
        let name = raw_name.to_ascii_lowercase();
        if !matches!(name.as_str(), "cookie" | "origin" | "authorization") {
            return Err(WebError::Configuration);
        }
        if value.is_empty()
            || value.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0))
            || seen.contains(&name)
        {
            return Err(WebError::Configuration);
        }
        total_bytes = total_bytes
            .checked_add(name.len())
            .and_then(|n| n.checked_add(value.len()))
            .ok_or(WebError::Configuration)?;
        if total_bytes > MAX_HEADER_BYTES {
            return Err(WebError::Configuration);
        }
        seen.push(name.clone());
        out.push((name, value.clone()));
    }
    Ok(out)
}

pub(super) fn open_websocket(
    url: &str,
    headers: &[(String, String)],
) -> Result<WebSocket, WebError> {
    if headers.is_empty() {
        return WebSocket::new_with_str(url, SUBPROTOCOL).map_err(|_| WebError::Configuration);
    }
    let ctor = js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("WebSocket"))
        .map_err(|_| WebError::Configuration)?
        .dyn_into::<js_sys::Function>()
        .map_err(|_| WebError::Configuration)?;
    let protocols = js_sys::Array::new();
    protocols.push(&JsValue::from_str(SUBPROTOCOL));
    let header_obj = js_sys::Object::new();
    for (name, value) in headers {
        js_sys::Reflect::set(
            &header_obj,
            &JsValue::from_str(name),
            &JsValue::from_str(value),
        )
        .map_err(|_| WebError::Configuration)?;
    }
    let options = js_sys::Object::new();
    js_sys::Reflect::set(&options, &JsValue::from_str("protocols"), &protocols)
        .map_err(|_| WebError::Configuration)?;
    js_sys::Reflect::set(&options, &JsValue::from_str("headers"), &header_obj)
        .map_err(|_| WebError::Configuration)?;
    let args = js_sys::Array::new();
    args.push(&JsValue::from_str(url));
    args.push(&options);
    js_sys::Reflect::construct(&ctor, &args)
        .map_err(|_| WebError::Configuration)?
        .dyn_into::<WebSocket>()
        .map_err(|_| WebError::Configuration)
}
