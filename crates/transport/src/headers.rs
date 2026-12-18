use hyper::HeaderMap;

use crate::forward::connection_tokens;

pub struct RequestHeaders {
    pub session_headers: Vec<(&'static str, String)>,
    pub user_agent: Option<String>,
    pub sdk_fingerprint: Option<String>,
    pub retry_count: Option<i64>,
}

pub struct ResponseHeaders {
    pub provider_request_id: Option<String>,
    pub lb_request_id: Option<String>,
    pub provider_receive_time: Option<String>,
}

fn value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find(|v| !v.is_empty())
}

impl RequestHeaders {
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        // Request observation precedes removal of connection-specific fields.
        let nominated: Vec<_> = connection_tokens(headers).collect();
        let selected = |name: &str| {
            if nominated.iter().any(|field| field == name) {
                return None;
            }
            value(headers, name)
        };
        let session_headers = [
            "session_id",
            "x-client-request-id",
            "x-session-affinity",
            "x-session-id",
        ]
        .into_iter()
        .filter_map(|name| Some((name, selected(name)?.to_owned())))
        .collect();

        let fingerprint = [
            "x-stainless-arch",
            "x-stainless-lang",
            "x-stainless-os",
            "x-stainless-runtime",
            "x-stainless-runtime-version",
            "x-stainless-package-version",
        ]
        .into_iter()
        .filter_map(|name| {
            let value = selected(name)?;
            let key = name.trim_start_matches("x-stainless-").replace('-', "_");
            Some(format!("{key}={value}"))
        })
        .collect::<Vec<_>>();

        Self {
            session_headers,
            user_agent: selected("user-agent").map(str::to_owned),
            sdk_fingerprint: (!fingerprint.is_empty()).then(|| fingerprint.join("; ")),
            retry_count: selected("x-stainless-retry-count").and_then(|v| v.trim().parse().ok()),
        }
    }
}

impl ResponseHeaders {
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        Self {
            provider_request_id: ["minimax-request-id", "x-mm-request-id", "request-id"]
                .into_iter()
                .find_map(|name| value(headers, name))
                .map(str::to_owned),
            lb_request_id: value(headers, "alb_request_id").map(str::to_owned),
            provider_receive_time: value(headers, "alb_receive_time").map(str::to_owned),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_headers_follow_fixed_precedence_and_fingerprint_order() {
        let mut headers = HeaderMap::new();
        for (name, text) in [
            ("x-stainless-runtime-version", "24.15.0"),
            ("x-stainless-os", "Linux"),
            ("x-stainless-runtime", "node"),
            ("x-stainless-lang", "js"),
            ("x-stainless-retry-count", "invalid"),
            ("x-session-id", "other"),
            ("session_id", "primary"),
            ("request-id", "third"),
            ("x-mm-request-id", "second"),
            ("minimax-request-id", "first"),
        ] {
            headers.insert(name, text.parse().unwrap());
        }
        let request = RequestHeaders::from_headers(&headers);
        assert_eq!(
            request.session_headers,
            [
                ("session_id", "primary".into()),
                ("x-session-id", "other".into())
            ]
        );
        assert_eq!(
            request.sdk_fingerprint.as_deref(),
            Some("lang=js; os=Linux; runtime=node; runtime_version=24.15.0")
        );
        assert_eq!(request.retry_count, None);
        let provider_id =
            |headers: &HeaderMap| ResponseHeaders::from_headers(headers).provider_request_id;
        assert_eq!(provider_id(&headers).as_deref(), Some("first"));
        headers.remove("minimax-request-id");
        assert_eq!(provider_id(&headers).as_deref(), Some("second"));
        headers.insert("x-mm-request-id", "".parse().unwrap());
        assert_eq!(provider_id(&headers).as_deref(), Some("third"));
    }
}
