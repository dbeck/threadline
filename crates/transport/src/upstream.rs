use std::str::FromStr;

use anyhow::{Result, anyhow, ensure};
use hyper::Uri;
use hyper::http::uri::{Authority, Scheme};

#[derive(Clone)]
pub struct Upstream {
    scheme: Scheme,
    authority: Authority,
    base_path: String,
}

impl FromStr for Upstream {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        ensure!(
            !value.contains(['?', '#']),
            "upstream URL cannot contain a query or fragment"
        );
        let uri: Uri = value.parse().map_err(|_| anyhow!("invalid upstream URL"))?;
        let scheme = uri
            .scheme()
            .filter(|s| **s == Scheme::HTTP || **s == Scheme::HTTPS)
            .ok_or_else(|| anyhow!("upstream URL must use http or https"))?;
        let authority = uri
            .authority()
            .ok_or_else(|| anyhow!("missing upstream host"))?;
        ensure!(
            !authority.as_str().contains('@'),
            "upstream URL cannot contain credentials"
        );
        ensure!(!authority.host().is_empty(), "missing upstream host");
        let port = &authority.as_str()[authority.host().len()..];
        ensure!(
            port.is_empty() || authority.port_u16().is_some(),
            "invalid upstream port"
        );
        Ok(Self {
            scheme: scheme.clone(),
            authority: authority.clone(),
            base_path: uri.path().trim_end_matches('/').to_owned(),
        })
    }
}

impl Upstream {
    pub(super) fn uses_tls(&self) -> bool {
        self.scheme == Scheme::HTTPS
    }

    pub(super) fn destination(&self, incoming: &Uri) -> Result<Uri> {
        let path = incoming.path_and_query().map(|p| p.as_str()).unwrap_or("/");
        ensure!(path.starts_with('/'), "expected a request path");
        Ok(Uri::builder()
            .scheme(self.scheme.clone())
            .authority(self.authority.clone())
            .path_and_query(format!("{}{path}", self.base_path))
            .build()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_the_base_path_and_keeps_the_configured_authority() {
        let upstream: Upstream = "https://[::1]:8443/api/".parse().unwrap();
        let incoming = "http://elsewhere/v1/a%2Fb?a=1&a=2".parse().unwrap();
        assert_eq!(
            upstream.destination(&incoming).unwrap(),
            "https://[::1]:8443/api/v1/a%2Fb?a=1&a=2"
        );
    }

    #[test]
    fn rejects_invalid_destinations() {
        for url in [
            "relative",
            "ftp://host",
            "https://user@host",
            "http://host:bad",
            "http://host:65536",
            "http://host:",
            "http://host/?q=1",
            "http://host/#part",
        ] {
            assert!(url.parse::<Upstream>().is_err(), "{url}");
        }
    }
}
