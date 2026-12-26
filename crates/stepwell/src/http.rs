//! Transport over HTTP with `reqwest`.

use std::time::Duration;

use tokio::time::Instant;

use crate::{Error, Request, Response, Transport, TransportError};

/// Sends requests over HTTP.
#[derive(Clone, Debug)]
pub struct Http {
    client: reqwest::Client,
    address: String,
    started: Instant,
}

impl Http {
    /// A transport for the engine at this address.
    ///
    /// # Errors
    ///
    /// Fails if the address is not a valid URL.
    pub fn new(address: &str) -> Result<Self, Error> {
        let invalid = |reason: String| {
            Error::Configuration(format!("the address {address:?} is invalid: {reason}"))
        };
        let url = reqwest::Url::parse(address).map_err(|error| invalid(error.to_string()))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(invalid("it has to start with http:// or https://".into()));
        }
        let client = reqwest::Client::builder()
            .tcp_nodelay(true)
            .user_agent(concat!("stepwell-rust/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| Error::Configuration(error.to_string()))?;
        let address = url.as_str().trim_end_matches('/').to_owned();
        Ok(Self {
            client,
            address,
            started: Instant::now(),
        })
    }
}

impl Transport for Http {
    async fn send(&self, request: Request) -> Result<Response, TransportError> {
        let method =
            reqwest::Method::from_bytes(request.method.as_bytes()).map_err(TransportError::new)?;
        let url = format!("{}{}", self.address, request.path);
        let mut builder = self.client.request(method, url).timeout(request.timeout);
        for (name, value) in request.headers {
            builder = builder.header(name, value);
        }
        let response = builder
            .body(request.body)
            .send()
            .await
            .map_err(TransportError::new)?;
        let retry_after = response.headers().get("retry-after");
        let retry_after = retry_after.and_then(|value| value.to_str().ok()?.parse().ok());
        let status = response.status().as_u16();
        let body = response
            .bytes()
            .await
            .map_err(TransportError::new)?
            .to_vec();
        Ok(Response {
            status,
            retry_after,
            body,
        })
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}
