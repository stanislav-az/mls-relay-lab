//! Serve the debugger and the API from the same loopback origin. Keep the
//! TypeScript build optional for CLI users and never expose the source tree.

use super::ApiError;
use axum::{
    extract::Path,
    http::{StatusCode, header},
    response::{Html, IntoResponse, Response},
};
use std::path::Path as FilePath;
use tokio::task::spawn_blocking;

const DIST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../visualization/dist");
const MODULES: &[&str] = &[
    "main.js",
    "api.js",
    "synchronization.js",
    "view.js",
    "timeline.js",
];

pub(super) async fn index() -> Result<Response, ApiError> {
    let built = spawn_blocking(|| {
        MODULES
            .iter()
            .all(|file| FilePath::new(DIST).join(file).is_file())
    })
    .await
    .map_err(|_| ApiError::Internal)?;
    if !built {
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            Html("<!doctype html><meta charset=utf-8><title>MLS Relay Lab</title>\
                  <h1>Build the debugger first</h1>\
                  <p>In the <code>visualization</code> directory, run \
                  <code>yarn install --immutable &amp;&amp; yarn build</code>, then refresh this page.</p>"),
        ).into_response());
    }
    Ok(Html(include_str!("../../../visualization/index.html")).into_response())
}

pub(super) async fn asset(Path(name): Path<String>) -> Result<Response, ApiError> {
    if name == "styles.css" {
        return Ok((
            [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
            include_str!("../../../visualization/styles.css"),
        )
            .into_response());
    }
    if !MODULES.contains(&name.as_str()) {
        return Err(ApiError::RouteNotFound);
    }
    let script = spawn_blocking(move || std::fs::read(FilePath::new(DIST).join(name)))
        .await
        .map_err(|_| ApiError::Internal)?
        .map_err(|_| ApiError::Internal)?;
    Ok((
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        script,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn assets_only_serve_the_browser_allowlist() {
        for name in ["../Cargo.toml", "index.html", "src/main.ts", "other.js"] {
            assert!(matches!(
                asset(Path(name.into())).await,
                Err(ApiError::RouteNotFound)
            ));
        }
        let css = asset(Path("styles.css".into())).await.unwrap();
        assert_eq!(
            css.headers()[header::CONTENT_TYPE],
            "text/css; charset=utf-8"
        );
    }

    #[tokio::test]
    async fn index_serves_a_complete_build_or_explains_how_to_build_it() {
        let response = index().await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        let html = std::str::from_utf8(&body).unwrap();
        if MODULES
            .iter()
            .any(|name| !FilePath::new(DIST).join(name).is_file())
        {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(html.contains("yarn build"));
            return;
        }
        assert_eq!(status, StatusCode::OK);
        assert!(html.contains("/assets/main.js"));
        assert!(html.contains("/assets/styles.css"));
        for name in MODULES {
            let response = asset(Path(name.to_string())).await.unwrap();
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "text/javascript; charset=utf-8"
            );
        }
    }
}
