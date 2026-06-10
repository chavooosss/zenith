//! Maps [`ZenithError`] values to HTTP status codes.

use axum::http::StatusCode;
use axum::Json;
use zenith_core::{StorageError, SystemError, ZenithError};

/// JSON error body returned by the API.
pub fn json_error(err: ZenithError) -> (StatusCode, Json<serde_json::Value>) {
    let status = match &err {
        ZenithError::Storage(StorageError::ChunkNotFound { .. }) => StatusCode::NOT_FOUND,
        ZenithError::Storage(StorageError::ChunkAlreadyExists { .. }) => StatusCode::CONFLICT,
        ZenithError::Storage(StorageError::ChunkTooLarge { .. }) => StatusCode::PAYLOAD_TOO_LARGE,
        ZenithError::System(SystemError::InvalidNodeState { .. }) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        ZenithError::Cancelled => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(serde_json::json!({ "error": err.to_string() })),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use zenith_core::StorageError;

    #[test]
    fn chunk_not_found_maps_to_404() {
        let err = ZenithError::Storage(StorageError::ChunkNotFound { key: "abc".into() });
        let (status, _) = json_error(err);
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn chunk_too_large_maps_to_413() {
        let err = ZenithError::Storage(StorageError::ChunkTooLarge {
            actual: 100,
            limit: 50,
        });
        let (status, _) = json_error(err);
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn chunk_already_exists_maps_to_409() {
        let err = ZenithError::Storage(StorageError::ChunkAlreadyExists { key: "abc".into() });
        let (status, _) = json_error(err);
        assert_eq!(status, StatusCode::CONFLICT);
    }

    #[test]
    fn internal_error_maps_to_500() {
        let err = ZenithError::Internal("bir şeyler patladı".into());
        let (status, _) = json_error(err);
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn error_body_contains_message() {
        let err = ZenithError::Internal("test hatası".into());
        let (_, Json(body)) = json_error(err);
        assert!(body["error"].as_str().unwrap().contains("test hatası"));
    }
}
