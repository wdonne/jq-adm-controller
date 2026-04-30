use crate::error::OperatorError::{BadRequest, Missing, Payload};
use kube_runtime::watcher;
use log::error;
use salvo::http::{ParseError, StatusError};
use salvo::{async_trait, Depot, Request, Response, Writer};
use std::io;
use std::string::FromUtf8Error;
use thiserror::Error;

#[derive(Error, Debug)]
pub(crate) enum OperatorError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("file error: {0}")]
    File(#[from] io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] immutable_json::error::Error),
    #[error("kube API error")]
    Kube(#[from] kube::Error),
    #[error("lock error")]
    Lock(),
    #[error("missing metadata.name field")]
    Metadata,
    #[error("{0}")]
    Missing(String),
    #[error("the result of policy {0} is not a Boolean")]
    NotBoolean(String),
    #[error("the result of policy {0} is not an object")]
    NotObject(String),
    #[error("request parse error: {0}")]
    Payload(#[from] ParseError),
    #[error("policy {0}, has error {1}")]
    Policy(String, String),
    #[error("salvo: {0}")]
    Salvo(#[from] salvo::Error),
    #[error("UTF-8 encoding error: {0}")]
    Utf8(#[from] FromUtf8Error),
    #[error("watcher error: {0}")]
    Watcher(#[from] watcher::Error),
}

impl From<OperatorError> for watcher::Error {
    fn from(value: OperatorError) -> Self {
        watch_error(&value.to_string())
    }
}

#[async_trait]
impl Writer for OperatorError {
    async fn write(mut self, _req: &mut Request, _depot: &mut Depot, res: &mut Response) {
        error!("OperatorError: {0}", self);
        match self {
            BadRequest(_) => res.render(StatusError::bad_request()),
            Payload(e) => res.render(StatusError::bad_request().brief(e.to_string())),
            Missing(e) => res.render(StatusError::bad_request().brief(e.to_string())),
            _ => res.render(StatusError::internal_server_error().brief("unknown error")),
        }
    }
}

pub(crate) fn watch_error(msg: &str) -> watcher::Error {
    watcher::Error::WatchError(kube_core::response::Status::failure(msg, "Error").boxed())
}
