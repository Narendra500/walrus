use crate::{frame, parse::ParseError};
use core::fmt;

const WRONGTYPE_ERR: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const CONNECTION_CLOSED_ERR: &str = "Connection closed";
const END_OF_STREAM_ERR: &str = "End of stream";
const INDEX_OUT_OF_RANGE: &str = "Index requested out of range for the array";

#[derive(Debug)]
pub enum WalrusError {
    WrongType,
    EndOfStream,
    Internal(String),
    ConnectionClosed,
    SyntaxError(String),
    IndexOutOfRange,
}

impl WalrusError {
    pub(crate) fn get_msg(&self) -> &str {
        match self {
            WalrusError::WrongType => WRONGTYPE_ERR,
            WalrusError::EndOfStream => END_OF_STREAM_ERR,
            WalrusError::Internal(msg) | WalrusError::SyntaxError(msg) => msg,
            WalrusError::ConnectionClosed => CONNECTION_CLOSED_ERR,
            WalrusError::IndexOutOfRange => INDEX_OUT_OF_RANGE,
        }
    }
}

impl std::fmt::Display for WalrusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WalrusError::WrongType => fmt::Display::fmt(WRONGTYPE_ERR, f),
            WalrusError::EndOfStream => fmt::Display::fmt(END_OF_STREAM_ERR, f),
            WalrusError::Internal(msg) | WalrusError::SyntaxError(msg) => fmt::Display::fmt(msg, f),
            WalrusError::ConnectionClosed => fmt::Display::fmt(CONNECTION_CLOSED_ERR, f),
            WalrusError::IndexOutOfRange => fmt::Display::fmt(INDEX_OUT_OF_RANGE, f),
        }
    }
}

impl From<std::io::Error> for WalrusError {
    fn from(err: std::io::Error) -> Self {
        WalrusError::Internal(err.to_string())
    }
}

impl std::error::Error for WalrusError {}

impl From<ParseError> for WalrusError {
    fn from(err: ParseError) -> Self {
        match err {
            ParseError::ConnectionClosed => WalrusError::ConnectionClosed,
            // Not acutally an error, just signifies that all input has been consumed.
            ParseError::EndOfStream => WalrusError::EndOfStream,
            ParseError::Other(err) => WalrusError::Internal(err.to_string()),
        }
    }
}

impl From<&str> for WalrusError {
    fn from(err: &str) -> Self {
        WalrusError::Internal(err.to_string())
    }
}

impl From<String> for WalrusError {
    fn from(err: String) -> Self {
        WalrusError::Internal(err)
    }
}

impl Into<String> for WalrusError {
    fn into(self) -> String {
        match self {
            WalrusError::WrongType => WRONGTYPE_ERR.into(),
            WalrusError::EndOfStream => END_OF_STREAM_ERR.into(),
            WalrusError::Internal(msg) | WalrusError::SyntaxError(msg) => msg,
            WalrusError::ConnectionClosed => CONNECTION_CLOSED_ERR.into(),
            WalrusError::IndexOutOfRange => INDEX_OUT_OF_RANGE.into(),
        }
    }
}

impl From<frame::Error> for WalrusError {
    fn from(err: frame::Error) -> Self {
        match err {
            frame::Error::Incomplete => WalrusError::ConnectionClosed,
            frame::Error::Other(err) => WalrusError::Internal(err.into()),
        }
    }
}
