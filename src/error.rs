use std::fmt;

use crate::protocol::{self, DataType};

#[derive(Debug, PartialEq, Clone)]
pub struct RedisError {
    pub message: String,
}

impl RedisError {
    pub(crate) fn new(message: &str) -> RedisError {
        RedisError {
            message: message.to_owned()
        }
    }

    pub(crate) fn not_an_integer() -> RedisError {
        RedisError::new("ERR value is not an integer or out of range")
    }

    pub(crate) fn not_a_float() -> RedisError {
        RedisError::new("ERR value is not a valid float")
    }

    pub(crate) fn as_protocol_error(&self) -> DataType {
        protocol::simple_error(&self.message)
    }
}

impl std::error::Error for RedisError {}

impl fmt::Display for RedisError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RedisError: {}", self.message)
    }
}