//! GEOADD <key> <longitude> <latitude> <member> [<longitude> <latitude> <member> ...]
//!
//! Adds locations to the geospatial index at `key`. Replies with the number
//! of locations added, as a RESP integer.
//!
//! For now only the reply is implemented: coordinates are not validated and
//! locations are not stored yet, so every location given counts as added.
//! The NX/XX/CH options are not supported.

use std::sync::Mutex;

use log::*;

use crate::commands::RedisCommand;
use crate::error::RedisError;
use crate::protocol;
use crate::protocol::DataType;
use crate::storage::Storage;

/// GEOADD command implementation.
pub struct GeoAdd {
    pub message: DataType,
}

impl RedisCommand for GeoAdd {
    fn execute(&self, _storage: &Mutex<Storage>) -> Result<Vec<DataType>, anyhow::Error> {
        let instructions: Vec<String> = self.message.as_string_vec()?;

        if instructions.len() < 5 {
            return Err(
                RedisError::new("ERR wrong number of arguments for 'geoadd' command").into(),
            );
        }
        if (instructions.len() - 2) % 3 != 0 {
            return Err(RedisError::new("ERR syntax error").into());
        }

        let key = &instructions[1];
        let locations = &instructions[2..];

        debug!("GEOADD {} {:?}", key, locations);

        let added = locations.len() / 3;
        Ok(vec![protocol::integer(added as i64)])
    }

    fn is_propagated_to_replicas(&self) -> bool {
        true
    }

    fn should_always_reply(&self) -> bool {
        false
    }

    fn serialize(&self) -> Vec<u8> {
        self.message.serialize()
    }

    fn name(&self) -> &str {
        "GEOADD"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::{client_error_message, command_message, create_test_storage};

    fn geoadd(parts: &[&str]) -> GeoAdd {
        GeoAdd { message: command_message(parts) }
    }

    #[test]
    fn test_geoadd_single_location_returns_one() -> anyhow::Result<()> {
        let storage = create_test_storage();
        let reply = geoadd(&["GEOADD", "places", "11.5030378", "48.164271", "Munich"]).execute(&storage)?;

        assert_eq!(reply, vec![protocol::integer(1)]);
        Ok(())
    }

    #[test]
    fn test_geoadd_counts_every_location() -> anyhow::Result<()> {
        let storage = create_test_storage();
        let reply = geoadd(&[
            "GEOADD", "places",
            "11.5030378", "48.164271", "Munich",
            "-0.0884948", "51.506479", "London",
        ])
        .execute(&storage)?;

        assert_eq!(reply, vec![protocol::integer(2)]);
        Ok(())
    }

    #[test]
    fn test_geoadd_too_few_arguments() {
        let storage = create_test_storage();
        for parts in [&["GEOADD", "places", "1", "2"][..], &["GEOADD", "places"], &["GEOADD"]] {
            let error = geoadd(parts).execute(&storage).unwrap_err();
            assert_eq!(client_error_message(error), "ERR wrong number of arguments for 'geoadd' command");
        }
    }

    #[test]
    fn test_geoadd_incomplete_location_is_syntax_error() {
        let storage = create_test_storage();
        let error = geoadd(&["GEOADD", "places", "1", "2", "a", "3"]).execute(&storage).unwrap_err();

        assert_eq!(client_error_message(error), "ERR syntax error");
    }

    #[test]
    fn test_geoadd_is_propagated_to_replicas() {
        assert!(geoadd(&["GEOADD", "places", "1", "2", "a"]).is_propagated_to_replicas());
    }
}
