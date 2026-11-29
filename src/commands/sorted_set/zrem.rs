//! ZREM <key> <member> [<member> ...]
//!
//! Removes the given members from the sorted set at `key` and replies with
//! the number of members actually removed, as a RESP integer. Members not in
//! the set are ignored, and a missing key replies with 0. Removing the last
//! member deletes the key.

use std::sync::Mutex;

use anyhow::anyhow;
use log::*;

use crate::commands::RedisCommand;
use crate::error::RedisError;
use crate::protocol;
use crate::protocol::DataType;
use crate::storage::Storage;

/// ZREM command implementation.
pub struct ZRem {
    pub message: DataType,
}

impl RedisCommand for ZRem {
    fn execute(&self, storage: &Mutex<Storage>) -> Result<Vec<DataType>, anyhow::Error> {
        let instructions: Vec<String> = self.message.as_string_vec()?;

        let [_, key, members @ ..] = instructions.as_slice() else {
            return Err(Self::wrong_number_of_arguments());
        };
        if members.is_empty() {
            return Err(Self::wrong_number_of_arguments());
        }

        debug!("ZREM {} {:?}", key, members);

        let removed = storage
            .lock()
            .map_err(|e| anyhow!("Failed to lock storage: {}", e))?
            .zrem(key, members)?;

        Ok(vec![protocol::integer(removed as i64)])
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
        "ZREM"
    }
}

impl ZRem {
    fn wrong_number_of_arguments() -> anyhow::Error {
        RedisError::new("ERR wrong number of arguments for 'zrem' command").into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use crate::commands::sorted_set::zadd;
    use crate::commands::{client_error_message, command_message, create_test_storage, set};

    fn zrem(parts: &[&str]) -> ZRem {
        ZRem { message: command_message(parts) }
    }

    fn members(storage: &Mutex<Storage>, key: &str) -> Vec<String> {
        storage.lock().unwrap().zrange(key, 0, -1).unwrap()
    }

    /// The set the tester builds: "baz" first, then "bar" and "foo" tied.
    fn seeded_storage() -> anyhow::Result<Arc<Mutex<Storage>>> {
        let storage = create_test_storage();
        zadd(&["ZADD", "zset_key", "80.5", "foo"]).execute(&storage)?;
        zadd(&["ZADD", "zset_key", "50.3", "baz"]).execute(&storage)?;
        zadd(&["ZADD", "zset_key", "80.5", "bar"]).execute(&storage)?;
        Ok(storage)
    }

    #[test]
    fn test_zrem_removes_member_and_returns_one() -> anyhow::Result<()> {
        let storage = seeded_storage()?;

        let reply = zrem(&["ZREM", "zset_key", "baz"]).execute(&storage)?;
        assert_eq!(reply, vec![protocol::integer(1)]);
        assert_eq!(reply[0].serialize(), b":1\r\n");
        assert_eq!(members(&storage, "zset_key"), vec!["bar", "foo"]);
        Ok(())
    }

    #[test]
    fn test_zrem_missing_member_or_key_returns_zero() -> anyhow::Result<()> {
        let storage = seeded_storage()?;

        assert_eq!(
            zrem(&["ZREM", "zset_key", "missing_member"]).execute(&storage)?,
            vec![protocol::integer(0)]
        );
        assert_eq!(members(&storage, "zset_key"), vec!["baz", "bar", "foo"]);

        assert_eq!(
            zrem(&["ZREM", "missing_key", "foo"]).execute(&storage)?,
            vec![protocol::integer(0)]
        );
        Ok(())
    }

    #[test]
    fn test_zrem_multiple_members_counts_only_removed_ones() -> anyhow::Result<()> {
        let storage = seeded_storage()?;

        // "foo" is repeated and "missing" is not there: two members go.
        let reply = zrem(&["ZREM", "zset_key", "foo", "missing", "baz", "foo"]).execute(&storage)?;
        assert_eq!(reply, vec![protocol::integer(2)]);
        assert_eq!(members(&storage, "zset_key"), vec!["bar"]);
        Ok(())
    }

    #[test]
    fn test_zrem_last_member_deletes_key() -> anyhow::Result<()> {
        let storage = create_test_storage();
        zadd(&["ZADD", "z", "1", "m"]).execute(&storage)?;

        assert_eq!(zrem(&["ZREM", "z", "m"]).execute(&storage)?, vec![protocol::integer(1)]);
        assert!(storage.lock().unwrap().get_sorted_set("z").is_none());
        Ok(())
    }

    #[test]
    fn test_zrem_wrong_number_of_arguments() {
        let storage = create_test_storage();
        for parts in [&["ZREM"][..], &["ZREM", "z"]] {
            let error = zrem(parts).execute(&storage).unwrap_err();
            assert_eq!(client_error_message(error), "ERR wrong number of arguments for 'zrem' command");
        }
    }

    #[test]
    fn test_zrem_on_string_key_is_wrong_type() -> anyhow::Result<()> {
        let storage = create_test_storage();
        set(&["SET", "k", "v"]).execute(&storage)?;

        let error = zrem(&["ZREM", "k", "m"]).execute(&storage).unwrap_err();
        assert_eq!(
            client_error_message(error),
            "WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        Ok(())
    }

    #[test]
    fn test_zrem_is_propagated_to_replicas() {
        assert!(zrem(&["ZREM", "z", "m"]).is_propagated_to_replicas());
    }
}
