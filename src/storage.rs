use anyhow::Error;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::{SystemTime, UNIX_EPOCH};
use std::io::Cursor;
use crate::error::RedisError;
use crate::rdb;
use crate::sorted_set::{ScoredMember, SortedSet};
use crate::stream::{Stream, StreamEntry, StreamId};

/// The payload held at a key. Strings and lists are stored as opaque bytes
/// (lists as a RESP-serialized Array); streams are stored as a [`Stream`] and
/// sorted sets as a [`SortedSet`]. Keeping them all in one enum lets a single `data` map own the whole key-space,
/// so every key carries the same expiry metadata and is looked up uniformly.
#[derive(Debug, PartialEq, Clone)]
pub enum Value {
    Bytes(Vec<u8>),
    Stream(Stream),
    SortedSet(SortedSet),
}

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

#[derive(Debug, PartialEq)]
pub struct StoredValue {
    expires_in_ms: Option<u64>,
    last_modified_timestamp: u128,
    pub value: Value,
}

impl StoredValue {
    pub fn from(value: Vec<u8>, expires_in_ms: Option<u64>) -> Result<StoredValue, anyhow::Error> {
        Ok(StoredValue {
            expires_in_ms,
            last_modified_timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_millis(),
            value: Value::Bytes(value),
        })
    }

    /// Wraps a [`Stream`] as a stored value with no expiry.
    pub fn stream(stream: Stream) -> Result<StoredValue, anyhow::Error> {
        Ok(StoredValue {
            expires_in_ms: None,
            last_modified_timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_millis(),
            value: Value::Stream(stream),
        })
    }

    /// Wraps a [`SortedSet`] as a stored value with no expiry.
    pub fn sorted_set(sorted_set: SortedSet) -> Result<StoredValue, anyhow::Error> {
        Ok(StoredValue {
            expires_in_ms: None,
            last_modified_timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)?
                .as_millis(),
            value: Value::SortedSet(sorted_set),
        })
    }

    /// Creates a StoredValue from an absolute expiry timestamp (ms since Unix epoch).
    /// Used when loading from RDB where expiry is stored as absolute time.
    pub fn with_absolute_expiry(value: Vec<u8>, expires_at_ms: Option<u64>) -> Result<StoredValue, anyhow::Error> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis();
        let expires_in_ms = expires_at_ms.map(|abs_ms| {
            let abs = abs_ms as u128;
            if abs > now_ms { (abs - now_ms) as u64 } else { 0 }
        });
        Ok(StoredValue {
            expires_in_ms,
            last_modified_timestamp: now_ms,
            value: Value::Bytes(value),
        })
    }

    /// Returns the raw payload if this value is a string; `None` for a stream
    /// or a sorted set. String-only by design: callers like `GET` must treat
    /// those as absent rather than receive their serialized bytes.
    pub fn string_value_as_bytes(&self) -> Option<&[u8]> {
        match &self.value {
            Value::Bytes(bytes) => Some(bytes),
            Value::Stream(_) | Value::SortedSet(_) => None,
        }
    }

    /// Returns the absolute expiry timestamp in ms since Unix epoch.
    pub fn expires_at_ms(&self) -> Option<u64> {
        self.expires_in_ms.map(|dur| self.last_modified_timestamp as u64 + dur)
    }

    /// Returns true if this value has already expired.
    pub fn is_expired(&self) -> bool {
        if let Some(expires_in_ms) = self.expires_in_ms {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            now_ms >= self.last_modified_timestamp + expires_in_ms as u128
        } else {
            false
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct Storage {
    pub data: HashMap<String, StoredValue>,
}

impl Storage {
    pub fn new(data: HashMap<String, StoredValue>) -> Storage {
        Storage { data }
    }

    /// The value at `key`, or `None` if the key is absent or expired.
    fn live_value(&self, key: &str) -> Option<&Value> {
        self.data
            .get(key)
            .filter(|stored| !stored.is_expired())
            .map(|stored| &stored.value)
    }

    /// The stream at `key`: `Ok(None)` if the key is absent or expired,
    /// `WRONGTYPE` if it holds another type.
    fn stream(&self, key: &str) -> Result<Option<&Stream>, RedisError> {
        match self.live_value(key) {
            None => Ok(None),
            Some(Value::Stream(stream)) => Ok(Some(stream)),
            Some(Value::Bytes(_) | Value::SortedSet(_)) => Err(RedisError::new(WRONG_TYPE)),
        }
    }

    /// The sorted set at `key`: `Ok(None)` if the key is absent or expired,
    /// `WRONGTYPE` if it holds another type.
    fn sorted_set(&self, key: &str) -> Result<Option<&SortedSet>, RedisError> {
        match self.live_value(key) {
            None => Ok(None),
            Some(Value::SortedSet(sorted_set)) => Ok(Some(sorted_set)),
            Some(Value::Bytes(_) | Value::Stream(_)) => Err(RedisError::new(WRONG_TYPE)),
        }
    }

    /// Append a stream entry with an explicit ID, creating the stream if
    /// needed. Errors with `WRONGTYPE` if `key` already holds a string or list.
    pub fn xadd(
        &mut self,
        key: &str,
        id: &str,
        fields: Vec<(String, String)>,
    ) -> Result<String, anyhow::Error> {
        // Append to an existing live stream, or reject a live non-stream value.
        if let Some(stored) = self.data.get_mut(key) {
            if !stored.is_expired() {
                return match &mut stored.value {
                    Value::Stream(stream) => Ok(stream.add(id, fields)?),
                    Value::Bytes(_) | Value::SortedSet(_) => Err(RedisError::new(WRONG_TYPE).into()),
                };
            }
        }

        // Key is absent or expired: build the stream first so a rejected ID
        // leaves no empty stream behind, then store it.
        let mut stream = Stream::new();
        let stored_id = stream.add(id, fields)?;
        self.data.insert(key.to_owned(), StoredValue::stream(stream)?);
        Ok(stored_id)
    }

    /// Returns the stream stored at `key`, if a live one exists there.
    pub fn get_stream(&self, key: &str) -> Option<&Stream> {
        self.stream(key).ok().flatten()
    }

    pub fn contains_stream(&self, key: &str) -> bool {
        self.get_stream(key).is_some()
    }

    pub fn xrange(&self, key: &str, start: StreamId, end: StreamId) -> Vec<StreamEntry> {
        self.get_stream(key)
            .map(|stream| stream.range(start, end))
            .unwrap_or_default()
    }

    /// The last ID of the stream at `key`, or `None` when the key holds no
    /// stream or the stream is empty. Used to resolve `$` in XREAD.
    pub fn stream_last_id(&self, key: &str) -> Option<StreamId> {
        self.get_stream(key).and_then(|stream| stream.last_id())
    }

    pub fn xread(&self, key: &str, after: StreamId) -> Vec<StreamEntry> {
        self.get_stream(key)
            .map(|stream| stream.read(after))
            .unwrap_or_default()
    }

    /// Sets the score of each of `members` in the sorted set at `key`, creating the set if the key is absent or expired. Returns how
    /// many members were newly added; members that already existed just get
    /// their score updated. Errors with `WRONGTYPE`, changing nothing, if
    /// `key` holds another type.
    pub fn zadd(&mut self, key: &str, members: &[ScoredMember]) -> Result<usize, anyhow::Error> {
        // One lookup yields the slot itself, so there is no second lookup
        // that could, in principle, come back empty.
        let stored_value = match self.data.entry(key.to_owned()) {
            Entry::Occupied(entry) if !entry.get().is_expired() => entry.into_mut(),
            // Expired is as good as absent: the dead value is replaced.
            Entry::Occupied(mut entry) => {
                entry.insert(StoredValue::sorted_set(SortedSet::new())?);
                entry.into_mut()
            }
            Entry::Vacant(entry) => entry.insert(StoredValue::sorted_set(SortedSet::new())?),
        };

        let Value::SortedSet(sorted_set) = &mut stored_value.value else {
            return Err(RedisError::new(WRONG_TYPE).into());
        };

        Ok(members
            .iter()
            .filter(|scored| sorted_set.add(&scored.member, scored.score))
            .count())
    }

    /// Removes each of `members` from the sorted set at `key`, returning how
    /// many were actually there. Like Redis, deletes the key once the set is
    /// left empty. A missing or expired key removes nothing; `WRONGTYPE`,
    /// changing nothing, if `key` holds another type.
    pub fn zrem(&mut self, key: &str, members: &[String]) -> Result<usize, anyhow::Error> {
        let Some(stored_value) = self.data.get_mut(key).filter(|stored| !stored.is_expired()) else {
            return Ok(0);
        };
        let Value::SortedSet(sorted_set) = &mut stored_value.value else {
            return Err(RedisError::new(WRONG_TYPE).into());
        };

        let removed = members.iter().filter(|member| sorted_set.remove(member)).count();
        if sorted_set.is_empty() {
            self.data.remove(key);
        }
        Ok(removed)
    }

    /// `member`'s 0-based rank in the sorted set at `key`, or `None` when the
    /// key is absent or expired or the member is not in the set. Errors with
    /// `WRONGTYPE` if `key` holds another type.
    pub fn zrank(&self, key: &str, member: &str) -> Result<Option<usize>, anyhow::Error> {
        Ok(self.sorted_set(key)?.and_then(|sorted_set| sorted_set.rank(member)))
    }

    /// `member`'s score in the sorted set at `key`, or `None` when the key is
    /// absent or expired or the member is not in the set. Errors with
    /// `WRONGTYPE` if `key` holds another type.
    pub fn zscore(&self, key: &str, member: &str) -> Result<Option<f64>, anyhow::Error> {
        Ok(self.sorted_set(key)?.and_then(|sorted_set| sorted_set.score(member)))
    }

    /// The members at positions `start..=stop` of the sorted set at `key` (see
    /// [`SortedSet::range`]); empty if the key is absent or expired,
    /// `WRONGTYPE` if it holds another type.
    pub fn zrange(&self, key: &str, start: i64, stop: i64) -> Result<Vec<String>, anyhow::Error> {
        Ok(self
            .sorted_set(key)?
            .map(|sorted_set| sorted_set.range(start, stop).map(str::to_owned).collect())
            .unwrap_or_default())
    }

    /// The number of members in the sorted set at `key`; 0 if the key is
    /// absent or expired, `WRONGTYPE` if it holds another type.
    pub fn zcard(&self, key: &str) -> Result<usize, anyhow::Error> {
        Ok(self.sorted_set(key)?.map_or(0, SortedSet::len))
    }

    /// Returns the sorted set stored at `key`, if a live one exists there.
    pub fn get_sorted_set(&self, key: &str) -> Option<&SortedSet> {
        self.sorted_set(key).ok().flatten()
    }

    pub fn as_rdb_bytes(&self) -> Result<Vec<u8>, Error> {
        let mut buffer: Vec<u8> = Vec::new();
        let mut writer = Cursor::new(&mut buffer);
        rdb::to_rdb(&self, &mut writer)?;
        Ok(buffer)
    }
    pub fn from_rdb_bytes(rdb: &[u8]) -> Result<Storage, Error> {
        let mut reader = Cursor::new(&rdb);
        rdb::from_rdb(&mut reader)
    }

    pub fn to_pairs(&self) -> HashMap<String, Vec<u8>> {
        let mut result = HashMap::new();
        for (key, value) in self.data.iter() {
            if let Value::Bytes(bytes) = &value.value {
                result.insert(key.clone(), bytes.clone());
            }
        }
        result
    }

    pub fn set(
        &mut self,
        key: &str,
        value: Vec<u8>,
        expires_in_ms: Option<u64>,
    ) -> Result<Option<StoredValue>, anyhow::Error> {
        // Inserting overwrites whatever was at the key, including a stream.
        Ok(self.data.insert(
            key.to_owned(),
            StoredValue::from(value, expires_in_ms)?,
        ))
    }

    pub fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>, anyhow::Error> {
        // GET only yields byte values; streams and sorted sets report as
        // absent here.
        Ok(match self.live_value(key) {
            Some(Value::Bytes(bytes)) => Some(bytes.clone()),
            Some(Value::Stream(_) | Value::SortedSet(_)) | None => None,
        })
    }

    /// Increments the integer held at `key` by one and returns the new value.
    ///
    /// An existing value is rewritten in place so the key keeps its original
    /// expiry, matching Redis, where INCR never touches the TTL. A key that is
    /// absent (or already expired, which is the same thing to a client) is
    /// created holding `1`, with no expiry.
    ///
    /// A value that isn't a base-10 integer - or is one that no longer fits in
    /// an `i64` - is rejected with `ERR value is not an integer or out of
    /// range`, leaving the stored value untouched.
    pub fn incr(&mut self, key: &str) -> Result<i64, anyhow::Error> {
        // Checked before taking the mutable borrow below so the missing-key
        // branch is free to insert through `self`.
        let is_live = self.live_value(key).is_some();

        if !is_live {
            // Absent or expired: the counter starts fresh at 1, and any expiry
            // left over from the dead value is dropped along with it.
            self.set(key, b"1".to_vec(), None)?;
            return Ok(1);
        }

        let stored_value = self
            .data
            .get_mut(key)
            .expect("key was just observed to be live");

        let Value::Bytes(bytes) = &stored_value.value else {
            return Err(RedisError::new(WRONG_TYPE).into());
        };

        // Non-UTF8 bytes, text that isn't a number, and numbers too large for an
        // i64 all fail here; Redis reports every one of them the same way.
        let current: i64 = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or_else(RedisError::not_an_integer)?;

        let incremented = current
            .checked_add(1)
            .ok_or_else(|| RedisError::new("ERR increment or decrement would overflow"))?;

        stored_value.value = Value::Bytes(incremented.to_string().into_bytes());
        Ok(incremented)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_storage_new_empty() -> Result<(), anyhow::Error> {
        let data: HashMap<String, StoredValue> = HashMap::new();
        let storage = Storage::new(data);
        assert_eq!(storage.data.len(), 0);
        Ok(())
    }

    #[test]
    fn test_storage_set_and_get() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("key1", b"value1".to_vec(), None)?;

        let result = storage.get("key1")?;
        assert_eq!(result, Some(b"value1".to_vec()));
        Ok(())
    }

    #[test]
    fn test_storage_get_nonexistent_key() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        let result = storage.get("nonexistent")?;
        assert_eq!(result, None);
        Ok(())
    }

    #[test]
    fn test_storage_overwrite_key() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("key", b"value1".to_vec(), None)?;
        storage.set("key", b"value2".to_vec(), None)?;

        let result = storage.get("key")?;
        assert_eq!(result, Some(b"value2".to_vec()));
        Ok(())
    }

    #[test]
    fn test_storage_set_returns_old_value() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("key", b"old".to_vec(), None)?;

        let old = storage.set("key", b"new".to_vec(), None)?;
        assert!(old.is_some());
        assert_eq!(old.unwrap().string_value_as_bytes().unwrap(), b"old");
        Ok(())
    }

    #[test]
    fn test_storage_expiration_not_expired() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage
            .set("key", b"value".to_vec(), Some(5000))?;

        let result = storage.get("key")?;
        assert_eq!(result, Some(b"value".to_vec()));
        Ok(())
    }

    #[test]
    fn test_storage_expiration_expired() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage
            .set("key", b"value".to_vec(), Some(100))?;

        thread::sleep(Duration::from_millis(150));

        let result = storage.get("key")?;
        assert_eq!(result, None);
        Ok(())
    }

    #[test]
    fn test_storage_no_expiration() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("key", b"value".to_vec(), None)?;

        thread::sleep(Duration::from_millis(100));

        let result = storage.get("key")?;
        assert_eq!(result, Some(b"value".to_vec()));
        Ok(())
    }

    #[test]
    fn test_storage_multiple_keys() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());

        for i in 0..10 {
            let key = format!("key{}", i);
            let value = format!("value{}", i);
            storage
                .set(&key, value.as_bytes().to_vec(), None)?;
        }

        assert_eq!(storage.data.len(), 10);

        for i in 0..10 {
            let key = format!("key{}", i);
            let result = storage.get(&key)?;
            assert_eq!(
                result,
                Some(format!("value{}", i).as_bytes().to_vec())
            );
        }
        Ok(())
    }

    #[test]
    fn test_storage_to_pairs() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("key1", b"value1".to_vec(), None)?;
        storage.set("key2", b"value2".to_vec(), None)?;

        let pairs = storage.to_pairs();
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs.get("key1"), Some(&b"value1".to_vec()));
        assert_eq!(pairs.get("key2"), Some(&b"value2".to_vec()));
        Ok(())
    }

    #[test]
    fn test_storage_binary_data() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        let binary = vec![0u8, 1, 2, 255, 254, 127];

        storage.set("binary_key", binary.clone(), None)?;
        let result = storage.get("binary_key")?;
        assert_eq!(result, Some(binary));
        Ok(())
    }

    #[test]
    fn test_storage_empty_value() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("empty", b"".to_vec(), None)?;

        let result = storage.get("empty")?;
        assert_eq!(result, Some(b"".to_vec()));
        Ok(())
    }

    #[test]
    fn test_with_absolute_expiry_future() -> Result<(), anyhow::Error> {
        let future_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis() as u64 + 60_000;
        let sv = StoredValue::with_absolute_expiry(b"val".to_vec(), Some(future_ms))?;
        assert!(!sv.is_expired());
        assert!(sv.expires_at_ms().is_some());
        Ok(())
    }

    #[test]
    fn test_with_absolute_expiry_past() -> Result<(), anyhow::Error> {
        let sv = StoredValue::with_absolute_expiry(b"val".to_vec(), Some(1000))?;
        assert!(sv.is_expired());
        Ok(())
    }

    #[test]
    fn test_with_absolute_expiry_none() -> Result<(), anyhow::Error> {
        let sv = StoredValue::with_absolute_expiry(b"val".to_vec(), None)?;
        assert!(!sv.is_expired());
        assert_eq!(sv.expires_at_ms(), None);
        Ok(())
    }

    #[test]
    fn test_expires_at_ms_roundtrip() -> Result<(), anyhow::Error> {
        let sv = StoredValue::from(b"val".to_vec(), Some(5000))?;
        let abs = sv.expires_at_ms().expect("should have expiry");
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
        assert!(abs >= now && abs <= now + 5100);
        Ok(())
    }

    #[test]
    fn test_is_expired_no_expiry() -> Result<(), anyhow::Error> {
        let sv = StoredValue::from(b"val".to_vec(), None)?;
        assert!(!sv.is_expired());
        Ok(())
    }

    #[test]
    fn test_xadd_creates_stream() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        let id = storage.xadd("s", "0-1", vec![("f".to_string(), "v".to_string())])?;
        assert_eq!(id, "0-1");
        assert!(storage.contains_stream("s"));
        Ok(())
    }

    #[test]
    fn test_xadd_on_existing_string_is_wrong_type() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("k", b"value".to_vec(), None)?;
        assert!(storage.xadd("k", "0-1", vec![]).is_err());
        assert!(!storage.contains_stream("k"));
        Ok(())
    }

    #[test]
    fn test_xrange_returns_inclusive_range() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.xadd("s", "0-1", vec![("a".to_string(), "1".to_string())])?;
        storage.xadd("s", "0-2", vec![("b".to_string(), "2".to_string())])?;
        storage.xadd("s", "0-3", vec![("c".to_string(), "3".to_string())])?;

        let entries = storage.xrange("s", StreamId::new(0, 2), StreamId::new(0, 3));
        let ids: Vec<String> = entries.iter().map(|e| e.id.to_string()).collect();
        assert_eq!(ids, vec!["0-2", "0-3"]);
        Ok(())
    }

    #[test]
    fn test_xrange_missing_key_is_empty() {
        let storage = Storage::new(HashMap::new());
        assert!(storage.xrange("missing", StreamId::ZERO, StreamId::new(u128::MAX, u64::MAX)).is_empty());
    }

    #[test]
    fn test_xread_returns_entries_after_id_exclusive() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.xadd("s", "0-1", vec![("a".to_string(), "1".to_string())])?;
        storage.xadd("s", "0-2", vec![("b".to_string(), "2".to_string())])?;
        storage.xadd("s", "0-3", vec![("c".to_string(), "3".to_string())])?;

        // XREAD is exclusive: reading after 0-1 skips 0-1 itself.
        let entries = storage.xread("s", StreamId::new(0, 1));
        let ids: Vec<String> = entries.iter().map(|e| e.id.to_string()).collect();
        assert_eq!(ids, vec!["0-2", "0-3"]);
        Ok(())
    }

    #[test]
    fn test_xread_missing_key_is_empty() {
        let storage = Storage::new(HashMap::new());
        assert!(storage.xread("missing", StreamId::ZERO).is_empty());
    }

    #[test]
    fn test_zadd_on_string_is_wrong_type_and_leaves_it() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("k", b"value".to_vec(), None)?;

        let error = storage.zadd("k", &[ScoredMember::new(1.0, "m")]).unwrap_err();
        assert_eq!(error.downcast::<RedisError>()?.message, WRONG_TYPE);
        assert_eq!(storage.get("k")?, Some(b"value".to_vec()));
        Ok(())
    }

    #[test]
    fn test_zadd_replaces_expired_key() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("k", b"value".to_vec(), Some(10))?;
        thread::sleep(Duration::from_millis(30));

        assert_eq!(storage.zadd("k", &[ScoredMember::new(1.0, "m")])?, 1);
        assert!(storage.get_sorted_set("k").is_some());
        Ok(())
    }

    #[test]
    fn test_zcard_counts_members_and_treats_missing_or_expired_as_empty() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        assert_eq!(storage.zcard("z")?, 0);

        storage.zadd("z", &[ScoredMember::new(1.0, "a"), ScoredMember::new(2.0, "b")])?;
        assert_eq!(storage.zcard("z")?, 2);

        storage.set("expired", b"value".to_vec(), Some(10))?;
        thread::sleep(Duration::from_millis(30));
        assert_eq!(storage.zcard("expired")?, 0);
        Ok(())
    }

    #[test]
    fn test_zrem_counts_removed_members_and_deletes_emptied_key() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.zadd("z", &[ScoredMember::new(1.0, "a"), ScoredMember::new(2.0, "b")])?;

        let members = |names: &[&str]| names.iter().map(|name| name.to_string()).collect::<Vec<_>>();
        assert_eq!(storage.zrem("z", &members(&["a", "missing", "a"]))?, 1);
        assert_eq!(storage.zrange("z", 0, -1)?, vec!["b".to_string()]);

        assert_eq!(storage.zrem("z", &members(&["b"]))?, 1);
        assert!(!storage.data.contains_key("z"));

        assert_eq!(storage.zrem("z", &members(&["b"]))?, 0);
        Ok(())
    }

    #[test]
    fn test_zrem_on_string_is_wrong_type_and_leaves_it() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("k", b"value".to_vec(), None)?;

        let error = storage.zrem("k", &["m".to_string()]).unwrap_err();
        assert_eq!(error.downcast::<RedisError>()?.message, WRONG_TYPE);
        assert_eq!(storage.get("k")?, Some(b"value".to_vec()));
        Ok(())
    }

    #[test]
    fn test_zrem_on_expired_key_removes_nothing() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.set("k", b"value".to_vec(), Some(10))?;
        thread::sleep(Duration::from_millis(30));

        assert_eq!(storage.zrem("k", &["m".to_string()])?, 0);
        Ok(())
    }

    #[test]
    fn test_set_clears_existing_stream() -> Result<(), anyhow::Error> {
        let mut storage = Storage::new(HashMap::new());
        storage.xadd("k", "0-1", vec![])?;
        assert!(storage.contains_stream("k"));

        storage.set("k", b"value".to_vec(), None)?;
        assert!(!storage.contains_stream("k"));
        assert_eq!(storage.get("k")?, Some(b"value".to_vec()));
        Ok(())
    }
}