//! GEOADD <key> <longitude> <latitude> <member> [<longitude> <latitude> <member> ...]
//!
//! Adds locations to the geospatial index at `key`. Replies with the number
//! of locations added, as a RESP integer.
//!
//! Coordinates must lie within the bounds of the Web Mercator projection
//! (EPSG:3857) that Redis uses; see [`parse_coordinates`]. Every location is
//! validated before any is added, so one bad location rejects the command.
//!
//! Locations are not stored yet, so every valid location given counts as
//! added. The NX/XX/CH options are not supported.

use std::sync::Mutex;

use log::*;

use crate::commands::{parse_float, RedisCommand};
use crate::error::RedisError;
use crate::protocol;
use crate::protocol::DataType;
use crate::storage::Storage;

/// Longitude bounds, in degrees. Both are inclusive.
const LONGITUDE_MIN: f64 = -180.0;
const LONGITUDE_MAX: f64 = 180.0;

/// Latitude bounds, in degrees. Both are inclusive. Web Mercator cuts the
/// map off short of the poles, where the projection stretches to infinity.
const LATITUDE_MIN: f64 = -85.05112878;
const LATITUDE_MAX: f64 = 85.05112878;

/// Reads a longitude,latitude pair the way Redis does: both must be floats
/// (never NaN), and together they must fall within the Web Mercator bounds.
/// Replies to an out-of-bounds pair with Redis's error, which names both
/// coordinates printed to six decimal places.
pub(crate) fn parse_coordinates(longitude: &str, latitude: &str) -> Result<(f64, f64), anyhow::Error> {
    let longitude = parse_float(longitude)?;
    let latitude = parse_float(latitude)?;

    if !(LONGITUDE_MIN..=LONGITUDE_MAX).contains(&longitude)
        || !(LATITUDE_MIN..=LATITUDE_MAX).contains(&latitude)
    {
        return Err(RedisError::new(&format!(
            "ERR invalid longitude,latitude pair {:.6},{:.6}",
            longitude, latitude
        ))
        .into());
    }
    Ok((longitude, latitude))
}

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

        for location in locations.chunks(3) {
            parse_coordinates(&location[0], &location[1])?;
        }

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
    fn test_geoadd_accepts_coordinates_on_the_bounds() -> anyhow::Result<()> {
        let storage = create_test_storage();
        let reply = geoadd(&[
            "GEOADD", "places",
            "-180", "-85.05112878", "southwest",
            "180", "85.05112878", "northeast",
        ])
        .execute(&storage)?;

        assert_eq!(reply, vec![protocol::integer(2)]);
        Ok(())
    }

    #[test]
    fn test_geoadd_rejects_invalid_latitude() {
        let storage = create_test_storage();
        for (latitude, expected) in [("90", "90.000000"), ("-85.05112879", "-85.051129")] {
            let error = geoadd(&["GEOADD", "places", "180", latitude, "test1"]).execute(&storage).unwrap_err();
            assert_eq!(
                client_error_message(error),
                format!("ERR invalid longitude,latitude pair 180.000000,{}", expected)
            );
        }
    }

    #[test]
    fn test_geoadd_rejects_invalid_longitude() {
        let storage = create_test_storage();
        for (longitude, expected) in [("181", "181.000000"), ("-180.0000001", "-180.000000")] {
            let error = geoadd(&["GEOADD", "places", longitude, "0.3", "test2"]).execute(&storage).unwrap_err();
            assert_eq!(
                client_error_message(error),
                format!("ERR invalid longitude,latitude pair {},0.300000", expected)
            );
        }
    }

    #[test]
    fn test_geoadd_rejects_infinite_coordinates() {
        let storage = create_test_storage();
        let error = geoadd(&["GEOADD", "places", "inf", "0", "a"]).execute(&storage).unwrap_err();

        assert_eq!(client_error_message(error), "ERR invalid longitude,latitude pair inf,0.000000");
    }

    #[test]
    fn test_geoadd_one_invalid_location_rejects_the_command() {
        let storage = create_test_storage();
        let error = geoadd(&[
            "GEOADD", "places",
            "11.5030378", "48.164271", "Munich",
            "200", "100", "foo",
        ])
        .execute(&storage)
        .unwrap_err();

        assert_eq!(client_error_message(error), "ERR invalid longitude,latitude pair 200.000000,100.000000");
    }

    #[test]
    fn test_geoadd_rejects_coordinates_that_are_not_floats() {
        let storage = create_test_storage();
        for (longitude, latitude) in [("abc", "0"), ("0", "abc"), ("nan", "0"), ("0", "NaN"), ("", "0")] {
            let error = geoadd(&["GEOADD", "places", longitude, latitude, "a"]).execute(&storage).unwrap_err();
            assert_eq!(client_error_message(error), "ERR value is not a valid float");
        }
    }

    #[test]
    fn test_geoadd_is_propagated_to_replicas() {
        assert!(geoadd(&["GEOADD", "places", "1", "2", "a"]).is_propagated_to_replicas());
    }
}
