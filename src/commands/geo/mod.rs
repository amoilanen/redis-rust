/// Geospatial command family.
///
/// Groups every Redis command that operates on geospatial indexes (GEOADD,
/// ...). Redis stores locations in a sorted set, scored by geohash, so this
/// family builds on the sorted set data type.

pub mod geoadd;

pub use geoadd::GeoAdd;
