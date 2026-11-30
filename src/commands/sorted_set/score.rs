//! Converting sorted set scores to the text clients receive. Score
//! arguments are read with [`crate::commands::parse_float`].

/// Writes a score the way Redis replies with one: the shortest decimal that
/// reads back as the same number, so `20.0` becomes `20` and `30.1` stays
/// `30.1`. Infinities come out as `inf` and `-inf`.
///
/// Redis switches to exponent notation for very large or very small scores
/// (`1e+21`, `1e-7`) where this writes every digit out. Both parse back to
/// the same score.
pub(crate) fn format_score(score: f64) -> String {
    // Rust writes negative zero as `-0`; Redis replies `0`.
    if score == 0.0 {
        return "0".to_owned();
    }
    score.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::parse_float;

    #[test]
    fn test_format_score_uses_shortest_decimal() {
        assert_eq!(format_score(30.1), "30.1");
        assert_eq!(format_score(100.99), "100.99");
        assert_eq!(format_score(-2.5), "-2.5");
        assert_eq!(format_score(0.1 + 0.2), "0.30000000000000004");
    }

    #[test]
    fn test_format_score_drops_fraction_of_whole_numbers() {
        assert_eq!(format_score(20.0), "20");
        assert_eq!(format_score(-4.0), "-4");
    }

    #[test]
    fn test_format_score_negative_zero_is_zero() {
        assert_eq!(format_score(-0.0), "0");
        assert_eq!(format_score(0.0), "0");
    }

    #[test]
    fn test_format_score_infinities() {
        assert_eq!(format_score(f64::INFINITY), "inf");
        assert_eq!(format_score(f64::NEG_INFINITY), "-inf");
    }

    #[test]
    fn test_format_score_round_trips_extreme_scores() {
        for score in [1e21, -1e21, 1e-7, 5e-324, f64::MAX, f64::MIN, f64::MIN_POSITIVE] {
            assert_eq!(parse_float(&format_score(score)).unwrap(), score, "round-tripping {}", score);
        }
    }
}
