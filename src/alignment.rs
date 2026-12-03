/// Strategy for aligning bar boundaries to a reference time.
#[derive(Clone, Copy, Debug)]
pub enum TimeAlignment {
    /// Align to the UTC day boundary (midnight).
    UTC,
    /// Custom offset in nanoseconds applied to timestamps.
    Custom(i64),
}

impl TimeAlignment {
    /// Align a timestamp to the day boundary.
    pub fn align(self, timestamp_nanos: i64) -> i64 {
        match self {
            TimeAlignment::UTC => {
                let nanos_per_day = 86_400_000_000_000;
                timestamp_nanos.saturating_sub(timestamp_nanos.rem_euclid(nanos_per_day))
            }
            TimeAlignment::Custom(offset_ns) => timestamp_nanos.saturating_add(offset_ns),
        }
    }

    /// Align a timestamp to the nearest interval boundary.
    ///
    /// For `TimeAlignment::UTC`, this produces bars on clean calendar
    /// boundaries (e.g. `:00`, `:15`, `:30`, `:45` for a 15-minute interval).
    ///
    /// For `TimeAlignment::Custom(offset)`, the offset is applied before
    /// truncating so that exchange-local boundaries are respected.
    pub fn align_to_interval(self, timestamp_nanos: i64, interval_nanos: i64) -> i64 {
        if interval_nanos <= 0 {
            return timestamp_nanos;
        }
        match self {
            TimeAlignment::UTC => {
                timestamp_nanos.saturating_sub(timestamp_nanos.rem_euclid(interval_nanos))
            }
            TimeAlignment::Custom(offset_ns) => {
                let adjusted = timestamp_nanos.saturating_add(offset_ns);
                adjusted
                    .saturating_sub(adjusted.rem_euclid(interval_nanos))
                    .saturating_sub(offset_ns)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_utc_alignment() {
        let aligned = TimeAlignment::UTC.align(0);
        assert_eq!(aligned, 0);

        let aligned = TimeAlignment::UTC.align(100_000_000_000);
        assert_eq!(aligned, 0);
    }

    #[test]
    fn test_custom_alignment() {
        let aligned = TimeAlignment::Custom(0).align(100);
        assert_eq!(aligned, 100);

        let aligned = TimeAlignment::Custom(10_000).align(1_000);
        assert_eq!(aligned, 11_000);
    }

    #[test]
    fn test_align_to_interval() {
        // 15-minute bars: T=650s should align to 0 (floor to 900s boundary)
        let ts = 650_000_000_000i64; // 650s in nanos
        let interval = 900_000_000_000i64; // 15 min in nanos
        let aligned = TimeAlignment::UTC.align_to_interval(ts, interval);
        assert_eq!(aligned, 0);

        // 1-hour bars: T=10:30 should align to 10:00
        let ts = 37_800_000_000_000i64; // 10:30:00 in nanos
        let interval = 3_600_000_000_000i64; // 1h in nanos
        let aligned = TimeAlignment::UTC.align_to_interval(ts, interval);
        assert_eq!(aligned, 36_000_000_000_000i64); // 10:00:00

        // T=11:30 should align to 11:00
        let ts = 41_400_000_000_000i64;
        let aligned = TimeAlignment::UTC.align_to_interval(ts, interval);
        assert_eq!(aligned, 39_600_000_000_000i64); // 11:00:00
    }
}
