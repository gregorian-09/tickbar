use crate::tick::Tick;

/// Configuration for tick-level validation filters.
///
/// Applied during ingestion to reject or skip ticks that are
/// clearly erroneous (data errors, outlier prices, etc.).
#[derive(Clone, Debug)]
pub struct TickFilter {
    /// Maximum allowed price in fixed-point units (checked if > 0).
    pub max_price: i64,
    /// Minimum allowed price in fixed-point units (checked if > 0).
    pub min_price: i64,
    /// Maximum allowed volume in fixed-point units (checked if > 0).
    pub max_volume: i64,
    /// Maximum absolute price change from the previous tick
    /// (fixed-point units, checked if > 0).
    pub max_price_change: i64,
    /// Whether to reject violating ticks (error) or silently skip them.
    pub reject: bool,
}

impl Default for TickFilter {
    fn default() -> Self {
        TickFilter {
            max_price: 0,
            min_price: 0,
            max_volume: 0,
            max_price_change: 0,
            reject: true,
        }
    }
}

impl TickFilter {
    /// Validate a single tick, given the previous tick's price.
    ///
    /// Returns `Ok(())` if the tick passes all enabled checks, or
    /// an error describing the first violation.
    pub fn check(&self, tick: &Tick, prev_price: Option<i64>) -> Result<(), TickFilterError> {
        let effective_price = tick.effective_price();
        let effective_volume = tick.effective_volume();

        if self.min_price > 0 && effective_price < self.min_price {
            return Err(TickFilterError::PriceTooLow {
                price: effective_price,
                min: self.min_price,
            });
        }

        if self.max_price > 0 && effective_price > self.max_price {
            return Err(TickFilterError::PriceTooHigh {
                price: effective_price,
                max: self.max_price,
            });
        }

        if self.max_volume > 0 && effective_volume > self.max_volume {
            return Err(TickFilterError::VolumeTooHigh {
                volume: effective_volume,
                max: self.max_volume,
            });
        }

        if self.max_price_change > 0
            && let Some(prev) = prev_price
        {
            let change = (effective_price - prev).unsigned_abs();
            if change > self.max_price_change as u64 {
                return Err(TickFilterError::PriceJump {
                    from: prev,
                    to: effective_price,
                    max_change: self.max_price_change,
                });
            }
        }

        Ok(())
    }
}

/// Errors returned by [`TickFilter`].
#[derive(Clone, Debug, thiserror::Error)]
pub enum TickFilterError {
    /// Tick price is below the minimum threshold.
    #[error("price {price} below minimum {min}")]
    PriceTooLow {
        /// The tick's effective price.
        price: i64,
        /// The minimum allowed price.
        min: i64,
    },
    /// Tick price is above the maximum threshold.
    #[error("price {price} above maximum {max}")]
    PriceTooHigh {
        /// The tick's effective price.
        price: i64,
        /// The maximum allowed price.
        max: i64,
    },
    /// Tick volume exceeds the maximum threshold.
    #[error("volume {volume} above maximum {max}")]
    VolumeTooHigh {
        /// The tick's effective volume.
        volume: i64,
        /// The maximum allowed volume.
        max: i64,
    },
    /// Price change from previous tick exceeds the maximum.
    #[error("price jump {from} -> {to} exceeds max change {max_change}")]
    PriceJump {
        /// Previous tick price.
        from: i64,
        /// Current tick price.
        to: i64,
        /// Maximum allowed absolute change.
        max_change: i64,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tick::Tick;

    #[test]
    fn test_price_too_low() {
        let filter = TickFilter {
            min_price: 100,
            ..Default::default()
        };
        let tick = Tick::from_trade(0, 50.0, 100.0);
        let err = filter.check(&tick, None).unwrap_err();
        assert!(matches!(err, TickFilterError::PriceTooLow { .. }));
    }

    #[test]
    fn test_price_too_high() {
        let filter = TickFilter {
            max_price: 200,
            ..Default::default()
        };
        let tick = Tick::from_trade(0, 300.0, 100.0);
        let err = filter.check(&tick, None).unwrap_err();
        assert!(matches!(err, TickFilterError::PriceTooHigh { .. }));
    }

    #[test]
    fn test_volume_too_high() {
        let filter = TickFilter {
            max_volume: 10_000,
            ..Default::default()
        };
        let tick = Tick::from_trade(0, 100.0, 50_000.0);
        let err = filter.check(&tick, None).unwrap_err();
        assert!(matches!(err, TickFilterError::VolumeTooHigh { .. }));
    }

    #[test]
    fn test_price_jump() {
        let filter = TickFilter {
            max_price_change: 10,
            ..Default::default()
        };
        let tick = Tick::from_trade(0, 200.0, 100.0);
        let err = filter.check(&tick, Some(100)).unwrap_err();
        assert!(matches!(err, TickFilterError::PriceJump { .. }));
    }

    #[test]
    fn test_no_violation() {
        let filter = TickFilter {
            min_price: 50,
            max_price: 200,
            max_volume: 10_000,
            max_price_change: 20,
            reject: true,
        };
        let tick = Tick::from_trade(0, 100.0, 5000.0);
        assert!(filter.check(&tick, Some(90)).is_ok());
    }

    #[test]
    fn test_disabled_when_zero() {
        let filter = TickFilter::default();
        assert!(
            filter
                .check(&Tick::from_trade(0, 1_000_000.0, 1_000_000.0), None)
                .is_ok()
        );
    }
}
