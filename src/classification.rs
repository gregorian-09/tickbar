use crate::tick::Tick;

/// Direction of a trade classified by the Lee-Ready algorithm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeDirection {
    /// Buyer-initiated trade (trade price above mid price).
    Buy,
    /// Seller-initiated trade (trade price below mid price).
    Sell,
    /// Unable to classify (no quote data or no prior trade).
    Neutral,
}

/// Lee-Ready trade classifier.
///
/// Maintains the most recent quote (bid/ask) and last trade price
/// to classify incoming trades as buyer-initiated or seller-initiated.
///
/// # Algorithm
///
/// 1. If trade price > mid price → Buy.
/// 2. If trade price < mid price → Sell.
/// 3. If trade price == mid price → use tick rule:
///    compare to the last trade price (up = Buy, down = Sell).
/// 4. If no prior trade, return [`Neutral`](TradeDirection::Neutral).
pub struct TradeClassifier {
    last_quote: Option<Tick>,
    last_trade_price: Option<i64>,
}

impl TradeClassifier {
    /// Create a new `TradeClassifier` with no prior state.
    pub fn new() -> Self {
        TradeClassifier {
            last_quote: None,
            last_trade_price: None,
        }
    }

    /// Update the classifier with a quote tick.
    ///
    /// The most recent quote is used to compute the mid price for
    /// subsequent trade classifications.
    pub fn update_quote(&mut self, quote: Tick) {
        debug_assert!(quote.is_quote(), "update_quote requires a quote tick");
        self.last_quote = Some(quote);
    }

    /// Classify a trade tick using the Lee-Ready algorithm.
    ///
    /// Updates internal state (last trade price) and returns the
    /// classified direction.
    pub fn classify_trade(&mut self, trade: &Tick) -> TradeDirection {
        debug_assert!(trade.is_trade(), "classify_trade requires a trade tick");

        let direction = if let Some(ref quote) = self.last_quote {
            let mid = quote.mid_price();
            if trade.price > mid {
                TradeDirection::Buy
            } else if trade.price < mid {
                TradeDirection::Sell
            } else {
                // Price == mid: use tick rule
                self.tick_rule(trade.price)
            }
        } else {
            TradeDirection::Neutral
        };

        self.last_trade_price = Some(trade.price);
        direction
    }

    /// Classify a trade using only the tick rule (price change).
    fn tick_rule(&self, price: i64) -> TradeDirection {
        match self.last_trade_price {
            Some(prev) if price > prev => TradeDirection::Buy,
            Some(prev) if price < prev => TradeDirection::Sell,
            _ => TradeDirection::Neutral,
        }
    }

    /// Returns the last known mid price, if any.
    pub fn last_mid_price(&self) -> Option<i64> {
        self.last_quote.as_ref().map(|q| q.mid_price())
    }

    /// Resets all internal state.
    pub fn reset(&mut self) {
        self.last_quote = None;
        self.last_trade_price = None;
    }
}

impl Default for TradeClassifier {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tick::Tick;

    #[test]
    fn test_classify_buy() {
        let mut classifier = TradeClassifier::new();
        let quote = Tick::from_quote(0, 100.0, 102.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        // mid = (100 + 102) / 2 = 101
        let trade = Tick::from_trade(1, 102.0, 100.0);
        assert_eq!(classifier.classify_trade(&trade), TradeDirection::Buy);
    }

    #[test]
    fn test_classify_sell() {
        let mut classifier = TradeClassifier::new();
        let quote = Tick::from_quote(0, 100.0, 102.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        // mid = 101
        let trade = Tick::from_trade(1, 100.0, 100.0);
        assert_eq!(classifier.classify_trade(&trade), TradeDirection::Sell);
    }

    #[test]
    fn test_classify_neutral_no_quote() {
        let mut classifier = TradeClassifier::new();
        let trade = Tick::from_trade(0, 100.0, 100.0);
        assert_eq!(
            classifier.classify_trade(&trade),
            TradeDirection::Neutral
        );
    }

    #[test]
    fn test_tick_rule_up() {
        let mut classifier = TradeClassifier::new();
        let quote = Tick::from_quote(0, 100.0, 100.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        // mid = 100, trade price = 100 (== mid)
        let trade1 = Tick::from_trade(1, 99.0, 100.0);
        classifier.classify_trade(&trade1); // sets last_trade_price = 99
        let trade2 = Tick::from_trade(2, 100.0, 100.0);
        // price (100) == mid (100), but 100 > 99 (last) → Buy
        assert_eq!(
            classifier.classify_trade(&trade2),
            TradeDirection::Buy
        );
    }

    #[test]
    fn test_tick_rule_down() {
        let mut classifier = TradeClassifier::new();
        let quote = Tick::from_quote(0, 100.0, 100.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        let trade1 = Tick::from_trade(1, 101.0, 100.0);
        classifier.classify_trade(&trade1); // sets last_trade_price = 101
        let trade2 = Tick::from_trade(2, 100.0, 100.0);
        // price (100) == mid (100), but 100 < 101 (last) → Sell
        assert_eq!(
            classifier.classify_trade(&trade2),
            TradeDirection::Sell
        );
    }

    #[test]
    fn test_tick_rule_neutral_first_trade() {
        let mut classifier = TradeClassifier::new();
        let quote = Tick::from_quote(0, 100.0, 100.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        let trade = Tick::from_trade(1, 100.0, 100.0);
        // price == mid, no prior trade → Neutral
        assert_eq!(
            classifier.classify_trade(&trade),
            TradeDirection::Neutral
        );
    }

    #[test]
    fn test_reset() {
        let mut classifier = TradeClassifier::new();
        let quote = Tick::from_quote(0, 100.0, 102.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        let trade = Tick::from_trade(1, 102.0, 100.0);
        classifier.classify_trade(&trade);
        classifier.reset();
        assert!(classifier.last_mid_price().is_none());
        assert_eq!(
            classifier.classify_trade(&trade),
            TradeDirection::Neutral
        );
    }

    #[test]
    fn test_last_mid_price() {
        let mut classifier = TradeClassifier::new();
        assert!(classifier.last_mid_price().is_none());
        let quote = Tick::from_quote(0, 100.0, 102.0, 1000.0, 500.0);
        classifier.update_quote(quote);
        assert_eq!(classifier.last_mid_price(), Some(101));
    }
}
