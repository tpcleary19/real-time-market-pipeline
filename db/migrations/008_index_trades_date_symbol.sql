-- Support discovery of all symbols traded on a given New York trading date.
CREATE INDEX IF NOT EXISTS idx_trades_date_symbol
    ON trades (trade_date, symbol);
