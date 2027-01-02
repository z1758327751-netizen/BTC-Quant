# BTC-Quant

A mobile-first BTC market research and paper-trading dashboard.

## Current scope
- BTC/USDT market snapshot and candlestick data (Binance spot, closed 1m candles for signals)
- 1, 3, 5 and 10 minute chart / moving-average state views (descriptive, not predictive)
- Short-term state score (EMA trend, MACD, RSI, volume, VWAP, Bollinger, momentum)
- Exhaustion observation: only when the state score is extreme (|score| >= 5) and
  price is stretched >= 1.5 sigma from its 20m mean, the dashboard observes a
  mean-reversion move over the next 10 minutes and settles it afterwards
- Event-contract entry observation: |z| >= 2 vs the 20m mean plus a
  reversal candle and an extreme state score (|score| >= 5), with a
  reference invalidation level. History records only this combo and
  settles it by direction at an assumed 80% payout (breakeven win rate
  55.6%; in-sample direction win rate 55.8% full-year 2026, n=3490; 54.1% in 2026H1 which was not used for tuning)
- Paper-trading only; no exchange account connection and no automatic orders

## Backtest note (2026-07 to 2026-12, 264,960 1m bars in `data/`)
The previous trend-following interpretation of the state score was
systematically wrong at a 10-minute horizon (43.7% hit rate, -0.23bp mean
gross directional return; higher score meant a lower chance of rising).
Trend-following entry patterns (pullback / breakout) had no 10-minute edge.
The exhaustion/reversal rules above were positive gross in-sample
(about +0.4 to +0.9bp before costs) but that is below typical spot fees,
was selected after seeing this data, and still needs out-of-sample
validation. Treat every signal as an observation aid, not a strategy.

Note: the CSV in `data/` uses literal `\n` row separators instead of real
newlines; replace them before feeding it to standard CSV tools.

## Run locally
Open `index.html` in a browser, or serve this folder with any static web server.

## Safety
This project is for research and simulation. Signals are not guaranteed to be profitable. Test with historical and out-of-sample data before relying on any strategy.
