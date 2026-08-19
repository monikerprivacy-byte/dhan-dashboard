# Unicorn Panel XGBoost DNA

## Goal
Build a higher-accuracy options intelligence engine for a new unicorn panel using:

- underlying price structure
- CE/PE option-chain flow
- moneyness-aware surface features
- support/resistance cluster context
- calibrated XGBoost probability heads

This is not a plain PCR model. It is a layered probability engine for:

- direction
- breakout validity
- reversal probability
- target 1 confidence
- target 2 confidence
- trap risk

## Why API Changes Accuracy
With Pine-only or chart-only logic, we only see OHLCV proxies. If live API data is available, accuracy can improve materially because the model can directly consume:

- strike-wise CE/PE OI and OI change
- strike-wise CE/PE volume
- IV by strike and expiry
- Greeks by strike and expiry
- underlying plus option-chain synchronization
- front/next expiry term structure
- premium build-up and notional flow by moneyness bucket

Inference:
This does not reveal hidden liquidity perfectly, but it is much closer to true positioning than candles alone.

## Research Doctrine
The strongest research-backed feature groups for option-informed prediction are:

1. Option volume and put-call flow
Option volume contains information about future stock moves, especially buyer-initiated directional flow and leverage-sensitive contracts.

2. Implied volatility spread and skew
Call-put IV spread, downside skew, and cross-sectional skew contain predictive information, though some signals overlap with borrow-fee and structural-risk effects and should not be treated as magic standalone predictors.

3. Moneyness surface and term structure
ATM, near OTM, and wing options each carry different information. The full surface is richer than a single PCR or ATM IV.

4. Option-implied higher moments
Skew and kurtosis inferred from options help encode tail asymmetry and crash or squeeze expectations.

5. Proper tabular ML discipline
XGBoost is strong for mixed tabular features, but only if trained with walk-forward validation, early stopping, calibrated probabilities, and leak-free labels.

## Best Model Architecture
Use separate but coordinated heads instead of one raw score:

- `direction_15m`
- `breakout_validity_15m`
- `reversal_from_level_15m`
- `target1_hit`
- `target2_hit`

Why:
One classifier for everything usually blends incompatible objectives. A breakout model and a reversal model should not share the same label.

## Best Feature Stack
### 1. Underlying state
- short-horizon returns
- ATR-normalized range
- VWAP distance
- realized volatility ratio
- session regime
- proximity to support and resistance clusters

### 2. CE/PE flow
- call and put OI
- call and put OI change
- call and put volume
- premium turnover
- delta-weighted notional flow
- gamma concentration near spot

### 3. Moneyness surface
- ATM IV
- near OTM IV
- near ITM IV
- call wing richness
- put wing richness
- smile curvature
- skew slope

### 4. Expiry structure
- front expiry IV
- next expiry IV
- front-next spread
- calendar steepness

### 5. Level-context intelligence
- nearest support and resistance distance
- cluster count
- freshness
- repeated attack count
- failed break
- reclaim strength
- path friction toward target

## Label Design
### Direction
`1` when forward 15-minute move exceeds friction-adjusted threshold.

### Breakout validity
`1` only when price breaks nearest major cluster and accepts beyond it, not just wick break.

### Reversal
`1` when level rejects and price travels a meaningful ATR distance before invalidation.

### Target 1 and Target 2
Target labels should be tied to actual higher-timeframe cluster destinations, not arbitrary point counts alone.

## Validation Doctrine
Use:

- purged walk-forward splits
- gap between train and validation
- no random shuffle
- no future option-chain leak
- calibration on holdout predictions

Avoid:

- random K-fold
- same-day future chain fields in past samples
- target calculation that peeks at unreleased bars

## XGBoost Integration
Recommended baseline:

```text
tree_method=hist
max_depth=4
learning_rate=0.035
subsample=0.82
colsample_bytree=0.72
min_child_weight=6
gamma=0.12
reg_alpha=0.08
reg_lambda=1.3
max_bin=256
early_stopping_rounds=80
```

Use:

- `aucpr` for imbalanced directional and breakout heads
- `logloss` for stability
- probability calibration after training

## Calibration
Panel probabilities should be calibrated.

- use sigmoid when calibration sample is modest
- use isotonic only when the calibration set is large enough

Uncalibrated raw XGBoost probabilities often look sharper than they really are.

## Panel Outputs
The unicorn panel should show:

- `Bias`
- `Break%`
- `Rev%`
- `Trap%`
- `T1 Conf`
- `T2 Conf`
- `Liquidity Enough`
- `Primary Target`
- `Expansion Target`
- `Level Freshness`
- `Path Friction`

## Best Practical Accuracy Upgrades
If you want the biggest jump in real-world quality, prioritize these in order:

1. moneyness-bucketed CE/PE OI and volume deltas
2. IV skew and smile curvature by front expiry
3. delta-weighted call versus put notional flow
4. support/resistance cluster freshness and repeated attacks
5. front-next expiry term structure
6. calibrated multi-head probabilities

## Important Limits
Even with API data:

- this is still a probability engine, not certainty
- hidden liquidity and iceberg behavior are not fully visible without order-book tools
- event windows can distort historical relationships
- options signals degrade when contracts are stale or illiquid

## Suggested Next Build
Best production path:

1. normalize API schema into one aligned time-indexed feature table
2. compute moneyness buckets dynamically from spot
3. train 5 heads with walk-forward XGBoost
4. calibrate each head separately
5. expose panel outputs plus feature-attribution snippets

## Files
- Config DNA: [unicorn_panel_xgboost_dna.json](C:\Users\rohit\OneDrive\Documents\New project\unicorn_panel_xgboost_dna.json)
- This guide: [unicorn_panel_xgboost_dna_guide.md](C:\Users\rohit\OneDrive\Documents\New project\unicorn_panel_xgboost_dna_guide.md)
