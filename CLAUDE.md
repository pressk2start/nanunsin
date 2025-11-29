# CLAUDE.md - Nanunsin Trading Bot Documentation

**Last Updated**: 2025-11-29
**Version**: 3.2.7-hh+peakcut+perf+fix-final2+patch+postcheck6s+dynSL+ctxExit+netRetry

## 📋 Project Overview

This is a sophisticated, multi-threaded cryptocurrency trading bot designed for the Upbit exchange (Korean crypto market). The bot implements advanced algorithmic trading strategies including:

- Real-time market scanning and signal detection
- Automated position entry and exit
- Dynamic stop-loss and trailing stop mechanisms
- Partial profit-taking strategies
- Portfolio risk management
- Volume decay detection and market regime adaptation
- Pyramiding (adding to winning positions)
- Anti-whipsaw protection

## 🗂️ Repository Structure

```
nanunsin/
├── 251129-no krw.txt       # Main trading bot source code (Python)
├── logs/                   # Auto-generated trade logs (CSV format)
│   └── trades_YYYYMMDD.csv
└── CLAUDE.md              # This documentation file
```

## 🏗️ Architecture

### File Organization

**Main File**: `251129-no krw.txt` (~4,457 lines of Python code)

This single-file architecture contains:
- Core trading logic
- API integration with Upbit
- Position monitoring and risk management
- Telegram notification system
- Performance tracking and logging

### Key Classes

#### 1. `TradeLogger` (Lines 17-54)
**Purpose**: CSV-based trade logging system
- Automatically creates daily log files in `logs/trades_YYYYMMDD.csv`
- Records ENTRY/EXIT actions with timestamps, prices, and profit percentages
- Thread-safe file operations
- Graceful error handling to prevent trade execution failures

**Methods**:
- `log(market, action, price, profit_pct, note)` - Record trade events

#### 2. `LimitedSizeDict` (Lines 80-94)
**Purpose**: OrderedDict with automatic size limiting for caching
- Extends OrderedDict with max size enforcement
- LRU eviction policy (removes oldest items when full)
- Default max size: 100 items
- Used for ticker data caching

#### 3. `ExitConfig` (Lines 231-294)
**Purpose**: Configurable exit strategy profiles
- Three profiles: "gentle", "balanced", "strict"
- Controls stop-loss, trailing stop, and exit timing parameters
- Thread-safe configuration management

**Profiles**:
- **Gentle**: More lenient exits, wider stops (for trending markets)
- **Balanced**: Default balanced approach
- **Strict**: Tight exits, aggressive stops (for choppy markets)

**Key Parameters**:
- `warmup_sec` - Initial monitoring delay
- `hard_stop_dd` - Hard stop-loss percentage
- `exit_debounce_sec/n` - Anti-whipsaw protection
- `trail_arm_gain` - When trailing stop activates
- `trail_atr_mult` - ATR multiplier for trailing distance

#### 4. `PerformanceTracker` (Lines 423-444)
**Purpose**: Trade performance analytics
- Tracks win rate, average profit/loss
- Calculates Sharpe ratio
- Moving average of recent trades
- Thread-safe statistics

**Methods**:
- `record_trade(market, pnl_pct)` - Record completed trade
- `get_adaptive_risk()` - Adjust risk based on recent performance

#### 5. `LRUCache` (Lines 2804-2847)
**Purpose**: Generic LRU cache implementation
- Time-based expiration
- Thread-safe operations
- Used for various data caching needs

#### 6. `HealthHandler` (Lines 4044+)
**Purpose**: HTTP health check endpoint
- Simple HTTP server for monitoring bot status
- Responds to GET requests with "OK" status

## 🔧 Configuration

### Environment Variables

The bot uses environment variables (loaded via `.env` file if present):

#### Required API Credentials
```bash
UPBIT_ACCESS_KEY=your_access_key
UPBIT_SECRET_KEY=your_secret_key
```

#### Trading Mode
```bash
AUTO_TRADE=1                    # 1=auto trading, 0=signals only
RISK_PER_TRADE=0.02            # Risk 2% per trade
```

#### Exit Strategy
```bash
EXIT_PROFILE=strict            # Options: gentle, balanced, strict
FULL_TAKE_PROFIT_PCT=25.0     # Full exit at 25% profit
ULTRA_PROFIT_PCT=35.0          # Emergency exit at 35%+ profit
FULL_TP_DRAWDOWN_PCT=3.0      # Drawdown % to trigger exit
```

#### Partial Profit Taking
```bash
USE_PARTIAL_TAKE_PROFIT=1     # Enable partial exits
```

#### Telegram Notifications
```bash
TELEGRAM_TOKEN=your_bot_token
TG_CHATS=chat_id1,chat_id2    # Comma-separated chat IDs
```

### Core Trading Parameters (Lines 148-206)

```python
TOP_N = 50                     # Scan top 50 markets by volume
SCAN_INTERVAL = 10             # Scan every 10 seconds
COOLDOWN = 480                 # 8-minute cooldown between trades
PARALLEL_WORKERS = 10          # Concurrent market analysis threads

# Exit Control
WARMUP_SEC = 5                 # Wait before monitoring exits
HARD_STOP_DD = 0.015          # 1.5% hard stop-loss
EXIT_DEBOUNCE_SEC = 8         # Debounce exit signals
EXIT_DEBOUNCE_N = 2           # Require N confirmations

# Trailing Stop
TRAIL_ARM_GAIN = 0.005        # Activate at 0.5% profit
TRAIL_ATR_MULT = 1.25         # ATR multiplier
TRAIL_DISTANCE_MIN = 0.008    # Minimum 0.8% trailing distance

# Volume Decay Detection
VOLUME_DECAY_THRESHOLD = 0.70  # 70% volume drop = warning
FLOW_DECAY_THRESHOLD = 0.50    # 50% flow drop = warning
MAX_HOLDING_MINUTES = 15       # Max position duration
```

## 🔑 Key Functions & Workflows

### Market Scanning Pipeline (main loop ~Lines 4200-4450)

1. **Market Discovery**
   - `get_all_krw_markets()` - Fetch all KRW trading pairs
   - Filter by minimum volume threshold

2. **Signal Detection**
   - `score_market(market)` - Multi-factor scoring:
     - Price momentum and velocity
     - Volume analysis
     - Order book imbalance
     - Bot activity detection (anti-bot heuristics)
     - Market structure analysis

3. **Position Entry** (if `AUTO_TRADE=1`)
   - `open_auto_position(market, pre, dyn_stop, eff_sl_pct)` (Lines 1646+)
     - Calculate position size based on risk
     - Place market buy order
     - Record in `OPEN_POSITIONS` dict
     - Start monitoring thread

4. **Position Monitoring**
   - `monitor_position_enhanced(market, entry_price, pre, tight_mode)` (Lines 1308+)
     - Continuous price monitoring
     - Apply trailing stop logic
     - Check volume decay
     - Time-based exit rules
     - Partial profit taking
     - Emergency exit conditions

### Position Entry Flow

```python
open_auto_position(market, pre, dyn_stop, eff_sl_pct)
├── Validate API credentials
├── get_account_info() - Fetch current balances
├── calc_position_size() - Calculate safe position size
├── place_market_buy_safe() - Execute buy order
│   ├── Wait for API rate limit
│   ├── Retry logic (up to 3 attempts)
│   └── Verify order execution
├── Record in OPEN_POSITIONS dict
└── Start monitor_position_enhanced() thread
```

### Position Monitoring Loop

```python
monitor_position_enhanced(market, entry_price, pre, tight_mode)
├── Warmup period (WARMUP_SEC)
├── Loop every RECHECK_SEC seconds:
│   ├── Get current price via cached_ticker_get()
│   ├── Calculate current profit/loss
│   ├── Check exit conditions:
│   │   ├── Hard stop-loss (HARD_STOP_DD)
│   │   ├── Trailing stop (update_trailing_stop)
│   │   ├── Volume decay (detect_volume_decay_relaxed)
│   │   ├── Time-based exits (check_time_based_exit)
│   │   ├── Full take profit (check_full_take_profit)
│   │   └── Spike recovery logic
│   ├── Execute partial profit taking if enabled
│   ├── Check pyramiding opportunities
│   └── Portfolio risk checks
└── Exit via close_auto_position() when triggered
```

### Position Exit Flow

```python
close_auto_position(market, cause)
├── Fetch current position from OPEN_POSITIONS
├── Get account to find actual holdings
├── place_market_sell_safe() - Execute sell order
│   ├── Wait for API rate limit
│   ├── Retry logic with exponential backoff
│   └── Verify order execution
├── Calculate realized profit/loss
├── Log trade via TRADE_LOGGER.log()
├── Record performance in PerformanceTracker
├── Send Telegram notification
├── Remove from OPEN_POSITIONS
└── Cleanup monitoring state
```

## 🔒 Safety Mechanisms

### 1. API Rate Limiting (Lines 62-73, 568-581)

```python
_API_CALL_LOCK = threading.RLock()
_LAST_API_CALLS = {"order": 0.0, "cancel": 0.0, "account": 0.0}
_MIN_API_INTERVAL = {"order": 1.0, "cancel": 0.5, "account": 0.3}
```

- Global lock prevents concurrent API calls
- Minimum intervals enforced per API type
- Prevents 400/429 errors from exchange

### 2. Network Retry Logic

All API calls include:
- Exponential backoff (2s, 4s, 8s, 16s)
- Maximum retry attempts (typically 3-4)
- Timeout protection (5-7 seconds)
- Graceful degradation on failure

### 3. Position Watchdog (Lines 770-788, 1505-1587)

```python
position_watchdog()
```

- Runs every 10 seconds in background thread
- Checks for orphaned positions (not being monitored)
- Verifies monitoring threads are alive
- Auto-restarts monitoring if needed
- Emergency cleanup for stuck positions

### 4. Portfolio Risk Management (Lines 1476-1499)

```python
portfolio_risk_management()
```

- Calculates total portfolio drawdown
- Emergency close all positions if >15% loss
- Prevents catastrophic losses
- Called in main loop every cycle

### 5. Exit Debouncing (Anti-Whipsaw)

```python
EXIT_DEBOUNCE_SEC = 8
EXIT_DEBOUNCE_N = 2
```

- Requires N confirmations of exit signal
- Prevents false exits on brief volatility spikes
- Debounce window in seconds

### 6. Spike Recovery (Lines 795-815)

```python
SPIKE_RECOVERY_WINDOW = 3
SPIKE_RECOVERY_MIN_BUY = 0.60
```

- Detects flash crash spikes
- Holds position if rapid recovery detected
- Prevents stop-out on liquidity gaps

### 7. Volume Decay Detection (Lines 1249-1303)

```python
detect_volume_decay_relaxed(market, ...)
```

- Monitors volume degradation during position
- Three levels: mild, moderate, severe
- Actions: tighten stop, partial exit, full exit
- Prevents getting stuck in illiquid positions

## 🎯 Development Conventions

### Thread Safety

**Critical**: This bot is heavily multi-threaded. Always use locks:

```python
_POSITION_LOCK = threading.RLock()      # Protects OPEN_POSITIONS
_MONITOR_LOCK = threading.RLock()       # Protects MONITORING_MARKETS
_API_CALL_LOCK = threading.RLock()      # Protects API calls
```

**Pattern**:
```python
with _POSITION_LOCK:
    position = OPEN_POSITIONS.get(market)
    # ... safe operations ...
```

### Error Handling Pattern

**Never let exceptions kill threads**:

```python
try:
    # ... trading logic ...
except Exception as e:
    print(f"[ERROR] {context}: {e}")
    traceback.print_exc()
    # Graceful recovery or cleanup
```

### Caching Strategy

1. **Ticker Data**: 2-second cache via `cached_ticker_get()`
   - Reduces API load
   - Validation of cached data
   - Fallback to stale cache on errors

2. **Account Data**: Cache duration varies by context
   - Critical operations: fresh data
   - Routine checks: cached OK

3. **Orderbook**: Separate cache with configurable TTL

### Logging Conventions

**Structured logging with prefixes**:

```python
print(f"[ENTRY] {market} @ {price:.2f} KRW")
print(f"[EXIT] {market} | Profit: {pnl_pct:+.2f}%")
print(f"[ERROR] {context}: {error_msg}")
print(f"[MONITOR_START] {market}")
```

**Common prefixes**:
- `[ENTRY]` - Position opened
- `[EXIT]` - Position closed
- `[MONITOR_START/END]` - Monitoring lifecycle
- `[ERROR]` - Error conditions
- `[WARN]` - Warnings
- `[STATS]` - Performance statistics
- `[TICKER_ERR]` - API/data errors
- `[AUTO_ERR]` - Auto-trading errors

### Telegram Notifications

```python
tg_send(message)  # Lines 2463+
```

- Sends to all configured chat IDs
- Non-blocking (failures don't stop trading)
- Used for trade entries, exits, errors
- Includes market links for quick reference

## 🚀 Common Development Tasks

### Adding a New Entry Signal

1. **Locate**: `score_market()` function (~Lines 2916+)
2. **Add factor**: Calculate new metric from market data
3. **Weight**: Combine with existing score
4. **Test**: Use `AUTO_TRADE=0` for signal-only mode
5. **Validate**: Check false positive rate

### Modifying Exit Logic

1. **Locate**: `monitor_position_enhanced()` (Lines 1308+)
2. **Add condition**: In exit checks section
3. **Test**: Use tight_mode or specific exit profile
4. **Safety**: Ensure proper lock usage around `OPEN_POSITIONS`

### Adding New Configuration Parameter

1. **Define**: Add to environment variables section (~Lines 300-360)
2. **Load**: Use `os.getenv("PARAM_NAME", "default")`
3. **Document**: Add to this CLAUDE.md file
4. **Validate**: Check for valid range/type on startup

### Debugging Position Issues

**Key diagnostics**:

```bash
# Enable verbose logging
# Check monitoring state
grep "MONITORING_MARKETS" logs/

# Check position state
grep "OPEN_POSITIONS" logs/

# API rate limit issues
grep "API_CALL" logs/

# Exit triggers
grep "EXIT" logs/
```

## ⚠️ Important Notes for AI Assistants

### DO NOT Modify Without Understanding

1. **Thread Synchronization**: Lock ordering is critical
   - Always acquire locks in consistent order
   - Never hold multiple locks unnecessarily
   - Use `with` statements for automatic release

2. **API Rate Limits**: Respect intervals
   - Don't reduce `_MIN_API_INTERVAL` values
   - Don't bypass `_wait_for_api_call()`
   - Exchange will ban on violations

3. **Position Lifecycle**: State must be consistent
   - `OPEN_POSITIONS` ⟷ `MONITORING_MARKETS` sync
   - Always cleanup on exit
   - Handle partial fills properly

4. **Money Safety**: Extra caution required
   - Test calculations thoroughly
   - Validate position sizes
   - Check for off-by-one errors in percentages
   - Verify slippage/fee calculations

### Testing Guidelines

**Before ANY production deployment**:

1. **Dry Run**: Set `AUTO_TRADE=0`
   - Validates signals without real trades
   - Check log output for sanity

2. **Paper Trading**: Temporarily set very small `RISK_PER_TRADE`
   - Use 0.001 (0.1%) for initial testing
   - Verify entry/exit logic works

3. **API Key Safety**:
   - Never commit `.env` files
   - Use separate test account initially
   - Verify withdrawal restrictions on keys

4. **Monitor First Hour**:
   - Watch for API errors
   - Check position tracking
   - Verify Telegram notifications
   - Confirm exit logic triggers

### Code Modification Principles

1. **Minimize Changes**: This is production trading code
   - Make smallest possible changes
   - Don't refactor unless necessary
   - Preserve working logic

2. **Maintain Compatibility**:
   - Don't break existing config
   - Keep backward compatibility for `.env`
   - Preserve log format for parsers

3. **Test Thoroughly**:
   - Consider edge cases
   - Check boundary conditions
   - Verify thread safety

4. **Document Changes**:
   - Update version string
   - Add comments explaining "why"
   - Update this CLAUDE.md if behavior changes

## 🔍 Common Issues & Solutions

### Issue: Bot not entering positions

**Check**:
1. `AUTO_TRADE` environment variable (must be "1")
2. API keys configured correctly
3. Sufficient KRW balance
4. Markets pass score threshold
5. Not in cooldown period
6. Check logs for errors

### Issue: Positions not exiting

**Check**:
1. Monitoring thread still alive (watchdog logs)
2. Exit conditions too tight/loose for market
3. API connection issues
4. Check `MONITORING_MARKETS` set

### Issue: API rate limit errors

**Check**:
1. Verify `_MIN_API_INTERVAL` respected
2. Reduce `PARALLEL_WORKERS` if needed
3. Check for duplicate monitoring threads
4. Increase cache durations

### Issue: Telegram notifications not working

**Check**:
1. `TELEGRAM_TOKEN` set correctly
2. `TG_CHATS` contains valid chat IDs
3. Bot has permission to message chats
4. Check network connectivity

## 📊 Performance Monitoring

### Key Metrics Logged

1. **Trade Log** (`logs/trades_YYYYMMDD.csv`):
   - Timestamp, market, action
   - Entry/exit prices
   - Profit percentages
   - Exit reason/note

2. **Console Statistics** (every 5 minutes):
   - Scan count and markets checked
   - Signal occurrence rate
   - Current position count
   - API error rate
   - Cut summary (exits by type)

3. **Performance Tracker**:
   - Win rate
   - Average profit/loss
   - Sharpe ratio
   - Recent trade performance

### Analyzing Results

```bash
# Daily profit summary
awk -F, '$3=="EXIT" {sum+=$5} END {print sum"%"}' logs/trades_20251129.csv

# Win rate
awk -F, '$3=="EXIT" {total++; if($5>0) wins++} END {print wins/total*100"%"}' logs/trades_20251129.csv

# Average holding time
grep ENTRY logs/ | # ... calculate from timestamps
```

## 🔐 Security Considerations

### API Key Security

- **Never commit** `.env` or files containing keys
- Use **read-only + trade** permissions (not withdrawal)
- Consider **IP whitelist** on Upbit account
- Rotate keys periodically
- Use separate keys for testing

### Code Security

- This is **financial software** - treat with extreme caution
- Audit any changes for money loss potential
- Consider malware when reading/modifying
- Verify checksums if downloading dependencies
- Run in isolated environment

### Operational Security

- Monitor for unexpected behavior
- Set **account alerts** on Upbit
- Keep **emergency contact** ready
- Have **kill switch** procedure
- **Regular backups** of configuration

## 📝 Version History

**Current**: 3.2.7-hh+peakcut+perf+fix-final2+patch+postcheck6s+dynSL+ctxExit+netRetry

**Key Features in Current Version**:
- Dynamic stop-loss with trailing
- Volume decay detection and exits
- Context-aware exit strategies
- Network retry logic with exponential backoff
- Post-entry 6-second health checks
- Performance-based risk adaptation
- Peak profit tracking for partial exits
- Anti-bot heuristics in signal detection

## 🤝 Contributing Guidelines

### For Human Developers

1. **Test extensively** before committing
2. **Document** parameter changes
3. **Maintain** thread safety
4. **Preserve** backward compatibility
5. **Update** this CLAUDE.md

### For AI Assistants

1. **Ask before** modifying trading logic
2. **Explain** proposed changes clearly
3. **Consider** edge cases and race conditions
4. **Maintain** existing code style
5. **Test** with `AUTO_TRADE=0` first
6. **Never** reduce safety mechanisms
7. **Always** update documentation

## 📞 Support & Resources

### Upbit API Documentation
- https://docs.upbit.com/reference

### Python Libraries Used
- `requests` - HTTP client
- `jwt` - JWT token generation
- `threading` - Multi-threading
- `concurrent.futures` - Thread pool
- `collections` - Data structures
- `datetime` - Time handling
- `dotenv` - Environment variables

### Useful Commands

```bash
# Run bot
python "251129-no krw.txt"

# Check recent trades
tail -f logs/trades_$(date +%Y%m%d).csv

# Monitor console output
python "251129-no krw.txt" | tee bot_$(date +%Y%m%d_%H%M%S).log

# Test configuration
AUTO_TRADE=0 python "251129-no krw.txt"  # Signal-only mode
```

## ✅ Pre-Deployment Checklist

Before running this bot:

- [ ] Upbit API keys configured in `.env`
- [ ] Telegram bot token and chat IDs set (optional)
- [ ] `AUTO_TRADE` set appropriately (0 for testing, 1 for live)
- [ ] `RISK_PER_TRADE` set conservatively (start with 0.01 = 1%)
- [ ] `EXIT_PROFILE` chosen (recommend "balanced" initially)
- [ ] Sufficient KRW balance in Upbit account
- [ ] Tested in signal-only mode (`AUTO_TRADE=0`)
- [ ] Monitoring/alerting set up
- [ ] Emergency stop procedure documented
- [ ] Logs directory writable
- [ ] Network connectivity stable
- [ ] System time synchronized (NTP)

---

**Remember**: This bot trades real money. Every change should be carefully reviewed and tested. When in doubt, ask questions before modifying.
