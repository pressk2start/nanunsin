# -*- coding: utf-8 -*-
import os, time, math, requests, statistics, traceback, threading, csv, sys, json, random
from datetime import datetime, timedelta, timezone
from collections import deque, OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlencode

import uuid
import hashlib
import hmac
import jwt

# ============================================================
# 📒 아주 간단한 거래 로그 (추후 튜닝용)
#  - logs/trades_YYYYMMDD.csv 파일에 ENTRY/EXIT 기록
# ============================================================
class TradeLogger:
    def __init__(self, base_dir="logs"):
        self.base_dir = base_dir
        os.makedirs(self.base_dir, exist_ok=True)
        self.current_date = None
        self.file_path = None
        self._ensure_file()

    def _ensure_file(self):
        today = datetime.now().strftime("%Y%m%d")
        if self.current_date == today and self.file_path:
            return
        self.current_date = today
        self.file_path = os.path.join(self.base_dir, f"trades_{today}.csv")
        is_new = not os.path.exists(self.file_path)
        if is_new:
            with open(self.file_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow([
                    "timestamp",
                    "market",
                    "action",        # ENTRY / EXIT
                    "price",
                    "profit_pct",    # EXIT 에서만 유효
                    "note"
                ])

    def log(self, market, action, price, profit_pct=0.0, note=""):
        self._ensure_file()
        ts = datetime.now().isoformat(timespec="seconds")
        try:
            with open(self.file_path, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow([ts, market, action, f"{price:.8f}", f"{profit_pct:.4f}", note])
        except Exception as e:
            # 로그 때문에 매매가 죽으면 안 되므로, 에러는 그냥 콘솔만
            print(f"[TRADE_LOGGER][ERROR] {e!r}")

TRADE_LOGGER = TradeLogger()

def rnd():
    return random.random()


# 전역 요청 제한 관리
_API_CALL_LOCK = threading.RLock()
_LAST_API_CALLS = {
    "order": 0.0,  # 주문 API
    "cancel": 0.0,  # 취소 API  
    "account": 0.0  # 계좌 조회
}
_MIN_API_INTERVAL = {
    "order": 1.0,  # 🔥 0.5 → 1.0초로 증가 (400 에러 방지)
    "cancel": 0.5,  # 🔥 0.3 → 0.5초로 증가
    "account": 0.3  # 🔥 0.2 → 0.3초로 증가
}

# =========================
# 🔧 2. API 호출 최적화 - 전역 캐시 변수
# =========================
from collections import OrderedDict


class LimitedSizeDict(OrderedDict):
    """크기 제한이 있는 OrderedDict"""

    def __init__(self, maxsize=100):
        super().__init__()
        self.maxsize = maxsize

    def __setitem__(self, key, value):
        if key in self:
            # 기존 키면 끝으로 이동
            self.move_to_end(key)
        super().__setitem__(key, value)
        if len(self) > self.maxsize:
            # 가장 오래된 항목 제거
            self.popitem(last=False)


_TICKER_CACHE = LimitedSizeDict(maxsize=100)  # ✅ 최대 100개 종목


def cached_ticker_get(m, cache_duration=2):
    """캐시된 티커 조회 (예외 처리 강화 + 검증)"""
    global _TICKER_CACHE

    now = time.time()
    cache_key = m

    # 캐시 확인
    if cache_key in _TICKER_CACHE:
        data, timestamp = _TICKER_CACHE[cache_key]
        if now - timestamp < cache_duration:
            # ✅ 캐시된 데이터도 검증
            if data and isinstance(data, list) and len(data) > 0:
                return data

    # 새로 조회
    try:
        data = upbit_get("https://api.upbit.com/v1/ticker", {"markets": m},
                         timeout=5)

        # ✅ 응답 데이터 검증 강화
        if data and isinstance(data, list) and len(data) > 0:
            # 필수 필드 체크
            first_item = data[0]
            if "trade_price" in first_item and first_item["trade_price"] > 0:
                _TICKER_CACHE[cache_key] = (data, now)
                return data
            else:
                print(f"[TICKER_INVALID] {m}: 필수 필드 누락 또는 가격 0")

    except Exception as e:
        print(f"[TICKER_ERR] {m}: {e}")

    # 캐시된 오래된 데이터라도 반환 (검증 후)
    if cache_key in _TICKER_CACHE:
        old_data, _ = _TICKER_CACHE[cache_key]
        if old_data and isinstance(old_data, list) and len(old_data) > 0:
            print(
                f"[TICKER_FALLBACK] {m}: 오래된 캐시 사용 ({now - _TICKER_CACHE[cache_key][1]:.1f}초 전)"
            )
            return old_data

    return None


# =========================
# 설정 (24시간 단타 최적화 + Bot-aware, 3.2.7-hh+peakcut+perf+fix-final2+patch+postcheck6s+dynSL+ctxExit+netRetry)
# =========================
TOP_N = 50
SCAN_INTERVAL = 10
COOLDOWN = 480
PARALLEL_WORKERS = 10

# ✅ 워치독 스레드 관리 (개선)
_WATCHDOG_LOCK = threading.Lock()
_WATCHDOG_THREAD = None

# ✅ 모니터링 마켓 관리 (추가)
MONITORING_MARKETS = set()
_MONITOR_LOCK = threading.RLock()

# ==== Exit Control (anti-whipsaw) ====
WARMUP_SEC = 5
HARD_STOP_DD = 0.015
EXIT_DEBOUNCE_SEC = 8
EXIT_DEBOUNCE_N = 2
RECHECK_SEC = 5  # 모니터링 재확인 간격

# 트레일링 손절
TRAIL_ARM_GAIN = 0.005  # 0.5% 수익에서 트레일링 시작
TRAIL_ATR_MULT = 1.25
TRAIL_DISTANCE_MIN = 0.008  # 0.8% 최소 거리

# 스파이크 복구 설정
SPIKE_RECOVERY_WINDOW = 3
SPIKE_RECOVERY_MIN_BUY = 0.60
CTX_EXIT_THRESHOLD = 3

# =========================
# ⏰ 거래량 둔화 + 시간 기반 퇴장 전략 (완화 버전)
# =========================

# 거래량 감소 임계값 (기존보다 관대하게)
VOLUME_DECAY_THRESHOLD = 0.70  # 70% 감소시 위험 (기존 0.4)
FLOW_DECAY_THRESHOLD = 0.50  # 50% 감소시 위험 (기존 0.3)
TICK_RATE_DECAY_THRESHOLD = 0.60  # 60% 감소시 위험 (실제 사용하려면)

# 시간 제한 완화
MAX_HOLDING_MINUTES = 15  # 15분으로 연장 (기존 10분)
QUICK_CUT_MINUTES = 7  # 7분으로 연장 (기존 5분)
STAGNATION_EXIT_MINUTES = 4  # 4분으로 연장 (기존 3분)
TIME_DECAY_FACTOR = 0.08  # 분당 0.05%로 완화 (기존 0.1%)

# 거래량 둔화 무시 조건
VOLUME_DECAY_MIN_LIQUIDITY = 80_000  # 이하는 둔화 무시
VOLUME_DECAY_MIN_PROFIT_SKIP = 2.0  # 이상 수익시 severe 무시

# 거래량 둔화시 행동
VOLUME_DECAY_ACTION = {
    "mild": "TIGHTEN_SL",  # 경미한 둔화: 손절선 강화
    "moderate": "PARTIAL_EXIT",  # 중간 둔화: 부분 퇴장  
    "severe": "FULL_EXIT"  # 심한 둔화: 전량 퇴장
}

# 거래량 체크 간격
VOLUME_CHECK_INTERVAL = 10  # 10초마다 거래량 체크

# =========================
# 💰 전량 익절 / 초대익 설정 (환경변수로 조정 가능)
# =========================
FULL_TAKE_PROFIT_PCT = float(os.getenv("FULL_TAKE_PROFIT_PCT",
                                       "25.0"))  # 예: 25% 수익 시 전량 익절 후보
ULTRA_PROFIT_PCT = float(os.getenv("ULTRA_PROFIT_PCT",
                                   "35.0"))  # 예: 35% 이상은 무조건 청산
FULL_TP_DRAWDOWN_PCT = float(os.getenv("FULL_TP_DRAWDOWN_PCT",
                                       "3.0"))  # 고점 대비 몇 % 이상 빠지면 익절할지

# --- 환경변수(.env 지원) ---
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

# ==== Exit Profile (gentle/ balanced / strict) ====
EXIT_PROFILE = os.getenv("EXIT_PROFILE", "strict").lower()


# =========================
# 🎯 Exit Profile Configuration Class
# =========================
class ExitConfig:
    """종료 프로필 설정 클래스 (스레드 안전)"""

    def __init__(self, profile="balanced"):
        self.profile = profile
        self._apply_profile(profile)

    def _apply_profile(self, profile):
        """프로필별 설정 적용"""
        if profile == "gentle":
            self.warmup_sec = 14
            self.hard_stop_dd = 0.024
            self.exit_debounce_sec = 10
            self.exit_debounce_n = 2
            self.trail_arm_gain = 0.007
            self.trail_atr_mult = 1.20
            self.trail_distance_min = 0.010  # ✅ 수정
            self.spike_recovery_window = 4
            self.spike_recovery_min_buy = 0.56
            self.ctx_exit_threshold = 4

        elif profile == "strict":
            self.warmup_sec = 5
            self.hard_stop_dd = 0.015
            self.exit_debounce_sec = 6
            self.exit_debounce_n = 2
            self.trail_arm_gain = 0.012
            self.trail_atr_mult = 1.10
            self.trail_distance_min = 0.015
            self.spike_recovery_window = 3
            self.spike_recovery_min_buy = 0.60
            self.ctx_exit_threshold = 3

        else:  # balanced (default)
            self.warmup_sec = 12
            self.hard_stop_dd = 0.022
            self.exit_debounce_sec = 8
            self.exit_debounce_n = 2
            self.trail_arm_gain = 0.006
            self.trail_atr_mult = 1.15
            self.trail_distance_min = 0.009
            self.spike_recovery_window = 3
            self.spike_recovery_min_buy = 0.58
            self.ctx_exit_threshold = 3

    def update_profile(self, new_profile):
        """실시간 프로필 변경"""
        self.profile = new_profile
        self._apply_profile(new_profile)
        print(f"[EXIT_CONFIG] 프로필 변경됨: {new_profile}")

    def get_summary(self):
        """현재 설정 요약 반환"""
        return {
            "profile": self.profile,
            "warmup_sec": self.warmup_sec,
            "hard_stop_dd": self.hard_stop_dd,
            "trail_arm_gain": self.trail_arm_gain,
            "ctx_exit_threshold": self.ctx_exit_threshold
        }

    def __str__(self):
        return f"ExitConfig(profile={self.profile}, warmup={self.warmup_sec}s, hard_stop={self.hard_stop_dd*100:.1f}%)"


# =========================
# 🔧 설정 인스턴스 생성
# =========================
exit_config = ExitConfig(EXIT_PROFILE)

# =========================
# 🔄 기존 전역변수와의 호환성 유지 (점진적 마이그레이션)
# =========================
# NOTE: 기존 코드와의 호환성을 위해 일시적으로 전역변수 설정
# 추후 모든 코드를 exit_config 사용으로 마이그레이션

WARMUP_SEC = exit_config.warmup_sec
HARD_STOP_DD = exit_config.hard_stop_dd
EXIT_DEBOUNCE_SEC = exit_config.exit_debounce_sec
EXIT_DEBOUNCE_N = exit_config.exit_debounce_n
TRAIL_ARM_GAIN = exit_config.trail_arm_gain
TRAIL_ATR_MULT = exit_config.trail_atr_mult
TRAIL_DISTANCE_MIN = exit_config.trail_distance_min
SPIKE_RECOVERY_WINDOW = exit_config.spike_recovery_window
SPIKE_RECOVERY_MIN_BUY = exit_config.spike_recovery_min_buy
CTX_EXIT_THRESHOLD = exit_config.ctx_exit_threshold

print(f"[EXIT_CONFIG] 초기화 완료: {exit_config}")

# =========================
# 부분 익절 활성화 설정
# =========================
USE_PARTIAL_TAKE_PROFIT = os.getenv("USE_PARTIAL_TAKE_PROFIT", "1") == "1"

TG_TOKEN = os.getenv("TELEGRAM_TOKEN") or os.getenv("TG_TOKEN") or ""

_raw_chats = (os.getenv("TG_CHATS") or os.getenv("TELEGRAM_CHAT_ID")
              or os.getenv("TG_CHAT") or "")

CHAT_IDS = []
for part in _raw_chats.split(","):
    part = part.strip()
    if not part:
        continue
    try:
        CHAT_IDS.append(int(part))
    except Exception:
        print(f"[WARN] 잘못된 chat_id 값 무시됨: {part}")

print("[DEBUG] CHAT_IDS =", CHAT_IDS)

# =========================
# 🔥 업비트 Private API
# =========================
UPBIT_ACCESS_KEY = os.getenv("UPBIT_ACCESS_KEY", "")
UPBIT_SECRET_KEY = os.getenv("UPBIT_SECRET_KEY", "")

print(
    "[UPBIT_KEYS] access_len=",
    len(UPBIT_ACCESS_KEY),
    "secret_len=",
    len(UPBIT_SECRET_KEY),
)

AUTO_TRADE = os.getenv("AUTO_TRADE", "0") == "1"
RISK_PER_TRADE = float(os.getenv("RISK_PER_TRADE", "0.003"))

print(f"[BOT_MODE] AUTO_TRADE={AUTO_TRADE}, RISK_PER_TRADE={RISK_PER_TRADE}")

# === 향상된 피라미딩 설정 ===
USE_PYRAMIDING = os.getenv("USE_PYRAMIDING", "1") == "1"

# 초기 소액 진입 + 다단계 추매
INITIAL_RISK_FRACTION = float(os.getenv("INITIAL_RISK_FRACTION",
                                        "0.35"))  # 초기 리스크 35%
PYRAMID_LEVELS = int(os.getenv("PYRAMID_LEVELS", "3"))  # 최대 3단계 추매
PYRAMID_RISK_MULTIPLIERS = [
    float(x)
    for x in os.getenv("PYRAMID_RISK_MULTIPLIERS", "0.7,1.0,1.3").split(",")
]  # 각 단계별 리스크 배수

# 추매 트리거 조건
PYRAMID_ADD_MIN_GAIN = float(os.getenv("PYRAMID_ADD_MIN_GAIN",
                                       "1.0"))  # 0.8 → 1.0%
PYRAMID_ADD_FLOW_MIN_BUY = float(os.getenv("PYRAMID_ADD_FLOW_MIN_BUY",
                                           "0.50"))  # 0.55 → 0.50
PYRAMID_ADD_FLOW_MIN_KRWPSEC = float(
    os.getenv("PYRAMID_ADD_FLOW_MIN_KRWPSEC", "10000"))  # 2만 → 1만
PYRAMID_ADD_COOLDOWN_SEC = int(os.getenv("PYRAMID_ADD_COOLDOWN_SEC",
                                         "20"))  # 30초 → 20초

# ✅ 수정 (더 낮은 수익률에서 매도)
# ==== 부분 익절 설정 (수수료·슬리피지 감안한 현실적인 기본값) ====
# - 업비트 수수료 + 슬리피지 합쳐서 대략 0.2~0.3% 정도라고 가정
# - 그래서 최소 1% 이상에서 익절이 의미가 생기도록 설정
#   1단: +1.2% (수수료 빼고도 0.9% 정도 남게)
#   2단: +2.5%
#   3단: +4.0%
profits = os.getenv("PARTIAL_TP_PROFITS",
                    "1.2,2.5,4.0").split(",")

# - 비율은: 20% / 30% / 30% 기본
#   → 너무 빨리 다 털지 않고, 끝까지 남겨둔 잔량이 어느 정도 있게
ratios = os.getenv("PARTIAL_TP_RATIOS",
                   "0.20,0.30,0.30").split(",")

if len(profits) != len(ratios):
    print(
        f"[CONFIG_ERR] PARTIAL_TP 설정 길이 불일치: {len(profits)} vs {len(ratios)}")
    sys.exit(1)

PARTIAL_TAKE_PROFIT_LEVELS = [{
    "profit_pct": float(x),
    "sell_ratio": float(y)
} for x, y in zip(profits, ratios)]

# 현재 열린 포지션 기록용
OPEN_POSITIONS = {}
_POSITION_LOCK = threading.RLock()

# 재모니터링 알림 쿨타임
REMONITOR_COOLDOWN_SEC = 300
REMONITOR_LAST_ALERT = {}

# =========================
# 📈 최근 승률 기반 리스크 튜닝
# =========================
from collections import deque as _deque_for_risk

TRADE_HISTORY = _deque_for_risk(maxlen=30)


class PerformanceTracker:
    def __init__(self):
        self.trades = _deque_for_risk(maxlen=20)

    def record_trade(self, market, pnl_pct, reason):
        self.trades.append({
            'market': market,
            'pnl_pct': pnl_pct,
            'reason': reason,
            'timestamp': time.time()
        })

    def get_summary(self):
        if not self.trades:
            return "거래 없음"

        wins = [t for t in self.trades if t['pnl_pct'] > 0]
        win_rate = len(wins) / len(self.trades) * 100
        avg_profit = sum(t['pnl_pct'] for t in self.trades) / len(self.trades)

        return f"승률: {win_rate:.1f}%, 평균: {avg_profit:+.2f}%"


def record_trade(market: str, pnl_pct: float):
    TRADE_HISTORY.append({
        "market": market,
        "pnl": pnl_pct,
        "win": pnl_pct > 0,
        "time": time.time(),
    })


def get_adaptive_risk() -> float:
    if len(TRADE_HISTORY) < 10:
        return RISK_PER_TRADE

    wins = sum(1 for t in TRADE_HISTORY if t.get("win"))
    win_rate = wins / len(TRADE_HISTORY)

    if win_rate < 0.30:
        return RISK_PER_TRADE * 0.5
    elif win_rate >= 0.50:
        return RISK_PER_TRADE * 1.2
    else:
        return RISK_PER_TRADE


def _make_auth_headers(query: dict = None):
    payload = {
        'access_key': UPBIT_ACCESS_KEY,
        'nonce': str(uuid.uuid4()),
    }
    if query:
        q = urlencode(query).encode()
        m = hashlib.sha512()
        m.update(q)
        payload['query_hash'] = m.hexdigest()
        payload['query_hash_alg'] = 'SHA512'
    jwt_token = jwt.encode(payload, UPBIT_SECRET_KEY)
    return {"Authorization": f"Bearer {jwt_token}"}


def upbit_private_get(path, params=None, timeout=7):
    url = f"https://api.upbit.com{path}"
    headers = _make_auth_headers(params or {})
    _throttle()
    r = SESSION.get(url, headers=headers, params=params, timeout=timeout)
    r.raise_for_status()
    return r.json()


def upbit_private_post(path, body=None, timeout=7):
    url = f"https://api.upbit.com{path}"
    body = body or {}
    headers = _make_auth_headers(body)
    _throttle()
    r = SESSION.post(url, headers=headers, json=body, timeout=timeout)
    r.raise_for_status()
    return r.json()


def get_order_result(uuid_str, timeout_sec=6.0):
    deadline = time.time() + timeout_sec
    last = None
    while time.time() < deadline:
        try:
            od = upbit_private_get("/v1/order", {"uuid": uuid_str})
            last = od
            state = od.get("state")
            if state in ("done", "cancel", "watch"):
                break
        except Exception as e:
            last = None
        time.sleep(0.25)
    return last

def get_account_info(max_retries=3):
    """
    계좌 정보 조회 (재시도 로직 포함)
    """
    for attempt in range(max_retries):
        try:
            # API 호출 전 대기 (400 에러 방지)
            _wait_for_api_call("account")

            # 타임아웃 증가 (7초 → 10초)
            result = upbit_private_get("/v1/accounts", timeout=10)

            # 결과 검증
            if result and isinstance(result, list):
                return result
            else:
                print(f"[AUTO] 계좌 조회 응답 이상: {result}")

        except Exception as e:
            error_msg = str(e)
            print(f"[AUTO] 계좌 조회 실패 ({attempt+1}/{max_retries}): {error_msg}")

            # 403/401 에러면 권한 문제 (재시도 무의미)
            if "403" in error_msg or "401" in error_msg:
                print("⚠️ API 키 권한 오류 - 업비트에서 '자산 조회' 권한 확인 필요")
                return []

            # 429 에러면 더 긴 대기
            if "429" in error_msg:
                wait_time = 5 * (attempt + 1)
                print(f"  → API 제한 초과, {wait_time}초 대기...")
                time.sleep(wait_time)
                continue

            # 일반 에러는 재시도
            if attempt < max_retries - 1:
                time.sleep(2 * (attempt + 1))
            else:
                print("⚠️ 모든 재시도 실패 - 네트워크 또는 API 상태 확인 필요")

    return []

def calc_position_size(entry_price, stop_price, total_equity, risk_pct):
    risk_krw = total_equity * risk_pct
    per_unit_loss = max(entry_price - stop_price, entry_price * 0.01)
    qty = risk_krw / per_unit_loss
    return max(qty, 0)


def _wait_for_api_call(api_type="order"):
    """API 호출 전 필수 대기 (400 에러 방지)"""
    with _API_CALL_LOCK:
        now = time.time()
        last_call = _LAST_API_CALLS.get(api_type, 0)
        min_interval = _MIN_API_INTERVAL.get(api_type, 0.5)

        elapsed = now - last_call
        if elapsed < min_interval:
            wait_time = min_interval - elapsed
            time.sleep(wait_time)

        _LAST_API_CALLS[api_type] = time.time()


def place_market_buy_safe(market, krw_amount, max_retries=3):
    """안전한 매수 주문 (400 에러 방지 강화)"""

    for attempt in range(max_retries):
        try:
            # API 호출 전 대기
            _wait_for_api_call("order")

            # ✅ 요청 파라미터 검증 강화
            if not market or not isinstance(market, str):
                raise ValueError(f"Invalid market type: {type(market)}")

            # ✅ 마켓 형식 검증 추가
            market = market.strip().upper()
            if not market.startswith("KRW-"):
                raise ValueError(f"Market must start with KRW-: {market}")

            if len(market) < 7:  # KRW-BTC 최소 7자
                raise ValueError(f"Invalid market format: {market}")

            # ✅ 금액 검증 강화 (여유 확보)
            try:
                krw_amount = int(krw_amount)
            except (ValueError, TypeError) as e:
                raise ValueError(
                    f"Invalid amount type: {type(krw_amount)} - {e}")

            if krw_amount < 5500:  # 5000 → 5500으로 여유 확보
                raise ValueError(f"Amount too small: {krw_amount} (최소 5,500원)")

            if krw_amount > 100_000_000:  # 1억원 이상 방어
                raise ValueError(f"Amount too large: {krw_amount:,}원")

            # ✅ 정수 변환 후 재검증
            krw_amount = int(krw_amount)

            body = {
                "market": market.strip(),
                "side": "bid",
                "ord_type": "price",
                "price": str(krw_amount)
            }

            # JWT 토큰 생성 직전에 한번 더 검증
            result = upbit_private_post("/v1/orders", body, timeout=10)

            print(f"[BUY_SUCCESS] {market} {krw_amount:,}원")
            return result

        except Exception as e:
            error_msg = str(e).lower()

            # 400 에러 상세 분석
            if "400" in error_msg or "bad request" in error_msg:
                print(f"[BUY_400_ERR] {market} 시도 {attempt+1}/{max_retries}")
                print(f"  - 에러: {e}")

                # 재시도 전 대기 시간 증가
                wait_time = (attempt + 1) * 2.0
                print(f"  - {wait_time}초 대기 후 재시도...")
                time.sleep(wait_time)

                # 마지막 시도 전 계좌 상태 재확인
                if attempt == max_retries - 1:
                    try:
                        _wait_for_api_call("account")
                        accounts = upbit_private_get("/v1/accounts")
                        print(f"  - 계좌 재확인 완료: {len(accounts)}개 자산")
                    except Exception as acc_err:
                        print(f"  - 계좌 재확인 실패: {acc_err}")

                continue

            # 다른 에러는 즉시 실패
            print(f"[BUY_FATAL_ERR] {market}: {e}")
            raise

    # ✅ 모든 재시도 실패 시, 봇이 죽지 않도록 예외 대신 로그만 남기고 종료
    msg = f"Buy failed after {max_retries} attempts"
    print(f"[BUY_FAIL] {market} | amount={krw_amount} | {msg}")
    try:
        tg_send(f"⚠️ 매수 실패 {market}\n사유: {msg}")
    except Exception:
        pass
    return None

def place_market_sell_safe(market, volume, max_retries=3):
    """안전한 매도 주문 (부분익절용 / 400 에러 방지 강화)"""

    for attempt in range(max_retries):
        try:
            _wait_for_api_call("order")

            # ✅ 파라미터 검증 강화
            if not market or not isinstance(market, str):
                raise ValueError(f"Invalid market type: {type(market)}")

            market = market.strip().upper()
            if not market.startswith("KRW-"):
                raise ValueError(f"Market must start with KRW-: {market}")

            # ✅ 수량 검증 강화
            try:
                volume = float(volume)
            except (ValueError, TypeError) as e:
                raise ValueError(f"Invalid volume type: {type(volume)} - {e}")

            if volume <= 0:
                raise ValueError(f"Volume must be positive: {volume}")

            if volume > 1_000_000:  # 비정상적으로 큰 수량 방어
                raise ValueError(f"Volume too large: {volume}")

            # 소수점 정규화 (업비트 규격)
            volume_str = f"{volume:.8f}".rstrip('0').rstrip('.')

            body = {
                "market": market.strip(),
                "side": "ask",
                "ord_type": "market",
                "volume": volume_str
            }

            result = upbit_private_post("/v1/orders", body, timeout=10)

            print(f"[SELL_SUCCESS] {market} {volume:.6f}개")
            return result

        except Exception as e:
            error_msg = str(e).lower()

            # ✅ (1) 부분익절 수량이 너무 작을 때 → 강제 전체매도 방지하고 그냥 스킵
            #    - upbit 쪽 메시지에 "too small", "min_total" 같은 문자열이 섞여 있을 때를 가정
            if ("too small" in error_msg
                or "too_small" in error_msg
                or "min_total" in error_msg
                or "minimum total" in error_msg):
                print(f"[SELL_SKIP] {market} 부분익절 수량이 너무 작음 → 이 단계 스킵")
                # ❗ 여기서 절대 전체 보유량으로 재계산하거나 다시 호출하지 않음
                return None

            # ✅ (2) 400 / Bad Request → 재시도는 하되, 역시 full 수량으로 바꾸지 않음
            if "400" in error_msg or "bad request" in error_msg:
                print(f"[SELL_400_ERR] {market} 시도 {attempt+1}/{max_retries}")
                print(f"  - 요청 수량(부분익절): {volume:.8f}")
                print(f"  - 에러: {e}")

                # 계좌에서 실제 보유량 재확인 (참고용 / 0이면 더 시도 안 함)
                # ⚠ 여기서도 actual_volume으로 volume 덮어쓰지 않음
                if attempt < max_retries - 1:
                    try:
                        _wait_for_api_call("account")
                        accounts = upbit_private_get("/v1/accounts")

                        for acc in accounts:
                            if acc.get("currency") == market.split("-")[1]:
                                actual_volume = float(acc.get("balance", "0"))
                                print(f"  - 실제 보유량 조회: {actual_volume:.8f}")
                                if actual_volume <= 0:
                                    print(f"  - 실제 보유량 0 → 매도 취소")
                                    return None
                                break
                    except Exception as acc_err:
                        print(f"  - 계좌 확인 실패: {acc_err}")

                # 같은 volume으로만 재시도 (full 수량으로 절대 변경 X)
                wait_time = (attempt + 1) * 2.0
                time.sleep(wait_time)
                continue

            # ✅ (3) 그 외 치명적 오류
            print(f"[SELL_FATAL_ERR] {market}: {e}")
            try:
                tg_send(f"⚠️ 청산 실패 {market}\n사유: {e}")
            except Exception:
                pass
            return None

    # ✅ (4) 모든 재시도 실패 → 봇은 안 죽이고 알림만
    msg = f"Sell failed after {max_retries} attempts"
    print(f"[SELL_FAIL] {market} | volume={volume} | {msg}")
    try:
        tg_send(f"⚠️ 청산 실패 {market}\n사유: {msg}")
    except Exception:
        pass
    return None

def start_position_watchdog():
    """포지션 감시 스레드 시작 (중복 실행 방지 강화)"""
    global _WATCHDOG_THREAD

    with _WATCHDOG_LOCK:
        # 이미 살아있는 스레드가 있는지 확인
        if _WATCHDOG_THREAD and _WATCHDOG_THREAD.is_alive():
            print("[WATCHDOG] 이미 실행 중 - 스킵")
            return

        # 새 스레드 생성
        _WATCHDOG_THREAD = threading.Thread(
            target=position_watchdog,
            daemon=True,
            name="PositionWatchdog"  # 디버깅용 이름
        )
        _WATCHDOG_THREAD.start()
        print("✅ 포지션 감시 스레드 시작됨")


# =========================
# 🔧 3. 둔화 감지 완화 + 부분익절 강화
# =========================


def final_price_guard(m, initial_price, max_drift=0.07):
    try:
        js = upbit_get("https://api.upbit.com/v1/ticker", {"markets": m})
        if not js:
            print(f"[GUARD] {m} 티커 조회 실패 → 안전하게 취소")
            return False, initial_price  # ✅ 실패시 진입 취소

        current_price = js[0].get("trade_price", initial_price)
        drift = (current_price / initial_price - 1.0)

        if abs(drift) > max_drift:  # ✅ 급등/급락 모두 체크
            print(f"[GUARD] {m} 가격 변동 {drift*100:.2f}% → 진입 취소")
            return False, current_price

        return True, current_price

    except Exception as e:
        print(f"[GUARD_ERR] {m}: {e}")
        traceback.print_exc()
        return False, initial_price  # ✅ 에러시 안전하게 취소


def _get_position_safely(market):
    """스레드 안전한 포지션 조회"""
    with _POSITION_LOCK:
        return OPEN_POSITIONS.get(market)


# =========================
# 🔧 1. 스레드 안전성 강화 함수 추가
# =========================
def safe_monitor_start(m):
    """데드락 방지 모니터링 시작 (락 없이 호출)"""
    # ⚠️ 주의: 이 함수는 _MONITOR_LOCK이 이미 획득된 상태에서만 호출되어야 함
    # 내부에서 절대 _MONITOR_LOCK을 사용하지 말것!
    if m in MONITORING_MARKETS:
        return False
    MONITORING_MARKETS.add(m)
    print(f"[MONITOR_START] {m} 모니터링 시작 (현재 모니터링: {len(MONITORING_MARKETS)}개)")
    return True

# ✅ 새로 추가된 함수
def safe_monitor_end(m):
    """안전한 모니터링 종료 (락 없이 호출)"""
    MONITORING_MARKETS.discard(m)
    print(f"[MONITOR_END] {m} 모니터링 종료 (현재 모니터링: {len(MONITORING_MARKETS)}개)")

def check_time_based_exit(m, entry_time, current_profit_pct, current_price,
          entry_price):
    """
    ⏰ 시간 기반 퇴장 (완화 버전 - 전략 A)
    """
    current_time = time.time()
    hold_minutes = (current_time - entry_time) / 60
    
    # ✅ 패치 5: 수익 구간별 최대 보유시간 (완화)
    if current_profit_pct >= 10.0:
        max_hold = 25  # 대박 나면 충분히 기다림
    elif current_profit_pct >= 5.0:
        max_hold = 18
    elif current_profit_pct >= 3.0:
        max_hold = 14
    elif current_profit_pct >= 1.0:
        max_hold = 10
    else:
        max_hold = 6  # 수익 없으면 10분
    
    # 1) 절대 최대 보유시간 초과
    if hold_minutes >= max_hold:
        return True, f"최대 보유시간 초과 ({hold_minutes:.1f}분, 수익 {current_profit_pct:.1f}%)"
    
    # 2) 손실 장기화 (더 관대하게)
    if hold_minutes >= 3 and current_profit_pct < -1.5:  # -1.5% 이하만
        return True, f"손실 장기화 ({hold_minutes:.1f}분, {current_profit_pct:.1f}%)"
    
    # 3) 빠른 컷 조건 완화
    if 5 <= hold_minutes <= 12 and -0.5 <= current_profit_pct <= 0.5:  # 범위 축소
        return True, f"장기 본전 정체 ({hold_minutes:.1f}분, {current_profit_pct:.1f}%)"
    
    # 4) 가격 정체 (더 관대하게)
    if hold_minutes >= 5 and current_profit_pct < 1.5:  # 1.5% 미만만
        price_move_pct = abs((current_price / entry_price - 1.0) * 100)
        if price_move_pct < 0.3:  # 0.3% 미만 움직임
            return True, f"가격 정체 ({hold_minutes:.1f}분, 변동 {price_move_pct:.2f}%)"
    
    # 5) 기대수익 미달 (완화)
    if hold_minutes >= 8:  # 8분 이후부터만
        expected_profit_pct = 0.3 * (hold_minutes / 2)  # 더 관대한 기준
        if current_profit_pct < expected_profit_pct and current_profit_pct < 2.0:
            return True, f"기대수익 미달 ({current_profit_pct:.1f}% < {expected_profit_pct:.1f}%, {hold_minutes:.1f}분)"
    
    return False, ""

# =========================
# 🔥 가격 추세 판단 함수 (NEW)
# =========================
def get_price_trend(m, current_ticks, entry_price, current_price):
    """
    가격 추세 판단 (상승/하락/정체)

    Args:
        m: 마켓 심볼
        current_ticks: 현재 틱 데이터
        entry_price: 진입가
        current_price: 현재가

    Returns:
        tuple: (추세, 변화율)
            - "strong_uptrend": 강한 상승
            - "uptrend": 상승
            - "downtrend": 하락
            - "sideways": 횡보
            - "unknown": 알 수 없음
    """
    if not current_ticks or len(current_ticks) < 10:
        return "unknown", 0.0

    # 최근 10개 틱의 가격 추세
    recent_prices = [t["trade_price"] for t in current_ticks[:10]]
    price_change = (recent_prices[0] - recent_prices[-1]) / recent_prices[-1]

    # 진입가 대비 현재가
    entry_change = (current_price / entry_price -
                    1.0) if entry_price > 0 else 0

    # 추세 판단
    if price_change > 0.003 and entry_change > 0.005:
        return "strong_uptrend", price_change
    elif price_change > 0.001 and entry_change > 0:
        return "uptrend", price_change
    elif price_change < -0.003:
        return "downtrend", price_change
    else:
        return "sideways", price_change


# =========================
# 🔧 4. 트렌드 기반 적응형 전략 - monitor_position_enhanced 함수 위에 추가
# =========================
def adaptive_trend_strategy(m, current_price, entry_price, ticks):
    """트렌드 강도에 따른 전략 조정"""
    trend_strength, momentum = get_price_trend(m, ticks, entry_price,
                                               current_price)

    config_modifier = {
        "strong_uptrend": {
            "stop_loss_multiplier": 0.7,
            "take_profit_multiplier": 1.3,
            "hold_time_extension": 1.5
        },
        "uptrend": {
            "stop_loss_multiplier": 0.9,
            "take_profit_multiplier": 1.1,
            "hold_time_extension": 1.2
        },
        "downtrend": {
            "stop_loss_multiplier": 1.3,
            "take_profit_multiplier": 0.8,
            "hold_time_extension": 0.7
        },
        # ✅ 이 케이스를 추가!
        "sideways": {
            "stop_loss_multiplier": 1.0,  # 중립
            "take_profit_multiplier": 1.0,  # 중립
            "hold_time_extension": 1.0  # 중립
        }
    }

    # ✅ 기본값을 uptrend → sideways로 변경
    return config_modifier.get(trend_strength, config_modifier["sideways"])


def execute_volume_decay_action(m, decay_level, decay_score, current_profit_pct):
    """
    ⚡ 완화된 거래량 둔화 대응
    """
    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if not pos:
            return False

        # ✅ 수익률별 둔화 대응 완화
        if current_profit_pct >= 5.0:  # 5% 이상 수익이면 둔화 무시
            print(
                f"[VOLUME_DECAY_SKIP] {m} 수익 {current_profit_pct:.2f}% → 러너, 둔화 {decay_level} 무시"
            )
            return False
        elif current_profit_pct >= 2.5 and decay_level == "mild":
            print(
                f"[VOLUME_DECAY_SKIP] {m} 수익 {current_profit_pct:.2f}% → mild 무시"
            )
            return False

    # 🔥 1. 경미한 둔화 (mild): 부분 매도 실행
    if decay_level == "mild":
        if current_profit_pct > 0.3:
            success, msg = take_partial_profit(
                m,
                current_profit_pct,
                0.25,
                f"📉 거래량 경미한 둔화 (점수: {decay_score:.2f})"
            )
            if success:
                print(f"[MILD_DECAY] {m} 25% 부분 청산 완료")
            return True

    # 🔥 2. 중간 둔화 (moderate): 더 적극적으로 매도
    elif decay_level == "moderate":
        # 수익 있으면 부분 매도
        if current_profit_pct > 0.5:
            success, msg = take_partial_profit(
                m,
                current_profit_pct,
                0.5,
                f"📉 거래량 중간 둔화 (점수: {decay_score:.2f})"
            )
            if success:
                print(f"[MODERATE_DECAY] {m} 50% 부분 청산 완료")
            return True

        # 수익이 아주 작지만 살짝 플러스면 조금만 정리
        elif current_profit_pct > 0.1:
            success, msg = take_partial_profit(
                m,
                current_profit_pct,
                0.3,
                f"📉 거래량 중간 둔화 (수익 적음)"
            )
            return True

        print(
            f"[MODERATE_DECAY_SKIP] {m} 수익 {current_profit_pct:.2f}% → 너무 낮아서 스킵"
        )
        return False

    # 🔥 3. 심각한 둔화 (severe): 조건 완화
    elif decay_level == "severe":
        # 수익 꽤 나 있으면 그냥 트레일링에 맡기고 안 건드림
        if current_profit_pct >= 1.5:
            print(
                f"[SEVERE_DECAY_SKIP] {m} 수익 {current_profit_pct:.2f}% → severe 무시, 트레일링에 맡김"
            )
            return False

        print(f"[SEVERE_DECAY] {m} 심각한 둔화 감지, 즉시 전량 청산")
        close_auto_position(
            m,
            f"📉 거래량 급감 (둔화점수: {decay_score:.2f}, 수익: {current_profit_pct:+.1f}%)"
        )
        return True

    # 그 외(normal 등)
    return False

# =========================
# 🔥 실질적인 트레일링 스탑 구현
# =========================
def update_trailing_stop(m, current_price, best_price, entry_price, atr_value):
    """
    트레일링 스탑 가격 업데이트
    ⚠️ 주의: 호출 전에 _POSITION_LOCK이 이미 획득된 상태여야 함
    """
    # 락을 여기서 획득하지 않음! 호출자가 책임짐
    pos = OPEN_POSITIONS.get(m)
    if not pos:
        return None

    gain_pct = (best_price / entry_price - 1.0)

    # 트레일링 활성화 조건
    if gain_pct >= TRAIL_ARM_GAIN:
        # ATR 기반 트레일링 거리
        atr_distance = (atr_value / best_price) * TRAIL_ATR_MULT
        trail_distance = max(TRAIL_DISTANCE_MIN, atr_distance)

        new_stop = best_price * (1 - trail_distance)
        current_stop = pos["stop"]

        # 스탑가를 위로만 이동
        if new_stop > current_stop:
            pos["stop"] = new_stop
            return new_stop

    return pos["stop"]


# 🔥 여기서 끝! 아래 중복 코드 삭제


# =========================
# 🔥 전량 익절 조건 추가
# =========================
def check_full_take_profit(m, current_price, entry_price):
    """
    전량 익절 조건 체크
    - ULTRA_PROFIT_PCT 이상: 무조건 청산
    - FULL_TAKE_PROFIT_PCT 이상: 고점 대비 FULL_TP_DRAWDOWN_PCT% 이상 빠지면 청산
    """
    if entry_price <= 0:
        return False, ""

    profit_pct = (current_price / entry_price - 1.0) * 100.0

    # 1) 초대익 구간: 무조건 청산
    if profit_pct >= ULTRA_PROFIT_PCT:
        return True, f"초대익 {profit_pct:.1f}% 달성 (임계값 {ULTRA_PROFIT_PCT:.1f}%)"

    # 2) 전량 익절 후보 구간: 고점 대비 드로우다운 체크
    if profit_pct >= FULL_TAKE_PROFIT_PCT:
        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
            best_price = pos.get("best_price", 0) if pos else 0

        if best_price > 0:
            drawdown = (best_price - current_price) / best_price * 100
            if drawdown >= FULL_TP_DRAWDOWN_PCT:
                return True, (
                    f"고점대비 {drawdown:.1f}% 하락, 수익 {profit_pct:.1f}% "
                    f"(TP {FULL_TAKE_PROFIT_PCT:.1f}%, DD {FULL_TP_DRAWDOWN_PCT:.1f}%)"
                )

    return False, ""


def smart_partial_take_profit(m, current_profit_pct):
    """변동성 고려 스마트 부분익절"""
    ticks = get_recent_ticks(m, 50)
    volatility = calculate_volatility(m, ticks)

    # 변동성이 높으면 목표수익률 상향
    if volatility > 0.02:  # 고변동성
        print(f"[SMART_TP] {m} 고변동성({volatility:.3f}) - 목표수익률 상향")

        # 고변동성용 조정된 레벨
        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
            if not pos:
                return 0

            executed_levels = pos.get("executed_levels", [])

        # 고변동성용 레벨 정의
        adjusted_levels = [
            {
                "profit_pct": 2.0,
                "sell_ratio": 0.15
            },  # 2.0% → 15%
            {
                "profit_pct": 4.0,
                "sell_ratio": 0.20
            },  # 4.0% → 20%
            {
                "profit_pct": 7.0,
                "sell_ratio": 0.25
            },  # 7.0% → 25%
        ]

        # 실행 가능한 레벨 찾기
        pending_levels = []
        for level in adjusted_levels:
            level_key = int(level["profit_pct"] * 100)
            if level_key not in executed_levels and current_profit_pct >= level[
                    "profit_pct"]:
                pending_levels.append(level)

        if not pending_levels:
            return 0

        # 총 매도 비율 계산
        total_sell_ratio = sum(level["sell_ratio"] for level in pending_levels)
        highest_profit = pending_levels[-1]["profit_pct"]

        print(
            f"[SMART_TP_BATCH] {m} 배치 부분익절: {len(pending_levels)}개 레벨, 총 {total_sell_ratio*100:.0f}% 매도"
        )

        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
            if not pos:
                return 0

            current_volume = pos["volume"]
            sell_volume = current_volume * total_sell_ratio

        if sell_volume <= 0:
            return 0

        try:
            # 한 번에 전체 매도
            res = place_market_sell_safe(m, sell_volume)
            order_uuid = res.get("uuid") if isinstance(res, dict) else None
            od = get_order_result(order_uuid,
                                  timeout_sec=6.0) if order_uuid else None

            executed = 0.0
            avg_sell_price = 0.0

            if od:
                try:
                    executed = float(od.get("executed_volume") or "0")
                except Exception:
                    executed = 0.0

                # 평균 매도가 계산
                trades = od.get("trades") or []
                if trades and executed > 0:
                    total_krw = 0.0
                    total_vol = 0.0
                    for tr in trades:
                        p = float(tr.get("price", "0"))
                        v = float(tr.get("volume", "0"))
                        total_krw += p * v
                        total_vol += v
                    if total_vol > 0:
                        avg_sell_price = total_krw / total_vol

            if executed <= 0:
                return 0

            # 모든 레벨을 실행 완료로 표시
            with _POSITION_LOCK:
                pos = OPEN_POSITIONS.get(m)
                if pos:
                    for level in pending_levels:
                        level_key = int(level["profit_pct"] * 100)
                        if "executed_levels" not in pos:
                            pos["executed_levels"] = []
                        if level_key not in pos["executed_levels"]:
                            pos["executed_levels"].append(level_key)

            tg_send(f"🎯 <b>스마트 배치 부분익절</b> {m}\n"
                    f"• 변동성: {volatility:.3f}\n"
                    f"• 실행레벨: {[l['profit_pct'] for l in pending_levels]}%\n"
                    f"• 총매도비율: {total_sell_ratio*100:.0f}%\n"
                    f"• 체결수량: {executed:.6f}\n"
                    f"• 현재수익: {current_profit_pct:.2f}%\n"
                    f"{link_for(m)}")

            return len(pending_levels)

        except Exception as e:
            print(f"[SMART_TP_ERR] {m}: {e}")
            return 0

    # 일반 변동성은 기존 로직 사용
    else:
        return execute_partial_take_profits_batch(m, current_profit_pct)


# =========================
# 🔧 2. 장기 보유 포지션 감시 스레드
# =========================


def detect_volume_decay_relaxed(m,
                                entry_volume_data,
                                current_ticks,
                                current_price=None,
                                entry_price=None):
    """
    완화된 거래량 둔화 감지
    - 가격 상승 중이면 둔화 무시
    - 수익 중이면 관대하게 판단
    """
    if not entry_volume_data or not current_ticks:
        return "normal", 0.0

    current_tape = micro_tape_stats_from_ticks(current_ticks, 10)

    entry_krw_sec = entry_volume_data.get("krw_per_sec", 0)
    entry_buy_ratio = entry_volume_data.get("buy_ratio", 0)

    current_krw_sec = current_tape.get("krw_per_sec", 0)
    current_buy_ratio = current_tape.get("buy_ratio", 0)

    # 거래량 감소율
    volume_decay = 1 - (current_krw_sec / max(entry_krw_sec, 1))
    flow_decay = max(0, entry_buy_ratio - current_buy_ratio)

    # 기본 둔화 점수
    decay_score = (volume_decay * 0.5) + (flow_decay * 0.5)

    # 🔥 가격 상승 중이면 둔화 대폭 완화
    if current_price and entry_price:
        profit_pct = (current_price / entry_price - 1.0) * 100

        # 수익 중이면 둔화 점수 감소
        if profit_pct > 0:
            decay_score *= (1.0 - min(profit_pct / 10.0, 0.7))  # 최대 70% 할인

        # 가격 추세 분석
        price_trend, _ = get_price_trend(m, current_ticks, entry_price,
                                         current_price)

        if price_trend == "strong_uptrend":
            decay_score *= 0.3  # 강한 상승: 70% 할인
        elif price_trend == "uptrend":
            decay_score *= 0.5  # 상승: 50% 할인
        elif price_trend == "downtrend":
            decay_score *= 1.3  # 하락: 30% 가중

    # 둔화 레벨 판단 (더 관대한 기준)
    if decay_score >= VOLUME_DECAY_THRESHOLD:
        return "severe", decay_score
    elif decay_score >= FLOW_DECAY_THRESHOLD:
        return "moderate", decay_score
    else:
        return "mild", decay_score


# =========================
# 🔥 개선된 모니터링 함수
# =========================
def monitor_position_enhanced(m, entry_price, pre, tight_mode=False):
    """
    실제 포지션 모니터링: 손절 / 익절 / 부분익절 / 추세반전 등 전부 관리
    """

    print(f"[MON] {m} 모니터링 시작 (entry={entry_price})")

    last_alert_time = 0
    warmup_start = time.time()

    while True:
        try:
            # === 1) 1분 캔들 불러오기 ===
            c1 = get_minutes_candles(1, m, 20)
            if (not c1) or len(c1) < 2:
                aligned_sleep(2)
                continue

            current_price = c1[-1]["trade_price"]
            prev_price = c1[-2]["trade_price"]

            # === 2) 포지션 확인 ===
            with _POSITION_LOCK:
                pos = OPEN_POSITIONS.get(m)

            if not pos:
                print(f"[MON] {m} 포지션 없음 → 모니터링 종료")
                with _MONITOR_LOCK:
                    MONITORING_MARKETS.discard(m)
                return

            # 포지션 평균단가 우선 사용
            pos_entry_price = pos.get("entry_price", entry_price)
            if pos_entry_price <= 0:
                pos_entry_price = entry_price

            # === 3) 현재 수익률 계산 ===
            current_profit_pct = (current_price / pos_entry_price - 1.0) * 100

            # === 4) 부분익절 실행 ================================
            # 4-1) 점진적 부분익절 (레벨 하나씩)
            count1 = execute_gradual_profit_taking(m, current_profit_pct)

            # 4-2) 스마트 배치 부분익절 (지나간 레벨 한꺼번 처리)
            count2 = execute_partial_take_profits_batch(m, current_profit_pct)

            # 4-3) 포지션이 줄었으면 종료 체크
            if (count1 + count2) > 0:
                with _POSITION_LOCK:
                    pos = OPEN_POSITIONS.get(m)
                    if (not pos) or pos.get("volume", 0) <= 0:
                        print(f"[MON] {m} 부분익절로 포지션 종료 → 모니터링 종료")
                        with _MONITOR_LOCK:
                            MONITORING_MARKETS.discard(m)
                        return

            # === 5) 손절 / 강제청산 ============================
            # 예: HARD_STOP_DD, EXIT_DEBOUNCE_SEC, EXIT_DEBOUNCE_N 등
            # 기존 네 코드에 있던 손절 조건 그대로 유지 가능
            trend = get_price_trend(c1)
            volume_decay = detect_volume_decay(c1)

            # 강한 추세 반전 + 거래량 감소 → 손절
            if trend < 0 and volume_decay:
                close_auto_position(
                    m,
                    current_price,
                    reason="trend-reversal"
                )
                with _MONITOR_LOCK:
                    MONITORING_MARKETS.discard(m)
                return

            # === 6) 가격이 너무 오래 역행하면 손절 =================
            if time.time() - warmup_start > WARMUP_SEC:
                if current_price < prev_price and trend < 0:
                    close_auto_position(
                        m,
                        current_price,
                        reason="momentum-loss"
                    )
                    with _MONITOR_LOCK:
                        MONITORING_MARKETS.discard(m)
                    return

            # === 7) 주기적 모니터링 알림 ==========================
            now = time.time()
            if now - last_alert_time >= 300:  # 5분 주기 알림
                last_alert_time = now
                tg_send(f"[MON] {m}\n현재가: {current_price:,}\n수익률: {current_profit_pct:.2f}%")

            # === 8) 루프 슬립 ============================
            aligned_sleep(3)

        except Exception as e:
            print(f"[ERR_MON] {m} 모니터링 오류: {e}")
            traceback.print_exc()
            aligned_sleep(2)
            continue

# =========================
# 🔧 포지션 성과 계산 함수 추가 (position_watchdog 함수 위에)
# =========================
def calculate_position_performance(m):
    """포지션 성과 계산"""
    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if not pos:
            return -100.0  # 매우 낮은 값 반환

    try:
        cur_js = cached_ticker_get(m, cache_duration=2)
        if not cur_js:
            return 0.0

        current_price = cur_js[0].get("trade_price", pos["entry_price"])
        profit_pct = (current_price / pos["entry_price"] - 1.0) * 100.0
        return profit_pct
    except:
        return 0.0


# =========================
# 🔧 5. 리밸런싱 기반 포트폴리오 관리 - position_watchdog 함수 위에 추가
# =========================
def portfolio_rebalancing():
    """보유 포지션 리밸런싱"""
    with _POSITION_LOCK:
        positions = list(OPEN_POSITIONS.keys())

    if len(positions) >= 3:  # 3개 이상 포지션 보유시
        # 수익률 기준 정렬
        position_performance = []
        for m in positions:
            profit = calculate_position_performance(m)
            position_performance.append((m, profit))

        # 하위 20% 포지션 정리
        position_performance.sort(key=lambda x: x[1])
        worst_performers = position_performance[:max(1, len(positions) // 5)]

        for m, profit in worst_performers:
            if profit < -1.0:  # -1% 이하 손실
                print(f"[REBALANCING] {m} 하위 성과 포지션 정리 (수익: {profit:.2f}%)")
                close_auto_position(m, f"리밸런싱: 하위 성과 포지션 정리")


# 🔥 패치 7: 긴급 청산 함수 추가
def emergency_close_all_positions(reason="EMERGENCY"):
    """모든 포지션 긴급 청산"""
    print(f"[EMERGENCY] {reason}")

    with _POSITION_LOCK:
        positions = list(OPEN_POSITIONS.keys())

    if not positions:
        return

    tg_send(f"🚨 긴급청산: {reason}\n{len(positions)}개 포지션")

    for market in positions:
        try:
            close_auto_position(market, f"긴급청산: {reason}")
            time.sleep(1.5)  # API 호출 간격
        except Exception as e:
            print(f"[EMERGENCY_ERR] {market}: {e}")


def calculate_portfolio_risk():
    """포트폴리오 리스크 계산"""
    with _POSITION_LOCK:
        positions = list(OPEN_POSITIONS.values())

    if not positions:
        return 0.0

    total_invested = sum(pos.get("total_invested", 0) for pos in positions)
    total_loss = sum((pos.get("entry_price", 0) - pos.get("stop", 0)) *
                     pos.get("volume", 0) for pos in positions)

    return (total_loss / total_invested) if total_invested > 0 else 0


def portfolio_risk_management():
    """리스크 관리 - 15% 초과시 긴급 청산"""
    risk_ratio = calculate_portfolio_risk()

    if risk_ratio > 0.15:
        print(f"[RISK] 포트폴리오 리스크 {risk_ratio*100:.1f}% → 긴급 청산")
        emergency_close_all_positions("리스크 15% 초과")


# =========================
# 1. position_watchdog 함수 추가 (monitor_position_enhanced 함수 바로 뒤에)
# =========================


def position_watchdog():
    """
    장기 보유 포지션을 주기적으로 감시하고 필요시 청산
    """
    print("[WATCHDOG] 포지션 감시 스레드 시작")

    while True:
        try:
            time.sleep(60)  # 1분마다 체크

            with _POSITION_LOCK:
                positions = dict(OPEN_POSITIONS)

            if not positions:
                continue

            current_time = time.time()

            # 🔥 리밸런싱 실행 (기존 로직 전에 추가)
            portfolio_rebalancing()

            for market, pos in positions.items():
                try:
                    entry_time = pos.get("entry_timestamp", current_time)
                    hold_minutes = (current_time - entry_time) / 60

                    # 1) 절대 최대 보유시간 체크 (30분)
                    if hold_minutes >= 30:
                        print(f"[WATCHDOG] {market} 최대 보유시간(30분) 초과 → 강제 청산")
                        close_auto_position(market, "⏰ WATCHDOG: 최대 보유시간 초과")
                        continue

                    # 2) 현재가 조회
                    try:
                        ticker = cached_ticker_get(market, cache_duration=3)
                        if not ticker:
                            continue

                        current_price = ticker[0].get("trade_price", 0)
                    except Exception:
                        continue

                    entry_price = pos.get("entry_price", 0)

                    if entry_price <= 0:
                        continue

                    profit_pct = (current_price / entry_price - 1.0) * 100

                    # 3) 장기 손실 포지션 청산 (10분 이상 -1% 이하)
                    if hold_minutes >= 10 and profit_pct <= -1.0:
                        print(
                            f"[WATCHDOG] {market} 장기 손실 ({hold_minutes:.1f}분, {profit_pct:.2f}%) → 청산"
                        )
                        close_auto_position(market, f"⚠️ WATCHDOG: 장기 손실 청산")
                        continue

                    # 4) 고수익 장기 보유 → 부분 익절
                    if hold_minutes >= 15 and profit_pct >= 5.0:
                        if not pos.get("executed_levels"):
                            print(f"[WATCHDOG] {market} 고수익 장기보유 → 부분익절 트리거")
                            try:
                                execute_partial_take_profits_batch(
                                    market, profit_pct)
                            except Exception as e:
                                print(f"[WATCHDOG] 부분익절 실패: {e}")

                    # 5) 정체 포지션 (15분 이상 ±0.3% 내)
                    if hold_minutes >= 15 and abs(profit_pct) <= 0.3:
                        print(
                            f"[WATCHDOG] {market} 정체 포지션 ({hold_minutes:.1f}분) → 청산"
                        )
                        close_auto_position(market, "💤 WATCHDOG: 장기 정체")
                        continue

                except Exception as e:
                    print(f"[WATCHDOG_ERR] {market}: {e}")
                    continue

        except Exception as e:
            print(f"[WATCHDOG_FATAL] {e}")
            time.sleep(5)


# =========================
# 🔧 6. 시장 상황 감지 및 전략 조정 - main 함수 위에 추가
# =========================
def get_total_market_volume():
    """전체 시장 거래량 확인"""
    try:
        mkts = get_top_krw_by_24h(10)  # 상위 10개 종목
        total_volume = 0
        for m in mkts[:5]:  # 상위 5개만 샘플링
            # 기존: ticker = cached_ticker_get(m)
            # 수정: ticker 데이터에서 거래량 추출
            ticker_data = cached_ticker_get(m)
            if ticker_data and len(ticker_data) > 0:
                total_volume += ticker_data[0].get("acc_trade_price_24h", 0)
        return total_volume
    except:
        return 100000000  # 기본값


def market_regime_detection():
    """시장 상황 감지"""
    btc_change = btc_5m_change()
    total_volume = get_total_market_volume()

    if abs(btc_change) > 0.03:  # BTC 급변동
        return "high_volatility"
    elif total_volume < 50000000:  # 거래량 저조 (5천만원 미만)
        return "low_liquidity"
    else:
        return "normal"


def regime_aware_trading(regime):
    """시장 상황 인지 트레이딩"""
    regimes = {
        "high_volatility": {
            "risk_multiplier": 0.5,
            "position_size": 0.7,
            "max_positions": 2
        },
        "low_liquidity": {
            "risk_multiplier": 0.3,
            "position_size": 0.5,
            "max_positions": 1
        },
        "normal": {
            "risk_multiplier": 1.0,
            "position_size": 1.0,
            "max_positions": 5
        }
    }
    return regimes.get(regime, regimes["normal"])


# =========================
# 🔥 향상된 자동 매수 진입 (다단계 피라미딩)
# =========================
def open_auto_position(m, pre, dyn_stop, eff_sl_pct):
    """
    📊 진입시 거래량 기준치를 기록하는 매수 함수
    🔥 패치 2: 중복 진입 방지 + 안전한 avg_price 처리
    """
    if not AUTO_TRADE:
        return

    if not UPBIT_ACCESS_KEY or not UPBIT_SECRET_KEY:
        print("[AUTO] API 키 미설정 → 자동매수 스킵")
        return

    # 🔥 패치 2-1: 즉시 플래그 설정 (락 내부)
    with _POSITION_LOCK:
        if m in OPEN_POSITIONS:
            print(f"[AUTO] 이미 {m} 포지션 보유중 → 신규 진입 스킵")
            return

        # 임시 플래그 설정 (실제 매수 전 상태)
        OPEN_POSITIONS[m] = {
            "state": "opening",
            "volume": 0,
            "entry_price": pre.get("price", 0),
            "entry_timestamp": time.time(),
            "entry_volume_data": None,
        }

    # 🔥 패치 2-2: 락 밖에서 API 호출
    signal_price = pre.get("price")
    if not signal_price:
        print(f"[AUTO] {m} pre['price'] 없음 → 진입 스킵")
        with _POSITION_LOCK:
            OPEN_POSITIONS.pop(m, None)
        return

    try:
        ok_guard, current_price = final_price_guard(
            m,
            signal_price,
            max_drift=0.012
        )
        if not ok_guard:
            tg_send(
                f"⚠️ <b>진입 취소</b> {m}\n"
                f"• 신호가: {signal_price:,.0f}\n"
                f"• 현재가: {current_price:,.0f}\n"
                f"• 상승률: {((current_price/signal_price-1)*100):.2f}%\n"
                f"• 사유: 가격 급등"
            )
            raise Exception("가격 급등")

        # 🔥 재시도 로직이 포함된 함수 호출
        accounts = get_account_info(max_retries=3)  # ✅ 최대 3회 재시도

        if not accounts:
            error_msg = (
                f"[AUTO] {m} 계좌 조회 실패\n"
                f"가능한 원인:\n"
                f"1. API 키 '자산 조회' 권한 없음\n"
                f"2. 네트워크 타임아웃\n"
                f"3. API 호출 제한 초과"
            )
            print(error_msg)
            tg_send(f"⚠️ {error_msg}")
            raise Exception("계좌 조회 실패")

        krw_bal = 0.0
        for a in accounts:
            if a.get("currency") == "KRW":
                krw_bal = float(a.get("balance", "0"))
                break

        if krw_bal < 6000:
            print(f"[AUTO] KRW 부족 ({krw_bal:,.0f}) → 스킵")
            raise Exception(f"KRW 부족: {krw_bal}")

        entry_price = current_price
        stop_price = dyn_stop

        adaptive_risk = get_adaptive_risk()

        # 초기 소액 진입
        if USE_PYRAMIDING:
            base_qty = calc_position_size(
                entry_price,
                stop_price,
                krw_bal,
                adaptive_risk * INITIAL_RISK_FRACTION,
            )
        else:
            base_qty = calc_position_size(
                entry_price,
                stop_price,
                krw_bal,
                adaptive_risk,
            )

        krw_to_use = base_qty * entry_price
        if krw_to_use < 5000:
            print(f"[AUTO] 주문금액 {krw_to_use:,.0f}원 < 5,000원 → 스킵")
            raise Exception("주문금액 부족")

        # 업비트는 정수 KRW만 가능
        krw_to_use = int(krw_to_use)

        # 🔥 실제 시장가 매수
        res = place_market_buy_safe(m, krw_to_use)
        print("[AUTO_BUY_RES]", json.dumps(res, ensure_ascii=False))
        oid = res.get("uuid") if isinstance(res, dict) else None
        od = get_order_result(oid, timeout_sec=6) if oid else None
        print("[AUTO_BUY_ORDER]", json.dumps(od, ensure_ascii=False))

        if od:
            volume_filled = float(od.get("executed_volume") or "0")
        else:
            volume_filled = 0.0

        if volume_filled <= 0:
            msg = f"[AUTO] {m} 자동매수 체결 0 → 포지션 생성 안 함"
            print(msg)
            tg_send(f"⚠️ {msg}")
            raise Exception("체결 0")

        # 🔥 평균 매수가 계산 (trades 없을 때도 안전)
        trades = od.get("trades") or []
        avg_price = entry_price  # 기본값

        if trades:
            total_krw = 0.0
            total_vol = 0.0
            for tr in trades:
                try:
                    p = float(tr["price"])
                    v = float(tr["volume"])
                except Exception:
                    continue
                total_krw += p * v
                total_vol += v
            if total_vol > 0:
                avg_price = total_krw / total_vol

        # 거래량 기준 데이터 수집
        ticks = get_recent_ticks(m, 30)
        entry_volume_data = {
            "krw_per_sec": 0,
            "buy_ratio": 0,
            "tick_rate": 0,
            "timestamp": time.time()
        }

        if ticks:
            tape_10s = micro_tape_stats_from_ticks(ticks, 10)
            entry_volume_data.update({
                "krw_per_sec": tape_10s.get("krw_per_sec", 0),
                "buy_ratio":  tape_10s.get("buy_ratio", 0),
                "tick_rate":  tape_10s.get("rate", 0),
            })
            print(
                f"[ENTRY_VOLUME] {m} 진입거래량: {entry_volume_data['krw_per_sec']:,.0f}/s, "
                f"매수비율: {entry_volume_data['buy_ratio']:.2f}"
            )

        slip_pct = (avg_price / signal_price - 1.0) if signal_price else 0.0

        # ✅ 포지션 상태 업데이트
        with _POSITION_LOCK:
            OPEN_POSITIONS[m] = {
                "entry_price": avg_price,
                "volume": volume_filled,
                "stop": stop_price,
                "sl_pct": eff_sl_pct,
                "state": "open",
                "pyramid_level": 0,
                "last_add_ts": 0.0,
                "total_invested": krw_to_use,
                "partial_profits_taken": False,
                "entry_volume_data": entry_volume_data,
                "volume_decay_count": 0,
                "entry_timestamp": time.time(),
                "best_price": avg_price,
                "last_peak_time": time.time(),
                "executed_levels": [],
            }

        # 🔥 여기에서야 avg_price가 확정되었으므로 진입 로그 기록
        try:
            TRADE_LOGGER.log(
                market=m,
                action="ENTRY",
                price=avg_price,
                profit_pct=0.0,
                note=f"auto_entry sl={eff_sl_pct*100:.2f}%",
            )
        except Exception as log_err:
            print(f"[LOG_ERR][ENTRY] {m}: {log_err}")

        tg_send(
            f"🤖 <b>초기진입</b> {m}\n"
            f"• 체결가: {avg_price:,.0f}\n"
            f"• 슬리피지: {slip_pct*100:+.2f}%\n"
            f"• 주문금액: {krw_to_use:,.0f}\n"
            f"• 수량: {volume_filled:.6f}\n"
            f"• 손절가: {int(stop_price):,}원\n"
            f"• 추매대기: {PYRAMID_LEVELS}단계\n"
            f"• 초기거래량: {entry_volume_data['krw_per_sec']:,.0f}/s\n"
            f"{link_for(m)}"
        )

    except Exception as e:
        # 🔥 실패 시 플래그 제거
        print(f"[AUTO_ERR] {m}: {e}")
        with _POSITION_LOCK:
            OPEN_POSITIONS.pop(m, None)
        tg_send(f"⚠️ 매수 실패 {m}\n{e}")



# =========================
# 🔥 추매 조건 판단 함수 (가격 추세 기반)
# =========================
def should_add_pyramid(m, profit_pct, pyramid_level, ticks, entry_price,
                       current_price):
    """
    🔥 패치 4: 추매 조건 강화
    """
    if pyramid_level >= PYRAMID_LEVELS:
        return False, "MAX_LEVEL"

    if not ticks or len(ticks) < 10:
        return False, "NO_TICKS"

    # ✅ 패치 6: 최소 수익률 완화 (추매 빠르게)
    MIN_PROFIT_FOR_LEVEL = [0.4, 0.8, 1.4]
    required_profit = MIN_PROFIT_FOR_LEVEL[min(pyramid_level, len(MIN_PROFIT_FOR_LEVEL) - 1)]

    if profit_pct < required_profit:
        return False, f"LOW_PROFIT {profit_pct:.2f}% < {required_profit:.2f}%"

    # 가격 추세 분석
    price_trend, momentum = get_price_trend(m, ticks, entry_price,
                                            current_price)

    # 보너스 추매 (고수익 러너 6% 이상)
    if profit_pct >= 6.0:
        t15 = micro_tape_stats_from_ticks(ticks, 15)
        if price_trend in ("strong_uptrend", "uptrend"):
            if t15["krw_per_sec"] >= PYRAMID_ADD_FLOW_MIN_KRWPSEC * 0.5 and t15[
                    "buy_ratio"] >= 0.45:
                return True, f"BONUS_PYRAMID {profit_pct:.1f}% {price_trend}"

    # 🔥 추가: 거래량 하락 감지
    t15 = micro_tape_stats_from_ticks(ticks[:15], 15)
    t30 = micro_tape_stats_from_ticks(ticks[:30], 30)

    if t15["krw_per_sec"] < t30["krw_per_sec"] * 0.8:
        return False, "VOLUME_DECLINING"

    # 🔥 추가: 추세 체크 강화
    if price_trend == "downtrend":
        return False, "DOWNTREND"

    # 추세 기반 완화
    if price_trend == "strong_uptrend":
        min_buy = PYRAMID_ADD_FLOW_MIN_BUY - 0.04
        min_krw = PYRAMID_ADD_FLOW_MIN_KRWPSEC * 0.6
    elif price_trend == "uptrend":
        min_buy = PYRAMID_ADD_FLOW_MIN_BUY - 0.02
        min_krw = PYRAMID_ADD_FLOW_MIN_KRWPSEC * 0.8
    else:
        min_buy = PYRAMID_ADD_FLOW_MIN_BUY
        min_krw = PYRAMID_ADD_FLOW_MIN_KRWPSEC

    if t15["buy_ratio"] < min_buy:
        return False, f"LOW_BUY_RATIO {t15['buy_ratio']:.2f} < {min_buy:.2f}"

    if t15["krw_per_sec"] < min_krw:
        return False, f"LOW_FLOW {t15['krw_per_sec']:.0f} < {min_krw:.0f}"

    if not last_two_ticks_fresh(ticks):
        return False, "STALE_TICKS"

    return True, f"OK {profit_pct:.2f}% {price_trend}"


def add_pyramid_position(m, current_price, pyramid_level):
    # 1️⃣ 락 안에서 상태만 체크
    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if not pos or pyramid_level >= PYRAMID_LEVELS:
            return False, 0, 0

        old_volume = pos["volume"]
        old_invested = pos["total_invested"]
        old_avg = pos["entry_price"]

    # 2️⃣ 락 밖에서 네트워크 작업
    try:
        accounts = get_account_info()
        if not accounts:
            return False, 0, 0

        # KRW 잔액 확인
        krw_bal = 0.0
        for a in accounts:
            if a.get("currency") == "KRW":
                krw_bal = float(a.get("balance", "0"))
                break

        if krw_bal < 6000:
            return False, 0, 0

        # 추매 금액 계산
        base_risk = get_adaptive_risk()
        risk_multiplier = PYRAMID_RISK_MULTIPLIERS[pyramid_level] if pyramid_level < len(PYRAMID_RISK_MULTIPLIERS) else 1.0
        risk_amount = int(krw_bal * base_risk * risk_multiplier)

        if risk_amount < 5500:
            return False, 0, 0

        # 매수 실행
        res = place_market_buy_safe(m, risk_amount)
        if not res:
            return False, 0, 0

        order_uuid = res.get("uuid")
        od = get_order_result(order_uuid, timeout_sec=6.0) if order_uuid else None

        if not od:
            return False, 0, 0

        executed_volume = float(od.get("executed_volume") or "0")
        if executed_volume <= 0:
            return False, 0, 0

        # 평균가 계산
        trades = od.get("trades") or []
        if trades:
            total_krw = sum(float(tr["price"]) * float(tr["volume"]) for tr in trades)
            total_vol = sum(float(tr["volume"]) for tr in trades)
            avg_price = total_krw / total_vol if total_vol > 0 else current_price
        else:
            avg_price = current_price

        # 3️⃣ 다시 락 잡고 업데이트
        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
            if not pos:  # 중간에 청산됐을 수도
                return False, 0, 0

            new_volume = pos["volume"] + executed_volume
            new_invested = pos["total_invested"] + risk_amount
            new_avg = new_invested / new_volume if new_volume > 0 else pos["entry_price"]

            pos["volume"] = new_volume
            pos["total_invested"] = new_invested
            pos["entry_price"] = new_avg
            pos["pyramid_level"] = pyramid_level + 1
            pos["last_add_ts"] = time.time()

        tg_send(f"🔺 <b>추매 {pyramid_level + 1}단계</b> {m}\n"
                f"• 체결가: {avg_price:,.0f}\n"
                f"• 추가수량: {executed_volume:.6f}\n"
                f"• 총수량: {new_volume:.6f}\n"
                f"• 평균단가: {old_avg:,.0f} → {new_avg:,.0f}\n"
                f"• 총투자금: {new_invested:,.0f}원\n"
                f"{link_for(m)}")

        return True, new_avg, pyramid_level + 1

    except Exception as e:
        print(f"[PYRAMID_ERR] {m}: {e}")
        traceback.print_exc()
        return False, 0, 0

# =========================
# 🔥 향상된 부분 익절 (다단계 지원)
# =========================
def take_partial_profit(m, current_profit_pct, sell_ratio, reason=""):
    """
    부분 익절
    sell_ratio: 0.1 -> 10% 익절
    """
    try:
        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
            if not pos:
                return False, "no-pos"

            vol = pos.get("volume", 0)
            if vol <= 0:
                return False, "zero-vol"

        sell_vol = vol * sell_ratio
        if sell_vol <= 0:
            return False, "sell<=0"

        # 실제 매도
        res = place_market_sell_safe(m, sell_vol)
        if not res or "uuid" not in res:
            return False, "sell-failed"

        od = get_order_result(res["uuid"], timeout_sec=6)
        if not od:
            return False, "order-none"

        executed = float(od.get("executed_volume") or 0)
        if executed <= 0:
            return False, "executed=0"

        # 평균 매도가 계산
        trades = od.get("trades") or []
        total_krw = 0.0
        total_vol = 0.0

        for tr in trades:
            try:
                p = float(tr["price"])
                v = float(tr["volume"])
            except Exception:
                continue
            total_krw += p * v
            total_vol += v

        avg_sell_price = (total_krw / total_vol) if total_vol > 0 else 0

        # === 포지션 업데이트 ===
        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
            if pos:
                prev_vol = pos["volume"]
                prev_inv = pos["total_invested"]

                new_vol = max(prev_vol - executed, 0)
                pos["volume"] = new_vol

                if prev_vol > 0:
                    pos["total_invested"] = prev_inv * (new_vol / prev_vol)

        tg_send(
            f"🥕 부분익절 [{m}]\n"
            f"• 비율: {sell_ratio*100:.1f}%\n"
            f"• 체결수량: {executed:.6f}\n"
            f"• 평균매도가: {avg_sell_price:,.0f}원\n"
            f"• 현재수익: {current_profit_pct:.2f}%\n"
            f"{link_for(m)}"
        )
        return True, "ok"

    except Exception as e:
        print(f"[TP_ERR] {m} {e}")
        return False, str(e)

# =========================
# 🔥 향상된 부분 익절 유틸리티
# =========================

def get_pending_partial_tp_levels(m, current_profit_pct):
    """현재 수익률에서 실행 가능한 부분익절 레벨들 반환"""
    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if not pos:
            return []

        executed_levels = pos.get("executed_levels", [])

    pending = []
    for level in PARTIAL_TAKE_PROFIT_LEVELS:
        level_key = int(level["profit_pct"] * 100)
        # 현재 수익률이 목표를 초과하고 아직 실행 안 된 레벨
        if level_key not in executed_levels and current_profit_pct >= level[
                "profit_pct"]:
            pending.append(level)

    # 낮은 수익률 레벨부터 정렬
    return sorted(pending, key=lambda x: x["profit_pct"])

# =========================
# 🔧 3. 스마트 부분익절 - 기존 execute_partial_take_profits_batch 함수 위에 추가
# =========================
def calculate_volatility(m, ticks):
    """변동성 계산"""
    if not ticks or len(ticks) < 10:
        return 0.01

    prices = [t["trade_price"] for t in ticks[:20]]
    returns = [prices[i] / prices[i + 1] - 1 for i in range(len(prices) - 1)]
    volatility = statistics.stdev(returns) if len(returns) > 1 else 0.01
    return abs(volatility)

def execute_partial_take_profits_batch(m, current_profit_pct):
    pending_levels = get_pending_partial_tp_levels(m, current_profit_pct)
    if not pending_levels:
        return 0

    total_ratio = sum([lv["sell_ratio"] for lv in pending_levels])
    total_ratio = min(max(total_ratio, 0.0), 1.0)

    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if not pos:
            return 0

        current_vol = pos["volume"]
        entry_price = pos["entry_price"]
        total_invested = pos["total_invested"]

    sell_vol = current_vol * total_ratio
    if sell_vol <= 0:
        return 0

    # 실제 매도
    res = place_market_sell_safe(m, sell_vol)
    if not res or "uuid" not in res:
        return 0

    od = get_order_result(res["uuid"], timeout_sec=6)
    if not od:
        return 0

    executed = float(od.get("executed_volume") or 0)
    if executed <= 0:
        return 0

    # === 포지션 업데이트 ===
    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if pos:
            prev_vol = pos["volume"]
            prev_inv = pos["total_invested"]

            new_vol = max(prev_vol - executed, 0)
            pos["volume"] = new_vol

            if prev_vol > 0:
                pos["total_invested"] = prev_inv * (new_vol / prev_vol)

            if "executed_levels" not in pos:
                pos["executed_levels"] = []

            for lv in pending_levels:
                key = int(lv["profit_pct"] * 100)
                if key not in pos["executed_levels"]:
                    pos["executed_levels"].append(key)

    tg_send(
        f"🔻 배치 부분익절 [{m}]\n"
        f"• 레벨 수: {len(pending_levels)}개\n"
        f"• 총 매도 비율: {total_ratio*100:.1f}%\n"
        f"• 체결 수량: {executed:.6f}\n"
        f"• 현재 수익률: {current_profit_pct:.2f}%\n"
        f"{link_for(m)}"
    )
    return len(pending_levels)

# =========================
# 🔥 자동 청산 (부분익절 반영)
# =========================
def close_auto_position(m, cause="수동청산"):
    """
    실제 업비트 시장가 전량 매도
    """
    try:
        with _POSITION_LOCK:
            pos = OPEN_POSITIONS.get(m)
        if not pos:
            return False

        vol = pos.get("volume", 0)
        entry_price = pos.get("entry_price", 0)
        total_invested = pos.get("total_invested", 0)

        if vol <= 0:
            with _POSITION_LOCK:
                OPEN_POSITIONS.pop(m, None)
            return False

        res = place_market_sell_safe(m, vol)
        if not res or "uuid" not in res:
            return False

        od = get_order_result(res["uuid"], timeout_sec=6)

        executed = float(od.get("executed_volume") or 0)
        if executed <= 0:
            return False

        # 평균 매도가 계산
        trades = od.get("trades") or []
        total_krw = 0
        vol_sum = 0
        for tr in trades:
            try:
                p = float(tr["price"])
                v = float(tr["volume"])
            except:
                continue
            total_krw += p * v
            vol_sum += v

        avg_exit = (total_krw / vol_sum) if vol_sum > 0 else entry_price
        pnl_pct = ((avg_exit - entry_price) / entry_price) * 100 if entry_price else 0

        # 🔥 청산 로그 기록 (로그 실패해도 전체 함수는 성공 처리)
        try:
            TRADE_LOGGER.log(
                market=m,
                action="EXIT",
                price=avg_exit,
                profit_pct=pnl_pct,
                note=cause
            )
        except Exception as log_err:
            print(f"[LOG_ERR] {m}: {log_err}")

        tg_send(
            f"🔴 <b>전량 청산 완료</b> [{m}]\n"
            f"• 사유: {cause}\n"
            f"• 평단: {entry_price:,.0f}원\n"
            f"• 청산가: {avg_exit:,.0f}원\n"
            f"• 수익률: {pnl_pct:+.2f}%\n"
            f"{link_for(m)}"
        )

        with _POSITION_LOCK:
            OPEN_POSITIONS.pop(m, None)

        return True

    except Exception as e:
        print(f"[CLOSE_ERR] {m}: {e}")
        return False

def get_price_trend(m, ticks, entry_price, current_price):
    """
    간단한 가격 추세/모멘텀 판정
    - strong_uptrend / uptrend / downtrend / flat 중 하나 리턴
    """
    try:
        if not ticks or len(ticks) < 5:
            # 틱이 너무 적으면 그냥 현재 가격 기준으로만 판정
            chg = (current_price / max(entry_price, 1) - 1.0)
            if chg >= 0.035:
                return "strong_uptrend", chg
            elif chg >= 0.015:
                return "uptrend", chg
            elif chg <= -0.015:
                return "downtrend", chg
            else:
                return "flat", chg

        # 최근 20틱 정도만 사용
        win = sorted(ticks[:20], key=lambda x: x.get("timestamp", 0))
        prices = [x.get("trade_price", entry_price) for x in win]
        if len(prices) < 3:
            chg = (current_price / max(entry_price, 1) - 1.0)
            if chg >= 0.035:
                return "strong_uptrend", chg
            elif chg >= 0.015:
                return "uptrend", chg
            elif chg <= -0.015:
                return "downtrend", chg
            else:
                return "flat", chg

        # 단순 기울기/모멘텀 계산
        p0, p_mid, p_last = prices[0], prices[len(prices)//2], prices[-1]
        total_chg = (p_last / max(p0, 1) - 1.0)
        recent_chg = (p_last / max(p_mid, 1) - 1.0)

        # 강한 상승 추세: 전체 & 최근 상승 모두 꽤 큰 편
        if total_chg >= 0.03 and recent_chg >= 0.015:
            return "strong_uptrend", recent_chg
        # 보통 상승 추세
        if total_chg >= 0.015 and recent_chg >= 0.008:
            return "uptrend", recent_chg
        # 하락 추세
        if total_chg <= -0.015 and recent_chg <= -0.008:
            return "downtrend", recent_chg

        return "flat", recent_chg
    except Exception:
        chg = (current_price / max(entry_price, 1) - 1.0)
        if chg >= 0.035:
            return "strong_uptrend", chg
        elif chg >= 0.015:
            return "uptrend", chg
        elif chg <= -0.015:
            return "downtrend", chg
        else:
            return "flat", chg

# =========================
# 💰 전량 익절 / 초대익 설정 (환경변수로 조정 가능)
# =========================

def detect_volume_decay(m,
                        entry_volume_data,
                        current_ticks,
                        current_price=None,
                        entry_price=None):
    """
    📊 거래량 둔화 정도를 감지
    """
    if not entry_volume_data or not current_ticks:
        return "unknown", 0.0

    # 현재 거래량 지표
    current_tape_10s = micro_tape_stats_from_ticks(current_ticks, 10)

    # 진입시 거래량 지표 (첫 30초 기준)
    entry_krw_sec = entry_volume_data.get("krw_per_sec", 0)
    entry_buy_ratio = entry_volume_data.get("buy_ratio", 0)
    entry_tick_rate = entry_volume_data.get("rate", 0)

    # 현재 vs 진입시 비교
    current_krw_sec = current_tape_10s.get("krw_per_sec", 0)
    current_buy_ratio = current_tape_10s.get("buy_ratio", 0)
    current_tick_rate = current_tape_10s.get("rate", 0)

    # 감소율 계산 (0~1 사이, 1이면 완전 감소)
    volume_decay = 1 - (current_krw_sec / max(entry_krw_sec, 1))
    flow_decay = max(0, entry_buy_ratio - current_buy_ratio)
    tick_decay = 1 - (current_tick_rate / max(entry_tick_rate, 1))

    # 종합 둔화 점수
    decay_score = (volume_decay * 0.5) + (flow_decay * 0.3) + (tick_decay *
                                                               0.2)

    # 🔥 가격 추세 고려 (핵심 개선) - 이 부분 추가
    if current_price and entry_price:
        price_trend, momentum = get_price_trend(m, current_ticks, entry_price,
                                                current_price)

        # 강한 상승 중이면 둔화 점수 대폭 완화
        if price_trend == "strong_uptrend":
            decay_score *= 0.4  # 60% 할인
            print(f"[DECAY_RELAX] {m} 강한 상승 추세, 둔화 점수 완화: {decay_score:.2f}")
        elif price_trend == "uptrend":
            decay_score *= 0.6  # 40% 할인
        elif price_trend == "downtrend":
            decay_score *= 1.2  # 20% 가중

    # 둔화 정도 판단
    if decay_score >= VOLUME_DECAY_THRESHOLD:
        return "severe", decay_score
    elif decay_score >= FLOW_DECAY_THRESHOLD:
        return "moderate", decay_score
    elif decay_score >= TICK_RATE_DECAY_THRESHOLD:
        return "mild", decay_score
    else:
        return "normal", decay_score


# =========================
# 🔧 4. 개선된 부분익절 (더 작게, 더 자주)
# =========================

def execute_gradual_profit_taking(m, current_profit_pct):
    """
    PARTIAL_TAKE_PROFIT_LEVELS = [
        {"profit_pct": 2.0, "sell_ratio": 0.15},
        {"profit_pct": 3.5, "sell_ratio": 0.20},
        {"profit_pct": 5.0, "sell_ratio": 0.25},
    ]
    이런 형태로 단계별 익절하는 함수
    """
    with _POSITION_LOCK:
        pos = OPEN_POSITIONS.get(m)
        if not pos:
            return 0

        executed = pos.get("executed_levels", [])
        if executed is None:
            pos["executed_levels"] = []
            executed = []

    count = 0
    for level in PARTIAL_TAKE_PROFIT_LEVELS:
        pct = level["profit_pct"]
        ratio = level["sell_ratio"]

        level_key = int(pct * 100)
        if level_key in executed:
            continue

        if current_profit_pct >= pct:
            ok, msg = take_partial_profit(m, current_profit_pct, ratio,
                                          f"점진적 부분익절 {pct}%")
            if ok:
                with _POSITION_LOCK:
                    pos = OPEN_POSITIONS.get(m)
                    if pos:
                        pos["executed_levels"].append(level_key)
                count += 1

    return count

# =========================
# 🔧 5. 모니터링 함수 개선
# =========================

def monitor_position_improved(m, entry_price, pre, tight_mode=False):
    """
    개선된 모니터링 (준비용 / 현재는 사용하지 않음)
    - 추후 monitor_position_enhanced 대체용으로 설계 예정
    """
    # ⚠ 현재 main()에서 호출하지 않으며, 구현이 완전하지 않아서
    #   안전하게 아무 동작도 하지 않도록 비워둔 상태입니다.
    return

def link_for(market):
    """마켓 링크 생성"""
    return f"https://upbit.com/exchange?code=CRIX.UPBIT.{market}"


# =========================
# 간단한 알림
# =========================
SILENT_MIDDLE_ALERTS = False

# 재모니터링 알림 쿨다운 (마켓별)
REMONITOR_LAST_ALERT = {}
REMONITOR_COOLDOWN_SEC = 300  # 5분 쿨다운

def tg_send_mid(t):
    if not SILENT_MIDDLE_ALERTS:
        return tg_send(t)
    else:
        print("[SILENT]", t)
        return True


def send_remonitor_alert(market, message):
    """
    심플한 재모니터링 알림
    """
    now = time.time()
    last = REMONITOR_LAST_ALERT.get(market, 0)
    elapsed = now - last

    if elapsed < REMONITOR_COOLDOWN_SEC:
        print(
            f"[REMONITOR_SKIP] {market} {int(elapsed)}s since last alert → TG 스킵"
        )
        return

    REMONITOR_LAST_ALERT[market] = now
    print(f"[REMONITOR] {market}: {message}")
    tg_send_mid(message)


# =========================
# 나머지 코드는 동일하게 유지
# =========================

# 필터 파라미터 (Conservative-Balanced)
MIN_VOLUME_KRW = 500_000
MIN_RELATIVE_KRW_X = 1.20
TAPE_WINDOW_SEC = 15
MIN_TICKS_COUNT = 3
MIN_TURNOVER = 0.022
TICKS_BUY_RATIO = 0.58
MAX_SPREAD_BASE = 0.90
MAX_SPREAD_FAST = 1.00
MIN_DEPTH_KRW = 8_000_000
MIN_SUSTAINED_SECONDS = 120
MIN_REAL_TRADES = 10
MAX_FADE_RATIO = 0.70
STOP_LOSS_PCT = 0.008
RECHECK_SEC = 5
MONITOR_MAX = 180
IGN_BREAK_LOOKBACK = 12
IGN_MIN_BODY = 0.006
IGN_MIN_BUY = 0.60
USE_5M_CONTEXT = True
BOT_PINGPONG_MAX_BAND = 0.0015
BOT_PINGPONG_MIN_ALT = 0.90
BOT_WASH_REPEAT_VOL_N = 5
BOT_TWAP_MAX_CV = 0.48
BOT_TWAP_MAX_PSTD = 0.0018
BOT_ACCUM_MIN_BUY = 0.54
BOT_ACCUM_MAX_BUY = 0.68
BOT_ACCUM_MIN_TURN = 0.030
USE_TREND_GUARD = False
USE_EARLY_ENTRY = True
EARLY_MIN_VWAP_GAP = 0.0005
EARLY_MIN_BUY = 0.50
EARLY_MIN_TURN = 0.012
EARLY_MIN_TICKS = 2
EARLY_FLOW_MIN_KRWPSEC = 26_000
EARLY_MAX_VWAP_GAP = 0.018
EARLY_MAX_EMA5_GAP = 0.022
USE_TICK_BREAK = True
TICK_BREAK_GAP = 0.0020
ABS_SURGE_KRW = 3_500_000
RELAXED_X = 1.08
REARM_MIN_SEC = 45
REARM_PRICE_GAP = 0.009
REARM_PULLBACK_MAX = 0.004
REARM_REBREAK_MIN = 0.0028
POSTCHECK_ENABLED = False
POSTCHECK_WINDOW_SEC = 3
POSTCHECK_MIN_BUY = 0.46
POSTCHECK_MIN_RATE = 0.16
POSTCHECK_MAX_PSTD = 0.0028
POSTCHECK_MAX_CV = 0.72
POSTCHECK_MAX_DD = 0.018
ATR_PERIOD = 14
ATR_EMA_PERIOD = 20
ATR_MULT = 0.85
DYN_SL_MIN = STOP_LOSS_PCT
DYN_SL_MAX = 0.022
ULTRA_RELAX_ON_MEGA = True
MEGA_BREAK_MIN_GAP = 0.022
MEGA_MIN_1M_CHG = 0.025
MEGA_VOL_Z = 2.8
MEGA_ABS_KRW = 4_000_000

# ===== 거래량 둔화 판정 임계치 =====
VOLUME_DECAY_THRESHOLD = 0.65   # 거래대금이 진입때 대비 많이 줄면(>=0.65) '심각'
FLOW_DECAY_THRESHOLD   = 0.45   # 매수비율 흐름이 꽤 꺾이면 '보통~중간'
TICK_RATE_DECAY_THRESHOLD = 0.35  # 틱 빈도가 많이 죽으면 '약함~보통'

# 필요하면 숫자만 조절해서 너 성향에 맞게 튜닝하면 됨


# =========================
# 🔧 기본 유틸리티 함수
# =========================
def aligned_sleep(sec):
    target = time.time() + sec
    while True:
        now = time.time()
        if now >= target:
            break
        time.sleep(min(0.1, target - now))


# =========================
# 세션/요청(네트워크 안정화)
# =========================
from urllib3.util.retry import Retry
from requests.adapters import HTTPAdapter


def _new_session():
    s = requests.Session()
    retry = Retry(total=3,
                  backoff_factor=0.3,
                  status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=frozenset(["GET", "POST"]))
    adapter = HTTPAdapter(pool_connections=256,
                          pool_maxsize=256,
                          max_retries=retry)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers.update({
        "Connection": "keep-alive",
        "User-Agent": "UpbitSniper/3.2.7-hh+...+netRetry"
    })
    return s


SESSION = _new_session()
KST = timezone(timedelta(hours=9))


def now_kst():
    return datetime.now(KST)


def now_kst_str():
    return now_kst().strftime("%Y-%m-%d %H:%M:%S KST")


def get_scan_interval():
    h = now_kst().hour
    if h == 9:
        return 3
    elif 10 <= h <= 14:
        return 5
    else:
        return SCAN_INTERVAL


# 토큰버킷
# ✅ 새로운 코드 (이 부분으로 교체)
from collections import defaultdict
import random

# 스레드별 토큰버킷
_thread_buckets = defaultdict(lambda: {
    "tokens": 12.0,
    "last": time.time(),
    "rate": 12.0,
    "cap": 12.0
})
_bucket_lock = threading.Lock()

REQ_STATS = {"ok": 0, "http429": 0, "http5xx": 0, "errors": 0, "conn_err": 0}
_CONSEC_CONN_ERR = 0


def _throttle():
    """스레드 안전한 분산 토큰버킷"""
    thread_id = threading.get_ident()

    while True:
        with _bucket_lock:
            bucket = _thread_buckets[thread_id]
            now = time.time()
            delta = now - bucket["last"]
            bucket["last"] = now

            # 토큰 충전
            new_tokens = delta * bucket["rate"]
            bucket["tokens"] = min(bucket["cap"],
                                   bucket["tokens"] + new_tokens)

            # 토큰 사용 가능한지 확인
            if bucket["tokens"] >= 1.0:
                bucket["tokens"] -= 1.0
                return

        # 대기 필요시
        need = 1.0 - bucket["tokens"]
        wait_time = need / bucket["rate"]
        time.sleep(
            min(1.2, max(0.05, wait_time)) * (1.0 + 0.2 * random.random()))


def _refresh_session():
    global SESSION, _CONSEC_CONN_ERR
    try:
        SESSION.close()
    except Exception:
        pass
    SESSION = _new_session()
    _CONSEC_CONN_ERR = 0
    print("[NET] session refreshed")


# ✅ 완전히 새로운 upbit_get 함수 (기존 upbit_get_with_backoff 대체)
def upbit_get(url, params=None, timeout=7, max_retries=4):
    """
    백오프가 적용된 Upbit Public API 호출 (스레드 안전)
    🔥 패치 6: 네트워크 에러 처리 강화
    """
    global _CONSEC_CONN_ERR
    thread_id = threading.get_ident()

    for attempt in range(max_retries):
        try:
            _throttle()
            r = SESSION.get(url, params=params, timeout=timeout)

            # 429 Too Many Requests 처리
            if r.status_code == 429:
                REQ_STATS["http429"] += 1
                backoff_time = min(60, 5 * (2**attempt))  # 🔥 최대 60초 백오프
                print(f"[429_BACKOFF] {attempt+1}회 시도, {backoff_time}초 대기")
                time.sleep(backoff_time)

                # 스레드별 버킷 조정
                with _bucket_lock:
                    if thread_id in _thread_buckets:
                        bucket = _thread_buckets[thread_id]
                        bucket["tokens"] = min(bucket["tokens"], 2.0)
                        bucket["rate"] = max(bucket["rate"] * 0.8,
                                             1.0)  # 🔥 rate 감소
                continue

            # 5xx 서버 에러 처리
            if 500 <= r.status_code < 600:
                REQ_STATS["http5xx"] += 1
                print(f"❌ [5XX_ERR] {url} - {r.status_code} (시도 {attempt+1}/{max_retries})")
                time.sleep(2 * (attempt + 1))
                continue

            r.raise_for_status()
            REQ_STATS["ok"] += 1
            _CONSEC_CONN_ERR = 0
            return r.json()

        except requests.exceptions.Timeout:
            REQ_STATS["timeout"] = REQ_STATS.get("timeout", 0) + 1
            print(f"⏱️ [TIMEOUT] {url} - {timeout}초 초과 (시도 {attempt+1}/{max_retries})")
            if attempt == max_retries - 1:
                return None
            time.sleep(0.5 * (attempt + 1))

        except requests.exceptions.ConnectionError:
            REQ_STATS["conn_err"] += 1
            _CONSEC_CONN_ERR += 1

            # 🔥 연속 에러 3회 → 5회로 변경
            if _CONSEC_CONN_ERR >= 5:
                _refresh_session()

            if attempt == max_retries - 1:
                return None
            time.sleep(3 * (attempt + 1))

        except requests.exceptions.RequestException as e:
            REQ_STATS["errors"] += 1
            if attempt == max_retries - 1:
                return None
            time.sleep(3 * (attempt + 1))
        except Exception as e:
            print(f"[UPBIT_GET_ERR] {url}: {e}")
            if attempt == max_retries - 1:
                return None
            time.sleep(1 * (attempt + 1))

    print(f"❌ [API_FINAL_FAIL] {url} - 모든 재시도 실패 (시도 {max_retries}회)")
    return None


# =========================
# 지표 유틸 (나머지 함수들)
# =========================
def vwap_from_candles_1m(c1, n=20):
    seg = c1[-n:] if len(c1) >= n else c1[:]
    pv = sum(x["trade_price"] * x["candle_acc_trade_volume"] for x in seg)
    vol = sum(x["candle_acc_trade_volume"] for x in seg)
    return pv / max(vol, 1e-12)


def zscore_krw_1m(c1, win=30):
    seg = c1[-win:] if len(c1) >= win else c1[:]
    arr = [x["candle_acc_trade_price"] for x in seg]
    if len(arr) < 3: return 0.0
    m = sum(arr) / len(arr)
    sd = (sum((a - m)**2 for a in arr) / max(len(arr) - 1, 1))**0.5
    return (arr[-1] - m) / max(sd, 1e-9)


def uptick_streak_from_ticks(ticks, need=2):
    t = sorted(ticks[:need + 4], key=lambda x: x.get("timestamp", 0))
    return sum(1 for a, b in zip(t, t[1:])
               if b.get("trade_price", 0) > a.get("trade_price", 0)) >= need


def last_two_ticks_fresh(ticks, max_age=2.0):
    if len(ticks) < 2: return False
    h = now_kst().hour
    if 0 <= h < 6:
        max_age = max_age + 0.8
    now = int(time.time() * 1000)
    return all(
        (now - x.get("timestamp", 0)) / 1000.0 <= max_age for x in ticks[:2])


def body_ratio(c):
    try:
        return max((c["trade_price"] - c["opening_price"]) /
                   max(c["opening_price"], 1), 0)
    except:
        return 0


# ---- 5분 컨텍스트: LRU 캐시 ----
class LRUCache:

    def __init__(self, maxsize=100):
        self.cache = OrderedDict()
        self.maxsize = maxsize
        self.lock = threading.Lock()

    def get(self, key):
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
                return self.cache[key]
            return None

    def set(self, key, value):
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key)
            self.cache[key] = value
            if len(self.cache) > self.maxsize:
                self.cache.popitem(last=False)

    def clear(self):
        with self.lock:
            self.cache.clear()

    def purge_older_than(self, max_age_sec=3.0):
        cutoff = int(time.time() * 1000) - int(max_age_sec * 1000)
        with self.lock:
            drop = [
                k for k, v in self.cache.items()
                if isinstance(v, dict) and v.get("ts", 0) < cutoff
            ]
            for k in drop:
                self.cache.pop(k, None)


_TICKS_CACHE = LRUCache(maxsize=100)
_TICKS_TTL = 4.5
_C5_CACHE = LRUCache(maxsize=300)


def five_min_context_ok(m):
    if not USE_5M_CONTEXT:
        return True
    hit = _C5_CACHE.get(m)
    if hit and (time.time() - hit.get("ts", 0) <= 3.0):
        c5 = hit["c"]
    else:
        c5 = get_minutes_candles(5, m, 6)
        _C5_CACHE.set(m, {"ts": time.time(), "c": c5})
    if len(c5) < 4:
        return True
    try:
        close = [c["trade_price"] for c in c5]
        slope3 = close[-1] - close[-3]
        recent_break = c5[-1]["high_price"] > max(x["high_price"]
                                                  for x in c5[-4:-1])
        return (slope3 > 0) or recent_break
    except:
        return True


def get_dynamic_thresholds():
    h = now_kst().hour
    if 0 <= h < 6:
        return {
            "zscore": 0.90,
            "vwap_gap": 0.0008,
            "uptick": 2,
            "min_change": 0.0004,
            "bidask_min": 1.06
        }
    elif 6 <= h < 12:
        return {
            "zscore": 0.95,
            "vwap_gap": 0.0009,
            "uptick": 2,
            "min_change": 0.0006,
            "bidask_min": 1.07
        }
    elif 12 <= h < 18:
        return {
            "zscore": 0.95,
            "vwap_gap": 0.0009,
            "uptick": 2,
            "min_change": 0.0008,
            "bidask_min": 1.075
        }
    else:
        return {
            "zscore": 0.92,
            "vwap_gap": 0.0009,
            "uptick": 2,
            "min_change": 0.0007,
            "bidask_min": 1.07
        }


def relax_knob():
    try:
        b5 = btc_5m_change()
    except:
        b5 = 0.0
    h = now_kst().hour
    f = 0.0
    if b5 >= 0.006: f += 1.0
    elif b5 >= 0.003: f += 0.5
    if 0 <= h < 6: f += 0.5
    return min(1.5, f)


# =========================
# 데이터 수집/캐시
# =========================
MKTS_CACHE_TTL = 90
_MKTS_CACHE = {"ts": 0.0, "mkts": []}

# 티커 관련 임시 캐시 (심플 dict로 초기화)
_TICKER_CACHE = {}


def get_top_krw_by_24h(n=TOP_N):
    now = time.time()
    if _MKTS_CACHE["mkts"] and (now - _MKTS_CACHE["ts"] <= MKTS_CACHE_TTL):
        mkts = _MKTS_CACHE["mkts"]
        print(f"[MKTS_CACHE_HIT] {len(mkts)}개 마켓 (캐시 age: {now - _MKTS_CACHE['ts']:.1f}초)")
    else:
        # 🔥 전체 마켓 조회
        raw_response = upbit_get("https://api.upbit.com/v1/market/all")
        if not raw_response:
            print("❌ [KRW_FAIL] /v1/market/all API 호출 실패!")
            return _MKTS_CACHE.get("mkts", [])[:n]  # 캐시가 있으면 그거라도 반환

        allm = [
            d["market"]
            for d in raw_response
            if d.get("market", "").startswith("KRW-")
        ]
        print(f"✅ [KRW_MARKETS] 총 {len(allm)}개 KRW 마켓 발견")

        if len(allm) == 0:
            print("⚠️ [KRW_WARN] KRW 마켓이 0개입니다!")
            return []

        acc = []
        failed_batches = 0
        for i in range(0, len(allm), 50):
            batch = allm[i:i + 50]
            info = upbit_get("https://api.upbit.com/v1/ticker",
                             {"markets": ",".join(batch)})
            if not info:
                failed_batches += 1
                print(f"⚠️ [TICKER_FAIL] 배치 {i//50 + 1} 실패 (마켓: {batch[:3]}...)")
                continue
            for t in info:
                v = t.get("acc_trade_price_24h", 0)
                if v > 0: acc.append((t["market"], v))

        if failed_batches > 0:
            print(f"⚠️ [TICKER_WARN] 총 {failed_batches}개 배치 실패")

        acc.sort(key=lambda x: x[1], reverse=True)
        mkts = [m for m, _ in acc]

        if len(mkts) == 0:
            print("❌ [KRW_FAIL] 거래량 있는 마켓이 0개!")
        else:
            print(f"✅ [KRW_SUCCESS] {len(mkts)}개 마켓 정렬 완료 (Top: {mkts[0] if mkts else 'N/A'})")

        _MKTS_CACHE["mkts"] = mkts
        _MKTS_CACHE["ts"] = now
    return mkts[:n]


def get_minutes_candles(u, m, c):
    js = upbit_get(f"https://api.upbit.com/v1/candles/minutes/{u}", {
        "market": m,
        "count": c
    },
                   timeout=6)
    return list(reversed(js)) if js else []


def get_recent_ticks(m, c=100, allow_network=True):
    now_ms = int(time.time() * 1000)
    hit = _TICKS_CACHE.get(m)
    if hit and (now_ms - hit["ts"] <= _TICKS_TTL * 1000):
        return hit["ticks"]
    if not allow_network:
        return hit["ticks"] if hit else []
    js = upbit_get("https://api.upbit.com/v1/trades/ticks", {
        "market": m,
        "count": c
    },
                   timeout=6)
    if not js or not isinstance(js, list):
        return hit["ticks"] if hit else []
    js_sorted = sorted(js, key=lambda t: t.get("timestamp", 0), reverse=True)
    _TICKS_CACHE.set(m, {"ts": now_ms, "ticks": js_sorted})
    return js_sorted


def micro_tape_stats_from_ticks(ticks, sec):
    if not ticks:
        return {
            "krw": 0,
            "n": 0,
            "buy_ratio": 0,
            "age": 999,
            "rate": 0,
            "krw_per_sec": 0
        }
    try:
        newest_ts = ticks[0]["timestamp"]
        cutoff = newest_ts - sec * 1000
    except:
        return {
            "krw": 0,
            "n": 0,
            "buy_ratio": 0,
            "age": 999,
            "rate": 0,
            "krw_per_sec": 0
        }

    n = 0
    krw = 0.0
    buys = 0
    oldest_ts = newest_ts
    for x in ticks:
        ts = x.get("timestamp", 0)
        if ts < cutoff:
            break
        p = x.get("trade_price", 0.0)
        v = x.get("trade_volume", 0.0)
        krw += p * v
        n += 1
        if x.get("ask_bid") == "BID": buys += 1
        if ts < oldest_ts: oldest_ts = ts

    if n == 0:
        return {
            "krw": 0,
            "n": 0,
            "buy_ratio": 0,
            "age": 999,
            "rate": 0,
            "krw_per_sec": 0
        }

    now_ms = int(time.time() * 1000)
    age = (now_ms - newest_ts) / 1000.0 if newest_ts else 999
    duration = max((newest_ts - (oldest_ts or newest_ts)) / 1000.0, 1.0)
    rate = n / duration
    krw_per_sec = krw / duration
    return {
        "krw": krw,
        "n": n,
        "buy_ratio": buys / n,
        "age": age,
        "rate": rate,
        "krw_per_sec": krw_per_sec
    }


# ===== Bot Heuristics =====
def _pct(a, b):
    try:
        return abs(a / b - 1.0)
    except:
        return 0.0


def inter_arrival_stats(ticks, sec=30):
    if not ticks: return {"cv": 9.9, "count": 0}
    try:
        newest_ts = ticks[0]["timestamp"]
    except:
        return {"cv": 9.9, "count": 0}
    cutoff = newest_ts - sec * 1000
    ts = [x["timestamp"] for x in ticks if x["timestamp"] >= cutoff]
    ts = sorted(ts)
    if len(ts) < 4: return {"cv": 9.9, "count": len(ts)}
    gaps = [(b - a) / 1000.0 for a, b in zip(ts, ts[1:])]
    mu = sum(gaps) / len(gaps)
    if mu <= 0: return {"cv": 9.9, "count": len(ts)}
    var = sum((g - mu)**2 for g in gaps) / len(gaps)
    cv = (var**0.5) / mu
    return {"cv": cv, "count": len(ts)}


def price_band_std(ticks, sec=30):
    if not ticks: return 9.9
    try:
        newest_ts = ticks[0]["timestamp"]
    except:
        return 9.9
    cutoff = newest_ts - sec * 1000
    ps = [x["trade_price"] for x in ticks if x["timestamp"] >= cutoff]
    if len(ps) < 3: return 9.9
    m = sum(ps) / len(ps)
    var = sum((p - m)**2 for p in ps) / len(ps)
    std = (var**0.5) / max(m, 1)
    return std


def bot_pingpong_score(ticks, sec=20, band=BOT_PINGPONG_MAX_BAND):
    if not ticks: return 0.0
    try:
        newest_ts = ticks[0]["timestamp"]
    except:
        return 0.0
    cutoff = newest_ts - sec * 1000
    win = [x for x in reversed(ticks) if x["timestamp"] >= cutoff]
    if len(win) < 6: return 0.0
    prices = [x["trade_price"] for x in win]
    pr_min, pr_max = min(prices), max(prices)
    if _pct(pr_max, pr_min) > band:
        return 0.0
    alt = sum(1 for a, b in zip(win, win[1:])
              if a["ask_bid"] != b["ask_bid"]) / max(len(win) - 1, 1)
    return alt


def wash_trade_pattern(ticks, sec=30, repeats=BOT_WASH_REPEAT_VOL_N):
    if not ticks: return False
    try:
        newest_ts = ticks[0]["timestamp"]
    except:
        return False
    cutoff = newest_ts - sec * 1000
    vols = {}
    for x in ticks:
        if x["timestamp"] < cutoff: break
        v = round(x["trade_volume"], 6)
        vols[v] = vols.get(v, 0) + 1
    if not vols: return False
    top = max(vols.values())
    return top >= repeats


def bot_accum_trigger_ok(m, ticks, ob, c1):
    if not ticks or not ob or not c1: return (False, "BOTACC_INIT_FAIL")
    t30 = micro_tape_stats_from_ticks(ticks, 30)
    if not (BOT_ACCUM_MIN_BUY <= t30["buy_ratio"] <= BOT_ACCUM_MAX_BUY):
        return (False, "BOTACC_BUY_RANGE")
    ia = inter_arrival_stats(ticks, 30)
    if ia["cv"] > BOT_TWAP_MAX_CV or ia["count"] < 6:
        return (False, "BOTACC_CV_LOWCOUNT")
    if price_band_std(ticks, 30) > BOT_TWAP_MAX_PSTD:
        return (False, "BOTACC_PSTD")
    if not uptick_streak_from_ticks(ticks, need=2):
        return (False, "BOTACC_NO_UPTICK")
    try:
        raw = ob["raw"]["orderbook_units"][:3]
        bid = sum(u["bid_price"] * u["bid_size"] for u in raw)
        ask = sum(u["ask_price"] * u["ask_size"] for u in raw)
        if bid / max(ask, 1) < 1.10:
            return (False, "BOTACC_BIDASK_WEAK")
    except:
        pass
    cur = c1[-1]
    if cur["trade_price"] <= cur["opening_price"]:
        return (False, "BOTACC_NOT_GREEN")
    return (True, "BOTACC_OK")


def _win_stats(ticks, start_s, end_s):
    if not ticks:
        return {"n": 0, "buy_ratio": 0.0, "rate": 0.0, "krw_per_sec": 0.0}
    try:
        newest_ts = ticks[0]["timestamp"]
    except:
        return {"n": 0, "buy_ratio": 0.0, "rate": 0.0, "krw_per_sec": 0.0}
    lo = newest_ts - end_s * 1000
    hi = newest_ts - start_s * 1000
    win = [x for x in ticks if lo <= x.get("timestamp", 0) <= hi]
    if len(win) < 2:
        return {
            "n": len(win),
            "buy_ratio": 0.0,
            "rate": 0.0,
            "krw_per_sec": 0.0
        }
    win = sorted(win, key=lambda t: t["timestamp"])
    dur = max((win[-1]["timestamp"] - win[0]["timestamp"]) / 1000.0, 1.0)
    buys = sum(1 for x in win if x.get("ask_bid") == "BID")
    krw = sum(x["trade_price"] * x["trade_volume"] for x in win)
    return {
        "n": len(win),
        "buy_ratio": buys / max(len(win), 1),
        "rate": len(win) / dur,
        "krw_per_sec": krw / dur
    }


def buy_decay_flag(ticks):
    early = _win_stats(ticks, start_s=10, end_s=20)
    now = _win_stats(ticks, start_s=0, end_s=5)
    if early["n"] < 4 or now["n"] < 2:
        return False, {"early": early, "now": now}
    drop_buy = early["buy_ratio"] - now["buy_ratio"]
    cond = (drop_buy >= 0.12 and now["rate"] <= early["rate"] * 0.80
            and now["krw_per_sec"] <= early["krw_per_sec"] * 0.70)
    return cond, {"early": early, "now": now, "drop_buy": drop_buy}


# =========================
# 시장 필터
# =========================
def btc_5m_change():
    c = get_minutes_candles(5, "KRW-BTC", 3)
    if len(c) < 2: return 0.0
    return c[-1]["trade_price"] / max(c[-2]["trade_price"], 1) - 1


def btc_guard():
    chg = btc_5m_change()
    if chg <= -0.025:
        return "SKIP"
    elif chg <= -0.015:
        return "TIGHT"
    return "OK"


# =========================
# 보조: 캔들/ATR/EMA
# =========================
def wick_body_ratio(c):
    try:
        rng = c["high_price"] - c["low_price"]
        body = abs(c["trade_price"] - c["opening_price"])
        if rng <= 0: return 1.0
        return body / rng
    except:
        return 1.0


def ema_series(vals, period):
    if not vals: return []
    k = 2 / (period + 1)
    out = []
    ema = vals[0]
    for v in vals:
        ema = v * k + ema * (1 - k)
        out.append(ema)
    return out


def ema_last(vals, period):
    if len(vals) == 0: return None
    return ema_series(vals, period)[-1]


def atr14_from_candles(candles, period=14):
    if len(candles) < period + 1:
        return None
    trs = []
    for i in range(1, len(candles)):
        h = candles[i]["high_price"]
        l = candles[i]["low_price"]
        pc = candles[i - 1]["trade_price"]
        tr = max(h - l, abs(h - pc), abs(l - pc))
        trs.append(tr)
    return sum(trs[-period:]) / period if len(trs) >= period else None


# =========================
# ★ 그라인드(계단식 상승) 예외
# =========================
def grind_break_ok(c1, ticks):
    if len(c1) < 10 or not ticks:
        return False
    closes = [x["trade_price"] for x in c1]
    e5 = ema_series(closes, 5)
    last8 = list(zip(c1[-8:], e5[-8:]))
    above = sum(1 for c, e in last8 if c["trade_price"] >= e)
    ema_slope = (e5[-1] - e5[-4]) if len(e5) >= 4 else 0
    t15 = micro_tape_stats_from_ticks(ticks, 15)
    ia = inter_arrival_stats(ticks, 30)
    return (above >= 7 and ema_slope > 0 and t15.get("buy_ratio", 0) >= 0.56
            and ia.get("cv", 9.9) <= 0.95)


# =========================
# 📊 통계 및 모니터링 함수
# =========================
def req_summary():
    """요청 통계 출력"""
    if REQ_STATS["ok"] > 0 or REQ_STATS.get("errors", 0) > 0:
        print(
            f"[REQ_STATS] OK: {REQ_STATS.get('ok', 0)}, Errors: {REQ_STATS.get('errors', 0)}"
        )


# =========================
# 컷 로깅
# =========================
DEBUG_CUT = os.getenv("DEBUG_CUT", "0") == "1"
CUT_COUNTER = {
    k: 0
    for k in [
        "SURGE_LOW", "VOL_LOW", "SPREAD_HIGH", "PRICE_LOW", "ZSC_LOW",
        "VWAP_GAP_LOW", "UPTICK_FAIL", "FAKE_PUMP", "TICKS_LOW", "TURN_LOW",
        "BUY_WEAK", "BUY_WEAK_MANYT", "FRESH_FAIL", "BIDASK_WEAK",
        "IGNITION_OK", "BOT_PINGPONG", "BOT_WASH", "BOTACC_OK", "WICK_SPIKE",
        "ATR_OVERSHOOT", "EMA15M_DOWN", "BUY_DECAY", "EARLY_OK",
        "EARLY_LIGHT_FAIL", "PEAK_CHASE", "POSTCHECK_DROP", "MEGA_PASS"
    ]
}


def cut(reason, detail):
    CUT_COUNTER[reason] = CUT_COUNTER.get(reason, 0) + 1
    if DEBUG_CUT:
        now_str = now_kst().strftime("%H:%M:%S")
        print(f"[FILTER][{now_str}] {reason:<16} | {detail}")


def cut_summary():
    parts = [
        f"{k}:{v}" for k, v in sorted(
            CUT_COUNTER.items(), key=lambda x: x[1], reverse=True) if v > 0
    ]
    if parts:
        print(f"[CUT_SUMMARY] {' , '.join(parts)}")


# =========================
# 메가 브레이크아웃 판정
# =========================
def is_mega_breakout(c1):
    if not ULTRA_RELAX_ON_MEGA or len(c1) < 6:
        return False
    cur = c1[-1]
    prev_high = max(x["high_price"] for x in c1[-6:-1])
    gap = cur["high_price"] / max(prev_high, 1) - 1
    chg_1m = cur["trade_price"] / max(c1[-2]["trade_price"], 1) - 1 if len(
        c1) >= 2 else 0
    z = zscore_krw_1m(c1, 30)
    abs_krw = cur.get("candle_acc_trade_price", 0)
    return (gap >= MEGA_BREAK_MIN_GAP) and (chg_1m >= MEGA_MIN_1M_CHG) and (
        (z >= MEGA_VOL_Z) or (abs_krw >= MEGA_ABS_KRW))


# =========================
# 허수 방어 / 점화 / 조기 브레이크
# =========================
def _turn_needed(ob_depth_krw):
    if ob_depth_krw >= 30_000_000:
        return 0.022
    elif ob_depth_krw >= 15_000_000:
        return 0.026
    elif ob_depth_krw >= 8_000_000:
        return 0.025
    else:
        return 0.023


def is_fake_pump(m,
                 current_volume,
                 current_price,
                 ob_snapshot,
                 tape30,
                 ticks=None,
                 c1=None):
    h = now_kst().hour
    min_depth = 6_000_000 if (0 <= h < 6) else MIN_DEPTH_KRW
    if not ob_snapshot or ob_snapshot.get("depth_krw", 0) < min_depth:
        return True
    if tape30.get("n", 0) < MIN_REAL_TRADES:
        return True
    if ticks:
        if wash_trade_pattern(ticks, 30, BOT_WASH_REPEAT_VOL_N):
            cut("BOT_WASH", f"{m} wash-like repeat vol")
            return True
        pp = bot_pingpong_score(ticks, 20, BOT_PINGPONG_MAX_BAND)
        if pp >= BOT_PINGPONG_MIN_ALT:
            ia = inter_arrival_stats(ticks, 30)
            pstd = price_band_std(ticks, 30)
            buy = micro_tape_stats_from_ticks(ticks, 30).get("buy_ratio", 0)
            if (pstd <= 0.0009) and (ia["cv"] <= 0.35) and (buy < 0.45
                                                            or buy > 0.75):
                cut(
                    "BOT_PINGPONG",
                    f"{m} alt {pp:.2f} | buy {buy:.2f} | cv {ia['cv']:.2f} | pstd {pstd:.4f}"
                )
                return True
    if c1 is None:
        c1 = get_minutes_candles(1, m, 5)
    if len(c1) >= 3:
        v = [c["candle_acc_trade_price"] for c in c1[-3:]]
        if len(v) >= 2 and v[-1] < v[-2] * 0.3:
            return True
    return False


def ignition_trigger_ok(m, c1, ticks, ob):
    if not c1 or not ticks or not ob:
        return False, "IGN_INIT_FAIL"
    cur = c1[-1]
    try:
        prev_high = max(x["high_price"]
                        for x in c1[-(IGN_BREAK_LOOKBACK + 1):-1])
    except:
        prev_high = 0
    if cur["high_price"] <= prev_high:
        return False, "IGN_NO_BREAK"
    if body_ratio(cur) < IGN_MIN_BODY:
        return False, "IGN_BODY_SMALL"
    t15 = micro_tape_stats_from_ticks(ticks, 15)
    turn = t15["krw"] / max(ob.get("depth_krw", 1), 1)
    if t15["buy_ratio"] < IGN_MIN_BUY:
        return False, "IGN_BUY_WEAK"
    if turn < _turn_needed(ob.get("depth_krw", 0)):
        return False, "IGN_TURN_LOW"
    if ob.get("spread", 999) > MAX_SPREAD_FAST:
        return False, "IGN_SPREAD"
    if not five_min_context_ok(m):
        return False, "IGN_5M_WEAK"
    return True, "IGNITION_OK"


def tick_breakout_ok(m, c1, ticks, ob, lookback=12):
    if not (USE_TICK_BREAK and c1 and ticks and ob): return False
    try:
        prev_high = max(x["high_price"] for x in c1[-(lookback + 1):-1])
    except:
        return False
    last_prices = [x["trade_price"] for x in ticks[:20]]
    if not last_prices: return False
    cur_max = max(last_prices)
    gap = cur_max / max(prev_high, 1) - 1
    t15 = micro_tape_stats_from_ticks(ticks, 15)
    depth_ok = ob.get("depth_krw", 0) >= 12_000_000
    return (gap >= TICK_BREAK_GAP) and (t15["buy_ratio"]
                                        >= 0.60) and uptick_streak_from_ticks(
                                            ticks, need=2) and depth_ok


def meets_volume_surge(current_volume, past_volumes):
    avg_past = statistics.mean(
        past_volumes) if past_volumes else current_volume / 8
    rel_x = current_volume / max(avg_past, 1)
    return (rel_x >= MIN_RELATIVE_KRW_X) or (current_volume >= ABS_SURGE_KRW
                                             and rel_x >= RELAXED_X)


# =========================
# 감지 / 검증
# =========================
def detect_leader_stock(m, obc, c1, tight_mode=False):
    if len(c1) < 3:
        return None

    ob = obc.get(m)
    if not ob:
        return None
    if not isinstance(ob.get("raw"), dict):
        return None
    if not ob.get("raw", {}).get("orderbook_units"):
        return None
    if ob.get("depth_krw", 0) <= 0:
        return None

    mega = is_mega_breakout(c1)

    # 스프레드 기본 체크
    if ob["spread"] > (MAX_SPREAD_FAST if mega else MAX_SPREAD_BASE):
        cut("SPREAD_HIGH", f"{m} spread {ob['spread']:.2f}%")
        return None

    th = get_dynamic_thresholds()
    cur, prev = c1[-1], c1[-2]
    current_volume = cur.get("candle_acc_trade_price", 0)
    if current_volume < MIN_VOLUME_KRW and not mega:
        cut("VOL_LOW", f"{m} vol {int(current_volume)}")
        return None

    past_volumes = [
        c["candle_acc_trade_price"] for c in c1[-7:-2]
        if c["candle_acc_trade_price"] > 0
    ]

    # ===== 1) 틱 먼저 가져오기 (이 아래에서 계속 사용) =====
    ticks = get_recent_ticks(m, 100)
    if not ticks:
        cut("TICKS_LOW", f"{m} no ticks")
        return None

    # 그라인드 예외 먼저 계산
    grind_ok = grind_break_ok(c1, ticks)

    # ===== 2) 거래량/볼륨 서지 체크 =====
    if not meets_volume_surge(current_volume, past_volumes) and not mega:
        t15_tmp = micro_tape_stats_from_ticks(ticks, 15)
        t45_tmp = micro_tape_stats_from_ticks(ticks, 45)
        # ✅ 패치 1-1: 거래량 조건 강화
        if not (t15_tmp["krw_per_sec"] >= max(80_000,
                                              1.25 * t45_tmp["krw_per_sec"])):
            cut("SURGE_LOW", f"{m} vol_surge_fail")
            return None

    # ===== 3) 최근 3개 봉 모두 양봉인지 확인 =====
    last3_candles = c1[-3:]
    all_green = all(c["trade_price"] > c["opening_price"]
                    for c in last3_candles)
    if not all_green and not mega:
        cut("NOT_ALL_GREEN", f"{m} 최근 3개 봉 중 음봉 포함")
        return None

    # ===== 4) 직전 고점 돌파 여부 확인 (grind_ok 포함) =====
    if len(c1) >= 10:
        prev_high = max(x["high_price"] for x in c1[-10:-1])
        current_high = c1[-1]["high_price"]
        breakout_gap = (current_high / prev_high - 1.0) * 100
        # 0.3% 이상 돌파 or mega/grind_ok 여야 통과
        if breakout_gap < 0.3 and not (mega or grind_ok):
            cut("NO_BREAKOUT",
                f"{m} 고점 돌파 미달 ({breakout_gap:.2f}%)")
            return None

    # ===== 5) 1분 가격 변화율 =====
    price_change = (cur["trade_price"] / max(prev["trade_price"], 1) - 1)
    if price_change < th["min_change"] and not mega:
        cut("PRICE_LOW", f"{m} {price_change*100:.2f}%")
        return None

    # 여기까지 왔으면 ticks, grind_ok 이미 있음
    tape_stats = {
        10: micro_tape_stats_from_ticks(ticks, 10),
        15: micro_tape_stats_from_ticks(ticks, 15),
        30: micro_tape_stats_from_ticks(ticks, 30),
        45: micro_tape_stats_from_ticks(ticks, 45),
    }

    closes_1m = [x["trade_price"] for x in c1]
    ema5 = ema_last(closes_1m, 5) if closes_1m else None
    dist_ema5 = (cur["trade_price"] / ema5 - 1.0) if ema5 else 0.0
    t10 = tape_stats[10]
    t30 = tape_stats[30]
    last_upticks_ok = uptick_streak_from_ticks(ticks, need=2)

    ign_ok, ign_reason = ignition_trigger_ok(m, c1, ticks, ob)
    tick_break = tick_breakout_ok(m, c1, ticks, ob)
    if ign_ok:
        cut("IGNITION_OK", f"{m} {ign_reason}")
    ign_ok = ign_ok or tick_break

    # ===== 피크 추격 방지 패턴들 (기존 로직 유지) =====
    if not (mega or grind_ok or ign_ok) and price_change >= 0.028:
        cut("PEAK_CHASE", f"{m} 1m chg {price_change*100:.2f}% (too high)")
        return None

    if not (mega or grind_ok or ign_ok):
        if price_change >= 0.022 and t10["buy_ratio"] < 0.58 and not last_upticks_ok:
            cut("PEAK_CHASE", f"{m} 1m {price_change*100:.2f}% + weak buy")
            return None

    if not grind_ok:
        if (ema5 and (dist_ema5 >= 0.022) and (t10["n"] >= 6)
                and (t10["buy_ratio"] <= t30["buy_ratio"] - 0.08)
                and (not last_upticks_ok)):
            cut("PEAK_CHASE", f"{m} ema5_gap {dist_ema5:.3f}")
            return None
        if ema5 and (dist_ema5 >= 0.028) and (t10["n"] < 8):
            cut("PEAK_CHASE",
                f"{m} ema5_gap_hi {dist_ema5:.3f} t10_n {t10['n']}")
            return None

    last3 = c1[-3:]
    greens = sum(1 for c in last3 if c["trade_price"] > c["opening_price"])
    two_green_and_break = ((greens >= 2) and
                           (c1[-1]["high_price"] > max(c["high_price"]
                                                       for c in c1[-4:-1])))

    skip_spike_cuts = (ign_ok or two_green_and_break or grind_ok)

    if not skip_spike_cuts and not mega:
        wick_ratio = wick_body_ratio(cur)
        vol_z = zscore_krw_1m(c1, 30)
        if (wick_ratio <= 0.45) and (vol_z >= 3.2):
            cut("WICK_SPIKE", f"{m} wick_ratio {wick_ratio:.2f} z{vol_z:.2f}")
            return None

    if not skip_spike_cuts and not mega:
        atr14 = atr14_from_candles(c1, 14)
        ema20 = ema_last([x["trade_price"] for x in c1], 20) if c1 else None
        if atr14 and ema20:
            overshoot = (c1[-1]["trade_price"] - ema20) / max(atr14, 1e-9)
            h = now_kst().hour
            thr = 1.45 if 6 <= h < 18 else 1.55
            if overshoot > thr:
                cut("ATR_OVERSHOOT", f"{m} overshoot {overshoot:.2f}")
                return None

    if USE_TREND_GUARD and not skip_spike_cuts and not mega:
        c15 = get_minutes_candles(15, m, 30)
        if len(c15) >= 5:
            closes_15 = [x["trade_price"] for x in c15]
            ema_series_15 = ema_series(closes_15, 20)
            slope_15 = (ema_series_15[-1] -
                        ema_series_15[-2] if len(ema_series_15) >= 2 else
                        (closes_15[-1] - closes_15[-2]))
            if slope_15 < 0:
                cut("EMA15M_DOWN", f"{m} ema15m slope {slope_15:.2f}")
                return None

    decay, dbg = buy_decay_flag(ticks)
    if decay and not (ign_ok or mega or grind_ok):
        cut(
            "BUY_DECAY",
            f"{m} buy drop {dbg.get('drop_buy',0):.2f} "
            f"early r{dbg['early']['rate']:.2f}/k{dbg['early']['krw_per_sec']:.0f} "
            f"now r{dbg['now']['rate']:.2f}/k{dbg['now']['krw_per_sec']:.0f}",
        )
        return None

    botacc_ok, botacc_reason = bot_accum_trigger_ok(m, ticks, ob, c1)
    if botacc_ok:
        cut("BOTACC_OK", f"{m} {botacc_reason}")

    # ===== EARLY ENTRY / MEGA / 기타 조건들 (기존 로직 유지) =====
    early_ok = False
    t15 = tape_stats[15]
    t45 = tape_stats[45]
    twin = t15 if (t15["krw_per_sec"] >= t45["krw_per_sec"]) else t45

    r = relax_knob()
    flow_floor = int(EARLY_FLOW_MIN_KRWPSEC * (0.80 if r >= 1.0 else 1.0))

    if USE_EARLY_ENTRY and not (two_green_and_break or ign_ok or botacc_ok):
        rel_th = dict(get_dynamic_thresholds())
        vwap = vwap_from_candles_1m(c1, 20)
        vgap = (cur["trade_price"] / max(vwap, 1) - 1) if vwap else 0.0
        turn = twin["krw"] / max(ob["depth_krw"], 1)
        price_change_1m = price_change

        conds = [
            vgap >= max(rel_th["vwap_gap"] - 0.0002, EARLY_MIN_VWAP_GAP),
            vgap <= EARLY_MAX_VWAP_GAP,
            price_change_1m <= 0.020,
            (ema5 is None) or (dist_ema5 <= EARLY_MAX_EMA5_GAP),
            twin["buy_ratio"] >= max(EARLY_MIN_BUY, 0.52),
            twin["krw_per_sec"] >= flow_floor,
            turn >= max(EARLY_MIN_TURN, 0.016),
            twin["n"] >= EARLY_MIN_TICKS,
            last_two_ticks_fresh(ticks),
        ]

        if all(conds):
            early_ok = True
            cut(
                "EARLY_OK",
                f"{m} early vgap {vgap:.4f} buy {twin['buy_ratio']:.2f} "
                f"turn {turn:.3f} n {twin['n']}",
            )

    if mega:
        t15_tmp = micro_tape_stats_from_ticks(ticks, 15)
        if t15_tmp.get("buy_ratio", 0) < 0.60:
            cut("WICK_SPIKE", f"{m} mega but buy too low")
            return None

    if mega and not ign_ok:
        early_ok = True
        cut("MEGA_PASS", f"{m} mega breakout pass")

    if not (two_green_and_break or ign_ok or botacc_ok or early_ok):
        cut("PRICE_LOW", f"{m} pattern_fail ({ign_reason}/{botacc_reason})")
        return None

    rel_th = dict(get_dynamic_thresholds())
    if early_ok and not mega:
        z_ok = (zscore_krw_1m(c1, 30) >= (rel_th["zscore"] - 0.5))
        flow_ok = (twin["krw_per_sec"] >= flow_floor)
        t10_2 = micro_tape_stats_from_ticks(ticks, 10)
        soft_ok = (t10_2["buy_ratio"] >= 0.60
                   and uptick_streak_from_ticks(ticks, need=2))
        if not (z_ok or flow_ok or soft_ok):
            cut("EARLY_LIGHT_FAIL", f"{m} early but z/flow weak")
            return None

    if (not (ign_ok or botacc_ok or early_ok)) and zscore_krw_1m(
            c1, 30) < rel_th["zscore"]:
        cut("ZSC_LOW", f"{m} zscore low")
        return None

    vwap = vwap_from_candles_1m(c1, 20)
    if (not (ign_ok or botacc_ok or early_ok) and
        (vwap <= 0 or (cur["trade_price"] / vwap - 1) < rel_th["vwap_gap"])):
        cut("VWAP_GAP_LOW", f"{m} vwap gap low")
        return None

    if (not (ign_ok or botacc_ok or early_ok)
            and (not uptick_streak_from_ticks(ticks, need=rel_th["uptick"]))):
        cut("UPTICK_FAIL", f"{m} uptick fail")
        return None

    tape30 = micro_tape_stats_from_ticks(ticks, 30)
    if is_fake_pump(
            m, current_volume, cur["trade_price"], ob, tape30, ticks=ticks,
            c1=c1) and not mega:
        cut("FAKE_PUMP", f"{m} fake pump")
        return None

    pre = {
        "price": cur["trade_price"],
        "change": price_change,
        "current_volume": current_volume,
        "volume_surge": (current_volume / max(
            statistics.mean(past_volumes) if past_volumes else current_volume / 8,
            1,
        )),
        "ob": ob,
        "tape": twin,
        "ticks": ticks,
        "ign_ok": ign_ok,
        "botacc_ok": botacc_ok,
        "two_green_break": two_green_and_break,
        "early_ok": early_ok,
        "ema5_gap": dist_ema5,
    }
    if mega:
        pre["mega_ok"] = True
    return pre

def final_check_leader(m, pre, tight_mode=False):
    r = relax_knob()
    t = pre["tape"]
    ob = pre["ob"]
    ticks = pre["ticks"]
    MIN_TURNOVER_LOCAL = max(0.022, _turn_needed(ob.get("depth_krw", 0)))
    if tight_mode:
        MIN_TURNOVER_LOCAL += 0.003
    if 0 <= now_kst().hour < 6:
        MIN_TURNOVER_LOCAL = max(0.018, MIN_TURNOVER_LOCAL - 0.004)
    MIN_TURNOVER_LOCAL = max(0.020, MIN_TURNOVER_LOCAL - 0.002 * r)

    TICKS_BUY_RATIO_LOCAL = max(
        0.56, TICKS_BUY_RATIO + (0.02 if tight_mode else 0.0))
    TICKS_BUY_RATIO_LOCAL = max(0.54, TICKS_BUY_RATIO_LOCAL - 0.015 * r)

    if t["n"] < MIN_TICKS_COUNT:
        cut("TICKS_LOW", f"{m} {t['n']}")
        return None
    turn = t["krw"] / max(ob["depth_krw"], 1)
    if turn < MIN_TURNOVER_LOCAL:
        cut("TURN_LOW", f"{m} turn {turn:.3f}")
        return None
    if t["buy_ratio"] < TICKS_BUY_RATIO_LOCAL:
        cut("BUY_WEAK", f"{m} buy {t['buy_ratio']:.2f}")
        return None
    if t["n"] >= 10 and t["buy_ratio"] < 0.63:
        cut("BUY_WEAK_MANYT", f"{m} weak many")
        return None
    if not last_two_ticks_fresh(ticks):
        cut("FRESH_FAIL", f"{m} stale")
        return None

    th = get_dynamic_thresholds()
    raw_ob = ob["raw"]["orderbook_units"][:3]
    bid_sum = sum(u["bid_size"] * u["bid_price"] for u in raw_ob)
    ask_sum = sum(u["ask_size"] * u["ask_price"] for u in raw_ob)
    if bid_sum / max(ask_sum, 1) < th["bidask_min"]:
        cut("BIDASK_WEAK", f"{m} bidask weak")
        return None

    max_spread = MAX_SPREAD_FAST if t.get("rate",
                                          0) >= 0.7 else MAX_SPREAD_BASE
    if ob["spread"] > max_spread:
        cut("SPREAD_HIGH", f"{m} spread {ob['spread']:.2f}%")
        return None

    price_change = pre.get("change", 0.0)

    return {
        "price": pre["price"],
        "chg": round(price_change * 100, 2),
        "current_volume": int(pre["current_volume"]),
        "volume_surge": round(pre.get("volume_surge", 0.0), 2),
        "buy": round(t["buy_ratio"] * 100, 1),
        "n": t["n"],
        "spread": round(ob["spread"], 2),
        "turn": round((t['krw'] / max(ob['depth_krw'], 1)) * 100, 2)
    }


# =========================
# 포스트체크 6초
# =========================
def postcheck_6s(m, pre):
    if not POSTCHECK_ENABLED:
        return True, "SKIP"
    if pre.get("ign_ok") or pre.get("two_green_break") or pre.get(
            "mega_ok", False):
        return True, "BYPASS_STRONG_BREAK"

    r = relax_knob()
    pc_min_buy = max(0.46, POSTCHECK_MIN_BUY - 0.05 * r)
    pc_min_rate = max(0.14, POSTCHECK_MIN_RATE - 0.09 * r)
    pc_max_pstd = POSTCHECK_MAX_PSTD + 0.0005 * r
    pc_max_cv = POSTCHECK_MAX_CV + 0.18 * r
    pc_max_dd = POSTCHECK_MAX_DD + 0.005 * r

    window = POSTCHECK_WINDOW_SEC
    start = time.time()
    acc = deque(maxlen=400)
    seen = set()

    last_fetch = 0.0
    net_calls = 0
    fetch_interval = 2.0 if (0 <= now_kst().hour < 6) else 1.6
    ok_streak = 0

    base_price = pre["price"]
    peak = base_price
    trough_after_peak = base_price

    MAX_SURGE = 0.015

    while True:
        now = time.time()
        if now - start > window:
            break

        if (now - last_fetch >= fetch_interval) and (net_calls < 2):
            ticks = get_recent_ticks(m, 100, allow_network=True)
            last_fetch = now
            net_calls += 1
        else:
            ticks = get_recent_ticks(m, 100, allow_network=False)

        if not ticks:
            time.sleep(0.45)
            continue

        for x in ticks[:12]:
            key = (x.get("timestamp"), x.get("trade_price"),
                   x.get("trade_volume"))
            if key in seen:
                continue
            seen.add(key)
            acc.appendleft(x)

        curp = ticks[0].get("trade_price", base_price)

        if base_price > 0:
            surge = (curp / base_price - 1.0)
            if surge >= MAX_SURGE:
                return False, f"SURGE_IN_POST({surge*100:.2f}%)"

        if curp > peak:
            peak = curp
            trough_after_peak = curp
        else:
            trough_after_peak = min(trough_after_peak, curp)

        dd = (curp / peak - 1.0)

        t10 = micro_tape_stats_from_ticks(list(acc), 10)
        ia = inter_arrival_stats(list(acc), 20)
        pstd = price_band_std(list(acc), 20)

        pass_now = (t10["buy_ratio"] >= pc_min_buy
                    and t10["rate"] >= pc_min_rate and pstd <= pc_max_pstd
                    and ia["cv"] <= pc_max_cv and dd >= -pc_max_dd)

        if pass_now:
            ok_streak += 1
            if ok_streak >= 2:
                return True, "OK_EARLY"
        else:
            ok_streak = 0

        time.sleep(0.6 if t10["rate"] >= 0.6 else 1.0)

    if not acc:
        return False, "POST_NO_TICKS"

    prices = [x.get("trade_price", base_price) for x in list(acc)]
    if prices:
        peak2 = max(prices + [base_price])
        curp2 = prices[0]
        dd2 = (curp2 / peak2 - 1.0)
    else:
        dd2 = 0.0

    t10 = micro_tape_stats_from_ticks(list(acc), 10)
    ia = inter_arrival_stats(list(acc), 20)
    pstd = price_band_std(list(acc), 20)

    if t10["buy_ratio"] < pc_min_buy:
        return False, f"BUY_LOW({t10['buy_ratio']:.2f})"
    if t10["rate"] < pc_min_rate: return False, f"RATE_LOW({t10['rate']:.2f})"
    if pstd > pc_max_pstd: return False, f"PSTD_HIGH({pstd:.4f})"
    if ia["cv"] > pc_max_cv: return False, f"CV_HIGH({ia['cv']:.2f})"
    if dd2 < -pc_max_dd: return False, f"DD_TOO_DEEP({dd2:.4f})"
    return True, "OK"


# =========================
# 동적 손절
# =========================
def dynamic_stop_loss(entry_price, c1):
    atr = atr14_from_candles(c1, ATR_PERIOD)
    if not atr or atr <= 0:
        return entry_price * (1 - STOP_LOSS_PCT), STOP_LOSS_PCT
    pct = min(max((atr / max(entry_price, 1)) * ATR_MULT, DYN_SL_MIN),
              DYN_SL_MAX)
    return entry_price * (1 - pct), pct


# =========================
# 알림
# =========================
def tg_send(t, retry=1):
    if not TG_TOKEN or not CHAT_IDS:
        print(t)
        return True

    ok_any = False
    for cid in CHAT_IDS:
        payload = {
            "chat_id": cid,
            "text": t,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        for _ in range(retry + 1):
            try:
                r = SESSION.post(
                    f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                    json=payload,
                    timeout=4,
                )
                if r.status_code == 200:
                    js = r.json()
                    if js.get("ok") is True:
                        ok_any = True
                        break
            except Exception as e:
                print(f"[TG][{cid}] exception: {e}")
            time.sleep(0.25 + rnd() * 0.25)
    return ok_any


# =========================
# 메인 루프 준비
# =========================
last_signal_at = {}
recent_alerts = {}
last_price_at_alert = {}
last_reason = {}
ALERT_TTL = 1800


def get_cooldown_sec(market: str) -> int:
    h = now_kst().hour
    if h == 9:
        return 180
    elif 10 <= h <= 14:
        return 300
    else:
        return COOLDOWN


def cooldown_ok(market, price=None, reason=None):
    now = time.time()
    last = last_signal_at.get(market, 0)
    cooldown = get_cooldown_sec(market)

    if (now - last) >= cooldown:
        return True

    if (now - last) >= REARM_MIN_SEC:
        lp = last_price_at_alert.get(market)
        rebreak = (price and lp and (price >= lp * (1.0 + REARM_PRICE_GAP)))
        reason_changed = (last_reason.get(market) != reason)
        rebreak_small = (price and lp
                         and (price >= lp * (1.0 + REARM_REBREAK_MIN))
                         and not reason_changed)
        pullback = (price and lp
                    and (price <= lp * (1.0 - REARM_PULLBACK_MAX)))
        if rebreak or rebreak_small or (pullback and reason_changed):
            return True
    return False


def cleanup_expired(dic, ttl):
    now = time.time()
    drop = [k for k, v in dic.items() if now - v >= ttl]
    for k in drop:
        dic.pop(k, None)


# =========================
# 설정 검증
# =========================
def validate_config():
    errors = []
    warnings = []

    # 기존 검증 로직
    if TOP_N > 200:
        errors.append(f"TOP_N={TOP_N} 너무 큼 (≤200 권장)")

    if STOP_LOSS_PCT >= 0.05:
        warnings.append(f"STOP_LOSS_PCT={STOP_LOSS_PCT*100:.1f}% 큼 (<5%)")

    if PARALLEL_WORKERS > 30:
        warnings.append(f"PARALLEL_WORKERS={PARALLEL_WORKERS} 과다")

    if MIN_TURNOVER <= 0 or MIN_TURNOVER >= 1:
        errors.append(f"MIN_TURNOVER={MIN_TURNOVER} 범위 오류 (0~1)")

    if TICKS_BUY_RATIO < 0.5 or TICKS_BUY_RATIO > 1:
        errors.append(f"TICKS_BUY_RATIO={TICKS_BUY_RATIO} 범위 오류 (0.5~1)")

    if not TG_TOKEN or not CHAT_IDS:
        warnings.append("텔레그램 미설정 - 콘솔 출력만 사용")

    # ✅ 스레드별 버킷 검증으로 변경
    with _bucket_lock:
        if _thread_buckets:
            if any(b["rate"] <= 0 for b in _thread_buckets.values()):
                warnings.append("일부 스레드 토큰버킷 rate<=0")
            if any(b["cap"] <= 0 for b in _thread_buckets.values()):
                warnings.append("일부 스레드 토큰버킷 cap<=0")
        else:
            warnings.append("토큰버킷 초기화 안됨")

    # 피라미딩 설정 검증 추가
    if USE_PYRAMIDING:
        if PYRAMID_LEVELS > 5:
            warnings.append(f"PYRAMID_LEVELS={PYRAMID_LEVELS} 너무 많음 (≤5 권장)")
        if INITIAL_RISK_FRACTION >= 0.5:
            warnings.append(
                f"INITIAL_RISK_FRACTION={INITIAL_RISK_FRACTION} 너무 큼 (<0.5 권장)"
            )
        if len(PYRAMID_RISK_MULTIPLIERS) < PYRAMID_LEVELS:
            errors.append(
                f"PYRAMID_RISK_MULTIPLIERS 개수 부족 ({len(PYRAMID_RISK_MULTIPLIERS)} < {PYRAMID_LEVELS})"
            )

    if warnings:
        print("[CONFIG_WARNING]")
        for w in warnings:
            print("  ⚠️", w)

    if errors:
        print("[CONFIG_ERROR]")
        for e in errors:
            print("  ❌", e)
        sys.exit(1)

    print("✅ 설정 검증 완료")


# =========================
# 헬스체크 서버(옵션)
# =========================
from http.server import HTTPServer, BaseHTTPRequestHandler

bot_start_time = 0


class HealthHandler(BaseHTTPRequestHandler):

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        if self.path == "/health":
            status = {
                "status":
                "running",
                "version":
                "3.2.7-enhanced-pyramiding",
                "uptime_sec":
                int(time.time() - bot_start_time),
                "uptime_str":
                str(timedelta(seconds=int(time.time() - bot_start_time))),
                "last_scan":
                now_kst_str(),
                "req_stats":
                REQ_STATS,
                "alerts_count":
                len(last_signal_at),
                "cache_size":
                len(_TICKS_CACHE.cache)
                if hasattr(_TICKS_CACHE, 'cache') else 0,
                "config": {
                    "top_n": TOP_N,
                    "scan_interval": SCAN_INTERVAL,
                    "stop_loss_pct": STOP_LOSS_PCT
                }
            }
            self.send_response(200)
            self.send_header("Content-type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(
                json.dumps(status, ensure_ascii=False).encode('utf-8'))
        else:
            self.send_response(404)
            self.end_headers()


def start_health_server(port=8080):
    try:
        server = HTTPServer(("0.0.0.0", port), HealthHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        print(f"🏥 Health check server: http://localhost:{port}/health")
    except OSError as e:
        print(f"[HEALTH_ERR] {e} (포트 {port} 사용 중일 수 있음)")


# ===== 오더북 캐시 =====
def fetch_orderbook_cache(mkts):
    cache = {}
    for i in range(0, len(mkts), 15):
        js = upbit_get("https://api.upbit.com/v1/orderbook",
                       {"markets": ",".join(mkts[i:i + 15])},
                       timeout=6)
        if not js: continue
        for ob in js:
            try:
                units = ob["orderbook_units"][:3]
                ask, bid = units[0]["ask_price"], units[0]["bid_price"]
                spread = (ask - bid) / max((ask + bid) / 2, 1) * 100
                askv = sum(u["ask_price"] * u["ask_size"] for u in units)
                bidv = sum(u["bid_price"] * u["bid_size"] for u in units)
                cache[ob["market"]] = {
                    "spread": spread,
                    "depth_krw": askv + bidv,
                    "raw": ob
                }
            except:
                pass
    return cache


# =========================
# 메인
# =========================
SHARD_SIZE = TOP_N
_cursor = 0


# 다른 함수들 사이에 이 함수를 추가하세요 (main() 함수 위에)
def emergency_rate_limit_fix():
    """긴급 요청 제한 완화"""
    global SCAN_INTERVAL, PARALLEL_WORKERS, TOP_N

    print("🚨 긴급 요청 제한 완화 적용")
    SCAN_INTERVAL = 15
    PARALLEL_WORKERS = 4
    TOP_N = 20

    # ✅ 새 토큰버킷 구조에 맞게 전체 rate/cap 줄이기
    with _bucket_lock:
        for bucket in _thread_buckets.values():
            bucket["tokens"] = min(bucket["tokens"], 2.0)
            bucket["cap"] = 2.0
            bucket["rate"] = 1.5

    _refresh_session()
    print(
        f"✅ 새로운 설정: SCAN_INTERVAL={SCAN_INTERVAL}, WORKERS={PARALLEL_WORKERS}, TOP_N={TOP_N}"
    )

def main():
    start_position_watchdog()
    global _cursor

    # ✅ 시작 전 환경 검증
    print("\n" + "=" * 60)
    print("🔍 환경 검증 시작...")
    print("=" * 60)

    # API 키 확인
    if not UPBIT_ACCESS_KEY or not UPBIT_SECRET_KEY:
        print("❌ 업비트 API 키가 설정되지 않았습니다!")
        if AUTO_TRADE:
            print("❌ AUTO_TRADE가 활성화되어 있어 종료합니다.")
            sys.exit(1)
        else:
            print("⚠️ 신호 알림 전용 모드로 계속합니다.")

    # 텔레그램 확인
    if not TG_TOKEN or not CHAT_IDS:
        print("⚠️ 텔레그램 설정 없음 - 콘솔 출력만 사용")
    else:
        print(f"✅ 텔레그램: {len(CHAT_IDS)}개 채팅방 연결")

    # 운영 모드 확인
    print(f"\n📋 운영 설정:")
    print(f"  - AUTO_TRADE: {AUTO_TRADE}")
    print(f"  - RISK_PER_TRADE: {RISK_PER_TRADE*100:.2f}%")
    print(f"  - USE_PYRAMIDING: {USE_PYRAMIDING}")
    print(f"  - TOP_N: {TOP_N}")
    print(f"  - SCAN_INTERVAL: {SCAN_INTERVAL}초")
    print("=" * 60 + "\n")

    # AUTO_TRADE 경고
    if AUTO_TRADE:
        print("🚨 자동매매가 활성화되어 있습니다! 🚨")
        print("⏰ 5초 후 시작...")
        time.sleep(5)

    # 통계 변수
    scan_count = 0
    total_checked = 0
    last_no_signal_log = 0
    last_stats_log = 0
    last_cleanup_time = time.time()  # 🔥 패치 3: 캐시 정리 타이머 추가
    
    tg_send(f"🚀 대장초입 헌터 v3.2.7 (로그 최적화) | TOP {TOP_N} | {now_kst_str()}")
    
    while True:
        try:
            scan_count += 1
            now_time = time.time()

            # 🔥 ======== 패치 3: 메모리 누수 방지 강화 (30분마다 캐시 정리) ========
            if now_time - last_cleanup_time > 1800:  # ✅ 1시간 → 30분
                last_cleanup_time = now_time  # ✅ 여기서 한 번만 갱신

                print("[CLEANUP] 메모리 정리 시작...")

                # 1) 티커 캐시 완전 초기화
                old_cache_size = len(_TICKER_CACHE)
                _TICKER_CACHE.clear()
                print(f"[CLEANUP] 티커 캐시 초기화: {old_cache_size}개 제거")

                # 2) 틱/5분 컨텍스트 캐시 완전 초기화
                _TICKS_CACHE.clear()
                _C5_CACHE.clear()

                # 3) 오래된 포지션 강제 종료 (1시간 이상)
                with _POSITION_LOCK:
                    stale_positions = [
                        m for m, pos in OPEN_POSITIONS.items()
                        if now_time - pos.get("entry_timestamp", now_time) > 3600
                    ]

                for m in stale_positions:
                    print(f"[CLEANUP] {m} 1시간 초과 강제청산")
                    close_auto_position(m, "⏰ 1시간 초과 강제청산 (메모리 정리)")
                    time.sleep(1.5)  # API 간격

                print(f"[CLEANUP] 오래된 포지션: {len(stale_positions)}개 청산")

                # 4) 모니터링 정리 (포지션 없는데 모니터링 중인 것 제거)
                with _MONITOR_LOCK:
                    with _POSITION_LOCK:
                        to_remove = MONITORING_MARKETS - set(OPEN_POSITIONS.keys())
                        MONITORING_MARKETS -= to_remove

                # 5) 쿨다운 정리 (오래된 것)
                old_cooldown = [
                    k for k, v in last_signal_at.items()
                    if now_time - v > COOLDOWN * 2
                ]
                for k in old_cooldown:
                    last_signal_at.pop(k, None)

                print(
                    f"[CLEANUP] 완료 - 모니터:{len(to_remove)}개, 쿨다운:{len(old_cooldown)}개 제거. "
                    f"다음 정리 예정: {datetime.fromtimestamp(now_time + 1800).strftime('%H:%M:%S')}"
                )
            # 🔥 ======== 패치 3 끝 ========
    
            mode = btc_guard()
            if mode == "SKIP":
                if now_time - last_no_signal_log >= 30:
                    print(f"[BTC] {now_kst_str()} - BTC 급락 보호모드")
                    last_no_signal_log = now_time
                aligned_sleep(SCAN_INTERVAL)
                continue
    
            tight_mode = (mode == "TIGHT")
    
            # 🔥 시장 상황 감지 추가
            market_regime = market_regime_detection()
            regime_config = regime_aware_trading(market_regime)
    
            if market_regime != "normal":
                print(f"[MARKET_REGIME] 현재 시장 상황: {market_regime}")
    
            for k in list(CUT_COUNTER.keys()):
                CUT_COUNTER[k] = 0
    
            cleanup_expired(recent_alerts, ALERT_TTL)
            cleanup_expired(last_signal_at, COOLDOWN)
            _TICKS_CACHE.purge_older_than(max_age_sec=2.5)
            _C5_CACHE.purge_older_than(max_age_sec=2.5)
    
            mkts_all = get_top_krw_by_24h(TOP_N)
            if not mkts_all:
                print(f"❌ [SCAN_SKIP] KRW 마켓 리스트가 비어있음! (다음 시도까지 {SCAN_INTERVAL}초 대기)")
                print(f"   REQ_STATS: {REQ_STATS}")  # API 통계 출력
                aligned_sleep(SCAN_INTERVAL)
                continue
    
            start = _cursor
            end = _cursor + SHARD_SIZE
            shard = mkts_all[start:end]
            if len(shard) < SHARD_SIZE:
                shard += mkts_all[:(SHARD_SIZE - len(shard))]
            _cursor = (end) % len(mkts_all)
    
            obc = fetch_orderbook_cache(shard)
    
            c1_cache = {}
            use_workers = min(PARALLEL_WORKERS, len(shard))
            with ThreadPoolExecutor(max_workers=use_workers) as exe:
                futures = {
                    exe.submit(get_minutes_candles, 1, m, 20): m
                    for m in shard
                }
                for f in as_completed(futures):
                    m = futures[f]
                    try:
                        c1_cache[m] = f.result() or []
                    except:
                        c1_cache[m] = []
    
            found = 0
            for m in shard:
                total_checked += 1
    
                c1 = c1_cache.get(m, [])
                if not c1: continue
    
                pre = detect_leader_stock(m, obc, c1, tight_mode=tight_mode)
                if not pre: continue
    
                payload = final_check_leader(m, pre, tight_mode=tight_mode)
                if not payload: continue
    
                ok_post, post_reason = postcheck_6s(m, pre)
                if not ok_post:
                    cut("POSTCHECK_DROP", f"{m} postcheck fail: {post_reason}")
                    continue
    
                if m in recent_alerts and time.time(
                ) - recent_alerts[m] < ALERT_TTL:
                    continue
    
                reason = "ign" if pre.get("ign_ok") else (
                    "early" if pre.get("early_ok") else
                    ("mega" if pre.get("mega_ok") else "normal"))
                if not cooldown_ok(m, pre['price'], reason=reason):
                    continue
    
                last_signal_at[m] = time.time()
                recent_alerts[m] = time.time()
                last_price_at_alert[m] = pre['price']
                last_reason[m] = reason
    
                dyn_stop, eff_sl_pct = dynamic_stop_loss(pre['price'], c1)
    
                tp_summary = ", ".join(
                    f"{lvl['profit_pct']}%/{int(lvl['sell_ratio']*100)}%"
                    for lvl in PARTIAL_TAKE_PROFIT_LEVELS)
    
                txt = (
                    f"⚡ <b>초입 신호</b> {m} <code>#{reason}</code>\n"
                    f"💵 <b>현재가</b> {pre['price']:,.0f}원\n"
                    f"📊 등락 {payload['chg']}% | 거래증가 {payload['volume_surge']}배 | 회전 {payload['turn']}%\n"
                    f"🔸매수 {payload['buy']}% | 틱 {payload['n']} | 스프레드 {payload['spread']}%\n"
                    f"🧯 손절가: {int(dyn_stop):,} (동적SL {eff_sl_pct*100:.2f}%)\n"
                    f"🎯 부분익절 플랜: {tp_summary}\n"
                    f"{link_for(m)}")
    
                tg_send(txt)
    
                if AUTO_TRADE:
                    try:
                        open_auto_position(m, pre, dyn_stop, eff_sl_pct)
    
                        with _MONITOR_LOCK:
                            if m in MONITORING_MARKETS:
                                print(f"[MAIN] {m} 이미 모니터링 중 → 스킵")
                                continue
    
                        th = threading.Thread(
                            target=monitor_position_enhanced,
                            args=(m, pre["price"], pre),
                            kwargs={"tight_mode": tight_mode},
                            daemon=True,
                        )
                        th.start()
                        print(f"[MAIN] {m} 모니터링 스레드 시작됨")
    
                    except Exception as e:
                        print(f"[AUTO_ERR] {m} 자동매매/모니터링 오류:", e)
                        traceback.print_exc()
    
                found += 1
    
            # 🔥 ======== 패치 8: Main 루프 안전장치 ========
    
            # 1) 포지션 수 제한 체크
            with _POSITION_LOCK:
                current_positions = len(OPEN_POSITIONS)
    
            if current_positions >= regime_config["max_positions"]:
                print(
                    f"[MAIN] 포지션 {current_positions}개 → 최대 {regime_config['max_positions']}개 도달, 대기"
                )
                aligned_sleep(SCAN_INTERVAL)
                continue
    
            # 2) API 에러율 체크 (30% 초과시 대기)
            total_ok = REQ_STATS.get("ok", 1)
            total_err = REQ_STATS.get("errors", 0)
            error_rate = total_err / max(total_ok, 1)
    
            if error_rate > 0.30:
                print(f"[MAIN] API 에러율 {error_rate:.1%} 초과 → 60초 대기")
                time.sleep(60)
                continue
    
            # 3) BTC 급변동 체크 (2.5% 초과시 스킵)
            btc_pct = btc_5m_change()
            if abs(btc_pct) > 0.025:
                print(f"[MAIN] BTC 급변동 {btc_pct*100:+.2f}% → 스캔 스킵")
                aligned_sleep(SCAN_INTERVAL)
                continue
    
            # 4) 포트폴리오 리스크 체크 (15% 초과시 긴급청산)
            portfolio_risk_management()
    
            # 🔥 ======== 패치 8 끝 ========
    
            # 통계 출력 (5분마다)
            if now_time - last_stats_log >= 300:
                print(f"\n{'='*60}")
                print(f"[STATS] 스캔 {scan_count}회 | 총 검사 {total_checked}종목")
                print(
                    f"[STATS] 최근 신호 발생률: {(found/max(len(shard),1)*100):.2f}%")
                print(
                    f"[STATS] 포지션: {current_positions}개 | API에러율: {error_rate:.2%}"
                )  # 🔥 패치 8 통계 추가
                cut_summary()
                req_summary()
                print(f"{'='*60}\n")
                last_stats_log = now_time
    
            if found == 0:
                # 30초마다 한 번만 로그
                if now_time - last_no_signal_log >= 30:
                    print(
                        f"[SCAN] {now_kst().strftime('%H:%M:%S')} - 신호 없음 (지난 30초간, 검사: {len(shard)}종목)"
                    )
                    last_no_signal_log = now_time
                else:
                    # 점으로만 표시
                    print(".", end="", flush=True)
            else:
                print(f"\n[SCAN] {now_kst_str()} - ⚡ 신호 {found}건 발생!\n")
    
            aligned_sleep(get_scan_interval())
    
        except Exception as e:
            print(f"\n[MAIN_ERR] {e}")
            traceback.print_exc()
            time.sleep(3)


if __name__ == "__main__":
    # 설정 검증 + 헬스체크 서버 + 메인 루프
    validate_config()
    bot_start_time = time.time()
    start_health_server(8080)

    try:
        main()
    except KeyboardInterrupt:
        print("🚪 종료 요청 - 봇을 종료합니다.")
