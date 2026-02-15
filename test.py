import time
import json
import os
from typing import Dict, Optional
from datetime import datetime, date
from projectx_sdk import ProjectXClient


WORKING_DIR = "C:/TOPSTEP/APICORE/"
PARAMS_FILE = os.path.join(WORKING_DIR, "paramscommun.json")


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# -------------------------------------------------------------------
# CLIENT BRUT (BROKER RÉEL)
# -------------------------------------------------------------------
class RawApiClient:
    """
    Client brut vers ton broker réel (Tradovate / Ninja / autre).
    Ici, on ne fait que définir l'interface.
    """

    def __init__(self, program_api_key: str, account_api_key: str):
        self.program_api_key = program_api_key
        self.account_api_key = account_api_key

        self.token: Optional[str] = None
        self.token_expiry: Optional[float] = None

    # ----------------- GESTION SESSION / TOKEN -----------------
    def connect(self) -> bool:
        self.token = f"TOKEN_FOR_{self.program_api_key[:6]}_{self.account_api_key[:6]}"
        self.token_expiry = time.time() + 3600
        print(f"[{now_str()}] [API] connect() OK (prog+acct)")
        return True

    def disconnect(self):
        print(f"[{now_str()}] [API] disconnect()")
        self.token = None
        self.token_expiry = None

    def is_token_valid(self) -> bool:
        if self.token is None or self.token_expiry is None:
            return False
        return time.time() < self.token_expiry

    # ----------------- APPELS MÉTIER -----------------
    def get_open_positions(self, account_id: int):
        if not self.is_token_valid():
            raise RuntimeError("Token invalide ou expiré")
        return []

    def send_order(self, account_id: int, symbol: str, qty_delta: int) -> bool:
        if not self.is_token_valid():
            raise RuntimeError("Token invalide ou expiré")

        if qty_delta == 0:
            return True

        side = "BUY" if qty_delta > 0 else "SELL"
        qty = abs(qty_delta)
        print(f"[{now_str()}] [API] ORDER account={account_id} {symbol} {side} {qty}")
        return True

    def ping(self) -> bool:
        if not self.is_token_valid():
            return False
        return True


# -------------------------------------------------------------------
# SESSION PAR PAIRE (ITEM_ID, ACCOUNT_ID)
# -------------------------------------------------------------------
class ApiSession:
    def __init__(
        self,
        item_id: str,
        account_id: int,
        program_api_key: str,
        account_api_key: str,
        max_retries: int = 3,
    ):
        self.item_id = item_id
        self.account_id = account_id
        self.program_api_key = program_api_key
        self.account_api_key = account_api_key

        self.client = RawApiClient(program_api_key, account_api_key)

        self.state: str = "DISCONNECTED"
        self.last_health_check: float = 0.0
        self.max_retries: int = max_retries

    # ----------------- CONNEXION / RECONNEXION -----------------
    def ensure_connected(self):
        if self.state in ("DISCONNECTED", "FAILED"):
            self._connect_fresh()
        elif not self.client.is_token_valid():
            print(f"[{now_str()}] [API-{self.item_id}-{self.account_id}] Token expiré, reconnexion...")
            self._connect_fresh()

    def _connect_fresh(self):
        try:
            self.client.disconnect()
        except Exception:
            pass

        ok = self.client.connect()
        if ok:
            self.state = "CONNECTED"
        else:
            self.state = "FAILED"
            print(f"[{now_str()}] [API-{self.item_id}-{self.account_id}] Echec connexion initiale")

    # ----------------- HEALTH CHECK -----------------
    def health_check(self) -> bool:
        try:
            if not self.client.is_token_valid():
                self._connect_fresh()
                return self.state == "CONNECTED"

            ok = self.client.ping()
            if not ok:
                print(f"[{now_str()}] [API-{self.item_id}-{self.account_id}] ping KO, reconnexion...")
                self._connect_fresh()
                return self.state == "CONNECTED"

            self.last_health_check = time.time()
            return True
        except Exception as e:
            print(f"[{now_str()}] [API-{self.item_id}-{self.account_id}] health_check exception: {e}")
            self.state = "DEGRADED"
            return False

    # ----------------- APPELS MÉTIER AVEC RETRY -----------------
    def get_open_positions(self):
        self.ensure_connected()
        for attempt in range(1, self.max_retries + 1):
            try:
                return self.client.get_open_positions(self.account_id)
            except Exception as e:
                print(
                    f"[{now_str()}] [API-{self.item_id}-{self.account_id}] get_open_positions "
                    f"échec {attempt}/{self.max_retries} : {e}"
                )
                time.sleep(0.5)
        print(f"[{now_str()}] [API-{self.item_id}-{self.account_id}] get_open_positions ECHEC DEFINITIF")
        self.state = "DEGRADED"
        return []

    def send_order(self, symbol: str, qty_delta: int) -> bool:
        self.ensure_connected()
        for attempt in range(1, self.max_retries + 1):
            try:
                ok = self.client.send_order(self.account_id, symbol, qty_delta)
                if ok:
                    return True
            except Exception as e:
                print(
                    f"[{now_str()}] [API-{self.item_id}-{self.account_id}] send_order "
                    f"échec {attempt}/{self.max_retries} : {e}"
                )
                time.sleep(0.5)
        print(
            f"[{now_str()}] [API-{self.item_id}-{self.account_id}] send_order ECHEC DEFINITIF "
            f"symbol={symbol} Δ={qty_delta}"
        )
        self.state = "DEGRADED"
        return False


# -------------------------------------------------------------------
# API MANAGER GLOBAL (avec hibernation)
# -------------------------------------------------------------------
class ApiManager:
    def __init__(self, params_path: str):
        self.params_path = params_path
        self.params = self._load_params()

        api_cfg = self.params.get("api_settings", {})
        self.api_check_interval: float = float(api_cfg.get("API_CHECK_INTERVAL_SEC", 30))
        self.max_retries: int = int(api_cfg.get("API_MAX_RETRIES", 3))

        self.sessions: Dict[str, ApiSession] = {}

        self._init_keys()

        self.last_global_health_check: float = 0.0
        self.hibernate: bool = False   # 🔴 mode hibernation global

    def _load_params(self) -> Dict:
        with open(self.params_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _init_keys(self):
        api_keys = self.params.get("api_keys", {})
        self.item_keys: Dict[str, str] = api_keys.get("ITEMS", {})
        self.account_keys: Dict[str, str] = api_keys.get("ACCOUNTS", {})

    # ----------------- HIBERNATION -----------------
    def set_hibernate(self, value: bool):
        if value and not self.hibernate:
            print(f"[{now_str()}] [API-MANAGER] Passage en mode HIBERNATION (calendrier OFF)")
            for key, session in self.sessions.items():
                try:
                    session.client.disconnect()
                    session.state = "HIBERNATED"
                except Exception as e:
                    print(f"[{now_str()}] [API-MANAGER] Erreur disconnect {key}: {e}")
        elif not value and self.hibernate:
            print(f"[{now_str()}] [API-MANAGER] Sortie du mode HIBERNATION (calendrier ON)")
            # Les sessions seront recréées à la demande

        self.hibernate = value

    def is_hibernating(self) -> bool:
        return self.hibernate

    # ----------------- SESSION MANAGEMENT -----------------
    def _session_key(self, item_id: str, account_id: int) -> str:
        return f"{item_id}:{account_id}"

    def _get_or_create_session(self, item_id: str, account_id: int) -> ApiSession:
        if self.hibernate:
            raise RuntimeError("APICORE en mode hibernation (calendrier OFF)")

        key = self._session_key(item_id, account_id)
        if key in self.sessions:
            return self.sessions[key]

        if item_id not in self.item_keys:
            raise RuntimeError(f"Aucune clé API pour ITEM={item_id}")
        acct_key_str = str(account_id)
        if acct_key_str not in self.account_keys:
            raise RuntimeError(f"Aucune clé API pour ACCOUNT={account_id}")

        program_api_key = self.item_keys[item_id]
        account_api_key = self.account_keys[acct_key_str]

        session = ApiSession(
            item_id=item_id,
            account_id=account_id,
            program_api_key=program_api_key,
            account_api_key=account_api_key,
            max_retries=self.max_retries,
        )
        self.sessions[key] = session
        print(f"[{now_str()}] [API-MANAGER] Session créée pour ITEM={item_id}, ACCOUNT={account_id}")
        return session

    # ----------------- HEALTH CHECK GLOBAL -----------------
    def periodic_health_check(self):
        if self.hibernate:
            return

        now = time.time()
        if now - self.last_global_health_check < self.api_check_interval:
            return
        self.last_global_health_check = now

        for key, session in self.sessions.items():
            ok = session.health_check()
            if not ok:
                print(f"[{now_str()}] [API-MANAGER] Session {key} en état DEGRADED/FAILED")

    # ----------------- INTERFACE PUBLIQUE -----------------
    def get_open_positions(self, item_id: str, account_id: int):
        if self.hibernate:
            print(f"[{now_str()}] [APICORE] HIBERNATION : get_open_positions ignoré")
            return []
        session = self._get_or_create_session(item_id, account_id)
        return session.get_open_positions()

    def send_order(self, item_id: str, account_id: int, symbol: str, qty_delta: int) -> bool:
        if self.hibernate:
            print(f"[{now_str()}] [APICORE] HIBERNATION : send_order ignoré ({symbol} Δ={qty_delta})")
            return False
        session = self._get_or_create_session(item_id, account_id)
        return session.send_order(symbol, qty_delta)

    # ----------------- PROJECTX : TRADES -----------------
    def get_trades_today(self, item_id: str, account_id: int):
        if self.hibernate:
            print(f"[APICORE] HIBERNATION : get_trades_today ignoré")
            return []

        account_key = self.account_keys.get(str(account_id))
        if not account_key:
            print(f"[APICORE] ERROR: Missing account key for {account_id}")
            return []

        try:
            client = ProjectXClient(
                username="apicore",
                api_key=account_key,
                environment="topstepx"
            )
        except Exception as e:
            print(f"[APICORE] ERROR: Cannot create ProjectX client: {e}")
            return []

        start_dt = datetime.combine(date.today(), datetime.min.time())

        try:
            trades = client.trades.search(
                account_id=account_id,
                start_timestamp=start_dt
            )
            return trades
        except Exception as e:
            print(f"[APICORE] ERROR: get_trades_today failed: {e}")
            return []

    # ----------------- PROJECTX : CONTRACT ID -----------------
    def get_contract_id(self, item_id: str, account_id: int, symbol: str):
        if self.hibernate:
            print(f"[APICORE] HIBERNATION : get_contract_id ignoré")
            return None

        account_key = self.account_keys.get(str(account_id))
        if not account_key:
            print(f"[APICORE] ERROR: Missing account key for {account_id}")
            return None

        try:
            client = ProjectXClient(
                username="apicore",
                api_key=account_key,
                environment="topstepx"
            )
        except Exception as e:
            print(f"[APICORE] ERROR: Cannot create ProjectX client: {e}")
            return None

        try:
            search = client.contracts.search(symbol)
            if not search:
                return None
            return search[0].id
        except Exception as e:
            print(f"[APICORE] ERROR: get_contract_id failed: {e}")
            return None

    # ----------------- PROJECTX : BARS -----------------
    def get_bars(self, item_id: str, account_id: int, symbol: str, start_utc, end_utc):
        if self.hibernate:
            print(f"[APICORE] HIBERNATION : get_bars ignoré")
            return []

        account_key = self.account_keys.get(str(account_id))
        if not account_key:
            print(f"[APICORE] ERROR: Missing account key for {account_id}")
            return []

        try:
            client = ProjectXClient(
                username="apicore",
                api_key=account_key,
                environment="topstepx"
            )
        except Exception as e:
            print(f"[APICORE] ERROR: Cannot create ProjectX client: {e}")
            return []

        # contract_id
        try:
            search = client.contracts.search(symbol)
            if not search:
                return []
            c_id = search[0].id
        except Exception as e:
            print(f"[APICORE] ERROR: get_bars contract search failed: {e}")
            return []

        # bars
        try:
            bars = client.history.retrieve_bars(
                contract_id=c_id,
                start_time=start_utc,
                end_time=end_utc,
            )
            return bars
        except Exception as e:
            print(f"[APICORE] ERROR: get_bars failed: {e}")
            return []


# -------------------------------------------------------------------
# SINGLETON GLOBAL
# -------------------------------------------------------------------
api = ApiManager(PARAMS_FILE)
