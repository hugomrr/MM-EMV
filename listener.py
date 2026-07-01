"""
╔══════════════════════════════════════════════════════════╗
║         MÓDULO 1 — EL LISTENER (El Detective)           ║
║                                                          ║
║  Escucha 24/7 las wallets alfa via WebSocket RPC.       ║
║  Cuando detecta una compra de token nuevo → dispara     ║
║  el pipeline completo (seguridad → paper trade).        ║
╚══════════════════════════════════════════════════════════╝
"""

import asyncio
import json
import base64
from typing import Callable, Optional
import websockets
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK

from modules.logger import get_logger
from config.config import (
    SOLANA_RPC_WSS,
    ALPHA_WALLETS,
    RAYDIUM_AMM_PROGRAM,
    PUMP_FUN_PROGRAM,
    TOKEN_PROGRAM,
)

logger = get_logger("Listener")


# ─────────────────────────────────────────────
#  Parsers de transacciones
# ─────────────────────────────────────────────

def is_token_purchase(tx_data: dict) -> tuple[bool, Optional[str]]:
    """
    Analiza una transacción y determina si es una compra de token.
    Devuelve (es_compra, mint_address_del_token).

    Lógica:
      1. La tx interactúa con Raydium AMM o Pump.fun.
      2. El resultado incluye un nuevo saldo de token (postTokenBalances).
      3. Extraemos el mint (dirección del contrato) del token comprado.
    """
    try:
        meta = tx_data.get("meta", {})
        if meta.get("err") is not None:
            return False, None  # Tx fallida, ignorar

        # Programas involucrados en la tx
        account_keys = tx_data.get("transaction", {}) \
                               .get("message", {}) \
                               .get("accountKeys", [])

        involved_programs = set(account_keys)

        is_dex_tx = (
            RAYDIUM_AMM_PROGRAM in involved_programs or
            PUMP_FUN_PROGRAM    in involved_programs
        )
        if not is_dex_tx:
            return False, None

        # Token balances post-tx (los tokens que recibió la wallet)
        post_balances = meta.get("postTokenBalances", [])
        pre_balances  = meta.get("preTokenBalances",  [])

        pre_mints = {b["mint"] for b in pre_balances}

        for balance in post_balances:
            mint  = balance.get("mint", "")
            owner = balance.get("owner", "")
            amount = int(balance.get("uiTokenAmount", {}).get("amount", "0"))

            # Token nuevo (no estaba antes) y tiene cantidad positiva
            if mint not in pre_mints and amount > 0:
                if owner in ALPHA_WALLETS:
                    logger.info(f"🔍 Token nuevo detectado: {mint} | Owner: {owner[:8]}...")
                    return True, mint

        return False, None

    except Exception as e:
        logger.error(f"Error parseando tx: {e}")
        return False, None


def extract_wallet_from_tx(tx_data: dict, alpha_wallets: list[str]) -> Optional[str]:
    """Identifica cuál de nuestras wallets alfa realizó la transacción."""
    try:
        account_keys = tx_data.get("transaction", {}) \
                               .get("message", {}) \
                               .get("accountKeys", [])
        for key in account_keys:
            if key in alpha_wallets:
                return key
        return None
    except Exception:
        return None


# ─────────────────────────────────────────────
#  Listener principal
# ─────────────────────────────────────────────

class WalletListener:
    """
    Escucha las wallets alfa via WebSocket RPC de Solana.
    Cuando detecta una compra real de token, llama al callback
    on_signal(wallet_address, token_mint).
    """

    def __init__(self, on_signal: Callable[[str, str], None]):
        self.on_signal    = on_signal
        self.subscriptions: dict[int, str] = {}  # sub_id → wallet
        self.running      = False
        self._ws          = None
        self._req_id      = 0

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    async def _subscribe_wallet(self, ws, wallet: str):
        """
        Suscribe a las notificaciones de una wallet usando accountSubscribe
        (recibe cada tx que toca esa cuenta).
        
        Nota: logsSubscribe con 'mentions' filtra por programa, pero
        accountSubscribe es más directo para seguir wallets específicas.
        """
        req_id = self._next_id()
        payload = {
            "jsonrpc": "2.0",
            "id":      req_id,
            "method":  "logsSubscribe",
            "params": [
                {"mentions": [wallet]},
                {"commitment": "confirmed"}
            ]
        }
        await ws.send(json.dumps(payload))
        logger.info(f"📡 Suscripción enviada para wallet: {wallet[:8]}...")
        return req_id

    async def _fetch_full_tx(self, signature: str) -> Optional[dict]:
        """
        Obtiene la transacción completa via HTTP RPC para analizar los
        balances de tokens (los logs no incluyen eso).
        """
        import aiohttp
        from config.config import SOLANA_RPC_HTTP

        payload = {
            "jsonrpc": "2.0",
            "id":      1,
            "method":  "getTransaction",
            "params": [
                signature,
                {
                    "encoding":                       "jsonParsed",
                    "maxSupportedTransactionVersion": 0
                }
            ]
        }
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(SOLANA_RPC_HTTP, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    data = await resp.json()
                    return data.get("result")
        except Exception as e:
            logger.error(f"Error fetching tx {signature[:16]}...: {e}")
            return None

    async def _process_log_notification(self, msg: dict):
        """
        Procesa cada notificación de log.
        Si la tx menciona Raydium/Pump.fun, fetchea la tx completa.
        """
        try:
            params  = msg.get("params", {})
            result  = params.get("result", {})
            value   = result.get("value", {})

            logs      = value.get("logs", [])
            signature = value.get("signature", "")
            err       = value.get("err")

            # Ignorar txs fallidas rápidamente
            if err is not None:
                return

            # Pre-filtro: ¿menciona algún DEX?
            log_text = " ".join(logs)
            is_dex = (
                RAYDIUM_AMM_PROGRAM in log_text or
                PUMP_FUN_PROGRAM    in log_text or
                "ray_log"           in log_text or
                "pump"              in log_text.lower()
            )

            if not is_dex:
                return

            logger.debug(f"🔎 Tx DEX detectada: {signature[:16]}... Analizando...")

            # Fetch completo para ver token balances
            tx_data = await self._fetch_full_tx(signature)
            if not tx_data:
                return

            is_purchase, token_mint = is_token_purchase(tx_data)
            if is_purchase and token_mint:
                wallet = extract_wallet_from_tx(tx_data, ALPHA_WALLETS)
                if wallet:
                    logger.info(f"🚨 SEÑAL | Wallet: {wallet[:8]}... | Token: {token_mint}")
                    # Disparar pipeline en background (no bloquear el listener)
                    asyncio.create_task(self._fire_signal(wallet, token_mint))

        except Exception as e:
            logger.error(f"Error procesando notificación: {e}", exc_info=True)

    async def _fire_signal(self, wallet: str, token_mint: str):
        """Wrapper async para el callback."""
        try:
            if asyncio.iscoroutinefunction(self.on_signal):
                await self.on_signal(wallet, token_mint)
            else:
                self.on_signal(wallet, token_mint)
        except Exception as e:
            logger.error(f"Error en on_signal callback: {e}", exc_info=True)

    async def _listen_loop(self):
        """
        Loop principal con reconexión automática.
        Si cae el WebSocket, reconecta en 5 segundos.
        """
        retry_delay = 5
        while self.running:
            try:
                logger.info(f"🔌 Conectando a {SOLANA_RPC_WSS}...")
                async with websockets.connect(
                    SOLANA_RPC_WSS,
                    ping_interval=20,
                    ping_timeout=10,
                    open_timeout=15,
                ) as ws:
                    self._ws = ws
                    logger.info("✅ WebSocket conectado")
                    retry_delay = 5  # Reset delay al reconectar bien

                    # Suscribir todas las wallets alfa
                    for wallet in ALPHA_WALLETS:
                        await self._subscribe_wallet(ws, wallet)
                        await asyncio.sleep(0.2)  # Rate limit gentil

                    # Loop de mensajes
                    async for raw_msg in ws:
                        msg = json.loads(raw_msg)

                        # Confirmación de suscripción
                        if "result" in msg and isinstance(msg["result"], int):
                            logger.debug(f"Suscripción confirmada: sub_id={msg['result']}")
                            continue

                        # Error del RPC
                        if "error" in msg:
                            logger.warning(f"RPC error: {msg['error']}")
                            continue

                        # Notificación de log
                        if msg.get("method") == "logsNotification":
                            await self._process_log_notification(msg)

            except ConnectionClosedOK:
                if not self.running:
                    break
                logger.warning("WebSocket cerrado limpiamente. Reconectando...")

            except ConnectionClosedError as e:
                logger.warning(f"WebSocket caído ({e}). Reconectando en {retry_delay}s...")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 60)  # Backoff exponencial

            except Exception as e:
                logger.error(f"Error inesperado en listener: {e}. Reconectando en {retry_delay}s...")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 60)

    async def start(self):
        """Arranca el listener."""
        if not ALPHA_WALLETS:
            logger.warning("⚠️  No hay wallets alfa configuradas. Añade wallets en config.py")
            return

        logger.info(f"🕵️  Listener arrancando. Monitorizando {len(ALPHA_WALLETS)} wallet(s) alfa.")
        self.running = True
        await self._listen_loop()

    async def stop(self):
        """Para el listener limpiamente."""
        self.running = False
        if self._ws:
            await self._ws.close()
        logger.info("🛑 Listener detenido.")


# ─────────────────────────────────────────────
#  Test standalone
# ─────────────────────────────────────────────

async def _test_callback(wallet: str, token_mint: str):
    """Callback de prueba — aquí conectará el pipeline en el main."""
    print(f"\n{'='*60}")
    print(f"[TEST] 🚨 SEÑAL RECIBIDA")
    print(f"  Wallet alfa : {wallet}")
    print(f"  Token mint  : {token_mint}")
    print(f"{'='*60}\n")

if __name__ == "__main__":
    import sys
    sys.path.insert(0, "..")

    async def main():
        listener = WalletListener(on_signal=_test_callback)
        try:
            await listener.start()
        except KeyboardInterrupt:
            await listener.stop()

    asyncio.run(main())