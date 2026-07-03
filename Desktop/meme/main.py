"""
╔══════════════════════════════════════════════════════════╗
║              MEMECOIN COPY TRADER — MAIN                ║
║                                                          ║
║  Orquesta todos los módulos en un pipeline async.       ║
║                                                          ║
║  Pipeline:                                               ║
║  Listener → Security → Paper Trader → Telegram          ║
╚══════════════════════════════════════════════════════════╝

USO:
  python main.py

VARIABLES DE ENTORNO (.env):
  SOLANA_RPC_HTTP=https://mainnet.helius-rpc.com/?api-key=xxx
  SOLANA_RPC_WSS=wss://mainnet.helius-rpc.com/?api-key=xxx
  TELEGRAM_BOT_TOKEN=xxx
  TELEGRAM_CHAT_ID=xxx
"""
import os
os.environ["TELEGRAM_BOT_TOKEN"] = "8835948363:AAFlKzXiPtEfDm182N553ZhTFh07V5eRmfE"
os.environ["TELEGRAM_CHAT_ID"] = "1669069403"
os.environ["SOLANA_RPC_HTTP"] = "https://mainnet.helius-rpc.com/?api-key=4606a847-c3cb-40ce-8a07-545cbc44832c"
os.environ["SOLANA_RPC_WSS"] = "wss://mainnet.helius-rpc.com/?api-key=4606a847-c3cb-40ce-8a07-545cbc44832c"

import asyncio
import sys
import os

# Añadir raíz al path para imports
sys.path.insert(0, os.path.dirname(__file__))

# Cargar .env si existe
try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env'))
except ImportError:
    pass

from modules.listener         import WalletListener
from modules.security         import SecurityChecker
from modules.paper_trader     import PaperTrader
from modules.telegram_handler import (
    TelegramCommandHandler,
    notify_signal_detected,
    notify_security_passed,
    notify_security_failed,
    notify_trade_opened,
    notify_trade_closed,
    send_message,
)
from modules.logger import get_logger
from config.config  import ALPHA_WALLETS, PAPER_TRADE_AMOUNT_USD

logger = get_logger("Main")


# ─────────────────────────────────────────────
#  Pipeline principal
# ─────────────────────────────────────────────

class MemecoinBot:

    def __init__(self):
        # Lista mutable de wallets (compartida con Telegram handler para /add_wallet)
        self.wallets       = list(ALPHA_WALLETS)

        self.security      = SecurityChecker()
        self.paper_trader  = PaperTrader()
        self.listener      = WalletListener(on_signal=self.on_signal)
        self.tg_handler    = TelegramCommandHandler(self.paper_trader, self.wallets)

        # Set para evitar procesar el mismo token dos veces en paralelo
        self._processing: set[str] = set()

    async def on_signal(self, wallet: str, token_mint: str):
        """
        Callback disparado por el Listener cuando detecta una compra.
        Ejecuta el pipeline completo: seguridad → paper trade → notificación.
        """
        # Evitar duplicados
        if token_mint in self._processing:
            logger.debug(f"Token {token_mint[:16]} ya siendo procesado. Ignorando.")
            return
        self._processing.add(token_mint)

        try:
            logger.info(f"🚀 Pipeline arrancado | Wallet: {wallet[:8]} | Token: {token_mint[:16]}")

            # 1. Notificar señal recibida
            await notify_signal_detected(wallet, token_mint)

            # 2. Análisis de seguridad
            sec_result = await self.security.check(token_mint)

            if not sec_result.passed:
                await notify_security_failed(
                    token_mint,
                    sec_result.token_symbol or "UNKNOWN",
                    sec_result.flags,
                )
                return

            await notify_security_passed(
                token_mint,
                sec_result.token_symbol or "UNKNOWN",
                sec_result.score,
                sec_result.warnings,
            )

            # 3. Abrir paper trade
            trade_id = await self.paper_trader.open_trade(
                token_mint    = token_mint,
                source_wallet = wallet,
                token_symbol  = sec_result.token_symbol or token_mint[:8],
            )

            if trade_id is None:
                await send_message(
                    f"⚠️ No se pudo abrir paper trade para {sec_result.token_symbol or token_mint[:16]}\n"
                    f"(Precio no disponible aún — token muy nuevo)"
                )
                return

            # 4. Notificar trade abierto
            from config.config import DB_PATH
            import sqlite3
            conn = sqlite3.connect(DB_PATH)
            c = conn.cursor()
            c.execute("SELECT entry_price_usd FROM paper_trades WHERE id=?", (trade_id,))
            row = c.fetchone()
            conn.close()
            entry_price = row[0] if row else 0

            await notify_trade_opened(
                trade_id   = trade_id,
                symbol     = sec_result.token_symbol or token_mint[:8],
                entry_price= entry_price,
                amount_usd = PAPER_TRADE_AMOUNT_USD,
            )

        finally:
            # Quitar del set de procesando después de un delay
            # (evita re-detectar el mismo token en los próximos 5 min)
            await asyncio.sleep(300)
            self._processing.discard(token_mint)

    async def start(self):
        """Arranca todos los módulos en paralelo."""
        await send_message(
            "🤖 <b>Memecoin Copy Trader — ONLINE</b>\n\n"
            f"👛 Wallets monitorizadas: {len(self.wallets)}\n"
            "📝 Modo: Paper Trading\n\n"
            "Usa /start para ver los comandos disponibles."
        )
        logger.info("=" * 60)
        logger.info("  MEMECOIN COPY TRADER ARRANCANDO")
        logger.info(f"  Wallets alfa: {len(self.wallets)}")
        logger.info(f"  Modo: Paper Trading (${PAPER_TRADE_AMOUNT_USD}/trade)")
        logger.info("=" * 60)

        await asyncio.gather(
            self.listener.start(),                    # Módulo 1: escuchar wallets
            self.paper_trader.monitor_all(),          # Módulo 3: monitorear TP/SL
            self.tg_handler.start_polling(),          # Módulo 6: recibir comandos
        )

    async def stop(self):
        await self.listener.stop()
        await self.tg_handler.stop()
        await self.security.close()
        logger.info("🛑 Bot detenido.")


# ─────────────────────────────────────────────
#  Entry point
# ─────────────────────────────────────────────

async def main():
    bot = MemecoinBot()
    try:
        await bot.start()
    except KeyboardInterrupt:
        logger.info("Interrupción recibida. Cerrando...")
        await bot.stop()

if __name__ == "__main__":
    asyncio.run(main())
