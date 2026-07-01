"""
╔══════════════════════════════════════════════════════════╗
║         MÓDULO 6 — TELEGRAM (Panel de Control)          ║
║                                                          ║
║  Notificaciones en tiempo real + comandos de control.   ║
║  Reutiliza la estructura de tu bot MT5 anterior.        ║
╚══════════════════════════════════════════════════════════╝

Comandos disponibles:
  /start          — Saludo y lista de comandos
  /status         — PnL abierto + estadísticas globales
  /add_wallet     — Añadir wallet alfa a monitorizar
  /remove_wallet  — Quitar wallet alfa
  /list_wallets   — Ver wallets monitorizadas
  /panic_sell     — Cerrar TODOS los trades abiertos
  /trades         — Ver últimos 10 trades
"""

import asyncio
from typing import Optional
import aiohttp

from modules.logger import get_logger
from config.config import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, ALPHA_WALLETS

logger = get_logger("Telegram")

# ─────────────────────────────────────────────
#  Cliente HTTP ligero (sin dependencia de python-telegram-bot)
# ─────────────────────────────────────────────

BASE_URL = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"


async def _tg_request(method: str, payload: dict) -> Optional[dict]:
    """Llamada genérica a la Telegram Bot API."""
    url = f"{BASE_URL}/{method}"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            async with session.post(url, json=payload) as resp:
                data = await resp.json()
                if not data.get("ok"):
                    logger.error(f"Telegram error: {data}")
                return data
    except Exception as e:
        logger.error(f"Error llamando Telegram API ({method}): {e}")
        return None


async def send_message(text: str, parse_mode: str = "HTML") -> None:
    """Envía un mensaje al chat configurado."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("Telegram no configurado. Mensaje no enviado.")
        logger.info(f"[TELEGRAM MSG] {text}")
        return

    await _tg_request("sendMessage", {
        "chat_id":    TELEGRAM_CHAT_ID,
        "text":       text,
        "parse_mode": parse_mode,
    })


# ─────────────────────────────────────────────
#  Notificaciones del pipeline
# ─────────────────────────────────────────────

async def notify_signal_detected(wallet: str, token_mint: str):
    msg = (
        f"🚨 <b>SEÑAL DETECTADA</b>\n\n"
        f"👛 Wallet Alfa: <code>{wallet[:8]}...{wallet[-4:]}</code>\n"
        f"🪙 Token: <code>{token_mint}</code>\n"
        f"⏳ Evaluando contrato..."
    )
    await send_message(msg)


async def notify_security_passed(token_mint: str, symbol: str, score: int, warnings: list[str]):
    warn_text = "\n".join(f"  ⚠️ {w}" for w in warnings) if warnings else "  Ninguno"
    msg = (
        f"✅ <b>CONTRATO LIMPIO</b> [{symbol}]\n\n"
        f"🔒 Score: {score}/100\n"
        f"⚠️ Warnings:\n{warn_text}\n\n"
        f"📝 Iniciando Paper Trade..."
    )
    await send_message(msg)


async def notify_security_failed(token_mint: str, symbol: str, flags: list[str]):
    flags_text = "\n".join(f"  🚩 {f}" for f in flags)
    msg = (
        f"❌ <b>CONTRATO RECHAZADO</b> [{symbol}]\n\n"
        f"🪙 Mint: <code>{token_mint[:20]}...</code>\n"
        f"Razones:\n{flags_text}\n\n"
        f"🛑 Operación abortada."
    )
    await send_message(msg)


async def notify_trade_opened(trade_id: int, symbol: str, entry_price: float, amount_usd: float):
    msg = (
        f"📝 <b>PAPER TRADE ABIERTO</b>\n\n"
        f"🪙 Token: {symbol}\n"
        f"💵 Cantidad: ${amount_usd:.2f}\n"
        f"📈 Entry: ${entry_price:.8f}\n"
        f"🎯 TP: ${entry_price * 2:.8f} (+100%)\n"
        f"🛑 SL: ${entry_price * 0.7:.8f} (-30%)\n"
        f"🆔 Trade ID: {trade_id}"
    )
    await send_message(msg)


async def notify_trade_closed(result: dict):
    emoji   = "🟢" if result["pnl_usd"] > 0 else "🔴"
    reason_emojis = {"TP": "🎯", "SL": "🛑", "MANUAL": "👋", "TIMEOUT": "⏰"}
    reason_emoji  = reason_emojis.get(result["exit_reason"], "❓")

    msg = (
        f"{emoji} <b>TRADE CERRADO</b> [{result['token_symbol']}]\n\n"
        f"{reason_emoji} Razón: {result['exit_reason']}\n"
        f"📈 Entry:  ${result['entry_price']:.8f}\n"
        f"📉 Exit:   ${result['exit_price']:.8f}\n"
        f"💰 PnL:    ${result['pnl_usd']:+.2f} ({result['pnl_pct']:+.1f}%)\n"
        f"🆔 Trade ID: {result['trade_id']}"
    )
    await send_message(msg)


# ─────────────────────────────────────────────
#  Polling de comandos
# ─────────────────────────────────────────────

class TelegramCommandHandler:
    """
    Escucha comandos vía long polling.
    Se integra con PaperTrader y la lista de wallets en tiempo real.
    """

    def __init__(self, paper_trader, wallet_list: list[str]):
        self.paper_trader  = paper_trader
        self.wallet_list   = wallet_list  # Lista mutable compartida con el Listener
        self._last_update  = 0
        self._running      = False

    async def start_polling(self):
        """Long polling de updates de Telegram."""
        if not TELEGRAM_BOT_TOKEN:
            logger.warning("Telegram token no configurado. Polling desactivado.")
            return

        logger.info("📱 Telegram polling arrancando...")
        self._running = True

        while self._running:
            try:
                data = await _tg_request("getUpdates", {
                    "offset":          self._last_update + 1,
                    "timeout":         30,
                    "allowed_updates": ["message"],
                })

                if data and data.get("ok"):
                    for update in data.get("result", []):
                        self._last_update = update["update_id"]
                        await self._handle_update(update)

            except Exception as e:
                logger.error(f"Error en Telegram polling: {e}")
                await asyncio.sleep(5)

    async def _handle_update(self, update: dict):
        msg  = update.get("message", {})
        text = msg.get("text", "").strip()
        chat_id = str(msg.get("chat", {}).get("id", ""))

        # Seguridad: solo aceptar comandos del chat configurado
        if TELEGRAM_CHAT_ID and chat_id != str(TELEGRAM_CHAT_ID):
            return

        if not text.startswith("/"):
            return

        parts   = text.split()
        command = parts[0].lower()
        args    = parts[1:]

        handlers = {
            "/start":         self._cmd_start,
            "/status":        self._cmd_status,
            "/add_wallet":    self._cmd_add_wallet,
            "/remove_wallet": self._cmd_remove_wallet,
            "/list_wallets":  self._cmd_list_wallets,
            "/panic_sell":    self._cmd_panic_sell,
            "/trades":        self._cmd_trades,
        }

        handler = handlers.get(command)
        if handler:
            await handler(args)
        else:
            await send_message(f"❓ Comando desconocido: {command}\n\nUsa /start para ver los comandos disponibles.")

    # ── Comandos ───────────────────────────────

    async def _cmd_start(self, args):
        await send_message(
            "🤖 <b>Memecoin Copy Trader — Online</b>\n\n"
            "Comandos disponibles:\n\n"
            "📡 <b>Wallets</b>\n"
            "  /add_wallet [dirección]\n"
            "  /remove_wallet [dirección]\n"
            "  /list_wallets\n\n"
            "📊 <b>Trading</b>\n"
            "  /status — PnL abierto + stats\n"
            "  /trades — Últimos 10 trades\n"
            "  /panic_sell — Cerrar TODO\n"
        )

    async def _cmd_status(self, args):
        summary = self.paper_trader.get_pnl_summary()
        emoji = "🟢" if summary["total_pnl_usd"] >= 0 else "🔴"
        await send_message(
            f"📊 <b>STATUS — Paper Trading</b>\n\n"
            f"📂 Posiciones abiertas: {summary['open_trades']}\n"
            f"✅ Trades cerrados:     {summary['closed_trades']}\n"
            f"🎯 Win rate:           {summary['win_rate_pct']:.1f}%\n"
            f"{emoji} PnL total:          ${summary['total_pnl_usd']:+.2f}\n\n"
            f"👛 Wallets monitorizadas: {len(self.wallet_list)}"
        )

    async def _cmd_add_wallet(self, args):
        if not args:
            await send_message("❌ Uso: /add_wallet [dirección de Solana]")
            return
        wallet = args[0].strip()
        if len(wallet) < 32 or len(wallet) > 44:
            await send_message("❌ Dirección inválida. Las wallets de Solana tienen 32-44 caracteres.")
            return
        if wallet in self.wallet_list:
            await send_message(f"⚠️ La wallet <code>{wallet[:8]}...</code> ya está en la lista.")
            return
        self.wallet_list.append(wallet)
        await send_message(
            f"✅ Wallet añadida:\n<code>{wallet}</code>\n\n"
            f"Total monitorizadas: {len(self.wallet_list)}\n\n"
            f"⚠️ Nota: para activarla completamente reinicia el bot."
        )

    async def _cmd_remove_wallet(self, args):
        if not args:
            await send_message("❌ Uso: /remove_wallet [dirección]")
            return
        wallet = args[0].strip()
        if wallet not in self.wallet_list:
            await send_message(f"❌ Wallet no encontrada: <code>{wallet[:8]}...</code>")
            return
        self.wallet_list.remove(wallet)
        await send_message(f"✅ Wallet eliminada: <code>{wallet[:8]}...</code>")

    async def _cmd_list_wallets(self, args):
        if not self.wallet_list:
            await send_message("📋 No hay wallets monitorizadas.\nUsa /add_wallet [dirección] para añadir.")
            return
        lines = [f"{i+1}. <code>{w[:8]}...{w[-4:]}</code>" for i, w in enumerate(self.wallet_list)]
        await send_message(f"👛 <b>Wallets alfa monitorizadas ({len(self.wallet_list)})</b>\n\n" + "\n".join(lines))

    async def _cmd_panic_sell(self, args):
        await send_message("🚨 <b>PANIC SELL activado</b>\nCerrando todas las posiciones abiertas...")

        import sqlite3
        from config.config import DB_PATH
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT id, token_symbol FROM paper_trades WHERE status='OPEN'")
        open_trades = c.fetchall()
        conn.close()

        if not open_trades:
            await send_message("✅ No hay posiciones abiertas.")
            return

        for trade_id, symbol in open_trades:
            result = await self.paper_trader.close_trade(trade_id, exit_reason="MANUAL")
            if result:
                await notify_trade_closed(result)
            await asyncio.sleep(0.5)

        await send_message(f"✅ {len(open_trades)} posición(es) cerrada(s).")

    async def _cmd_trades(self, args):
        import sqlite3
        from config.config import DB_PATH
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("""
            SELECT token_symbol, entry_price_usd, exit_price_usd, pnl_usd, pnl_pct, status, exit_reason
            FROM paper_trades ORDER BY id DESC LIMIT 10
        """)
        rows = c.fetchall()
        conn.close()

        if not rows:
            await send_message("📋 No hay trades todavía.")
            return

        lines = ["📋 <b>Últimos 10 trades</b>\n"]
        for symbol, entry, exit_p, pnl, pnl_pct, status, reason in rows:
            if status == "OPEN":
                lines.append(f"🔵 [{symbol}] ABIERTO | Entry: ${entry:.8f}")
            else:
                emoji = "🟢" if (pnl or 0) > 0 else "🔴"
                lines.append(f"{emoji} [{symbol}] {reason} | PnL: ${pnl:+.2f} ({pnl_pct:+.1f}%)")

        await send_message("\n".join(lines))

    async def stop(self):
        self._running = False
