"""
╔══════════════════════════════════════════════════════════╗
║         MÓDULO 3 — PAPER TRADING (Simulador)            ║
║                                                          ║
║  Simula compras/ventas sin dinero real.                  ║
║  Registra en SQLite y monitorea TP/SL automáticamente.  ║
╚══════════════════════════════════════════════════════════╝
"""

import asyncio
import sqlite3
import time
from dataclasses import dataclass
from typing import Optional
from datetime import datetime
import aiohttp

from modules.logger import get_logger
from config.config import (
    PAPER_TRADE_AMOUNT_USD,
    TAKE_PROFIT_MULTIPLIER,
    STOP_LOSS_PCT,
    PAPER_NETWORK_FEE_USD,
    RAYDIUM_API,
    DB_PATH,
)

logger = get_logger("PaperTrader")


# ─────────────────────────────────────────────
#  Base de datos
# ─────────────────────────────────────────────

def init_db():
    """Crea las tablas si no existen."""
    import os
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    c.execute("""
        CREATE TABLE IF NOT EXISTS paper_trades (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            token_mint      TEXT    NOT NULL,
            token_symbol    TEXT,
            source_wallet   TEXT,
            entry_price_usd REAL    NOT NULL,
            entry_time      INTEGER NOT NULL,
            amount_usd      REAL    NOT NULL,
            tokens_received REAL,
            exit_price_usd  REAL,
            exit_time       INTEGER,
            pnl_usd         REAL,
            pnl_pct         REAL,
            exit_reason     TEXT,   -- 'TP', 'SL', 'MANUAL', 'TIMEOUT'
            status          TEXT    NOT NULL DEFAULT 'OPEN'
        )
    """)

    c.execute("""
        CREATE TABLE IF NOT EXISTS price_history (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            token_mint  TEXT    NOT NULL,
            price_usd   REAL    NOT NULL,
            timestamp   INTEGER NOT NULL
        )
    """)

    conn.commit()
    conn.close()
    logger.info(f"📦 Base de datos inicializada: {DB_PATH}")


# ─────────────────────────────────────────────
#  Precio de mercado
# ─────────────────────────────────────────────

async def get_token_price_usd(token_mint: str) -> Optional[float]:
    """
    Obtiene el precio actual de un token en USD.
    
    Prioridad:
      1. Raydium API (tokens establecidos)
      2. Pump.fun API (tokens nuevos antes de migrar a Raydium)
      3. Jupiter Quote API (más completo, da precio via rutas)
    """
    # Intento 1: Jupiter (más completo para tokens nuevos)
    price = await _jupiter_price(token_mint)
    if price:
        return price

    # Intento 2: Raydium
    price = await _raydium_price(token_mint)
    if price:
        return price

    logger.warning(f"No se pudo obtener precio para {token_mint[:16]}...")
    return None


async def _jupiter_price(token_mint: str) -> Optional[float]:
    """Jupiter Price API v2 — mejor cobertura de tokens nuevos."""
    url = f"https://price.jup.ag/v6/price?ids={token_mint}&vsToken=USDC"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as session:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                price = data.get("data", {}).get(token_mint, {}).get("price")
                return float(price) if price else None
    except Exception:
        return None


async def _raydium_price(token_mint: str) -> Optional[float]:
    """Raydium Price API."""
    url = f"{RAYDIUM_API}?mint={token_mint}"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as session:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                # Raydium devuelve {mint: price}
                price = data.get(token_mint) or data.get("data", {}).get(token_mint)
                return float(price) if price else None
    except Exception:
        return None


# ─────────────────────────────────────────────
#  Paper Trader
# ─────────────────────────────────────────────

class PaperTrader:
    """
    Gestiona simulaciones de trading.
    
    Flujo:
      1. open_trade()  → abre una posición simulada
      2. monitor_all() → loop que revisa precios y cierra por TP/SL
      3. close_trade() → cierra posición y registra PnL
    """

    MONITOR_INTERVAL_SECONDS = 30   # Revisar precios cada 30s
    MAX_TRADE_DURATION_HOURS = 24   # Cerrar por timeout si no sale en 24h

    def __init__(self):
        init_db()

    # ── Abrir posición ─────────────────────────────

    async def open_trade(
        self,
        token_mint:    str,
        source_wallet: str,
        token_symbol:  str = "UNKNOWN",
    ) -> Optional[int]:
        """
        Simula la compra de un token.
        Devuelve el trade_id o None si falla.
        """
        entry_price = await get_token_price_usd(token_mint)

        if entry_price is None or entry_price <= 0:
            logger.warning(f"No se puede abrir trade: precio no disponible para {token_mint[:16]}")
            return None

        tokens_received = (PAPER_TRADE_AMOUNT_USD - PAPER_NETWORK_FEE_USD) / entry_price

        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("""
            INSERT INTO paper_trades
            (token_mint, token_symbol, source_wallet, entry_price_usd,
             entry_time, amount_usd, tokens_received, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'OPEN')
        """, (
            token_mint, token_symbol, source_wallet,
            entry_price, int(time.time()),
            PAPER_TRADE_AMOUNT_USD, tokens_received,
        ))
        trade_id = c.lastrowid
        conn.commit()
        conn.close()

        logger.info(
            f"📝 PAPER BUY | [{token_symbol}] | "
            f"${entry_price:.8f} | "
            f"Tokens: {tokens_received:.4f} | "
            f"Trade ID: {trade_id}"
        )
        return trade_id

    # ── Cerrar posición ────────────────────────────

    async def close_trade(
        self,
        trade_id:   int,
        exit_reason: str = "MANUAL",
    ) -> Optional[dict]:
        """
        Cierra una posición simulada al precio actual.
        Devuelve resumen del trade.
        """
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT * FROM paper_trades WHERE id=? AND status='OPEN'", (trade_id,))
        row = c.fetchone()

        if not row:
            conn.close()
            logger.warning(f"Trade {trade_id} no encontrado o ya cerrado.")
            return None

        cols = [d[0] for d in c.description]
        trade = dict(zip(cols, row))

        exit_price = await get_token_price_usd(trade["token_mint"])
        if not exit_price:
            conn.close()
            logger.warning(f"No se puede cerrar trade {trade_id}: precio no disponible.")
            return None

        # PnL
        gross_return = trade["tokens_received"] * exit_price
        net_return   = gross_return - PAPER_NETWORK_FEE_USD
        pnl_usd      = net_return - trade["amount_usd"]
        pnl_pct      = (pnl_usd / trade["amount_usd"]) * 100

        c.execute("""
            UPDATE paper_trades
            SET exit_price_usd=?, exit_time=?, pnl_usd=?, pnl_pct=?,
                exit_reason=?, status='CLOSED'
            WHERE id=?
        """, (exit_price, int(time.time()), pnl_usd, pnl_pct, exit_reason, trade_id))
        conn.commit()
        conn.close()

        result = {
            "trade_id":    trade_id,
            "token_symbol": trade["token_symbol"],
            "entry_price": trade["entry_price_usd"],
            "exit_price":  exit_price,
            "pnl_usd":     pnl_usd,
            "pnl_pct":     pnl_pct,
            "exit_reason": exit_reason,
        }

        emoji = "🟢" if pnl_usd > 0 else "🔴"
        logger.info(
            f"{emoji} PAPER CLOSE | [{trade['token_symbol']}] | "
            f"Entry: ${trade['entry_price_usd']:.8f} → Exit: ${exit_price:.8f} | "
            f"PnL: ${pnl_usd:+.2f} ({pnl_pct:+.1f}%) | {exit_reason}"
        )
        return result

    # ── Monitor ────────────────────────────────────

    async def monitor_all(self):
        """
        Loop continuo que monitorea todas las posiciones abiertas
        y aplica TP/SL automáticamente.
        """
        logger.info("👁️  Monitor de paper trades arrancando...")
        while True:
            await asyncio.sleep(self.MONITOR_INTERVAL_SECONDS)
            await self._check_open_trades()

    async def _check_open_trades(self):
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT id, token_mint, token_symbol, entry_price_usd, entry_time FROM paper_trades WHERE status='OPEN'")
        rows = c.fetchall()
        conn.close()

        for trade_id, token_mint, symbol, entry_price, entry_time in rows:
            current_price = await get_token_price_usd(token_mint)
            if not current_price:
                continue

            # Guardar en historial
            self._save_price(token_mint, current_price)

            multiplier = current_price / entry_price
            loss_pct   = 1 - multiplier

            # Take Profit
            if multiplier >= TAKE_PROFIT_MULTIPLIER:
                logger.info(f"🎯 TP alcanzado | [{symbol}] | x{multiplier:.2f}")
                await self.close_trade(trade_id, exit_reason="TP")

            # Stop Loss
            elif loss_pct >= STOP_LOSS_PCT:
                logger.info(f"🛑 SL alcanzado | [{symbol}] | -{loss_pct*100:.1f}%")
                await self.close_trade(trade_id, exit_reason="SL")

            # Timeout
            elif (time.time() - entry_time) > self.MAX_TRADE_DURATION_HOURS * 3600:
                logger.info(f"⏰ Timeout | [{symbol}]")
                await self.close_trade(trade_id, exit_reason="TIMEOUT")

    def _save_price(self, token_mint: str, price: float):
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute(
            "INSERT INTO price_history (token_mint, price_usd, timestamp) VALUES (?, ?, ?)",
            (token_mint, price, int(time.time()))
        )
        conn.commit()
        conn.close()

    # ── Estadísticas ───────────────────────────────

    def get_pnl_summary(self) -> dict:
        """Resumen de PnL para el comando /status de Telegram."""
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()

        c.execute("SELECT COUNT(*), SUM(pnl_usd) FROM paper_trades WHERE status='CLOSED'")
        total_closed, total_pnl = c.fetchone()

        c.execute("SELECT COUNT(*) FROM paper_trades WHERE status='CLOSED' AND pnl_usd > 0")
        winners = c.fetchone()[0]

        c.execute("SELECT COUNT(*) FROM paper_trades WHERE status='OPEN'")
        open_count = c.fetchone()[0]

        conn.close()

        total_closed = total_closed or 0
        total_pnl    = total_pnl    or 0.0
        win_rate     = (winners / total_closed * 100) if total_closed > 0 else 0

        return {
            "open_trades":   open_count,
            "closed_trades": total_closed,
            "total_pnl_usd": total_pnl,
            "win_rate_pct":  win_rate,
        }