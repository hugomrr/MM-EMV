"""
╔══════════════════════════════════════════════════════════╗
║       MÓDULO 4 — BACKTESTER DE WALLETS (El Validador)    ║
║                                                          ║
║  Dado el address de una wallet, reconstruye su PnL       ║
║  de los últimos N días y te dice si merece la pena       ║
║  copiarla en tiempo real.                                ║
║                                                          ║
║  USO:                                                    ║
║    python backtest_wallet.py <WALLET_ADDRESS> [--days 30]║
╚══════════════════════════════════════════════════════════╝

Fuentes de datos:
  - Solscan Public API  → historial de transacciones
  - Jupiter Price API   → precio histórico aproximado
  - Helius Enhanced API → parseo de txs (si tienes key)

Limitaciones honestas:
  - El precio histórico exacto de memecoins es difícil de obtener
    gratis. Usamos el precio actual como aproximación y marcamos
    los tokens que ya no tienen precio (probablemente muertos = -100%).
  - Solscan free tier: ~100 req/min. El script respeta esto.
"""

import asyncio
import argparse
import json
import time
import sys
import os
from dataclasses import dataclass, field
from typing import Optional
from datetime import datetime, timezone

import aiohttp
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from modules.logger import get_logger
from config.config  import SOLANA_RPC_HTTP

logger = get_logger("Backtester")

# ─────────────────────────────────────────────
#  Configuración
# ─────────────────────────────────────────────
HELIUS_API       = "https://api.helius.xyz/v0"
JUPITER_PRICE    = "https://price.jup.ag/v6/price"
RATE_LIMIT_DELAY = 0.7   # segundos entre requests a Solscan (free tier)
SIM_AMOUNT_USD   = 10.0  # USD simulados por operación en el backtest


# ─────────────────────────────────────────────
#  Data classes
# ─────────────────────────────────────────────

@dataclass
class TokenTrade:
    """Representa una compra + venta (o compra sin venta) de un token."""
    token_mint:   str
    token_symbol: str        = "UNKNOWN"
    buy_time:     int        = 0
    buy_price:    float      = 0.0   # USD por token en el momento de la compra
    buy_amount_usd: float    = SIM_AMOUNT_USD
    sell_time:    Optional[int]   = None
    sell_price:   Optional[float] = None
    pnl_usd:      float      = 0.0
    pnl_pct:      float      = 0.0
    still_open:   bool       = False  # No vendió dentro del periodo
    dead_token:   bool       = False  # No tiene precio actualmente

@dataclass
class BacktestResult:
    wallet:           str
    days_analyzed:    int
    total_trades:     int        = 0
    winning_trades:   int        = 0
    losing_trades:    int        = 0
    dead_tokens:      int        = 0
    still_open:       int        = 0
    win_rate:         float      = 0.0
    total_pnl_usd:    float      = 0.0
    avg_pnl_pct:      float      = 0.0
    best_trade_pct:   float      = 0.0
    worst_trade_pct:  float      = 0.0
    avg_hold_hours:   float      = 0.0
    avg_hold_time_seconds: float = 0.0  # Añadido para el filtro anti-MEV
    trades:           list[TokenTrade] = field(default_factory=list)

    def verdict(self) -> str:
        """Dictamina si vale la pena copiar esta wallet."""
        if self.total_trades < 5:
            return "⚠️  MUESTRA INSUFICIENTE (menos de 5 trades)"
        if self.win_rate >= 55 and self.total_pnl_usd > 0:
            return "✅ WORTH COPYING — Consistente y rentable"
        if self.win_rate >= 45 and self.total_pnl_usd > 0:
            return "🟡 BORDERLINE — Monitorizar más antes de copiar"
        return "❌ NO COPIAR — Bajo win rate o PnL negativo"


# ─────────────────────────────────────────────
#  Fetcher de datos on-chain
# ─────────────────────────────────────────────

class SolscanFetcher:
    """Extrae transacciones via Helius Enhanced Transactions API."""

    def __init__(self):
        self._session: Optional[aiohttp.ClientSession] = None
        from dotenv import load_dotenv
        load_dotenv()
        self._api_key = os.getenv("HELIUS_API_KEY") or self._extract_key()

    def _extract_key(self) -> str:
        """Extrae la API key de la URL del RPC si no está como variable separada."""
        rpc = os.getenv("SOLANA_RPC_HTTP", "")
        if "api-key=" in rpc:
            return rpc.split("api-key=")[-1].strip()
        return ""

    async def _get_session(self) -> aiohttp.ClientSession:
        if not self._session or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=15),
            )
        return self._session

    async def get_spl_transfers(self, wallet: str, since_ts: int, limit: int = 50) -> list[dict]:
        """
        Obtiene transacciones parseadas de una wallet via Helius.
        Filtra swaps de tokens (compras/ventas en DEX).
        """
        all_transfers = []
        before_sig    = None
        page_size     = 100

        url = f"{HELIUS_API}/addresses/{wallet}/transactions"

        while True:
            await asyncio.sleep(RATE_LIMIT_DELAY)
            params = {
                "api-key": self._api_key,
                "limit":   page_size,
                "type":    "SWAP",
            }
            if before_sig:
                params["before"] = before_sig

            try:
                session = await self._get_session()
                async with session.get(url, params=params) as resp:
                    if resp.status == 429:
                        logger.warning("Rate limit Helius. Esperando 5s...")
                        await asyncio.sleep(5)
                        continue
                    if resp.status != 200:
                        logger.warning(f"Helius HTTP {resp.status}")
                        break
                    txs = await resp.json()
            except Exception as e:
                logger.error(f"Error Helius: {e}")
                break

            if not txs:
                break

            # Filtrar por timestamp
            filtered = [tx for tx in txs if tx.get("timestamp", 0) >= since_ts]
            all_transfers.extend(filtered)

            # Si la tx más antigua ya es anterior al since_ts, paramos
            oldest_ts = txs[-1].get("timestamp", 0)
            if oldest_ts < since_ts or len(txs) < page_size:
                break

            before_sig = txs[-1].get("signature")
            logger.debug(f"Paginando Helius: {len(all_transfers)} txs hasta ahora...")

        logger.info(f"  → {len(all_transfers)} swaps obtenidos")
        return self._parse_helius_to_transfers(all_transfers, wallet)

    def _parse_helius_to_transfers(self, txs: list[dict], wallet: str) -> list[dict]:
        """
        Convierte el formato de Helius al formato interno que espera el backtester.
        Helius devuelve tokenTransfers dentro de cada tx.
        """
        result = []
        for tx in txs:
            ts        = tx.get("timestamp", 0)
            token_transfers = tx.get("tokenTransfers", [])

            for transfer in token_transfers:
                mint        = transfer.get("mint", "")
                from_addr   = transfer.get("fromUserAccount", "")
                to_addr     = transfer.get("toUserAccount", "")
                amount      = float(transfer.get("tokenAmount", 0))

                if not mint or amount <= 0:
                    continue

                # Ignorar stablecoins y SOL
                if mint in (
                    "So11111111111111111111111111111111111111112",
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
                ):
                    continue

                is_incoming = to_addr == wallet
                result.append({
                    "tokenAddress": mint,
                    "blockTime":    ts,
                    "changeType":   "inc" if is_incoming else "dec",
                    "owner":        wallet,
                    "destination":  to_addr,
                    "source":       from_addr,
                    "changeAmount": amount,
                })

        return result

    async def get_sol_transfers(self, wallet: str, since_ts: int) -> list[dict]:
        return []  # No necesario con Helius, los swaps ya cubren todo

    async def get_token_meta(self, token_mint: str) -> dict:
        """Metadatos del token via Helius Asset API."""
        await asyncio.sleep(RATE_LIMIT_DELAY)
        url = f"https://mainnet.helius-rpc.com/?api-key={self._api_key}"
        payload = {
            "jsonrpc": "2.0",
            "id":      "meta",
            "method":  "getAsset",
            "params":  {"id": token_mint}
        }
        try:
            session = await self._get_session()
            async with session.post(url, json=payload) as resp:
                if resp.status != 200:
                    return {}
                data   = await resp.json()
                result = data.get("result", {})
                content = result.get("content", {})
                meta    = content.get("metadata", {})
                return {
                    "symbol":   meta.get("symbol", token_mint[:8]),
                    "decimals": result.get("token_info", {}).get("decimals", 9),
                }
        except Exception:
            return {}

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()


# ─────────────────────────────────────────────
#  Precio histórico (aproximación)
# ─────────────────────────────────────────────

async def get_current_price(token_mint: str) -> Optional[float]:
    """
    Precio actual del token via Jupiter.
    Para tokens muertos devolverá None.
    
    Nota sobre precisión histórica:
    Obtener el precio EXACTO en el momento de la compra es muy difícil
    gratis (requiere un nodo de archivo o APIs de pago como Birdeye Pro).
    
    Estrategia de aproximación:
    - Si el token todavía tiene precio → usamos el precio actual para
      estimar la posición abierta (worst case para tokens que subieron mucho)
    - Si no tiene precio → asumimos que murió (-100%)
    - Para las ventas detectadas → usamos el ratio compra/venta de tokens
      para inferir el precio relativo
    """
    url = f"{JUPITER_PRICE}?ids={token_mint}&vsToken=USDC"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as s:
            async with s.get(url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                price = data.get("data", {}).get(token_mint, {}).get("price")
                return float(price) if price else None
    except Exception:
        return None


# ─────────────────────────────────────────────
#  Motor del backtester
# ─────────────────────────────────────────────

class WalletBacktester:

    def __init__(self):
        self.fetcher = SolscanFetcher()

    async def run(self, wallet: str, days: int = 30) -> BacktestResult:
        since_ts = int(time.time()) - (days * 86400)
        result   = BacktestResult(wallet=wallet, days_analyzed=days)

        logger.info(f"🔍 Analizando wallet: {wallet}")
        logger.info(f"   Periodo: últimos {days} días")

        # 1. Obtener todas las transferencias SPL
        transfers = await self.fetcher.get_spl_transfers(wallet, since_ts)
        if not transfers:
            logger.warning("No se encontraron transferencias SPL en este periodo.")
            return result

        # 2. Agrupar por token mint: buys y sells
        token_flows = self._group_by_token(transfers, wallet)
        logger.info(f"   Tokens únicos interactuados: {len(token_flows)}")

        # 3. Para cada token, reconstruir el trade
        for token_mint, flows in token_flows.items():
            trade = await self._reconstruct_trade(token_mint, flows, wallet)
            if trade:
                result.trades.append(trade)

        # 4. Calcular estadísticas
        result = self._compute_stats(result)
        return result

    def _group_by_token(self, transfers: list[dict], wallet: str) -> dict[str, dict]:
        """
        Agrupa las transferencias por token mint.
        Distingue COMPRAS (tokens entrando a la wallet) de VENTAS (saliendo).
        
        En un swap de Raydium:
          - COMPRA: recibes tokens del pool (changeType = 'inc', owner = wallet)
          - VENTA:  envías tokens al pool (changeType = 'dec', owner = wallet)
        """
        flows: dict[str, dict] = {}

        for tx in transfers:
            mint = tx.get("tokenAddress") or tx.get("mint")
            if not mint:
                continue

            # Ignorar SOL y stablecoins (solo nos interesan memecoins)
            if mint in (
                "So11111111111111111111111111111111111111112",  # wSOL
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
                "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
            ):
                continue

            if mint not in flows:
                flows[mint] = {"buys": [], "sells": []}

            # Determinar si es entrada o salida
            change_type = tx.get("changeType", "")
            owner       = tx.get("owner",      "")
            destination = tx.get("destination", "")
            source      = tx.get("source",      "")

            is_incoming = (
                change_type == "inc" or
                destination == wallet or
                (owner == wallet and change_type != "dec")
            )

            if is_incoming:
                flows[mint]["buys"].append(tx)
            else:
                flows[mint]["sells"].append(tx)

        # Solo tokens donde hubo al menos una compra
        return {k: v for k, v in flows.items() if v["buys"]}

    async def _reconstruct_trade(
        self,
        token_mint: str,
        flows: dict,
        wallet: str,
    ) -> Optional[TokenTrade]:
        """
        Reconstruye un trade completo para un token.
        Usa los amounts de tokens para inferir el precio relativo.
        """
        buys  = sorted(flows["buys"],  key=lambda x: x.get("blockTime", 0))
        sells = sorted(flows["sells"], key=lambda x: x.get("blockTime", 0))

        if not buys:
            return None

        first_buy = buys[0]
        buy_time  = first_buy.get("blockTime", 0)

        # Tokens recibidos en compras
        total_tokens_bought = sum(
            abs(float(b.get("changeAmount", 0) or b.get("amount", 0)))
            for b in buys
        )
        if total_tokens_bought <= 0:
            return None

        # Tokens vendidos
        total_tokens_sold = sum(
            abs(float(s.get("changeAmount", 0) or s.get("amount", 0)))
            for s in sells
        )

        # Metadatos del token
        meta   = await self.fetcher.get_token_meta(token_mint)
        symbol = meta.get("symbol") or meta.get("tokenSymbol") or token_mint[:8]
        decimals = int(meta.get("decimals") or 9)

        # Ajustar por decimales si el amount viene en unidades raw
        # Heurística: si el amount es > 1e6, probablemente es raw
        if total_tokens_bought > 1_000_000:
            total_tokens_bought /= (10 ** decimals)
            total_tokens_sold   /= (10 ** decimals)

        # Precio actual para calcular valor
        current_price = await get_current_price(token_mint)
        dead_token    = current_price is None

        trade = TokenTrade(
            token_mint    = token_mint,
            token_symbol  = symbol,
            buy_time      = buy_time,
            buy_amount_usd= SIM_AMOUNT_USD,
        )

        has_sell = len(sells) > 0 and total_tokens_sold > 0

        if has_sell:
            last_sell  = sells[-1]
            sell_time  = last_sell.get("blockTime", 0)
            sell_ratio = min(total_tokens_sold / total_tokens_bought, 1.0)

            if dead_token or not current_price:
                # Token muerto post-venta → asumimos vendió al precio que estaba
                # No podemos saber a qué precio vendió exactamente sin historial
                # Marcamos como dead pero con venta
                trade.dead_token  = True
                trade.still_open  = False
                trade.sell_time   = sell_time
                # Conservador: asumimos break-even en ventas de tokens muertos
                trade.pnl_usd     = 0.0
                trade.pnl_pct     = 0.0
            else:
                # Precio actual disponible — usamos ratio para estimar
                # (si vendió el 100% de sus tokens, calculamos vs precio actual de referencia)
                trade.sell_time  = sell_time
                trade.sell_price = current_price

                # PnL estimado: valor actual de lo que no vendió + lo que vendió
                # vs lo que invirtió simulado
                tokens_still_held = max(0, total_tokens_bought - total_tokens_sold)
                value_remaining   = tokens_still_held * current_price

                # Para la parte vendida, no tenemos el precio histórico →
                # lo marcamos con el precio actual como referencia (underestimación conservadora)
                value_sold_estimate = total_tokens_sold * current_price

                total_value = value_remaining + value_sold_estimate
                # Normalizar al SIM_AMOUNT
                tokens_per_dollar = total_tokens_bought / SIM_AMOUNT_USD if SIM_AMOUNT_USD > 0 else 1
                simulated_tokens  = SIM_AMOUNT_USD * tokens_per_dollar if tokens_per_dollar else total_tokens_bought
                sim_current_value = (simulated_tokens / total_tokens_bought) * total_value if total_tokens_bought > 0 else 0

                trade.pnl_usd = sim_current_value - SIM_AMOUNT_USD
                trade.pnl_pct = (trade.pnl_usd / SIM_AMOUNT_USD) * 100

        else:
            # No vendió en el periodo → posición abierta o perdida
            trade.still_open = True

            if dead_token or not current_price:
                trade.dead_token = True
                trade.pnl_usd    = -SIM_AMOUNT_USD   # Asumimos pérdida total
                trade.pnl_pct    = -100.0
            else:
                # Sigue vivo sin vender → valoramos al precio actual
                trade.sell_price = current_price
                tokens_per_sim   = SIM_AMOUNT_USD / (SIM_AMOUNT_USD / total_tokens_bought) if total_tokens_bought > 0 else 0
                current_value    = total_tokens_bought * current_price
                # Normalizar a SIM_AMOUNT
                if total_tokens_bought > 0:
                    sim_value = (SIM_AMOUNT_USD / total_tokens_bought) * total_tokens_bought * current_price
                    trade.pnl_usd = sim_value - SIM_AMOUNT_USD
                    trade.pnl_pct = (trade.pnl_usd / SIM_AMOUNT_USD) * 100

        return trade

    def _compute_stats(self, result: BacktestResult) -> BacktestResult:
        trades = result.trades
        if not trades:
            return result

        result.total_trades   = len(trades)
        result.winning_trades = sum(1 for t in trades if t.pnl_usd > 0)
        result.losing_trades  = sum(1 for t in trades if t.pnl_usd <= 0 and not t.dead_token)
        result.dead_tokens    = sum(1 for t in trades if t.dead_token)
        result.still_open     = sum(1 for t in trades if t.still_open and not t.dead_token)

        closed = [t for t in trades if not t.still_open or t.dead_token]
        if closed:
            result.win_rate      = (result.winning_trades / len(closed)) * 100
            result.total_pnl_usd = sum(t.pnl_usd for t in trades)
            result.avg_pnl_pct   = sum(t.pnl_pct for t in trades) / len(trades)
            result.best_trade_pct  = max(t.pnl_pct for t in trades)
            result.worst_trade_pct = min(t.pnl_pct for t in trades)

        # Cálculo de hold times modificado para guardar segundos reales
        hold_times_seconds = [
            (t.sell_time - t.buy_time)
            for t in trades
            if t.sell_time and t.buy_time and t.sell_time > t.buy_time
        ]
        
        if hold_times_seconds:
            result.avg_hold_time_seconds = sum(hold_times_seconds) / len(hold_times_seconds)
            result.avg_hold_hours = result.avg_hold_time_seconds / 3600

        return result

    async def close(self):
        await self.fetcher.close()


# ─────────────────────────────────────────────
#  Reporte de resultados
# ─────────────────────────────────────────────

def print_report(result: BacktestResult):
    """Imprime el reporte completo en terminal."""
    sep  = "═" * 62
    sep2 = "─" * 62

    print(f"\n{sep}")
    print(f"  📊 BACKTEST REPORT — WALLET ANALYSIS")
    print(f"{sep}")
    print(f"  Wallet   : {result.wallet[:20]}...{result.wallet[-6:]}")
    print(f"  Periodo  : últimos {result.days_analyzed} días")
    print(f"  Simulado : ${SIM_AMOUNT_USD:.0f} por operación")
    print(f"{sep2}")

    print(f"\n  📈 ESTADÍSTICAS GLOBALES")
    print(f"  {'Total trades analizados':<30} {result.total_trades}")
    print(f"  {'Trades ganadores':<30} {result.winning_trades}")
    print(f"  {'Trades perdedores':<30} {result.losing_trades}")
    print(f"  {'Tokens muertos (-100%)':<30} {result.dead_tokens}")
    print(f"  {'Posiciones aún abiertas':<30} {result.still_open}")
    print(f"  {'Win rate (cerrados)':<30} {result.win_rate:.1f}%")
    print(f"  {'PnL total simulado':<30} ${result.total_pnl_usd:+.2f}")
    print(f"  {'PnL medio por trade':<30} {result.avg_pnl_pct:+.1f}%")
    print(f"  {'Mejor trade':<30} {result.best_trade_pct:+.1f}%")
    print(f"  {'Peor trade':<30} {result.worst_trade_pct:+.1f}%")
    print(f"  {'Hold medio':<30} {result.avg_hold_hours:.1f}h")

    print(f"\n{sep2}")
    print(f"  🏆 VEREDICTO: {result.verdict()}")
    print(f"{sep2}")

    if result.trades:
        print(f"\n  📋 DETALLE POR TOKEN (ordenado por PnL)")
        print(f"  {'Symbol':<12} {'PnL%':>8} {'PnL$':>8} {'Hold':>6}  {'Estado'}")
        print(f"  {'-'*52}")

        sorted_trades = sorted(result.trades, key=lambda t: t.pnl_pct, reverse=True)
        for t in sorted_trades:
            hold_str = ""
            if t.sell_time and t.buy_time:
                h = (t.sell_time - t.buy_time) / 3600
                hold_str = f"{h:.0f}h"

            if t.dead_token:
                status = "💀 MUERTO"
            elif t.still_open:
                status = "🔵 ABIERTO"
            elif t.pnl_usd > 0:
                status = "🟢 WIN"
            else:
                status = "🔴 LOSS"

            print(
                f"  {t.token_symbol:<12} "
                f"{t.pnl_pct:>+7.1f}% "
                f"{t.pnl_usd:>+7.2f}$ "
                f"{hold_str:>5}  "
                f"{status}"
            )

    print(f"\n{sep}\n")


def export_json(result: BacktestResult, path: str):
    """Exporta el resultado a JSON para uso posterior."""
    data = {
        "wallet":          result.wallet,
        "days_analyzed":   result.days_analyzed,
        "stats": {
            "total_trades":    result.total_trades,
            "win_rate":        result.win_rate,
            "total_pnl_usd":   result.total_pnl_usd,
            "avg_pnl_pct":     result.avg_pnl_pct,
            "best_trade_pct":  result.best_trade_pct,
            "worst_trade_pct": result.worst_trade_pct,
            "avg_hold_hours":  result.avg_hold_hours,
            "avg_hold_time_seconds": result.avg_hold_time_seconds, # Exportado
            "dead_tokens":     result.dead_tokens,
        },
        "verdict": result.verdict(),
        "trades": [
            {
                "token_mint":   t.token_mint,
                "token_symbol": t.token_symbol,
                "buy_time":     t.buy_time,
                "sell_time":    t.sell_time,
                "pnl_usd":      t.pnl_usd,
                "pnl_pct":      t.pnl_pct,
                "still_open":   t.still_open,
                "dead_token":   t.dead_token,
            }
            for t in result.trades
        ]
    }
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
    logger.info(f"Resultado exportado a {path}")


# ─────────────────────────────────────────────
#  Entry point CLI
# ─────────────────────────────────────────────

async def main():
    parser = argparse.ArgumentParser(
        description="Backtest de wallets alfa en Solana"
    )
    parser.add_argument(
        "wallet",
        help="Dirección de la wallet de Solana a analizar"
    )
    parser.add_argument(
        "--days", "-d",
        type=int,
        default=30,
        help="Días a analizar (default: 30)"
    )
    parser.add_argument(
        "--export", "-e",
        action="store_true",
        help="Exportar resultado a JSON en data/backtest_<wallet>.json"
    )
    args = parser.parse_args()

    # Validación básica
    if len(args.wallet) < 32 or len(args.wallet) > 44:
        print("❌ Dirección inválida. Las wallets de Solana tienen entre 32 y 44 caracteres.")
        sys.exit(1)

    backtester = WalletBacktester()
    try:
        result = await backtester.run(args.wallet, days=args.days)
        print_report(result)

        if args.export:
            path = f"data/backtest_{args.wallet[:8]}.json"
            export_json(result, path)

    finally:
        await backtester.close()


if __name__ == "__main__":
    asyncio.run(main())