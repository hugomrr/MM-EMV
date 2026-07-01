"""
╔══════════════════════════════════════════════════════════╗
║         COMPARADOR DE WALLETS — Ranking de insiders      ║
║                                                          ║
║  Pasa varias wallets, las backtesteamos todas y          ║
║  devuelve un ranking para elegir cuáles copiar.          ║
║  Filtra automáticamente bots MEV / Arbitraje.            ║
╚══════════════════════════════════════════════════════════╝
"""

import asyncio
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from backtest_wallet import WalletBacktester, BacktestResult, print_report, export_json
from modules.logger  import get_logger

logger = get_logger("Compare")

# ─────────────────────────────────────────────
#  CONFIGURACIÓN Y WALLETS
# ─────────────────────────────────────────────

WALLETS_TO_TEST = [
    "4q4GKBpVmXGhXYNaR4DetQjf5WjHEHhbJ9Wgybt7F8Yu",
    # "WALLET_ADDRESS_2",
    # "WALLET_ADDRESS_3",
]

DAYS = 30  # Periodo de análisis
MIN_HOLD_TIME_SECONDS = 60  # Filtro anti-MEV: mínimo 60 segundos de hold


# ─────────────────────────────────────────────

def print_ranking(results: list[BacktestResult]):
    sep  = "═" * 85
    sep2 = "─" * 85

    # Ordenar por PnL total descendente
    ranked = sorted(results, key=lambda r: r.total_pnl_usd, reverse=True)

    print(f"\n{sep}")
    print(f"  🏆 RANKING DE WALLETS ALFA — últimos {DAYS} días")
    print(f"{sep}")
    print(
        f"  {'#':<3} "
        f"{'Wallet':<14} "
        f"{'Trades':>6} "
        f"{'WinRate':>8} "
        f"{'PnL$':>9} "
        f"{'Avg%':>8} "
        f"{'Hold (s)':>8} " 
        f"  Veredicto"
    )
    print(f"  {'-'*81}")

    for i, r in enumerate(ranked, 1):
        short_wallet = f"{r.wallet[:6]}...{r.wallet[-4:]}"
        
        # Recuperamos el hold time de forma segura por si aún no lo implementaste en la clase original
        hold_time = getattr(r, 'avg_hold_time_seconds', 0)
        
        if hold_time < MIN_HOLD_TIME_SECONDS:
            verdict_short = "🤖 DESCARTADO (Bot MEV)"
        else:
            verdict_short = r.verdict().split("—")[0].strip() if "—" in r.verdict() else r.verdict()[:20]

        print(
            f"  {i:<3} "
            f"{short_wallet:<14} "
            f"{r.total_trades:>6} "
            f"{r.win_rate:>7.1f}% "
            f"{r.total_pnl_usd:>+8.2f}$ "
            f"{r.avg_pnl_pct:>+7.1f}% "
            f"{hold_time:>8.0f} "
            f"  {verdict_short}"
        )

    print(f"{sep}")
    print(f"\n  📌 Recomendación: añade a config.py las wallets con ✅")
    print(f"  🤖 Los bots MEV se marcan automáticamente para que no te destrocen la cuenta.\n")


async def main():
    if not WALLETS_TO_TEST:
        print("❌ Edita la lista WALLETS_TO_TEST en compare_wallets.py antes de ejecutar.")
        sys.exit(1)

    backtester = WalletBacktester()
    valid_results = []
    mev_bots = []

    try:
        for wallet in WALLETS_TO_TEST:
            logger.info(f"\n{'─'*50}")
            result = await backtester.run(wallet, days=DAYS)
            
            # Evaluación del filtro anti-MEV
            hold_time = getattr(result, 'avg_hold_time_seconds', 0)
            
            if hold_time < MIN_HOLD_TIME_SECONDS:
                logger.warning(f"⚠️ {wallet[:8]} es un bot MEV/Arbitraje (Hold: {hold_time}s). Aislando.")
                mev_bots.append(result)
            else:
                logger.info(f"✅ {wallet[:8]} es un trader direccional (Hold: {hold_time}s).")
                valid_results.append(result)

            # Exportar cada una individualmente
            export_json(result, f"data/backtest_{wallet[:8]}.json")
            
            # Pequeña pausa entre wallets para no saturar el rate limit del RPC de Solana
            await asyncio.sleep(2)

    finally:
        await backtester.close()

    # Ranking final mostrando todas (para que veas a quién has esquivado)
    print_ranking(valid_results + mev_bots)

    # Reporte detallado SOLO de la mejor wallet HUMANA
    if valid_results:
        best = max(valid_results, key=lambda r: r.total_pnl_usd)
        print(f"\n  === DETALLE DE LA MEJOR WALLET (SIN BOTS) ===")
        print_report(best)
    elif mev_bots:
        print(f"\n  ⚠️ Todas las wallets analizadas saltaron el antivirus anti-MEV. Sigue buscando.")


if __name__ == "__main__":
    asyncio.run(main())