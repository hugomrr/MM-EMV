"""
╔══════════════════════════════════════════════════════════╗
║         MÓDULO 2 — SEGURIDAD (El Antivirus)             ║
║                                                          ║
║  Consulta GoPlus Security API antes de operar.          ║
║  Si el contrato falla cualquier check → aborta.         ║
╚══════════════════════════════════════════════════════════╝
"""

import asyncio
from dataclasses import dataclass
from typing import Optional
import aiohttp

from modules.logger import get_logger
from config.config import (
    GOPLUS_API_URL,
    MAX_BUY_TAX,
    MAX_SELL_TAX,
    REQUIRE_LOCKED_LP,
)

logger = get_logger("Security")


# ─────────────────────────────────────────────
#  Resultado del análisis
# ─────────────────────────────────────────────

@dataclass
class SecurityResult:
    token_mint:       str
    passed:           bool          # True = seguro para operar
    score:            int           # 0-100 (100 = perfecto)
    flags:            list[str]     # Lista de problemas encontrados
    warnings:         list[str]     # Avisos no bloqueantes
    buy_tax:          Optional[float] = None
    sell_tax:         Optional[float] = None
    is_honeypot:      Optional[bool]  = None
    lp_locked:        Optional[bool]  = None
    creator_address:  Optional[str]   = None
    token_name:       Optional[str]   = None
    token_symbol:     Optional[str]   = None

    def summary(self) -> str:
        status = "✅ LIMPIO" if self.passed else "❌ PELIGROSO"
        lines = [
            f"{status} | Score: {self.score}/100 | {self.token_symbol or 'UNKNOWN'}",
        ]
        if self.buy_tax  is not None: lines.append(f"  Buy tax:  {self.buy_tax}%")
        if self.sell_tax is not None: lines.append(f"  Sell tax: {self.sell_tax}%")
        if self.lp_locked is not None:
            lines.append(f"  LP bloqueada: {'Sí' if self.lp_locked else 'NO ⚠️'}")
        if self.flags:
            lines.append(f"  🚩 Flags: {', '.join(self.flags)}")
        if self.warnings:
            lines.append(f"  ⚠️  Warnings: {', '.join(self.warnings)}")
        return "\n".join(lines)


# ─────────────────────────────────────────────
#  Checker principal
# ─────────────────────────────────────────────

class SecurityChecker:
    """
    Analiza contratos de tokens de Solana via GoPlus Security API.
    
    GoPlus cubre:
      - Honeypot detection
      - Buy/sell tax
      - LP lock status
      - Mint authority (¿puede el dev crear más tokens?)
      - Freeze authority (¿puede el dev congelar wallets?)
      - Top holder concentration
    """

    GOPLUS_CHAIN_ID = "solana"  # GoPlus identifier para Solana

    def __init__(self):
        self._session: Optional[aiohttp.ClientSession] = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if not self._session or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=15)
            )
        return self._session

    async def check(self, token_mint: str) -> SecurityResult:
        """
        Analiza un token y devuelve SecurityResult.
        Siempre devuelve un resultado (nunca lanza excepción al caller).
        """
        logger.info(f"🔒 Analizando contrato: {token_mint[:16]}...")

        try:
            raw = await self._fetch_goplus(token_mint)
            if raw is None:
                # Si la API falla, devolvemos resultado conservador (NO operar)
                return SecurityResult(
                    token_mint=token_mint,
                    passed=False,
                    score=0,
                    flags=["API_ERROR: No se pudo obtener datos de seguridad"],
                    warnings=[],
                )
            return self._parse_result(token_mint, raw)

        except Exception as e:
            logger.error(f"Error inesperado en SecurityChecker: {e}", exc_info=True)
            return SecurityResult(
                token_mint=token_mint,
                passed=False,
                score=0,
                flags=[f"EXCEPTION: {str(e)}"],
                warnings=[],
            )

    async def _fetch_goplus(self, token_mint: str) -> Optional[dict]:
        """Llama a la GoPlus API y devuelve el dict de resultado del token."""
        url = f"{GOPLUS_API_URL}/{token_mint}"
        # Alternativa si la URL base no incluye la cadena:
        # url = f"https://api.gopluslabs.io/api/v1/token_security/{self.GOPLUS_CHAIN_ID}?contract_addresses={token_mint}"

        try:
            session = await self._get_session()
            async with session.get(url) as resp:
                if resp.status != 200:
                    logger.warning(f"GoPlus HTTP {resp.status} para {token_mint[:16]}")
                    return None

                data = await resp.json()

                if data.get("code") != 1:
                    logger.warning(f"GoPlus error code {data.get('code')}: {data.get('message')}")
                    return None

                result = data.get("result", {})
                # GoPlus devuelve un dict con la mint como clave
                token_data = result.get(token_mint.lower()) or result.get(token_mint)
                return token_data

        except asyncio.TimeoutError:
            logger.warning(f"Timeout consultando GoPlus para {token_mint[:16]}")
            return None
        except Exception as e:
            logger.error(f"Error llamando GoPlus API: {e}")
            return None

    def _parse_result(self, token_mint: str, data: dict) -> SecurityResult:
        """
        Parsea la respuesta de GoPlus y aplica nuestros umbrales.
        
        Campos relevantes de GoPlus para Solana:
          - is_honeypot          : "1" = es honeypot
          - buy_tax              : "5" = 5%
          - sell_tax             : "90" = 90% (ESCAPE)
          - lp_locked            : "1" = liquidez bloqueada
          - mint_authority       : si existe = dev puede inflar supply
          - freeze_authority     : si existe = dev puede congelar tu wallet
          - creator_address
          - holder_count
          - top10_holder_percent : % en manos de los top 10
        """
        flags    = []
        warnings = []
        score    = 100

        # --- Honeypot ---
        is_honeypot = data.get("is_honeypot") == "1"
        if is_honeypot:
            flags.append("HONEYPOT: No puedes vender")
            score -= 50

        # --- Taxes ---
        try:
            buy_tax  = float(data.get("buy_tax",  "0") or "0")
            sell_tax = float(data.get("sell_tax", "0") or "0")
        except (ValueError, TypeError):
            buy_tax = sell_tax = 0.0

        if buy_tax > MAX_BUY_TAX:
            flags.append(f"BUY_TAX demasiado alta: {buy_tax}% (máx {MAX_BUY_TAX}%)")
            score -= 20
        elif buy_tax > 5:
            warnings.append(f"Buy tax elevada: {buy_tax}%")
            score -= 5

        if sell_tax > MAX_SELL_TAX:
            flags.append(f"SELL_TAX demasiado alta: {sell_tax}% (máx {MAX_SELL_TAX}%)")
            score -= 20
        elif sell_tax > 5:
            warnings.append(f"Sell tax elevada: {sell_tax}%")
            score -= 5

        # --- LP Locked ---
        lp_locked = data.get("lp_locked") == "1"
        if REQUIRE_LOCKED_LP and not lp_locked:
            flags.append("LP no bloqueada: el dev puede hacer rug pull")
            score -= 25
        elif not lp_locked:
            warnings.append("LP no bloqueada")
            score -= 10

        # --- Mint authority (puede el dev crear más tokens = inflación) ---
        mint_authority = data.get("mint_authority")
        if mint_authority and mint_authority not in ("", "null", None):
            flags.append(f"MINT_AUTHORITY activa: dev puede inflar supply")
            score -= 15

        # --- Freeze authority (puede el dev congelar tu wallet) ---
        freeze_authority = data.get("freeze_authority")
        if freeze_authority and freeze_authority not in ("", "null", None):
            warnings.append("Freeze authority activa: dev puede congelar wallets")
            score -= 10

        # --- Concentración de holders ---
        try:
            top10_pct = float(data.get("top10_holder_percent", "0") or "0") * 100
            if top10_pct > 80:
                flags.append(f"Top 10 holders tienen {top10_pct:.1f}% del supply (DUMP RISK)")
                score -= 15
            elif top10_pct > 60:
                warnings.append(f"Top 10 holders: {top10_pct:.1f}%")
                score -= 5
        except (ValueError, TypeError):
            pass

        # --- Decisión final ---
        score   = max(0, score)
        passed  = len(flags) == 0  # Cualquier flag = no operar

        result = SecurityResult(
            token_mint      = token_mint,
            passed          = passed,
            score           = score,
            flags           = flags,
            warnings        = warnings,
            buy_tax         = buy_tax,
            sell_tax        = sell_tax,
            is_honeypot     = is_honeypot,
            lp_locked       = lp_locked,
            creator_address = data.get("creator_address"),
            token_name      = data.get("token_name"),
            token_symbol    = data.get("token_symbol"),
        )

        if passed:
            logger.info(f"✅ Contrato limpio [{result.token_symbol}] Score: {score}/100")
        else:
            logger.warning(f"❌ Contrato RECHAZADO [{result.token_symbol}]: {flags}")

        return result

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()


# ─────────────────────────────────────────────
#  Test standalone
# ─────────────────────────────────────────────

if __name__ == "__main__":
    import sys
    sys.path.insert(0, "..")

    async def main():
        checker = SecurityChecker()
        # Usa un mint real de Solana para probar
        test_mint = "So11111111111111111111111111111111111111112"  # Wrapped SOL
        result = await checker.check(test_mint)
        print(result.summary())
        await checker.close()

    asyncio.run(main())
