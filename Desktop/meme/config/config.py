# ============================================================
# MEMECOIN COPY TRADER — CONFIG
# ============================================================

import os

# --- BLOCKCHAIN ---
SOLANA_RPC_HTTP   = os.getenv("SOLANA_RPC_HTTP",  "https://api.mainnet-beta.solana.com")
SOLANA_RPC_WSS    = os.getenv("SOLANA_RPC_WSS",   "wss://api.mainnet-beta.solana.com")

# Nota: El RPC público tiene rate-limits muy agresivos.
# Para producción usa Helius, QuickNode o Triton (planes gratuitos disponibles).
# SOLANA_RPC_HTTP = "https://mainnet.helius-rpc.com/?api-key=TU_KEY"
# SOLANA_RPC_WSS  = "wss://mainnet.helius-rpc.com/?api-key=TU_KEY"

# --- WALLETS ALFA (las que vas a copiar) ---
ALPHA_WALLETS = [
    # Añade aquí las direcciones Solana de los insiders que investigues
     "J23qr98GjGJJqKq9CBEnyRhHbmkaVxtTJNNxKu597wsA",
     "4vw54BmAogeRV3vPKWyFet5yf8DTLcREzdSzx4rw9Ud9", 
]

# --- SEGURIDAD ---
GOPLUS_API_URL = "https://api.gopluslabs.io/api/v1/solana/token_security"
# GoPlus no requiere API key para Solana (límite generoso en free tier)

# Umbrales de seguridad (aborta si no se cumplen)
MAX_BUY_TAX   = 10   # % máximo de impuesto de compra
MAX_SELL_TAX  = 10   # % máximo de impuesto de venta
REQUIRE_LOCKED_LP = True  # Exigir liquidez bloqueada

# --- PAPER TRADING ---
PAPER_TRADE_AMOUNT_USD = 10.0   # USD simulados por operación
TAKE_PROFIT_MULTIPLIER = 2.0    # Salir al hacer x2
STOP_LOSS_PCT          = 0.30   # Salir si baja un 30%
PAPER_NETWORK_FEE_USD  = 0.05   # Comisión de red simulada (Solana ~$0.00025, pero incluye Jito tip)

# --- RAYDIUM DEX (para leer precios) ---
RAYDIUM_API = "https://api.raydium.io/v2/main/price"

# --- TELEGRAM ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID",   "")

# --- BASE DE DATOS LOCAL ---
DB_PATH = "data/paper_trades.db"

# --- LOGGING ---
LOG_LEVEL = "INFO"
LOG_FILE  = "logs/bot.log"

# --- PROGRAMAS DE SOLANA (DEX routers) ---
RAYDIUM_AMM_PROGRAM = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
PUMP_FUN_PROGRAM    = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
TOKEN_PROGRAM       = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
