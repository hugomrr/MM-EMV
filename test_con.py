import requests
try:
    r = requests.get("https://api.helius.xyz/v0/health")
    print(f"Estado Helius: {r.status_code} - {r.text}")
except Exception as e:
    print(f"Error de conexión: {e}")