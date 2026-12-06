"""
Ataque simulado: alguém tenta mandar um webhook FALSO para o mural,
fingindo ser o coordenador ("o nó 1 caiu!" sem ter caído nada).

Como o atacante não conhece o segredo, a assinatura HMAC não bate e o
mural responde 401 - nada é registrado.

Uso:  python scripts/webhook_falso.py [url_do_mural]
(só usa a biblioteca padrão do Python)
"""

import hashlib
import hmac
import json
import sys
import time
import urllib.error
import urllib.request

URL = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8202") + "/webhooks"

evento = {"id": "evt_falso_123", "tipo": "no.offline", "criado_em": time.time(),
          "dados": {"no": "no1", "arquivos_afetados": ["tudo.zip"]}}
corpo = json.dumps(evento).encode()


def enviar(descricao, cabecalho):
    req = urllib.request.Request(URL, data=corpo, method="POST", headers={
        "Content-Type": "application/json", **cabecalho})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            print(f"  {descricao:<42} -> HTTP {r.status}  (!!! aceito)")
    except urllib.error.HTTPError as e:
        print(f"  {descricao:<42} -> HTTP {e.code}  {e.read().decode()}")


print(f"Enviando webhooks falsos para {URL}\n")
enviar("1) sem assinatura", {})
ts = int(time.time())
chute = hmac.new(b"segredo-chutado", f"{ts}.".encode() + corpo, hashlib.sha256).hexdigest()
enviar("2) assinatura com segredo errado", {"X-Webhook-Assinatura": f"t={ts},v1={chute}"})
enviar("3) assinatura antiga (replay de 1 hora)", {"X-Webhook-Assinatura": f"t={ts - 3600},v1={chute}"})
print("\nConfira no painel: o mural NÃO mostra o alerta falso.")
