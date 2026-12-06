"""
Assinatura HMAC-SHA256 dos webhooks.

Quem envia (gateway) calcula:
    assinatura = HMAC_SHA256(segredo, f"{timestamp}.{corpo}")
e manda no cabeçalho:
    X-Webhook-Assinatura: t=<timestamp>,v1=<assinatura em hex>

Quem recebe recalcula com o MESMO segredo (combinado no cadastro) e compara.
Isso garante:
  * AUTENTICIDADE: só quem conhece o segredo consegue gerar a assinatura;
  * INTEGRIDADE: qualquer byte alterado no corpo muda a assinatura;
  * PROTEÇÃO CONTRA REPLAY: assinaturas com timestamp velho são rejeitadas.
"""

import hashlib
import hmac
import time

TOLERANCIA_SEGUNDOS = 300   # 5 minutos


def _calcular(segredo: str, timestamp: int, corpo: bytes) -> str:
    mensagem = f"{timestamp}.".encode() + corpo
    return hmac.new(segredo.encode(), mensagem, hashlib.sha256).hexdigest()


def assinar(segredo: str, corpo: bytes, timestamp: int | None = None) -> str:
    timestamp = timestamp or int(time.time())
    return f"t={timestamp},v1={_calcular(segredo, timestamp, corpo)}"


def verificar(segredo: str, corpo: bytes, cabecalho: str,
              tolerancia: int = TOLERANCIA_SEGUNDOS) -> bool:
    try:
        partes = dict(p.split("=", 1) for p in cabecalho.split(","))
        timestamp = int(partes["t"])
        recebida = partes["v1"]
    except (ValueError, KeyError):
        return False
    if abs(time.time() - timestamp) > tolerancia:
        return False
    # compare_digest leva o mesmo tempo para qualquer entrada (evita timing attack)
    return hmac.compare_digest(_calcular(segredo, timestamp, corpo), recebida)
