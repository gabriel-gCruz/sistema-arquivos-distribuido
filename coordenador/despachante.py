"""
DESPACHANTE de webhooks (roda dentro do coordenador, em segundo plano).

Padrão "Transactional Outbox":
  quando algo acontece (arquivo enviado, nó caiu...), o coordenador grava
  NA MESMA TRANSAÇÃO a mudança de estado, o evento e uma linha em `entregas`
  para cada assinante. Este laço lê as entregas pendentes e faz o HTTP POST.
  Assim nenhum evento se perde, mesmo que o coordenador reinicie no meio.

Tolerância a falhas:
  * resposta 2xx ............ entregue
  * 5xx / timeout / sem rede  falha TRANSITÓRIA -> tenta de novo com
                              backoff exponencial: 2s, 4s, 8s, 16s, 32s...
  * 4xx (exceto 408 e 429) .. falha PERMANENTE (ex.: assinatura recusada);
                              repetir não resolve -> vai direto para a DLQ
  * esgotou MAX_TENTATIVAS .. vai para a DLQ ("dead letter queue", status
                              'falhou'), de onde pode ser reenviado à mão.
"""

import asyncio
import json
import logging
import os
import time

import httpx

from comum.assinatura import assinar
from comum.banco import linhas, transacao

from .linha import WEBHOOK, registrar

MAX_TENTATIVAS = int(os.getenv("MAX_TENTATIVAS", "6"))
BACKOFF_BASE = float(os.getenv("BACKOFF_BASE", "2"))      # segundos
TIMEOUT_ENVIO = float(os.getenv("TIMEOUT_ENVIO", "3"))    # segundos
INTERVALO_VARREDURA = 0.5

log = logging.getLogger("coordenador")


def atraso(tentativa: int) -> float:
    """Backoff exponencial: tentativa 1 -> 2s, 2 -> 4s, 3 -> 8s ..."""
    return BACKOFF_BASE * 2 ** (tentativa - 1)


def _buscar_lote(db: str) -> list[dict]:
    with transacao(db) as c:
        return linhas(c.execute("""
            SELECT e.id, e.tentativas, ev.id AS evento_id, ev.tipo, ev.payload,
                   ev.criado_em, a.url, a.segredo, a.nome
              FROM entregas e
              JOIN eventos ev    ON ev.id = e.evento_id
              JOIN assinaturas a ON a.id  = e.assinatura_id
             WHERE e.status = 'pendente' AND e.proximo_envio <= ?
             ORDER BY e.proximo_envio
             LIMIT 20""", (time.time(),)))


async def _entregar(db: str, cliente: httpx.AsyncClient, e: dict):
    tentativa = e["tentativas"] + 1
    envelope = {"id": e["evento_id"], "tipo": e["tipo"], "criado_em": e["criado_em"],
                "dados": json.loads(e["payload"])}
    corpo = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode()
    cabecalhos = {
        "Content-Type": "application/json",
        "X-Webhook-Id": e["evento_id"],
        "X-Webhook-Evento": e["tipo"],
        "X-Webhook-Tentativa": str(tentativa),
        "X-Webhook-Assinatura": assinar(e["segredo"], corpo),   # nova a cada tentativa
    }

    inicio = time.monotonic()
    codigo, erro = None, None
    try:
        r = await cliente.post(e["url"], content=corpo, headers=cabecalhos)
        codigo = r.status_code
        if not 200 <= codigo < 300:
            erro = f"HTTP {codigo}: {r.text[:100]}"
    except httpx.TimeoutException:
        erro = f"timeout (sem resposta em {TIMEOUT_ENVIO:g}s)"
    except httpx.HTTPError as ex:
        erro = f"{type(ex).__name__}: {str(ex)[:100] or 'serviço inacessível'}"
    duracao_ms = int((time.monotonic() - inicio) * 1000)

    permanente = codigo is not None and 400 <= codigo < 500 and codigo not in (408, 429)
    agora = time.time()
    rotulo = f"{e['tipo']} → {e['nome']}"

    with transacao(db) as c:
        c.execute("INSERT INTO tentativas (entrega_id, numero, quando, status_http, erro, "
                  "duracao_ms) VALUES (?, ?, ?, ?, ?, ?)",
                  (e["id"], tentativa, agora, codigo, erro, duracao_ms))
        if erro is None:
            c.execute("UPDATE entregas SET status='entregue', tentativas=?, ultimo_status_http=?, "
                      "ultimo_erro=NULL, entregue_em=? WHERE id=?",
                      (tentativa, codigo, agora, e["id"]))
            if tentativa > 1:
                registrar(c, WEBHOOK, f"{rotulo} ENTREGUE na tentativa {tentativa} "
                                      f"(o retry resolveu a falha)", acao="webhook_recuperado", destino=e["nome"])
            else:
                log.info("Webhook %s entregue em %dms", rotulo, duracao_ms)
        elif permanente or tentativa >= MAX_TENTATIVAS:
            c.execute("UPDATE entregas SET status='falhou', tentativas=?, ultimo_status_http=?, "
                      "ultimo_erro=? WHERE id=?", (tentativa, codigo, erro, e["id"]))
            motivo = "erro permanente, não adianta repetir" if permanente else \
                     f"{tentativa} tentativas esgotadas"
            registrar(c, WEBHOOK, f"{rotulo} foi para a DLQ ({motivo}): {erro}", logging.ERROR,
                      acao="webhook_dlq", destino=e["nome"])
        else:
            proximo = agora + atraso(tentativa)
            c.execute("UPDATE entregas SET tentativas=?, ultimo_status_http=?, ultimo_erro=?, "
                      "proximo_envio=? WHERE id=?",
                      (tentativa, codigo, erro, proximo, e["id"]))
            registrar(c, WEBHOOK, f"{rotulo} falhou na tentativa {tentativa}/{MAX_TENTATIVAS} "
                                  f"({erro}). Nova tentativa em {atraso(tentativa):.0f}s "
                                  f"(backoff exponencial)", logging.WARNING,
                      acao="webhook_falha", destino=e["nome"])


async def executar(db: str, parar: asyncio.Event):
    log.info("Despachante de webhooks iniciado (máx. %d tentativas, backoff %gs, timeout %gs)",
             MAX_TENTATIVAS, BACKOFF_BASE, TIMEOUT_ENVIO)
    async with httpx.AsyncClient(timeout=TIMEOUT_ENVIO) as cliente:
        while not parar.is_set():
            try:
                lote = _buscar_lote(db)
                if lote:   # envia em paralelo para os assinantes
                    await asyncio.gather(*(_entregar(db, cliente, e) for e in lote))
            except Exception:
                log.exception("Erro no despachante")
            try:
                await asyncio.wait_for(parar.wait(), INTERVALO_VARREDURA)
            except asyncio.TimeoutError:
                pass
