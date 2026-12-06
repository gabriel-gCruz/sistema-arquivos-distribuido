"""
Lado RECEPTOR dos webhooks (usado pelo antivírus e pelo mural).

Responsabilidades:
  1. CADASTRO: ao iniciar, o serviço se cadastra no coordenador informando a
     URL onde quer receber os eventos e quais eventos lhe interessam. O
     coordenador devolve um SEGREDO exclusivo, usado para validar as
     assinaturas. Se o coordenador estiver fora do ar, tenta de novo com
     espera crescente.
  2. VALIDAÇÃO: cada webhook recebido tem a assinatura HMAC conferida.
  3. IDEMPOTÊNCIA: cada evento tem um id único; se o mesmo evento chegar
     duas vezes (o coordenador reenviou porque não recebeu a confirmação),
     o efeito é aplicado só uma vez.
  4. SIMULAÇÃO DE FALHAS (para a demonstração): POST /admin/falha muda o
     serviço para responder com erro 500 ou demorar mais que o timeout.
"""

import asyncio
import json
import logging
import os
import time
from typing import Literal

import httpx
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from .assinatura import verificar

ESQUEMA_IDEMPOTENCIA = """
CREATE TABLE IF NOT EXISTS eventos_processados (
    evento_id   TEXT PRIMARY KEY,
    tipo        TEXT NOT NULL,
    recebido_em REAL NOT NULL
);
"""


def registrar_se_novo(conn, evento: dict) -> bool:
    """Marca o evento como processado. Devolve False se ele JÁ tinha sido
    processado. Deve rodar na MESMA transação que aplica o efeito do evento:
    ou as duas coisas ficam gravadas, ou nenhuma."""
    cur = conn.execute(
        "INSERT OR IGNORE INTO eventos_processados VALUES (?, ?, ?)",
        (evento["id"], evento["tipo"], time.time()))
    return cur.rowcount == 1


class ModoFalha(BaseModel):
    modo: Literal["normal", "erro", "lento"]


class Receptor:
    def __init__(self, nome: str, url_webhook: str, eventos: list[str]):
        self.nome = nome
        self.url_webhook = url_webhook
        self.eventos = eventos
        self.coordenador_url = os.getenv("COORDENADOR_URL", "http://localhost:8000")
        self.segredo: str | None = None
        self.modo_falha = "normal"
        self.log = logging.getLogger(nome)

        self.router = APIRouter(prefix="/admin", tags=["simulação de falhas"])
        self.router.add_api_route("/falha", self._ver_falha, methods=["GET"])
        self.router.add_api_route("/falha", self._definir_falha, methods=["POST"])

    # ------------------------------------------------------------------
    async def cadastrar(self):
        """Roda em segundo plano até conseguir se cadastrar no coordenador."""
        espera = 1.0
        while True:
            try:
                async with httpx.AsyncClient(timeout=5) as cliente:
                    r = await cliente.post(f"{self.coordenador_url}/assinaturas", json={
                        "nome": self.nome, "url": self.url_webhook, "eventos": self.eventos})
                    r.raise_for_status()
                self.segredo = r.json()["segredo"]
                self.log.info("Cadastrado no coordenador: %s -> %s", self.eventos, self.url_webhook)
                return
            except Exception as e:                       # coordenador ainda subindo / fora do ar
                self.log.warning("Coordenador indisponível (%s). Nova tentativa em %.0fs",
                                 type(e).__name__, espera)
                await asyncio.sleep(espera)
                espera = min(espera * 2, 10)

    # ------------------------------------------------------------------
    async def receber(self, request: Request) -> dict:
        """Valida o webhook e devolve o evento (dict). Lança HTTPException
        se algo estiver errado - o coordenador entende o erro e tenta de novo."""
        tentativa = request.headers.get("X-Webhook-Tentativa", "?")
        corpo = await request.body()

        if self.modo_falha == "erro":
            self.log.warning("Simulando falha: respondendo 500 (tentativa %s)", tentativa)
            raise HTTPException(500, "falha simulada")

        if self.segredo is None:
            raise HTTPException(503, "serviço ainda não cadastrado no coordenador")
        if not verificar(self.segredo, corpo, request.headers.get("X-Webhook-Assinatura", "")):
            self.log.error("ASSINATURA INVÁLIDA - webhook rejeitado (origem %s)",
                           request.client.host if request.client else "?")
            raise HTTPException(401, "assinatura inválida")

        if self.modo_falha == "lento":
            # O coordenador desiste em 3s (timeout), mas ESTE serviço continua e
            # processa o evento depois de 10s. O coordenador vai reenviar e o
            # evento chegará DUPLICADO -> a idempotência evita efeito em dobro.
            self.log.warning("Simulando lentidão: demorando 10s (tentativa %s)", tentativa)
            await asyncio.sleep(10)
            self.log.warning("...terminou de processar após 10s (o coordenador já tinha desistido)")

        evento = json.loads(corpo)
        self.log.info("Webhook recebido: %s (evento %s, tentativa %s)",
                      evento["tipo"], evento["id"], tentativa)
        return evento

    # ------------------------------------------------------------------
    async def _ver_falha(self):
        return {"modo": self.modo_falha}

    async def _definir_falha(self, corpo: ModoFalha):
        self.modo_falha = corpo.modo
        self.log.warning(">>> Modo de falha alterado para: %s", corpo.modo.upper())
        return {"modo": self.modo_falha}

    def saude(self) -> dict:
        return {"servico": self.nome, "cadastrado": self.segredo is not None,
                "modo_falha": self.modo_falha}
