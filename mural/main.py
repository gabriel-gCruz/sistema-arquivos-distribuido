"""
MURAL DE ATIVIDADES - porta 8202 - assina TODOS os eventos

Faz o papel de uma integração tipo "bot do Slack/Discord": cada evento do
sistema vira uma mensagem legível no mural. Não tem lógica de arquivos:
só reage aos webhooks. É o serviço usado para demonstrar retry, DLQ e
idempotência (botões erro/lento no painel).
"""

import asyncio
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from comum.banco import caminho, linhas, preparar, transacao
from comum.logs import configurar
from comum.receptor import ESQUEMA_IDEMPOTENCIA, Receptor, registrar_se_novo

log = configurar("mural")
DB = caminho("mural")
URL_PUBLICA = os.getenv("URL_PUBLICA", "http://localhost:8202")

EVENTOS = ["arquivo.enviado", "arquivo.replicado", "arquivo.verificado",
           "arquivo.removido", "no.online", "no.offline"]
receptor = Receptor("mural", f"{URL_PUBLICA}/webhooks", EVENTOS)

ESQUEMA = ESQUEMA_IDEMPOTENCIA + """
CREATE TABLE IF NOT EXISTS mensagens (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    evento_id TEXT NOT NULL,
    tipo      TEXT NOT NULL,
    texto     TEXT NOT NULL,
    recebida_em REAL NOT NULL
);
"""


def _texto(tipo: str, d: dict) -> str:
    if tipo == "arquivo.enviado":
        return f"Novo arquivo '{d['nome']}' ({d['tamanho']} bytes), guardado em {d['no']}"
    if tipo == "arquivo.replicado":
        return (f"'{d['nome']}' ganhou uma cópia em {d['destino']} "
                f"({d['replicas']}/{d['fator_replicacao']} réplicas)")
    if tipo == "arquivo.verificado":
        return f"Antivírus: '{d['nome']}' está {d['resultado'].upper()}"
    if tipo == "arquivo.removido":
        return f"'{d['nome']}' foi removido"
    if tipo == "no.offline" and d.get("removido"):
        return f"{d['no']} foi removido da rede (container apagado)"
    if tipo == "no.offline":
        return f"ALERTA: {d['no']} caiu! {len(d['arquivos_afetados'])} arquivo(s) afetados"
    if tipo == "no.online":
        return f"{d['no']} está online ({d['arquivos']} arquivos)"
    return tipo


@asynccontextmanager
async def ciclo_de_vida(app: FastAPI):
    preparar(DB, ESQUEMA)
    tarefa = asyncio.create_task(receptor.cadastrar())
    yield
    tarefa.cancel()


app = FastAPI(title="Mural", lifespan=ciclo_de_vida)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(receptor.router)


@app.post("/webhooks", tags=["webhooks"])
async def webhook(request: Request):
    evento = await receptor.receber(request)
    texto = _texto(evento["tipo"], evento["dados"])
    with transacao(DB) as c:
        if not registrar_se_novo(c, evento):
            c.execute("INSERT INTO mensagens (evento_id, tipo, texto, recebida_em) VALUES (?,?,?,?)",
                      (evento["id"], "duplicado",
                       f"(evento {evento['id']} chegou de novo e foi IGNORADO - idempotência)",
                       time.time()))
            log.info("Evento %s DUPLICADO - ignorado (idempotência)", evento["id"])
            return {"status": "duplicado_ignorado"}
        c.execute("INSERT INTO mensagens (evento_id, tipo, texto, recebida_em) VALUES (?, ?, ?, ?)",
                  (evento["id"], evento["tipo"], texto, time.time()))
    log.info("Mural: %s", texto)
    return {"status": "processado"}


@app.get("/mural")
def listar(limite: int = 40):
    with transacao(DB) as c:
        return linhas(c.execute("SELECT * FROM mensagens ORDER BY id DESC LIMIT ?", (limite,)))


@app.get("/saude", tags=["infra"])
def saude():
    return receptor.saude()
