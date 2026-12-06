"""
ANTIVÍRUS - porta 8201 - assinante do webhook "arquivo.enviado"

Mostra o uso clássico de webhook: um evento num sistema DISPARA um
processamento assíncrono em outro (como GitHub -> CI, ou upload -> gerar
miniatura). O fluxo:

  1. chega o webhook "arquivo.enviado"
  2. o antivírus responde 200 NA HORA (webhook não deve esperar trabalho longo)
  3. em segundo plano, baixa o arquivo do coordenador e procura a assinatura
  4. chama o coordenador de volta com o resultado (limpo / infectado)

Se o antivírus reiniciar no meio, as análises pendentes estão no banco e
são retomadas.

A "assinatura de vírus" é um texto inventado (ASSINATURA_VIRUS), para não
disparar o antivírus de verdade do computador como aconteceria com o EICAR.
"""

import asyncio
import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from comum.banco import caminho, linhas, preparar, transacao
from comum.logs import configurar
from comum.receptor import ESQUEMA_IDEMPOTENCIA, Receptor, registrar_se_novo

log = configurar("antivirus")
DB = caminho("antivirus")
URL_PUBLICA = os.getenv("URL_PUBLICA", "http://localhost:8201")
TOKEN_SERVICOS = os.getenv("TOKEN_SERVICOS", "token-interno")
TEMPO_ANALISE = float(os.getenv("TEMPO_ANALISE", "3"))
ASSINATURA_VIRUS = b"VIRUS-DE-TESTE-SISTEMAS-DISTRIBUIDOS"

receptor = Receptor("antivirus", f"{URL_PUBLICA}/webhooks", ["arquivo.enviado"])

ESQUEMA = ESQUEMA_IDEMPOTENCIA + """
CREATE TABLE IF NOT EXISTS analises (
    arquivo_id TEXT PRIMARY KEY,
    nome       TEXT NOT NULL,
    status     TEXT NOT NULL,      -- analisando | limpo | infectado | erro
    detalhe    TEXT,
    inicio     REAL NOT NULL,
    fim        REAL
);
"""


async def analisar(arquivo_id: str, nome: str):
    await asyncio.sleep(TEMPO_ANALISE)            # "varredura demorada"
    url = receptor.coordenador_url
    espera = 1.0
    for tentativa in range(1, 7):                 # o coordenador pode estar fora: tenta de novo
        try:
            async with httpx.AsyncClient(timeout=10) as cliente:
                r = await cliente.get(f"{url}/arquivos/{arquivo_id}/download")
                if r.status_code == 404:          # removido antes da análise
                    resultado, detalhe = None, "arquivo removido antes da análise"
                else:
                    r.raise_for_status()
                    infectado = ASSINATURA_VIRUS in r.content
                    resultado = "infectado" if infectado else "limpo"
                    detalhe = ("assinatura de vírus de teste encontrada" if infectado
                               else f"{len(r.content)} bytes verificados")
                    servido = r.headers.get("X-Servido-Por", "?")
                    log.info("'%s' baixado de %s e analisado: %s", nome, servido, resultado.upper())
                    v = await cliente.post(f"{url}/arquivos/{arquivo_id}/verificacao",
                                           headers={"X-Token": TOKEN_SERVICOS},
                                           json={"resultado": resultado, "detalhe": detalhe})
                    v.raise_for_status()
            break
        except httpx.HTTPError as e:
            log.warning("Análise de '%s': coordenador indisponível (%s), tentativa %d",
                        nome, type(e).__name__, tentativa)
            await asyncio.sleep(espera)
            espera *= 2
    else:
        resultado, detalhe = "erro", "coordenador inacessível"

    with transacao(DB) as c:
        c.execute("UPDATE analises SET status=?, detalhe=?, fim=? WHERE arquivo_id=?",
                  (resultado or "cancelada", detalhe, time.time(), arquivo_id))


@asynccontextmanager
async def ciclo_de_vida(app: FastAPI):
    preparar(DB, ESQUEMA)
    tarefa = asyncio.create_task(receptor.cadastrar())
    with transacao(DB) as c:                      # retoma o que ficou pela metade
        for a in c.execute("SELECT arquivo_id, nome FROM analises WHERE status='analisando'"):
            log.info("Retomando análise de '%s'", a["nome"])
            asyncio.create_task(analisar(a["arquivo_id"], a["nome"]))
    yield
    tarefa.cancel()


app = FastAPI(title="Antivírus", lifespan=ciclo_de_vida)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(receptor.router)


@app.post("/webhooks", tags=["webhooks"])
async def webhook(request: Request):
    evento = await receptor.receber(request)
    d = evento["dados"]
    with transacao(DB) as c:
        if not registrar_se_novo(c, evento):
            log.info("Evento %s DUPLICADO - análise não repetida (idempotência)", evento["id"])
            return {"status": "duplicado_ignorado"}
        c.execute("INSERT OR IGNORE INTO analises VALUES (?, ?, 'analisando', NULL, ?, NULL)",
                  (d["id"], d["nome"], time.time()))
    asyncio.create_task(analisar(d["id"], d["nome"]))
    log.info("Análise de '%s' agendada - respondendo 200 já (processamento assíncrono)", d["nome"])
    return {"status": "aceito"}


@app.get("/analises")
def listar(limite: int = 30):
    with transacao(DB) as c:
        return linhas(c.execute("SELECT * FROM analises ORDER BY inicio DESC LIMIT ?", (limite,)))


@app.get("/saude", tags=["infra"])
def saude():
    return receptor.saude()
