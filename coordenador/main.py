"""
COORDENADOR do sistema de arquivos distribuído - porta 8000

Faz o papel do "NameNode" do HDFS / do índice central do Napster:
  * guarda os METADADOS (nome, tamanho, hash, onde estão as réplicas);
  * NÃO guarda os arquivos: eles ficam nos nós de armazenamento;
  * decide onde cada arquivo mora (hash HRW) e mantém as réplicas;
  * detecta nós caídos por heartbeat (ver zelador.py);
  * publica EVENTOS e avisa os assinantes por WEBHOOK (ver despachante.py);
  * serve o painel de acompanhamento em http://localhost:8000
"""

import asyncio
import hashlib
import json
import logging
import mimetypes
import os
import secrets
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from urllib.parse import quote

import httpx
from fastapi import FastAPI, Header, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, Field

from comum.banco import caminho, linhas, preparar, transacao
from comum.logs import configurar

from . import despachante, zelador
from .linha import ESQUEMA as ESQUEMA_LINHA
from .linha import DISTRIBUICAO, FALHAS, INTEGRIDADE, TOLERANCIA, WEBHOOK, registrar
from .zelador import (FATOR_REPLICACAO, TIMEOUT_HEARTBEAT, formatar_bytes, ordem_preferida,
                      publicar_evento)

log = configurar("coordenador")
DB = caminho("coordenador")
TOKEN_SERVICOS = os.getenv("TOKEN_SERVICOS", "token-interno")
TAMANHO_MAXIMO = 20 * 1024 * 1024
EVENTOS_VALIDOS = {"arquivo.enviado", "arquivo.replicado", "arquivo.verificado",
                   "arquivo.removido", "no.online", "no.offline"}

ESQUEMA = """
CREATE TABLE IF NOT EXISTS nos (
    nome             TEXT PRIMARY KEY,
    url              TEXT NOT NULL,
    status           TEXT NOT NULL,          -- online | offline
    ultimo_heartbeat REAL NOT NULL,
    bytes            INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS arquivos (
    id          TEXT PRIMARY KEY,
    nome        TEXT NOT NULL,
    tamanho     INTEGER NOT NULL,
    sha256      TEXT NOT NULL,
    tipo        TEXT NOT NULL,
    status      TEXT NOT NULL,               -- enviando | ativo | removido
    verificacao TEXT NOT NULL,               -- pendente | limpo | infectado
    detalhe     TEXT,
    criado_em   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS replicas (
    arquivo_id TEXT NOT NULL,
    no         TEXT NOT NULL,
    criada_em  REAL NOT NULL,
    PRIMARY KEY (arquivo_id, no)
);
CREATE TABLE IF NOT EXISTS assinaturas (
    id TEXT PRIMARY KEY, nome TEXT NOT NULL, url TEXT NOT NULL UNIQUE,
    eventos TEXT NOT NULL, segredo TEXT NOT NULL, criada_em REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS eventos (
    id TEXT PRIMARY KEY, tipo TEXT NOT NULL, payload TEXT NOT NULL, criado_em REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS entregas (       -- a "caixa de saída" (outbox) dos webhooks
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    evento_id          TEXT NOT NULL,
    assinatura_id      TEXT NOT NULL,
    status             TEXT NOT NULL,       -- pendente | entregue | falhou
    tentativas         INTEGER NOT NULL DEFAULT 0,
    proximo_envio      REAL NOT NULL,
    ultimo_status_http INTEGER,
    ultimo_erro        TEXT,
    entregue_em        REAL,
    criado_em          REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS tentativas (
    id INTEGER PRIMARY KEY AUTOINCREMENT, entrega_id INTEGER NOT NULL, numero INTEGER NOT NULL,
    quando REAL NOT NULL, status_http INTEGER, erro TEXT, duracao_ms INTEGER
);
CREATE INDEX IF NOT EXISTS ix_entregas_pendentes ON entregas(status, proximo_envio);
"""


@asynccontextmanager
async def ciclo_de_vida(app: FastAPI):
    preparar(DB, ESQUEMA + ESQUEMA_LINHA)
    with transacao(DB) as c:      # arquivos que ficaram pela metade se o coordenador caiu
        c.execute("DELETE FROM arquivos WHERE status='enviando'")
        # Período de tolerância: enquanto o coordenador esteve fora, ninguém conseguia
        # mandar heartbeat. Sem isto, todos os nós pareceriam mortos ao reiniciar.
        c.execute("UPDATE nos SET ultimo_heartbeat=? WHERE status='online'", (time.time(),))
    app.state.http = httpx.AsyncClient(timeout=5)
    parar = asyncio.Event()
    tarefas = [asyncio.create_task(despachante.executar(DB, parar)),
               asyncio.create_task(zelador.executar(DB, parar))]
    yield
    parar.set()
    await asyncio.gather(*tarefas)
    await app.state.http.aclose()


app = FastAPI(title="Coordenador - Sistema de Arquivos Distribuído", lifespan=ciclo_de_vida)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"],
                   allow_headers=["*"], expose_headers=["X-Servido-Por"])


def _nos_online(c) -> dict[str, str]:
    return {r["nome"]: r["url"] for r in c.execute("SELECT nome, url FROM nos WHERE status='online'")}


def _arquivo(c, aid: str):
    a = c.execute("SELECT * FROM arquivos WHERE id=?", (aid,)).fetchone()
    if a is None or a["status"] == "removido":
        raise HTTPException(404, "arquivo não encontrado")
    return dict(a)


# ======================================================================
# NÓS: heartbeat + reconciliação do inventário
# ======================================================================
class Heartbeat(BaseModel):
    nome: str
    url: str
    arquivos: list[str] = []
    hashes: dict[str, str] = {}     # sha256 atual de cada arquivo guardado no nó
    bytes: int = 0


@app.post("/nos/heartbeat", tags=["nós"])
def heartbeat(h: Heartbeat):
    """Chamado por cada nó a cada 2s. Além de dizer "estou vivo", o nó manda a
    lista do que tem guardado; o coordenador compara com o que esperava:
      * nó tem arquivo que não deveria (foi removido) -> manda apagar;
      * nó perdeu um arquivo que deveria ter -> tira a réplica da conta
        e o zelador faz uma nova cópia;
      * o sha256 de uma cópia não bate com o original (disco corrompeu)
        -> manda apagar a cópia estragada e o zelador recopia de uma boa.
    É a mesma ideia do "block scanner" do HDFS."""
    agora = time.time()
    with transacao(DB) as c:
        antes = c.execute("SELECT status FROM nos WHERE nome=?", (h.nome,)).fetchone()
        c.execute("INSERT INTO nos VALUES (?, ?, 'online', ?, ?) ON CONFLICT(nome) DO UPDATE SET "
                  "url=excluded.url, status='online', ultimo_heartbeat=excluded.ultimo_heartbeat, "
                  "bytes=excluded.bytes", (h.nome, h.url, agora, h.bytes))
        if antes is None or antes["status"] != "online":
            registrar(c, FALHAS, f"{h.nome} {'entrou na rede' if antes is None else 'VOLTOU'} "
                                 f"(heartbeat recebido, {len(h.arquivos)} arquivo(s) guardados)",
                      acao="no_entrou" if antes is None else "no_voltou", origem=h.nome)
            publicar_evento(c, "no.online", {"no": h.nome, "arquivos": len(h.arquivos)})

        estado = {r["id"]: dict(r) for r in c.execute("SELECT id, nome, status, sha256 FROM arquivos")}
        tem = set(h.arquivos)
        apagar = [aid for aid in tem if aid not in estado or estado[aid]["status"] == "removido"]
        for aid in tem:
            if aid not in estado or estado[aid]["status"] != "ativo":
                continue
            sha = h.hashes.get(aid)
            if sha and sha != estado[aid]["sha256"]:          # cópia estragada
                apagar.append(aid)
                if c.execute("DELETE FROM replicas WHERE arquivo_id=? AND no=?",
                             (aid, h.nome)).rowcount:
                    registrar(c, INTEGRIDADE, f"cópia de '{estado[aid]['nome']}' em {h.nome} está "
                                              f"CORROMPIDA (sha256 não bate com o original) → "
                                              f"apagada; será recopiada de uma cópia boa",
                              logging.ERROR, acao="corrompida", destino=h.nome, arquivo=aid)
                continue
            c.execute("INSERT OR IGNORE INTO replicas VALUES (?, ?, ?)", (aid, h.nome, agora))
        # réplicas recentes são ignoradas: o heartbeat pode ter saído antes da gravação terminar
        for r in c.execute("SELECT arquivo_id FROM replicas WHERE no=? AND criada_em < ?",
                           (h.nome, agora - 5)).fetchall():
            if r["arquivo_id"] not in tem:
                c.execute("DELETE FROM replicas WHERE arquivo_id=? AND no=?", (r["arquivo_id"], h.nome))
                nome = estado.get(r["arquivo_id"], {}).get("nome", r["arquivo_id"])
                registrar(c, INTEGRIDADE, f"{h.nome} não tem mais a réplica de '{nome}' "
                                          f"(dado perdido) → será recopiada", logging.WARNING,
                          acao="perdida", destino=h.nome, arquivo=r["arquivo_id"])
    return {"apagar": apagar}


@app.get("/nos", tags=["nós"])
def listar_nos():
    with transacao(DB) as c:
        return linhas(c.execute("SELECT * FROM nos ORDER BY nome"))


@app.delete("/nos/{nome}", tags=["nós"])
def descadastrar_no(nome: str):
    """Chamado pelo orquestrador quando um nó é REMOVIDO de vez (container apagado).
    O nó sai da lista e as cópias que estavam nele deixam de contar: o zelador
    recria essas cópias nos nós que sobraram."""
    with transacao(DB) as c:
        if c.execute("DELETE FROM nos WHERE nome=?", (nome,)).rowcount == 0:
            raise HTTPException(404, "nó não encontrado")
        copias = c.execute("DELETE FROM replicas WHERE no=?", (nome,)).rowcount
        registrar(c, DISTRIBUICAO, f"{nome} foi REMOVIDO da rede (container apagado). "
                                   f"{copias} cópia(s) que estavam nele serão recriadas nos outros nós",
                  logging.WARNING, acao="no_removido", origem=nome)
        publicar_evento(c, "no.offline", {"no": nome, "arquivos_afetados": [], "removido": True})
    return {"removido": nome, "copias_perdidas": copias}


# ======================================================================
# ARQUIVOS
# ======================================================================
@app.post("/arquivos", status_code=201, tags=["arquivos"])
async def enviar_arquivo(arquivo: UploadFile):
    """Upload. O coordenador escolhe o nó pelo hash e grava UMA cópia
    (resposta rápida). As outras réplicas são feitas em segundo plano pelo
    zelador: CONSISTÊNCIA EVENTUAL - por alguns instantes há só 1 cópia."""
    dados = await arquivo.read()
    if not dados:
        raise HTTPException(400, "arquivo vazio")
    if len(dados) > TAMANHO_MAXIMO:
        raise HTTPException(413, f"limite de {formatar_bytes(TAMANHO_MAXIMO)}")
    nome = Path(arquivo.filename or "sem-nome").name
    sha = hashlib.sha256(dados).hexdigest()
    tipo = arquivo.content_type or mimetypes.guess_type(nome)[0] or "application/octet-stream"
    aid = f"arq_{uuid.uuid4().hex[:10]}"

    with transacao(DB) as c:
        online = _nos_online(c)
        if not online:
            raise HTTPException(503, "nenhum nó de armazenamento online")
        c.execute("INSERT INTO arquivos VALUES (?, ?, ?, ?, ?, 'enviando', 'pendente', NULL, ?)",
                  (aid, nome, len(dados), sha, tipo, time.time()))

    ordem = ordem_preferida(aid, list(online))
    gravado_em, falhas = None, []
    for no in ordem:                      # tenta o preferido; se falhar, o próximo
        try:
            r = await app.state.http.put(f"{online[no]}/blocos/{aid}", content=dados,
                                         headers={"X-Sha256": sha})
            r.raise_for_status()
            gravado_em = no
            break
        except httpx.HTTPError as e:
            falhas.append(no)
            log.warning("Gravação de %s em %s falhou (%s)", nome, no, type(e).__name__)

    if gravado_em is None:
        with transacao(DB) as c:
            c.execute("DELETE FROM arquivos WHERE id=?", (aid,))
        raise HTTPException(503, "nenhum nó conseguiu gravar o arquivo")

    with transacao(DB) as c:
        c.execute("UPDATE arquivos SET status='ativo' WHERE id=?", (aid,))
        c.execute("INSERT OR IGNORE INTO replicas VALUES (?, ?, ?)", (aid, gravado_em, time.time()))
        if falhas:
            registrar(c, TOLERANCIA, f"gravação de '{nome}' falhou em {', '.join(falhas)} → "
                                     f"gravado no próximo da lista: {gravado_em}", logging.WARNING,
                      acao="upload_falhou", destino=falhas[0], arquivo=aid)
        registrar(c, DISTRIBUICAO, f"'{nome}' ({formatar_bytes(len(dados))}) gravado em "
                                   f"{gravado_em}. Ordem do hash HRW: {' > '.join(ordem)}. "
                                   f"Réplicas: 1/{FATOR_REPLICACAO}",
                  acao="upload", destino=gravado_em, arquivo=aid)
        publicar_evento(c, "arquivo.enviado", {"id": aid, "nome": nome, "tamanho": len(dados),
                                               "sha256": sha, "tipo": tipo, "no": gravado_em})
        return _arquivo(c, aid)


@app.get("/arquivos", tags=["arquivos"])
def listar_arquivos():
    with transacao(DB) as c:
        return linhas(c.execute("SELECT * FROM arquivos WHERE status='ativo' ORDER BY criado_em DESC"))


@app.get("/arquivos/{aid}/download", tags=["arquivos"])
async def baixar(aid: str):
    """Busca o arquivo numa réplica ONLINE. Se a réplica não responder ou
    estiver CORROMPIDA (sha256 diferente), tenta a próxima (failover)."""
    with transacao(DB) as c:
        a = _arquivo(c, aid)
        if a["verificacao"] == "infectado":
            raise HTTPException(403, f"download bloqueado pelo antivírus: {a['detalhe']}")
        online = _nos_online(c)
        donos = [r["no"] for r in c.execute("SELECT no FROM replicas WHERE arquivo_id=?", (aid,))]
    candidatos = ordem_preferida(aid, [n for n in donos if n in online])
    if not candidatos:
        raise HTTPException(503, "nenhuma réplica online no momento")

    for i, no in enumerate(candidatos):
        try:
            r = await app.state.http.get(f"{online[no]}/blocos/{aid}", timeout=3)
            r.raise_for_status()
        except httpx.HTTPError as e:
            with transacao(DB) as c:
                registrar(c, TOLERANCIA, f"download de '{a['nome']}': {no} não respondeu "
                                         f"({type(e).__name__}) → tentando a próxima réplica",
                          logging.WARNING, acao="falha_leitura", destino=no, arquivo=aid)
            continue
        if hashlib.sha256(r.content).hexdigest() != a["sha256"]:
            await _descartar_replica(aid, no, online[no], a["nome"])
            continue
        if i > 0:
            with transacao(DB) as c:
                registrar(c, TOLERANCIA, f"download de '{a['nome']}' servido por {no} "
                                         f"(failover após {i} réplica(s) com problema)",
                          acao="download_failover", origem=no, arquivo=aid)
        return Response(r.content, media_type=a["tipo"], headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(a['nome'])}",
            "X-Servido-Por": no})
    raise HTTPException(503, "nenhuma réplica íntegra respondeu")


async def _descartar_replica(aid: str, no: str, url: str, nome: str):
    """Réplica corrompida: apaga e tira da conta. O zelador recopia de uma boa."""
    try:
        await app.state.http.delete(f"{url}/blocos/{aid}")
    except httpx.HTTPError:
        pass
    with transacao(DB) as c:
        c.execute("DELETE FROM replicas WHERE arquivo_id=? AND no=?", (aid, no))
        registrar(c, INTEGRIDADE, f"réplica de '{nome}' em {no} está CORROMPIDA (sha256 não bate) "
                                  f"→ descartada; o download segue em outra réplica e o zelador "
                                  f"recopia", logging.ERROR, acao="corrompida", destino=no,
                  arquivo=aid)


@app.delete("/arquivos/{aid}", status_code=204, tags=["arquivos"])
async def remover(aid: str):
    with transacao(DB) as c:
        a = _arquivo(c, aid)
        online = _nos_online(c)
        donos = [r["no"] for r in c.execute("SELECT no FROM replicas WHERE arquivo_id=?", (aid,))]
        c.execute("UPDATE arquivos SET status='removido' WHERE id=?", (aid,))
        c.execute("DELETE FROM replicas WHERE arquivo_id=?", (aid,))
        registrar(c, DISTRIBUICAO, f"'{a['nome']}' removido. Cópias em {', '.join(donos) or '-'} "
                                   f"serão apagadas (nós offline apagam quando voltarem)",
                  acao="remocao", arquivo=aid)
        publicar_evento(c, "arquivo.removido", {"id": aid, "nome": a["nome"]})
    for no in donos:              # melhor esforço; quem não recebeu limpa no heartbeat
        if no in online:
            try:
                await app.state.http.delete(f"{online[no]}/blocos/{aid}")
            except httpx.HTTPError:
                pass


class Verificacao(BaseModel):
    resultado: Literal["limpo", "infectado"]
    detalhe: str = ""


@app.post("/arquivos/{aid}/verificacao", tags=["arquivos"])
def registrar_verificacao(aid: str, v: Verificacao, x_token: str = Header("")):
    """O antivírus chama aqui de volta depois de analisar o arquivo."""
    if not secrets.compare_digest(x_token, TOKEN_SERVICOS):
        raise HTTPException(401, "token inválido")
    with transacao(DB) as c:
        a = _arquivo(c, aid)
        if a["verificacao"] == v.resultado:
            return {"status": "sem mudança"}          # chamada repetida: idempotente
        c.execute("UPDATE arquivos SET verificacao=?, detalhe=? WHERE id=?",
                  (v.resultado, v.detalhe, aid))
        efeito = "download BLOQUEADO" if v.resultado == "infectado" else "liberado"
        registrar(c, WEBHOOK, f"antivírus analisou '{a['nome']}' em segundo plano (disparado pelo "
                              f"webhook arquivo.enviado): {v.resultado.upper()} → {efeito}",
                  logging.WARNING if v.resultado == "infectado" else logging.INFO,
                  acao=f"verificado_{v.resultado}", origem="antivirus", arquivo=aid)
        publicar_evento(c, "arquivo.verificado", {"id": aid, "nome": a["nome"],
                                                  "resultado": v.resultado, "detalhe": v.detalhe})
    return {"status": "registrado"}


# ======================================================================
# WEBHOOKS: assinaturas e entregas
# ======================================================================
class AssinaturaIn(BaseModel):
    nome: str = Field(examples=["mural"])
    url: str = Field(examples=["http://mural:8202/webhooks"])
    eventos: list[str] = Field(examples=[["arquivo.enviado"]])


@app.post("/assinaturas", status_code=201, tags=["webhooks"])
def cadastrar_assinatura(a: AssinaturaIn):
    """Cadastra (ou atualiza, se a URL já existir) um assinante e devolve o
    segredo que ele usa para validar as assinaturas HMAC."""
    invalidos = set(a.eventos) - EVENTOS_VALIDOS
    if invalidos or not a.eventos:
        raise HTTPException(422, f"eventos inválidos: {sorted(invalidos)}. "
                                 f"Válidos: {sorted(EVENTOS_VALIDOS)}")
    with transacao(DB) as c:
        existente = c.execute("SELECT id, segredo FROM assinaturas WHERE url=?", (a.url,)).fetchone()
        if existente:
            c.execute("UPDATE assinaturas SET nome=?, eventos=? WHERE id=?",
                      (a.nome, json.dumps(a.eventos), existente["id"]))
            aid, segredo = existente["id"], existente["segredo"]
        else:
            aid, segredo = f"sub_{uuid.uuid4().hex[:8]}", f"whsec_{secrets.token_hex(24)}"
            c.execute("INSERT INTO assinaturas VALUES (?, ?, ?, ?, ?, ?)",
                      (aid, a.nome, a.url, json.dumps(a.eventos), segredo, time.time()))
            registrar(c, WEBHOOK, f"'{a.nome}' assinou {', '.join(a.eventos)} "
                                  f"(recebeu um segredo exclusivo para validar as mensagens)",
                      acao="assinatura", origem=a.nome)
    return {"id": aid, "nome": a.nome, "url": a.url, "eventos": a.eventos, "segredo": segredo}


@app.get("/assinaturas", tags=["webhooks"])
def listar_assinaturas():
    with transacao(DB) as c:
        r = linhas(c.execute("SELECT id, nome, url, eventos, criada_em FROM assinaturas ORDER BY nome"))
    for a in r:
        a["eventos"] = json.loads(a["eventos"])
    return r


def _entregas(c, limite: int, status: str | None = None):
    filtro, params = ("WHERE e.status = ?", [status]) if status else ("", [])
    return linhas(c.execute(f"""
        SELECT e.*, ev.tipo, a.nome AS assinante
          FROM entregas e
          JOIN eventos ev    ON ev.id = e.evento_id
          JOIN assinaturas a ON a.id  = e.assinatura_id
          {filtro}
         ORDER BY e.id DESC LIMIT ?""", [*params, limite]))


@app.get("/entregas", tags=["webhooks"])
def listar_entregas(status: str | None = None, limite: int = 100):
    with transacao(DB) as c:
        return _entregas(c, limite, status)


@app.get("/entregas/{eid}/tentativas", tags=["webhooks"])
def historico_tentativas(eid: int):
    with transacao(DB) as c:
        return linhas(c.execute("SELECT * FROM tentativas WHERE entrega_id=? ORDER BY numero", (eid,)))


@app.post("/entregas/{eid}/reenviar", tags=["webhooks"])
def reenviar(eid: int):
    """* FALHOU (DLQ): volta para a fila, do zero.
    * ENTREGUE: manda o MESMO evento de novo - demonstra a idempotência do receptor."""
    agora = time.time()
    with transacao(DB) as c:
        e = c.execute("SELECT e.*, a.nome FROM entregas e JOIN assinaturas a "
                      "ON a.id = e.assinatura_id WHERE e.id=?", (eid,)).fetchone()
        if e is None:
            raise HTTPException(404, "entrega não encontrada")
        if e["status"] == "falhou":
            c.execute("UPDATE entregas SET status='pendente', tentativas=0, proximo_envio=?, "
                      "ultimo_erro=NULL WHERE id=?", (agora, eid))
            registrar(c, WEBHOOK, f"entrega #{eid} para {e['nome']} saiu da DLQ e voltou para a fila")
            return {"entrega_id": eid, "acao": "recolocada na fila"}
        if e["status"] == "entregue":
            cur = c.execute("INSERT INTO entregas (evento_id, assinatura_id, status, proximo_envio, "
                            "criado_em) VALUES (?, ?, 'pendente', ?, ?)",
                            (e["evento_id"], e["assinatura_id"], agora, agora))
            registrar(c, WEBHOOK, f"evento {e['evento_id']} reenviado DE PROPÓSITO para "
                                  f"{e['nome']} (duplicata) - o receptor deve ignorar",
                      acao="duplicata", destino=e["nome"])
            return {"entrega_id": cur.lastrowid, "acao": "duplicata enviada"}
        raise HTTPException(409, "entrega ainda está pendente")


# ======================================================================
# PAINEL
# ======================================================================
@app.get("/estado", tags=["painel"])
def estado():
    """Tudo o que o painel precisa, numa chamada só."""
    with transacao(DB) as c:
        nos = linhas(c.execute("SELECT * FROM nos ORDER BY nome"))
        status_no = {n["nome"]: n["status"] for n in nos}
        replicas: dict[str, list] = {}
        for r in c.execute("SELECT arquivo_id, no FROM replicas ORDER BY no"):
            replicas.setdefault(r["arquivo_id"], []).append(
                {"no": r["no"], "online": status_no.get(r["no"]) == "online"})
        arquivos = linhas(c.execute("SELECT * FROM arquivos WHERE status='ativo' "
                                    "ORDER BY criado_em DESC LIMIT 50"))
        for a in arquivos:
            a["replicas"] = replicas.get(a["id"], [])
            a["vivas"] = sum(r["online"] for r in a["replicas"])
        for n in nos:
            n["arquivos"] = sum(1 for lst in replicas.values() for r in lst if r["no"] == n["nome"])
        return {
            "agora": time.time(),
            "fator_replicacao": FATOR_REPLICACAO,
            "timeout_heartbeat": TIMEOUT_HEARTBEAT,
            "nos": nos,
            "arquivos": arquivos,
            "linha_do_tempo": linhas(c.execute(
                "SELECT * FROM linha_do_tempo ORDER BY id DESC LIMIT 60")),
            "entregas": _entregas(c, 40),
        }


@app.get("/saude", tags=["infra"])
def saude():
    return {"servico": "coordenador", "ok": True}


@app.get("/", include_in_schema=False)
def painel():
    return FileResponse(Path(__file__).parent / "static" / "painel.html")
