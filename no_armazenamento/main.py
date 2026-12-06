"""
NÓ DE ARMAZENAMENTO (no1, no2, no3 - o mesmo código, configurado pelo ambiente)

Faz o papel do "DataNode" do HDFS:
  * guarda os arquivos de verdade, numa pasta própria (volume próprio);
  * a cada 2s manda HEARTBEAT ao coordenador com a lista do que tem;
  * copia réplicas DIRETO de outro nó quando o coordenador pede
    (o dado não passa pelo coordenador);
  * confere o sha256 de tudo que recebe (integridade).
"""

import asyncio
import hashlib
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from comum.banco import DADOS_DIR
from comum.logs import configurar

NOME = os.getenv("NOME", "no1")
URL_PUBLICA = os.getenv("URL_PUBLICA", "http://localhost:9001")
COORDENADOR_URL = os.getenv("COORDENADOR_URL", "http://localhost:8000")
INTERVALO_HEARTBEAT = float(os.getenv("INTERVALO_HEARTBEAT", "2"))
PASTA = Path(DADOS_DIR) / "blocos"
ID_VALIDO = re.compile(r"^arq_[0-9a-f]{10}$")      # impede "../../etc/passwd"

log = configurar(NOME)


def _caminho(aid: str) -> Path:
    if not ID_VALIDO.match(aid):
        raise HTTPException(400, "id de arquivo inválido")
    return PASTA / aid


def _inventario() -> tuple[list[str], int]:
    arquivos = [p for p in PASTA.iterdir() if p.is_file() and ID_VALIDO.match(p.name)]
    return [p.name for p in arquivos], sum(p.stat().st_size for p in arquivos)


_cache_hash: dict[str, tuple[int, int, str]] = {}    # id -> (mtime, tamanho, sha256)


def _hashes(ids: list[str]) -> dict[str, str]:
    """sha256 de cada arquivo guardado ("block scanner"). Só recalcula quando o
    arquivo muda (mtime/tamanho), então custa quase nada a cada heartbeat."""
    resultado = {}
    for aid in ids:
        try:
            st = (PASTA / aid).stat()
        except FileNotFoundError:
            continue
        guardado = _cache_hash.get(aid)
        if guardado and guardado[:2] == (st.st_mtime_ns, st.st_size):
            resultado[aid] = guardado[2]
        else:
            sha = hashlib.sha256((PASTA / aid).read_bytes()).hexdigest()
            _cache_hash[aid] = (st.st_mtime_ns, st.st_size, sha)
            resultado[aid] = sha
    for aid in set(_cache_hash) - set(ids):
        del _cache_hash[aid]
    return resultado


# "Derrubado" de mentira, para a demonstração sem terminal: o nó para de mandar
# heartbeat e recusa tudo (menos /admin e /saude), como se tivesse travado.
derrubado = False


def _gravar(aid: str, dados: bytes, sha_esperado: str):
    if hashlib.sha256(dados).hexdigest() != sha_esperado:
        raise HTTPException(422, "sha256 não confere: arquivo chegou corrompido")
    destino = _caminho(aid)
    temporario = destino.with_suffix(".tmp")
    temporario.write_bytes(dados)
    os.replace(temporario, destino)     # gravação atômica: ou o arquivo inteiro, ou nada


# ----------------------------------------------------------------------
async def enviar_heartbeats():
    conectado = None
    async with httpx.AsyncClient(timeout=3) as cliente:
        while True:
            if derrubado:
                await asyncio.sleep(INTERVALO_HEARTBEAT)
                continue
            arquivos, total = _inventario()
            try:
                r = await cliente.post(f"{COORDENADOR_URL}/nos/heartbeat", json={
                    "nome": NOME, "url": URL_PUBLICA, "arquivos": arquivos,
                    "hashes": _hashes(arquivos), "bytes": total})
                r.raise_for_status()
                if conectado is not True:
                    log.info("Conectado ao coordenador (%d arquivos guardados)", len(arquivos))
                conectado = True
                for aid in r.json().get("apagar", []):
                    _caminho(aid).unlink(missing_ok=True)
                    log.info("Coordenador mandou apagar %s (removido ou corrompido)", aid)
            except Exception as e:
                if conectado is not False:
                    log.warning("Coordenador inacessível (%s) - continuo tentando", type(e).__name__)
                conectado = False
            await asyncio.sleep(INTERVALO_HEARTBEAT)


@asynccontextmanager
async def ciclo_de_vida(app: FastAPI):
    PASTA.mkdir(parents=True, exist_ok=True)
    for tmp in PASTA.glob("*.tmp"):     # restos de uma gravação interrompida
        tmp.unlink()
    tarefa = asyncio.create_task(enviar_heartbeats())
    yield
    tarefa.cancel()


app = FastAPI(title=f"Nó de armazenamento {NOME}", lifespan=ciclo_de_vida)


@app.middleware("http")
async def simular_queda(request: Request, chamar):
    if derrubado and not request.url.path.startswith(("/admin", "/saude")):
        await asyncio.sleep(5)          # como um nó travado: não responde (o cliente dá timeout)
        return JSONResponse({"detail": f"{NOME} está fora do ar (simulado)"}, status_code=503)
    return await chamar(request)


app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


class Queda(BaseModel):
    derrubado: bool


@app.post("/admin/queda", tags=["demonstração"])
def definir_queda(q: Queda):
    """DEMONSTRAÇÃO: derruba/religa o nó sem precisar do terminal."""
    global derrubado
    derrubado = q.derrubado
    log.warning(">>> %s (simulado pelo painel)", "DERRUBADO" if derrubado else "RELIGADO")
    return {"no": NOME, "derrubado": derrubado}


@app.put("/blocos/{aid}")
async def guardar(aid: str, request: Request):
    dados = await request.body()
    _gravar(aid, dados, request.headers.get("X-Sha256", ""))
    log.info("Arquivo %s gravado (%d bytes) - enviado pelo coordenador", aid, len(dados))
    return {"no": NOME, "arquivo": aid, "bytes": len(dados)}


@app.get("/blocos/{aid}")
def ler(aid: str):
    caminho = _caminho(aid)
    if not caminho.exists():
        raise HTTPException(404, "não tenho esse arquivo")
    return FileResponse(caminho, media_type="application/octet-stream")


@app.delete("/blocos/{aid}")
def apagar(aid: str):
    caminho = _caminho(aid)
    existia = caminho.exists()
    caminho.unlink(missing_ok=True)
    if existia:
        log.info("Arquivo %s apagado", aid)
    return {"apagado": existia}


class PedidoReplica(BaseModel):
    arquivo_id: str
    sha256: str
    origem: str


@app.post("/replicar")
async def replicar(p: PedidoReplica):
    """Copia o arquivo DIRETO do nó de origem (comunicação nó a nó)."""
    async with httpx.AsyncClient(timeout=30) as cliente:
        try:
            r = await cliente.get(f"{p.origem}/blocos/{p.arquivo_id}")
            r.raise_for_status()
        except httpx.HTTPError as e:
            raise HTTPException(502, f"origem {p.origem} inacessível: {type(e).__name__}")
    _gravar(p.arquivo_id, r.content, p.sha256)
    log.info("Réplica de %s copiada de %s (%d bytes)", p.arquivo_id, p.origem, len(r.content))
    return {"no": NOME, "arquivo": p.arquivo_id, "bytes": len(r.content)}


@app.post("/admin/corromper/{aid}", tags=["demonstração"])
def corromper(aid: str):
    """DEMONSTRAÇÃO: estraga os bytes do arquivo neste nó, simulando um
    disco com defeito. O sha256 deixa de bater e o coordenador percebe."""
    caminho = _caminho(aid)
    if not caminho.exists():
        raise HTTPException(404, "não tenho esse arquivo")
    dados = bytearray(caminho.read_bytes())
    for i in range(min(len(dados), 16)):
        dados[i] ^= 0xFF
    caminho.write_bytes(bytes(dados))
    log.warning(">>> Arquivo %s CORROMPIDO de propósito (demonstração)", aid)
    return {"corrompido": aid}


@app.get("/blocos")
def listar():
    arquivos, total = _inventario()
    return {"no": NOME, "arquivos": arquivos, "bytes": total}


@app.get("/saude")
def saude():
    arquivos, total = _inventario()
    return {"servico": NOME, "ok": True, "derrubado": derrubado, "arquivos": len(arquivos),
            "bytes": total}
