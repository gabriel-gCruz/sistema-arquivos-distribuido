"""
ORQUESTRADOR - porta 8300

Cria e remove NÓS DE ARMAZENAMENTO em tempo de execução, para o painel ter
os botões "+ Adicionar nó" e "Remover". Faz o papel (bem simplificado) de um
orquestrador como o Kubernetes ou o Docker Swarm: sobe uma nova instância do
mesmo serviço, e ela se junta ao sistema sozinha (heartbeat -> cadastro ->
rebalanceamento).

Fala com o Docker pela API HTTP do próprio Docker, no socket
/var/run/docker.sock (montado no docker-compose.yml).

ATENÇÃO: quem acessa o docker.sock controla o Docker da máquina inteira.
Aceitável numa demonstração local; nunca exponha isso num servidor real.
"""

import asyncio
import os
import re

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from comum.logs import configurar

log = configurar("orquestrador")
COORDENADOR_URL = os.getenv("COORDENADOR_URL", "http://coordenador:8000")
SOCKET = os.getenv("DOCKER_SOCKET", "/var/run/docker.sock")
MAX_NOS = int(os.getenv("MAX_NOS", "8"))
NOME_NO = re.compile(r"^no(\d+)$")
trava = asyncio.Lock()          # um "adicionar/remover" por vez

app = FastAPI(title="Orquestrador de nós")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def _docker() -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=SOCKET),
                             base_url="http://docker", timeout=30)


async def _contexto(d: httpx.AsyncClient) -> dict:
    """Descobre imagem, projeto e rede olhando o PRÓPRIO container
    (assim funciona mesmo se a pasta do projeto tiver outro nome)."""
    r = await d.get(f"/containers/{os.environ['HOSTNAME']}/json")
    r.raise_for_status()
    info = r.json()
    return {"imagem": info["Config"]["Image"],
            "projeto": info["Config"]["Labels"].get("com.docker.compose.project", "arquivos"),
            "rede": next(iter(info["NetworkSettings"]["Networks"]))}


async def _containers_de_nos(d: httpx.AsyncClient, projeto: str) -> dict[str, dict]:
    filtro = '{"label":["com.docker.compose.project=%s"]}' % projeto
    r = await d.get("/containers/json", params={"all": "true", "filters": filtro})
    r.raise_for_status()
    nos = {}
    for c in r.json():
        servico = c["Labels"].get("com.docker.compose.service", "")
        if NOME_NO.match(servico):
            nos[servico] = {"id": c["Id"], "estado": c["State"],
                            "criado_pelo_painel": c["Labels"].get("criado-por") == "orquestrador"}
    return nos


@app.get("/nos")
async def listar():
    async with _docker() as d:
        ctx = await _contexto(d)
        return await _containers_de_nos(d, ctx["projeto"])


@app.post("/nos", status_code=201)
async def adicionar():
    async with trava, _docker() as d:
        ctx = await _contexto(d)
        existentes = await _containers_de_nos(d, ctx["projeto"])
        livres = [n for n in range(1, MAX_NOS + 1) if f"no{n}" not in existentes]
        if not livres:
            raise HTTPException(409, f"limite de {MAX_NOS} nós atingido")
        numero = livres[0]
        no, porta = f"no{numero}", 8100 + numero
        corpo = {
            "Image": ctx["imagem"],
            "Cmd": ["uvicorn", "no_armazenamento.main:app", "--host", "0.0.0.0",
                    "--port", "9000", "--no-access-log"],
            "Env": [f"NOME={no}", f"URL_PUBLICA=http://{no}:9000",
                    f"COORDENADOR_URL={COORDENADOR_URL}"],
            # etiquetas do Compose: o container aparece no "docker compose ps" do projeto
            # e é apagado pelo "docker compose down --remove-orphans"
            "Labels": {"com.docker.compose.project": ctx["projeto"],
                       "com.docker.compose.service": no,
                       "com.docker.compose.container-number": "1",
                       "com.docker.compose.oneoff": "False",
                       "criado-por": "orquestrador"},
            "ExposedPorts": {"9000/tcp": {}},
            "HostConfig": {"PortBindings": {"9000/tcp": [{"HostPort": str(porta)}]},
                           "RestartPolicy": {"Name": "unless-stopped"}},
            "NetworkingConfig": {"EndpointsConfig": {ctx["rede"]: {"Aliases": [no]}}},
        }
        r = await d.post("/containers/create", params={"name": f"{ctx['projeto']}-{no}-1"}, json=corpo)
        if r.status_code >= 400:
            raise HTTPException(502, f"Docker recusou criar o container: {r.text[:200]}")
        cid = r.json()["Id"]
        r = await d.post(f"/containers/{cid}/start")
        if r.status_code >= 400:
            await d.delete(f"/containers/{cid}", params={"force": "true"})
            raise HTTPException(502, f"Docker não conseguiu iniciar: {r.text[:200]}")
    log.info("Nó %s criado (container %s, porta %d)", no, cid[:12], porta)
    return {"nome": no, "porta": porta, "container": cid[:12]}


@app.delete("/nos/{no}")
async def remover(no: str):
    if not NOME_NO.match(no):
        raise HTTPException(400, "nome de nó inválido")
    async with trava, _docker() as d:
        ctx = await _contexto(d)
        existentes = await _containers_de_nos(d, ctx["projeto"])
        if no in existentes:
            r = await d.delete(f"/containers/{existentes[no]['id']}", params={"force": "true"})
            if r.status_code >= 400 and r.status_code != 404:
                raise HTTPException(502, f"Docker recusou remover: {r.text[:200]}")
            log.info("Container do %s removido", no)
    # avisa o coordenador para tirar o nó da conta (as cópias dele serão recriadas)
    async with httpx.AsyncClient(timeout=5) as cliente:
        try:
            await cliente.delete(f"{COORDENADOR_URL}/nos/{no}")
        except httpx.HTTPError as e:
            log.warning("Coordenador não confirmou a remoção de %s: %s", no, type(e).__name__)
    return {"removido": no}


@app.get("/saude")
async def saude():
    try:
        async with _docker() as d:
            await _contexto(d)
        return {"servico": "orquestrador", "docker": True}
    except Exception as e:
        return {"servico": "orquestrador", "docker": False, "erro": type(e).__name__}
