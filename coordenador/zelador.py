"""
ZELADOR do coordenador: laço em segundo plano que mantém o sistema saudável.

1. DETECÇÃO DE FALHAS (heartbeat)
   Cada nó de armazenamento manda um "estou vivo" a cada 2s. Se um nó fica
   TIMEOUT_HEARTBEAT segundos sem mandar, é marcado OFFLINE. Não dá para
   saber se ele caiu ou se só a rede está lenta: num sistema distribuído,
   a única pista é o silêncio.

2. REPARO DE RÉPLICAS
   Cada arquivo deve ter FATOR_REPLICACAO cópias em nós ONLINE.
   * Faltando cópia: escolhe um nó (pelo hash HRW) e manda ele copiar o
     arquivo DIRETO de outro nó que tem (o dado não passa pelo coordenador).
   * Sobrando cópia (um nó caiu, a réplica foi refeita e ele voltou): apaga
     a cópia do nó menos preferido.
"""

import asyncio
import hashlib
import json
import logging
import os
import time
import uuid

import httpx

from comum.banco import transacao

from .linha import DISTRIBUICAO, FALHAS, REPLICACAO, registrar

FATOR_REPLICACAO = int(os.getenv("FATOR_REPLICACAO", "2"))
TIMEOUT_HEARTBEAT = float(os.getenv("TIMEOUT_HEARTBEAT", "6"))
MAX_REBALANCEAMENTOS = 2      # por rodada (1s): devagar, para não sobrecarregar e dar para ver

log = logging.getLogger("coordenador")


def ordem_preferida(arquivo_id: str, nos: list[str]) -> list[str]:
    """Rendezvous hashing (HRW): cada par (arquivo, nó) recebe uma "nota"
    pelo hash e os nós são ordenados da maior para a menor nota.
    * Determinístico: qualquer um calcula a mesma ordem, sem tabela central.
    * Se um nó sai, só os arquivos que estavam nele mudam de lugar.
    É a mesma ideia de DHT da CAN (Parte 2): o hash decide onde o dado mora."""
    return sorted(nos, key=lambda n: hashlib.sha256(f"{arquivo_id}:{n}".encode()).hexdigest(),
                  reverse=True)


def formatar_bytes(n: int) -> str:
    for unidade in ("B", "KB", "MB"):
        if n < 1024:
            return f"{n:.0f} {unidade}" if unidade == "B" else f"{n:.1f} {unidade}"
        n /= 1024
    return f"{n:.1f} GB"


def publicar_evento(c, tipo: str, dados: dict) -> str:
    """Grava o evento e cria uma entrega pendente para cada assinante
    interessado. Roda dentro da transação de quem chamou (outbox)."""
    evento_id = f"evt_{uuid.uuid4().hex[:16]}"
    agora = time.time()
    c.execute("INSERT INTO eventos VALUES (?, ?, ?, ?)",
              (evento_id, tipo, json.dumps(dados, ensure_ascii=False), agora))
    destinos = [a for a in c.execute("SELECT id, nome, eventos FROM assinaturas")
                if tipo in json.loads(a["eventos"])]
    for a in destinos:
        c.execute("INSERT INTO entregas (evento_id, assinatura_id, status, proximo_envio, "
                  "criado_em) VALUES (?, ?, 'pendente', ?, ?)", (evento_id, a["id"], agora, agora))
    log.info("Evento %s (%s) -> %s", tipo, evento_id, [a["nome"] for a in destinos] or "ninguém")
    return evento_id


# ======================================================================
# 1. Detecção de falhas
# ======================================================================
def detectar_falhas(db: str):
    limite = time.time() - TIMEOUT_HEARTBEAT
    with transacao(db) as c:
        for no in c.execute("SELECT nome FROM nos WHERE status='online' AND ultimo_heartbeat < ?",
                            (limite,)).fetchall():
            nome = no["nome"]
            c.execute("UPDATE nos SET status='offline' WHERE nome=?", (nome,))
            afetados = [r["nome"] for r in c.execute(
                "SELECT a.nome FROM replicas r JOIN arquivos a ON a.id = r.arquivo_id "
                "WHERE r.no=? AND a.status='ativo'", (nome,))]
            registrar(c, FALHAS, f"{nome} está há mais de {TIMEOUT_HEARTBEAT:g}s sem heartbeat → "
                                 f"marcado OFFLINE. {len(afetados)} arquivo(s) perderam uma réplica",
                      logging.WARNING, acao="no_offline", origem=nome)
            publicar_evento(c, "no.offline", {"no": nome, "arquivos_afetados": afetados})


# ======================================================================
# 2. Reparo de réplicas
# ======================================================================
def _situacao(db: str):
    with transacao(db) as c:
        online = {r["nome"]: r["url"] for r in c.execute(
            "SELECT nome, url FROM nos WHERE status='online'")}
        arquivos = [dict(r) for r in c.execute(
            "SELECT id, nome, sha256, tamanho FROM arquivos WHERE status='ativo'")]
        replicas: dict[str, set] = {}
        for r in c.execute("SELECT arquivo_id, no FROM replicas"):
            replicas.setdefault(r["arquivo_id"], set()).add(r["no"])
    return online, arquivos, replicas


async def _copiar(db: str, cliente: httpx.AsyncClient, arq: dict, origem: str, alvo: str,
                  online: dict, vivas: int, rebalancear: bool = False):
    try:
        r = await cliente.post(f"{online[alvo]}/replicar", json={
            "arquivo_id": arq["id"], "sha256": arq["sha256"], "origem": online[origem]})
        r.raise_for_status()
    except httpx.HTTPError as e:
        log.warning("Cópia de %s de %s para %s falhou: %s", arq["nome"], origem, alvo,
                    type(e).__name__)
        return
    with transacao(db) as c:
        if c.execute("SELECT status FROM arquivos WHERE id=?", (arq["id"],)).fetchone()["status"] != "ativo":
            return   # foi removido enquanto copiava; o heartbeat limpa o nó
        c.execute("INSERT OR IGNORE INTO replicas VALUES (?, ?, ?)", (arq["id"], alvo, time.time()))
        if rebalancear:
            registrar(c, DISTRIBUICAO, f"rebalanceamento: pelo hash, '{arq['nome']}' agora deve "
                                       f"morar em {alvo} (nó novo) → copiado de {origem}; a cópia "
                                       f"menos preferida será removida",
                      acao="rebalanceamento", origem=origem, destino=alvo, arquivo=arq["id"])
        else:
            registrar(c, REPLICACAO, f"'{arq['nome']}' copiado de {origem} → {alvo}, direto entre "
                                     f"os nós ({vivas + 1}/{FATOR_REPLICACAO} réplicas)",
                      acao="replicacao", origem=origem, destino=alvo, arquivo=arq["id"])
        publicar_evento(c, "arquivo.replicado", {
            "id": arq["id"], "nome": arq["nome"], "origem": origem, "destino": alvo,
            "replicas": vivas + 1, "fator_replicacao": FATOR_REPLICACAO})


async def _remover_excesso(db: str, cliente: httpx.AsyncClient, arq: dict, no: str, online: dict):
    try:
        await cliente.delete(f"{online[no]}/blocos/{arq['id']}")
    except httpx.HTTPError:
        return
    with transacao(db) as c:
        c.execute("DELETE FROM replicas WHERE arquivo_id=? AND no=?", (arq["id"], no))
        registrar(c, REPLICACAO, f"'{arq['nome']}' tinha uma cópia a mais que o necessário → "
                                 f"removida de {no} (o nó menos preferido pelo hash)",
                  acao="excesso", destino=no, arquivo=arq["id"])


async def reparar_replicas(db: str, cliente: httpx.AsyncClient):
    online, arquivos, replicas = _situacao(db)
    tarefas, rebalanceamentos = [], 0
    for arq in arquivos:
        donos = replicas.get(arq["id"], set())
        vivas = ordem_preferida(arq["id"], [n for n in donos if n in online])
        if not vivas:
            continue          # todas as cópias estão em nós offline: indisponível
        if len(vivas) < FATOR_REPLICACAO:
            candidatos = ordem_preferida(arq["id"], [n for n in online if n not in donos])
            if candidatos:
                tarefas.append(_copiar(db, cliente, arq, vivas[0], candidatos[0], online,
                                       len(vivas)))
        elif len(vivas) > FATOR_REPLICACAO:
            tarefas.append(_remover_excesso(db, cliente, arq, vivas[-1], online))
        elif rebalanceamentos < MAX_REBALANCEAMENTOS:
            # REBALANCEAMENTO: com todas as cópias em dia, confere se elas estão nos
            # nós que o hash prefere. Isso muda quando um nó NOVO entra: só os
            # arquivos que passaram a "preferir" o nó novo se mudam (≈ R/N deles).
            ideais = ordem_preferida(arq["id"], list(online))[:FATOR_REPLICACAO]
            faltando = [n for n in ideais if n not in donos]
            if faltando:
                rebalanceamentos += 1
                tarefas.append(_copiar(db, cliente, arq, vivas[0], faltando[0], online,
                                       len(vivas), rebalancear=True))
    if tarefas:
        await asyncio.gather(*tarefas)


async def executar(db: str, parar: asyncio.Event):
    log.info("Zelador iniciado (fator de replicação %d, timeout de heartbeat %gs)",
             FATOR_REPLICACAO, TIMEOUT_HEARTBEAT)
    async with httpx.AsyncClient(timeout=30) as cliente:
        while not parar.is_set():
            try:
                detectar_falhas(db)
                await reparar_replicas(db, cliente)
            except Exception:
                log.exception("Erro no zelador")
            try:
                await asyncio.wait_for(parar.wait(), 1.0)
            except asyncio.TimeoutError:
                pass
