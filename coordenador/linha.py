"""
"Linha do tempo" do sistema: cada ação importante do coordenador é gravada
com o CONCEITO de Sistemas Distribuídos que ela demonstra. O painel mostra
essa lista ao vivo e usa os campos `acao`, `origem`, `destino` e `arquivo`
para desenhar as animações no mapa (pacote indo de um nó para outro etc.).
"""

import logging
import time

log = logging.getLogger("coordenador")

DISTRIBUICAO = "Distribuição"
REPLICACAO = "Replicação"
FALHAS = "Detecção de falhas"
TOLERANCIA = "Tolerância a falhas"
INTEGRIDADE = "Integridade"
WEBHOOK = "Webhook"

ESQUEMA = """
CREATE TABLE IF NOT EXISTS linha_do_tempo (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    quando     REAL NOT NULL,
    conceito   TEXT NOT NULL,
    mensagem   TEXT NOT NULL,
    acao       TEXT,     -- upload, replicacao, no_offline, corrompida... (para o painel animar)
    origem     TEXT,
    destino    TEXT,
    arquivo_id TEXT
);
"""


def registrar(c, conceito: str, mensagem: str, nivel: int = logging.INFO, *,
              acao: str | None = None, origem: str | None = None,
              destino: str | None = None, arquivo: str | None = None):
    """Grava na linha do tempo (dentro da transação `c` de quem chamou)."""
    c.execute("INSERT INTO linha_do_tempo (quando, conceito, mensagem, acao, origem, destino, "
              "arquivo_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
              (time.time(), conceito, mensagem, acao, origem, destino, arquivo))
    log.log(nivel, "[%s] %s", conceito, mensagem)
