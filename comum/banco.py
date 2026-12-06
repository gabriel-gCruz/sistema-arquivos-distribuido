"""Acesso ao SQLite: cada serviço tem o SEU banco (nada é compartilhado)."""

import os
import sqlite3
from contextlib import contextmanager

DADOS_DIR = os.getenv("DADOS_DIR", "./dados")


def caminho(nome: str) -> str:
    os.makedirs(DADOS_DIR, exist_ok=True)
    return os.path.join(DADOS_DIR, f"{nome}.db")


@contextmanager
def transacao(arquivo: str):
    """Abre uma conexão, executa tudo numa transação (commit no fim,
    rollback se der exceção) e fecha."""
    conn = sqlite3.connect(arquivo, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def preparar(arquivo: str, esquema: str):
    with transacao(arquivo) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript(esquema)


def linhas(cursor) -> list[dict]:
    return [dict(r) for r in cursor.fetchall()]
