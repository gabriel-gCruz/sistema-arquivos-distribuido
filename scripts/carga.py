"""
Teste de carga: envia N arquivos em paralelo e mede quanto tempo o sistema
leva até TODOS terem o número completo de réplicas e a análise do antivírus.

Uso:  python scripts/carga.py [N=20] [url_do_coordenador]
(só usa a biblioteca padrão do Python)
"""

import json
import os
import sys
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

N = int(sys.argv[1]) if len(sys.argv) > 1 else 20
URL = sys.argv[2] if len(sys.argv) > 2 else "http://127.0.0.1:8000"


def enviar(i):
    fronteira = uuid.uuid4().hex
    conteudo = os.urandom(20_000 + i * 1000)                 # 20 KB a ~40 KB aleatórios
    corpo = (f"--{fronteira}\r\nContent-Disposition: form-data; name=\"arquivo\"; "
             f"filename=\"carga-{i:03d}.bin\"\r\nContent-Type: application/octet-stream\r\n\r\n"
             ).encode() + conteudo + f"\r\n--{fronteira}--\r\n".encode()
    req = urllib.request.Request(f"{URL}/arquivos", data=corpo, method="POST", headers={
        "Content-Type": f"multipart/form-data; boundary={fronteira}"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)["id"]


inicio = time.time()
with ThreadPoolExecutor(max_workers=8) as pool:
    ids = set(pool.map(enviar, range(N)))
print(f"{N} arquivos enviados em {time.time() - inicio:.2f}s. Aguardando réplicas e antivírus...")

while True:
    with urllib.request.urlopen(f"{URL}/estado", timeout=10) as r:
        estado = json.load(r)
    meus = [a for a in estado["arquivos"] if a["id"] in ids]
    replicados = sum(a["vivas"] >= estado["fator_replicacao"] for a in meus)
    verificados = sum(a["verificacao"] != "pendente" for a in meus)
    print(f"  replicados {replicados}/{N} · verificados {verificados}/{N}   ", end="\r")
    if replicados == N and verificados == N:
        break
    time.sleep(0.5)

print(f"\nTudo replicado e verificado em {time.time() - inicio:.2f}s.")
