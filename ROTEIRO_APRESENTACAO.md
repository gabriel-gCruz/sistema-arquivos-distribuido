# Roteiro da apresentação (5–10 min)

Sugestão: ~8 slides em ~4 min, mais ~5 min de demonstração ao vivo.

**Antes de começar:**
1. `./subir.sh --limpo`: sobe zerado e abre o painel em http://localhost:8000
2. Um Git Bash aberto na pasta (só para o `webhook_falso.py`; o resto é pelo painel)
3. Se quiser, arraste as caixas do mapa para a disposição que preferir; ela fica salva no navegador
4. Deixe 1 ou 2 arquivos de teste já enviados, para os cards terem conteúdo

---

### Slide 1 — Capa
- Sistema de Arquivos Distribuído com Webhooks
- Sistemas Distribuídos — Parte 3 — nomes do grupo

### Slide 2 — O que é (≈30s)
- Um "Dropbox" simplificado: os arquivos ficam **espalhados e replicados** em 5 nós
- Um nó cai, um disco corrompe, e o sistema continua funcionando e se conserta sozinho
- Cada acontecimento vira um evento, e outros serviços são avisados por **webhook**

### Slide 3 — Arquitetura (≈45s)
- Diagrama do README: coordenador (metadados), 5 nós (dados), antivírus e mural (assinantes)
- 9 containers (coordenador, 5 nós, 2 assinantes, orquestrador); comunicação **só por HTTP**
- Paralelo com o HDFS: NameNode = coordenador, DataNodes = nós

### Slide 4 — Onde o arquivo mora: hash HRW (≈40s)
- Nota de cada par (arquivo, nó) = SHA-256 → o arquivo vai para os nós de maior nota
- Determinístico e sem tabela central. Se um nó sai, só os arquivos dele mudam de lugar
- **Ligação com a Parte 2:** a mesma ideia da CAN/DHT, em que o hash decide quem guarda o dado

### Slide 5 — Falhas: detectar e reagir (≈50s)
- **Heartbeat** a cada 2s. Depois de 6s de silêncio, o nó é marcado OFFLINE
- **Re-replicação:** arquivos que perderam cópia ganham outra, copiada direto entre os nós
- **Failover** no download e no upload
- **Integridade:** SHA-256 conferido sempre; réplica corrompida é descartada e recopiada

### Slide 6 — Webhooks (≈50s)
- Pub/sub: o coordenador avisa por HTTP POST quem se cadastrou
- **Outbox:** evento e estado gravados juntos, então nada se perde
- **Retry com backoff** 2s → 4s → 8s… e **DLQ** depois de 6 tentativas
- **Idempotência:** o mesmo evento pode chegar 2×, e o efeito acontece só 1×
- **HMAC:** assinatura com segredo exclusivo, para ninguém forjar eventos

### Slide 7 — Antivírus: webhook disparando trabalho (≈20s)
- Upload → webhook → antivírus responde 200 na hora → analisa → devolve o resultado
- Infectado → download bloqueado. Mesmo padrão de GitHub → CI

### Slide 8 — Tecnologias, compilação e execução (≈20s)
- Python 3.12 · FastAPI · httpx · SQLite · Docker Compose
- **Compilação:** `docker compose build` · **Execução:** `./subir.sh` → `localhost:8000`

---

## Demonstração ao vivo (≈5 min)

Tudo pelo painel, sem terminal. Durante a demo, **aponte para o mapa** e leia a
faixa **"Agora"**, que diz qual conceito está acontecendo.

| # | Ação no painel | O que a plateia vê / o que falar |
|---|---|---|
| 1 | **+ arquivo de teste** | Pacote azul até um nó (*Distribuição: o hash escolheu*). Depois um pacote roxo copiando para outro nó (*Replicação*, de 1/2 para 2/2). "Por um instante havia só 1 cópia: consistência eventual." |
| 2 | **+ arquivo infectado** e depois **baixar** | Webhook verde até o antivírus, resposta "☣ infectado", bloco listrado, download recusado. "O webhook disparou um processamento em outro serviço." |
| 3 | **✕ Derrubar** dentro do no2 | Os pulsos rosa do no2 param e o **medidor de silêncio enche**. Em 6s: OFFLINE vermelho e pacotes roxos recriando as cópias em outros nós. "Ninguém avisou que ele caiu: o sistema percebeu pelo silêncio." |
| 4 | **↺ Religar** no2 | Ele volta e as cópias extras são removidas. |
| 4b | **+ Adicionar nó** (depois 🗑 para remover) | O orquestrador cria um container novo, o no6 aparece no mapa e pacotes "rebalanceando" levam só os arquivos que o hash manda para ele. Na 🗑, o container é apagado e as cópias são refeitas nos outros. "Escalabilidade: adicionar um nó move só uma parte dos dados, não tudo." |
| 5 | **Clicar num bloco** (corromper) | Em ~2s: "cópia corrompida! (sha256)" e um pacote roxo traz uma cópia boa. "O disco estragou e o sistema se consertou sozinho." |
| 6 | **Mural → erro**, criar arquivo, depois **normal** | ✕ vermelhos "tentativa 1, 2…", fila na caixa do mural. No normal, pacotes verdes entregam tudo. |
| 7 | Tabela de webhooks → **duplicar** | Mural: "chegou de novo e foi IGNORADO" (idempotência). |
| 8 | Terminal: `python scripts/webhook_falso.py` | 3× HTTP 401: ninguém consegue forjar um evento. |

**Se o tempo for curto:** 1, 3, 4, 4b e 5. São os que mais mostram distribuição.

## Perguntas prováveis da banca

- **E se o coordenador cair?** Ele é o ponto único de falha, como o NameNode do HDFS
  original. Os arquivos continuam nos nós, e os metadados e eventos pendentes estão no banco
  dele: ao reiniciar, os nós mandam heartbeat com o inventário e o sistema se reconstrói.
  Para alta disponibilidade, o coordenador seria replicado com Raft.
- **Por que replicar em segundo plano e não no upload?** Para responder rápido ao usuário.
  O custo é a consistência eventual: por um instante há só 1 cópia (trade-off do teorema CAP).
- **Como o sistema sabe que um nó caiu?** Não sabe com certeza, só percebe o silêncio do
  heartbeat. Um nó lento pode ser marcado offline por engano. Quando ele volta, a cópia
  excedente é removida.
- **Por que hash HRW e não "o nó com mais espaço"?** O HRW é determinístico e não precisa de
  consulta central. Adicionar ou remover um nó move só ~1/N dos arquivos.
- **Dá para garantir entrega "exatamente uma vez"?** Na rede, não (problema dos dois generais).
  Usamos "pelo menos uma vez" mais idempotência, que na prática tem o mesmo efeito.
- **Por que webhook e não uma fila (RabbitMQ/Kafka)?** Webhook é o padrão para avisar
  sistemas de terceiros pela internet, sem infraestrutura compartilhada. O despachante com
  outbox faz o papel de uma fila persistente.
