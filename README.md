# Sistema de Arquivos Distribuído com Webhooks

**Sistemas Distribuídos — FATEC-SP — 2º semestre de 2026 — Parte 3**

| Integrante | RA |
|---|---|
| Gabriel Gomes da Cruz | 0020482311015 |
| Carlos Eduardo Fernandes | 0020482311040 |
| Diego Nicolas Santos Paula | 0020482311036 |
| Isadora Campos Barros | 22208151 |
| Rafael José Canuto Rodrigues | 0020482523050 |

**Slides da apresentação:** [`apresentacao/Apresentacao_SD_Parte3.pptx`](apresentacao/Apresentacao_SD_Parte3.pptx) (com notas do apresentador) · roteiro da fala: [`ROTEIRO_APRESENTACAO.md`](ROTEIRO_APRESENTACAO.md)

---

## 1. Descrição do programa

Um serviço de compartilhamento de arquivos (como um Dropbox simplificado) em que
os arquivos ficam **espalhados e replicados em vários nós de armazenamento**.
Um nó pode cair, ou um disco pode corromper um arquivo, e o sistema continua
funcionando e se recupera sozinho.

Cada acontecimento importante (arquivo enviado, réplica criada, nó caiu…) vira
um **evento**, e os serviços interessados são avisados por **webhook**: um
`HTTP POST` assinado que o coordenador manda para a URL que cada assinante
cadastrou.

São **9 containers independentes** (coordenador, 5 nós, 2 assinantes e o orquestrador), e o painel pode criar mais nós na hora. Cada um tem seus próprios dados, e eles
conversam **só pela rede (HTTP)**:

| Serviço | Porta | Papel | Paralelo no mundo real |
|---|---|---|---|
| **coordenador** | 8000 | Guarda os metadados (nome, hash, onde estão as cópias), decide onde cada arquivo fica, detecta nós caídos, refaz réplicas e **dispara os webhooks**. Serve o painel. | NameNode do HDFS, índice do Napster |
| **no1 … no5** (+ os que você adicionar) | 8101–8108 | Guardam os arquivos. Mandam heartbeat e copiam réplicas **direto entre si**. Pelo botão **+ Adicionar nó** o painel cria novos nós (no6, no7…) em tempo de execução. | DataNodes do HDFS |
| **orquestrador** | 8300 | Cria e remove containers de nós pela API do Docker (botões *+ Adicionar nó* e 🗑 do painel). | Kubernetes / Docker Swarm (bem simplificado) |
| **antivirus** | 8201 | Assina `arquivo.enviado`. Analisa o arquivo em segundo plano e devolve o resultado. Arquivo infectado tem o download bloqueado. | Integração GitHub → CI, upload → miniatura |
| **mural** | 8202 | Assina **todos** os eventos e mostra um feed legível. | Bot do Slack/Discord |

### Arquitetura

```
                       ┌──────────────────────────────────────────────┐
  usuário/painel ────▶ │  COORDENADOR :8000  (só metadados)           │
   upload/download     │  • hash HRW decide onde cada arquivo fica    │
                       │  • zelador: heartbeat + reparo de réplicas   │
                       │  • despachante de webhooks (outbox + retry)  │
                       └──┬───────────┬───────────┬──────────┬────────┘
          heartbeat ▲     │ grava/lê  │           │          │ webhooks (POST assinado HMAC)
          a cada 2s │     ▼           ▼           ▼          ▼
                 ┌──────┐     ┌──────┐     ┌──────┐   ┌───────────┐  ┌─────────┐
                 │ no1  │◀───▶│ no2  │◀───▶│ no3  │   │ ANTIVÍRUS │  │  MURAL  │
                 └──────┘     └──────┘     └──────┘   └─────┬─────┘  └─────────┘
                   réplicas copiadas DIRETO entre os nós    │ chama de volta com o
                                                            ▼ resultado da análise
```

### O que acontece num upload

```mermaid
sequenceDiagram
    participant U as Usuário
    participant C as Coordenador
    participant N1 as Nó preferido
    participant N2 as 2º nó
    participant A as Antivírus
    participant M as Mural
    U->>C: POST /arquivos
    Note over C: hash HRW → ordem dos nós
    C->>N1: PUT /blocos/{id} (+ sha256)
    N1-->>C: 200
    C-->>U: 201 (1/2 réplicas)
    par webhooks
        C->>A: arquivo.enviado
        A-->>C: 200 (já, analisa depois)
    and
        C->>M: arquivo.enviado
    end
    Note over C: zelador vê 1/2 réplicas
    C->>N2: POST /replicar (origem = N1)
    N2->>N1: GET /blocos/{id}
    N2-->>C: 200 → 2/2 réplicas
    C->>M: arquivo.replicado
    A->>C: GET download + POST /verificacao
    C->>M: arquivo.verificado
```

---

## 2. Conceitos de Sistemas Distribuídos aplicados

O painel tem uma **linha do tempo** em que cada ação vem marcada com o conceito
que demonstra. As cores são as mesmas desta tabela.

| Conceito | Como aparece no sistema | Código |
|---|---|---|
| **Distribuição (hash HRW)** | O lugar de cada arquivo é decidido por *rendezvous hashing*: cada par (arquivo, nó) recebe uma nota pelo SHA-256 e o arquivo vai para os nós de maior nota. É determinístico e não precisa de tabela central. Se um nó sai, só os arquivos dele mudam de lugar. É a mesma ideia de DHT da CAN (Parte 2). | `coordenador/zelador.py` → `ordem_preferida` |
| **Escalabilidade + rebalanceamento** | Um nó novo (botão **+ Adicionar nó**) se cadastra sozinho no 1º heartbeat. O zelador confere, arquivo por arquivo, se as cópias estão nos nós que o hash prefere. Os arquivos que passaram a preferir o nó novo são copiados para ele, e a cópia menos preferida é removida. Só **≈ R/N** dos arquivos se movem; o resto fica onde está. | `zelador.py` → `reparar_replicas` |
| **Replicação + consistência eventual** | O upload grava **1 cópia** e responde na hora. A 2ª cópia é feita em segundo plano, copiada **direto entre os nós** (o dado não passa pelo coordenador). Durante um instante o arquivo tem 1/2 réplicas. | `zelador.py` → `reparar_replicas`, `no_armazenamento/main.py` → `/replicar` |
| **Detecção de falhas (heartbeat)** | Cada nó manda "estou vivo" a cada 2s. Depois de 6s de silêncio o nó vira **OFFLINE**. Num sistema distribuído não dá para distinguir "caiu" de "está lento": a única pista é o silêncio. | `zelador.py` → `detectar_falhas` |
| **Tolerância a falhas** | Nó caiu: as réplicas são refeitas em outros nós. Download: se uma réplica não responde, tenta a próxima (*failover*). Upload: se o nó preferido falha, grava no próximo. Quando o nó volta, a cópia excedente é removida. | `coordenador/main.py` → `baixar`, `enviar_arquivo` |
| **Integridade (SHA-256)** | Todo arquivo tem hash. Os nós conferem ao gravar e ao copiar, e mandam o hash de cada cópia no heartbeat (como o *block scanner* do HDFS). O coordenador também confere a cada download. Uma cópia **corrompida** é apagada e recopiada de uma boa. | `main.py` → `heartbeat`, `_descartar_replica` |
| **Reconciliação** | No heartbeat, o nó manda a lista do que tem. O coordenador compara: nó com arquivo removido recebe ordem de apagar; nó que perdeu um arquivo deixa de contar como réplica. | `main.py` → `heartbeat` |
| **Webhooks: publish/subscribe** | Um evento, vários assinantes. O coordenador não sabe o que cada um faz; um serviço novo só se cadastra (`POST /assinaturas`). | `zelador.py` → `publicar_evento` |
| **Webhooks: transactional outbox** | A mudança de estado e as entregas pendentes são gravadas na **mesma transação**. Se o coordenador cair, ao voltar ele continua enviando. Nenhum evento se perde. | `coordenador/despachante.py` |
| **Webhooks: retry + backoff + DLQ** | Falha transitória (5xx, timeout, fora do ar): repete depois de 2s, 4s, 8s, 16s e 32s. Falha permanente (4xx) vai direto para a DLQ. Depois de 6 tentativas, também DLQ, com reenvio manual. | `despachante.py` |
| **Webhooks: idempotência** | A entrega é "pelo menos uma vez": um timeout **não** quer dizer que o destino não processou. Cada assinante guarda os ids já processados **na mesma transação** do efeito, e uma duplicata é ignorada. | `comum/receptor.py` |
| **Webhooks: segurança HMAC** | Cada assinante recebe um segredo exclusivo. O coordenador assina `timestamp.corpo` com HMAC-SHA256. Isso garante autenticidade, integridade e proteção contra replay (mais de 5 min é rejeitado). | `comum/assinatura.py` |
| **Processamento assíncrono** | O antivírus responde 200 ao webhook **na hora** e analisa depois. Se reiniciar no meio, retoma as análises pendentes. | `antivirus/main.py` |
| **Ordem não garantida** | Com retries, eventos podem chegar fora de ordem (ex.: `arquivo.verificado` antes de `arquivo.enviado` no mural). Cada evento carrega os dados completos, então o assinante não depende da ordem. | — |

---

## 3. Compilação da aplicação

Python é interpretado, então "compilar" aqui é **montar a imagem Docker**,
que instala as dependências e copia o código:

```bash
docker compose build
```

- `Dockerfile`: uma única imagem (Python 3.12 + FastAPI + Uvicorn + httpx) com o código de todos os serviços.
- `docker-compose.yml`: sobe 9 containers a partir dessa imagem, cada um com seu comando, porta, variáveis e **volume próprio**.

---

## 4. Execução da aplicação

**Jeito mais fácil** (no Git Bash: clique direito na pasta → "Open Git Bash here"):

```bash
./subir.sh --limpo    # abre o Docker se precisar, sobe tudo zerado e abre o painel
./subir.sh            # sobe mantendo os dados
./subir.sh --adicionar  # adiciona um nó com o sistema rodando (igual ao botão do painel)
./subir.sh --parar    # derruba tudo
```

**Manualmente** (com o Docker Desktop aberto):

```bash
docker compose build coordenador   # monta a imagem (uma só, usada por todos)
docker compose up -d
```

- **Painel:** <http://localhost:8000>
- Swagger de cada serviço: `http://localhost:8000/docs`, `:8101/docs`, `:8201/docs`, `:8202/docs`
- Logs ao vivo: `docker compose logs -f` (ou `docker compose logs -f coordenador`)
- Zerar tudo: `docker compose down -v`

### Configuração (variáveis do coordenador no `docker-compose.yml`)

| Variável | Padrão | Significado |
|---|---|---|
| `FATOR_REPLICACAO` | 2 | cópias de cada arquivo |
| `TIMEOUT_HEARTBEAT` | 6 | segundos sem heartbeat até o nó ser marcado OFFLINE |
| `MAX_TENTATIVAS` | 6 | tentativas de webhook antes da DLQ |
| `BACKOFF_BASE` | 2 | espera da 1ª repetição (dobra a cada tentativa) |
| `TIMEOUT_ENVIO` | 3 | segundos esperando a resposta do assinante |

---

## 5. Roteiro de demonstração

### O painel
- **Mapa animado:** o coordenador, os 5 nós (em leque) (com os arquivos dentro, como blocos
  coloridos) e os 2 assinantes. Pacotes andam pelas conexões:
  🔵 upload/download · 🟣 cópia de réplica nó→nó · 🩷 heartbeat · 🟢 webhook entregue ·
  🔴 falha (com ✕). Bloco tracejado = aguardando o antivírus; listrado ☣ = infectado.
- **Medidor de silêncio** em cada nó: enche conforme o tempo sem heartbeat se aproxima do limite (6s).
- **Faixa "Agora":** narra cada acontecimento com o conceito de SD e uma explicação curta.
- **Controles:** criar arquivos, **+ Adicionar nó** e colocar mural/antivírus em erro ou lentidão (barra de cima).
- **Mapa interativo (como no Packet Tracer):** arraste qualquer caixa (as conexões acompanham, com encaixe na grade),
  arraste o fundo para mover a visão, use a roda do mouse ou ＋/－ para zoom. As posições ficam salvas no navegador;
  **Organizar** volta ao leque automático.
  Cada nó tem um botão grande **Derrubar / Religar** e uma **🗑** (remover de verdade) dentro da própria caixa.
  O botão **simula** a queda: o container continua rodando, mas o nó para de mandar
  heartbeat e para de responder, como um processo travado. Os arquivos continuam no disco,
  então "Religar" é instantâneo. Para o coordenador é igual a uma queda real, porque ele só
  enxerga o silêncio. A queda de verdade é `docker compose stop noX`, e aí o botão fica
  cinza ("container parado").
- Na lateral: arquivos, linha do tempo e mural. A tabela de webhooks fica recolhida embaixo do mapa.

Tudo pode ser feito **pelo painel, sem terminal**. Os comandos `docker compose`
abaixo são a versão "de verdade" das mesmas falhas.

### 1. Upload, distribuição e replicação
Clique em **"+ arquivo de teste"**:
1. Um pacote azul vai de *Você* → *Coordenador* → o nó escolhido pelo hash (**Distribuição**).
2. Um pacote roxo copia o bloco **direto para outro nó** (**Replicação**: de 1/2 para 2/2, consistência eventual).
3. Um pacote verde leva o webhook ao antivírus, e ele responde *"limpo ✓"*. O bloco deixa de ser tracejado.

### 2. Webhook disparando processamento (antivírus)
Clique em **"+ arquivo infectado"**. O antivírus responde *"☣ infectado"*, o bloco
fica listrado e o **baixar** é recusado.

### 3. Nó caiu
Clique em **✕ Derrubar** dentro da caixa do no2 (ou `docker compose stop no2`):
- Os pulsos de heartbeat do no2 param e o **medidor de silêncio enche**.
- Em 6s o no2 fica **vermelho/OFFLINE** (**Detecção de falhas**) e os blocos dele ficam apagados.
- Pacotes roxos recriam as cópias em outros nós (**Tolerância a falhas**). Tudo volta a 2/2.
- O mural recebe o alerta *"no2 caiu!"* por webhook.
- **baixar** continua funcionando.

Clique em **↺ Religar** (ou `docker compose start no2`): ele volta e as cópias
que sobraram são removidas.

### 3b. Nó novo entrando (escalabilidade e rebalanceamento)
Com alguns arquivos já enviados, no Git Bash:
```bash
Clique em **+ Adicionar nó** (ou `./subir.sh --adicionar`). O **orquestrador** cria um container novo
(no6, depois no7…) pela API do Docker.
- Em ~2s o **no6 aparece no mapa** (o leque se reorganiza) com o aviso *"nó novo entrou na rede!"*.
- Pacotes roxos *"rebalanceando …"* levam ao no6 **só os arquivos que, pelo hash, agora preferem o no6**
  (cerca de 1/3, com 6 nós e 2 cópias). Depois a cópia menos preferida de cada um é removida.
- Os outros arquivos **não se movem**: é a vantagem do hash HRW/consistente sobre um simples `hash % N`, em que quase tudo mudaria de lugar.

Para tirar: clique na **🗑** dentro do nó. O container é apagado de verdade, o nó sai da rede e as cópias que
estavam nele são recriadas nos outros (funciona para qualquer nó, inclusive no1–no5).

### 4. Disco corrompido (integridade)
**Clique num bloco** dentro de um nó para estragar aquela cópia. Em até ~2s, sem
ninguém baixar nada:
- O nó manda o SHA-256 dos arquivos no heartbeat, e o coordenador vê que não bate
  com o original: *"cópia corrompida! (sha256)"* (**Integridade**).
- A cópia ruim é apagada e um pacote roxo traz uma cópia boa de outro nó.

Se alguém baixar antes da detecção, o download também confere o hash e usa outra réplica.

### 5. Assinante com falha (retry + backoff)
Em *Mural*, clique em **erro** e crie um arquivo. Os webhooks para o mural levam
um **✕ vermelho** ("tentativa 1", "tentativa 2"…). A caixa do mural mostra *"3 na
fila · próxima tentativa em 4s"*. Clique em **normal**: os pacotes verdes entregam
tudo o que estava na fila.

### 6. Duplicata (idempotência)
Na tabela de webhooks, clique em **duplicar** numa entrega do mural. O mural
mostra *"chegou de novo e foi IGNORADO"*.

### 7. Webhook falso (segurança)
```bash
python scripts/webhook_falso.py
```
Três tentativas de forjar "no1 caiu!" recebem **HTTP 401**, e o mural não muda.

### 8. Carga
```bash
python scripts/carga.py 30
```
Envia 30 arquivos em paralelo e mede o tempo até todos estarem replicados e verificados.

---

## 6. API (resumo)

**Coordenador (:8000)**

| Método | Rota | Descrição |
|---|---|---|
| POST | `/arquivos` | upload (multipart, campo `arquivo`) |
| GET | `/arquivos` | lista os arquivos ativos |
| GET | `/arquivos/{id}/download` | download com failover (cabeçalho `X-Servido-Por`) |
| DELETE | `/arquivos/{id}` | remove de todos os nós |
| POST | `/arquivos/{id}/verificacao` | antivírus devolve o resultado (cabeçalho `X-Token`) |
| POST | `/nos/heartbeat` | heartbeat + inventário dos nós |
| GET | `/nos` | nós e status |
| POST | `/assinaturas` | cadastra assinante de webhook e devolve o `segredo` |
| GET | `/entregas` · `/entregas/{id}/tentativas` | entregas de webhook e histórico |
| POST | `/entregas/{id}/reenviar` | tira da DLQ, ou envia duplicata de uma já entregue |
| GET | `/estado` | tudo o que o painel precisa |

**Nós (:8101–8108):** `PUT/GET/DELETE /blocos/{id}`, `POST /replicar`, `POST /admin/corromper/{id}`,
`POST /admin/queda` (`{"derrubado": true|false}`, simula a queda), `GET /saude`

**Orquestrador (:8300):** `GET /nos` (containers de nós), `POST /nos` (cria o próximo nó), `DELETE /nos/{nome}` (apaga o container e descadastra no coordenador)

**Coordenador, extra:** `DELETE /nos/{nome}` (tira um nó removido da conta)

**Assinantes (:8201 antivírus, :8202 mural):** `POST /webhooks`, `GET/POST /admin/falha`
(`{"modo": "normal"|"erro"|"lento"}`), `GET /analises` · `GET /mural`

### Eventos

| Evento | Quando | Assinantes |
|---|---|---|
| `arquivo.enviado` | upload concluído (1ª cópia gravada) | antivírus, mural |
| `arquivo.replicado` | nova réplica criada | mural |
| `arquivo.verificado` | antivírus devolveu o resultado | mural |
| `arquivo.removido` | arquivo apagado | mural |
| `no.offline` / `no.online` | nó parou / voltou a mandar heartbeat | mural |

### Formato do webhook

```http
POST /webhooks HTTP/1.1
Content-Type: application/json
X-Webhook-Id: evt_3f2a9c1b7d4e8a60
X-Webhook-Evento: arquivo.enviado
X-Webhook-Tentativa: 1
X-Webhook-Assinatura: t=1796590000,v1=5d41402abc4b2a76b9719d911017c592...

{"id":"evt_3f2a9c1b7d4e8a60","tipo":"arquivo.enviado","criado_em":1796590000.1,
 "dados":{"id":"arq_0977f4ea9e","nome":"relatorio.txt","tamanho":1600,
          "sha256":"4f261a4b...","tipo":"text/plain","no":"no1"}}
```

`v1 = HMAC_SHA256(segredo, "<t>.<corpo>")`

---

## 7. Estrutura do projeto

```
parte3-webhooks/
├── subir.sh                # sobe tudo e abre o painel
├── docker-compose.yml      # 9 containers, cada um com seu volume
├── Dockerfile              # imagem única
├── requirements.txt
├── comum/                  # código compartilhado
│   ├── assinatura.py       # HMAC: assinar / verificar
│   ├── receptor.py         # lado assinante: cadastro, validação, idempotência, simulação de falha
│   ├── banco.py, logs.py
├── coordenador/
│   ├── main.py             # API: arquivos, heartbeat, assinaturas, painel
│   ├── zelador.py          # hash HRW, detecção de falhas, reparo de réplicas, eventos
│   ├── despachante.py      # envio dos webhooks: outbox, retry, backoff, DLQ
│   ├── linha.py            # linha do tempo com os conceitos de SD
│   └── static/painel.html
├── no_armazenamento/main.py   # o mesmo código roda como no1, no2 e no3
├── antivirus/main.py
├── orquestrador/main.py   # cria/remove nós pela API do Docker
├── mural/main.py
└── scripts/
    ├── webhook_falso.py    # demonstração de segurança
    └── carga.py            # teste de carga
```

## 8. Limitações e possíveis evoluções

- **O coordenador é ponto único de falha** (como o NameNode do HDFS original).
  Evolução: replicar o coordenador com **Raft** (Parte 1, grupo 12).
- O upload e o download passam pelo coordenador. No HDFS, o cliente fala direto com
  os nós e o coordenador só informa os endereços.
- Os arquivos não são divididos em blocos: cada arquivo é guardado inteiro em cada réplica.
- **O orquestrador tem acesso ao `docker.sock`**, o que equivale a controlar o Docker da máquina inteira.
  Serve para a demonstração local; num sistema real isso seria feito por um orquestrador de verdade (Kubernetes),
  com permissões restritas.
- Nós criados pelo painel não têm volume: ao removê-los, os dados deles somem (as cópias são refeitas nos outros nós).
- Um nó com o relógio ou a rede muito lentos pode ser marcado offline por engano.
  Por isso a cópia "excedente" é removida quando ele volta.
- O antivírus é uma simulação: procura um texto fixo (`VIRUS-DE-TESTE-SISTEMAS-DISTRIBUIDOS`)
  em vez de usar a assinatura EICAR, para não disparar o antivírus real do computador.
