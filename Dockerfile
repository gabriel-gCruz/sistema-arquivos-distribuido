# Uma única imagem com o código de todos os serviços.
# O docker-compose.yml decide qual serviço cada container executa.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DADOS_DIR=/dados

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY comum ./comum
COPY coordenador ./coordenador
COPY no_armazenamento ./no_armazenamento
COPY antivirus ./antivirus
COPY mural ./mural
COPY orquestrador ./orquestrador
