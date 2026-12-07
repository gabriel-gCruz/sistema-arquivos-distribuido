#!/usr/bin/env bash
# Sobe o sistema inteiro e abre o painel.
#
#   ./subir.sh           -> sobe mantendo os dados
#   ./subir.sh --limpo   -> apaga os dados antes (estado zerado, ideal pra apresentar)
#   ./subir.sh --parar   -> derruba os containers (inclusive nós criados pelo painel)
#   ./subir.sh --adicionar -> adiciona um nó com o sistema rodando (= botão do painel)
#
# No Windows: rode no Git Bash (clique direito na pasta -> "Open Git Bash here").

set -e
cd "$(dirname "$0")"

PAINEL="http://localhost:8000"

# 1) Docker está rodando?
if ! docker info >/dev/null 2>&1; then
  echo "Docker não está rodando. Tentando abrir o Docker Desktop..."
  if [ -f "/c/Program Files/Docker/Docker/Docker Desktop.exe" ]; then
    "/c/Program Files/Docker/Docker/Docker Desktop.exe" >/dev/null 2>&1 &
  elif command -v open >/dev/null; then
    open -a Docker
  fi
  printf "Aguardando o Docker"
  for _ in $(seq 1 60); do
    docker info >/dev/null 2>&1 && break
    printf "."; sleep 3
  done
  echo
  docker info >/dev/null 2>&1 || { echo "Docker não subiu. Abra o Docker Desktop e rode de novo."; exit 1; }
fi

# Nós criados pelo botão "+ Adicionar nó" não fazem parte do docker-compose.yml,
# e o "docker compose down" não os enxerga: apaga-os explicitamente.
remover_nos_do_painel() {
  extras=$(docker ps -aq --filter label=criado-por=orquestrador)
  [ -n "$extras" ] && docker rm -f $extras >/dev/null && echo "Nós criados pelo painel removidos."
  return 0
}

# 2) Opções
case "$1" in
  --parar)
    remover_nos_do_painel
    docker compose down --remove-orphans
    echo "Containers parados."
    exit 0 ;;
  --limpo)
    echo "Apagando dados anteriores..."
    remover_nos_do_painel
    docker compose down -v --remove-orphans ;;
  --adicionar)
    curl -s -X POST 127.0.0.1:8300/nos; echo
    exit 0 ;;
esac

# 3) Sobe tudo
echo "Subindo os containers..."
docker compose build coordenador   # uma imagem só, usada por todos os serviços
docker compose up -d

# 4) Espera os 2 assinantes se cadastrarem e os 5 nós ficarem online
printf "Aguardando os serviços"
for _ in $(seq 1 40); do
  ok=0
  for porta in 8201 8202; do
    curl -s "127.0.0.1:$porta/saude" 2>/dev/null | grep -q '"cadastrado":true' && ok=$((ok + 1))
  done
  nos=$(curl -s "127.0.0.1:8000/nos" 2>/dev/null | grep -o '"status":"online"' | wc -l)
  ok=$((ok + nos))
  [ "$ok" -ge 7 ] && break
  printf "."; sleep 1
done
echo

if [ "$ok" -lt 7 ]; then
  echo "Algum serviço não subiu. Veja os logs com: docker compose logs"
  exit 1
fi

docker compose ps --format "table {{.Service}}\t{{.Status}}\t{{.Ports}}"
echo
echo "Tudo no ar! Painel: $PAINEL"
echo "Logs ao vivo:      docker compose logs -f"
echo "Adicionar nó:      botão \"+ Adicionar nó\" no painel (ou ./subir.sh --adicionar)"
echo "Parar:             ./subir.sh --parar"

# 5) Abre o painel no navegador
if command -v cmd.exe >/dev/null; then
  cmd.exe //c start "" "$PAINEL" >/dev/null 2>&1
elif command -v xdg-open >/dev/null; then
  xdg-open "$PAINEL" >/dev/null 2>&1
elif command -v open >/dev/null; then
  open "$PAINEL"
fi
