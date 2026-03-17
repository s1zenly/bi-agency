#!/bin/bash
# Клонирование и запуск WrenAI отдельно от BigData стека

set -e

WRENAI_DIR="${1:-../WrenAI}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "=== WrenAI: клонирование и запуск ==="
echo "Папка: $WRENAI_DIR"
echo ""

if [ ! -d "$WRENAI_DIR" ]; then
  echo "Клонируем WrenAI..."
  git clone https://github.com/Canner/WrenAI.git "$WRENAI_DIR"
else
  echo "Папка WrenAI уже есть, обновляем..."
  (cd "$WRENAI_DIR" && git pull)
fi

cd "$WRENAI_DIR/docker"

[ ! -f .env ] && cp .env.example .env && echo "Создан .env (укажи OPENAI_API_KEY)"
[ ! -f config.yaml ] && cp config.example.yaml config.yaml && echo "Создан config.yaml"

echo ""
echo "Запуск: docker-compose --env-file .env up -d"
docker-compose --env-file .env up -d

echo ""
echo "Готово! WrenAI UI: http://localhost:3000"
echo ""
echo "Чтобы подключить Trino (наш стек):"
echo "  1. Запусти BigData: cd $SCRIPT_DIR && docker compose up -d"
echo "  2. В WrenAI UI добавь datasource Trino: host=host.docker.internal, port=8080"
