#!/bin/bash
# Клонирование и запуск WrenAI отдельно от BigData стека

set -e

WRENAI_DIR="${1:-../WrenAI}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

OPENAI_KEY="${OPENAI_API_KEY:-}"
if [ -z "$OPENAI_KEY" ]; then
  echo "❌ OPENAI_API_KEY не задан"
  exit 1
fi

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

# создаем .env если нет
if [ ! -f .env ]; then
  cp .env.example .env
  echo "Создан .env"
fi

# создаем config.yaml если нет
if [ ! -f config.yaml ]; then
  cp config.example.yaml config.yaml
  echo "Создан config.yaml"
fi

echo ""
echo "✏️ Обновляем OPENAI_API_KEY..."

ENV_FILE=".env"

if [ -f "$ENV_FILE" ]; then
  # macOS sed
  sed -i '' "s|^OPENAI_API_KEY=.*|OPENAI_API_KEY=${OPENAI_KEY}|" "$ENV_FILE"
  echo "✅ Ключ установлен"
else
  echo "❌ .env не найден!"
  exit 1
fi

echo ""
echo "🚀 Запуск docker-compose..."
docker-compose --env-file .env up -d

echo ""
echo "✅ Готово! WrenAI UI: http://localhost:3000"
echo ""
echo "Чтобы подключить Trino (наш стек):"
echo "  1. Запусти BigData: cd $SCRIPT_DIR && docker compose up -d"
echo "  2. В WrenAI UI добавь datasource Trino:"
echo "     host=host.docker.internal, port=8080"