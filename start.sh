#!/bin/bash
# Запуск приложения

set -e  # остановка при ошибке

echo "📂 Переходим в проект..."
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

echo "Создаем виртуальное окружение..."
python3 -m venv .venv

echo "Активируем окружение..."
source .venv/bin/activate

echo "Устанавливаем зависимости..."
pip install --upgrade pip
pip install -r requirements.txt

echo "Выдаем права на выполнение..."
chmod +x run_wrenai.sh
chmod +x load_minio_to_iceberg.sh
chmod +x build_marts.sh

echo "Запускаем"
./run_wrenai.sh && docker-compose up -d

echo "Запускаем data_setup.py..."
python3 data_setup.py

echo "Прокидываем данные из Minio в Iceberg"
./load_minio_to_iceberg.sh

echo "Строим витрины данных"
./build_marts.sh

echo "✅ Готово!"