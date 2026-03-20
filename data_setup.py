#!/usr/bin/env python3
"""
Скрипт для загрузки данных NYC Taxi в MinIO (AS IS в S3).
Поддерживаются годы 2024, 2025 и др. Для объёма >1 ГБ рекомендуется загрузить 2024 (yellow ~1.5–2 ГБ).
"""

import requests
import os
import sys
from minio import Minio
from minio.error import S3Error
from tqdm import tqdm
import logging
from datetime import datetime
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('nyc_taxi_2025_download.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Конфигурация MinIO
MINIO_CONFIG = {
    'endpoint': 'localhost:9000',
    'access_key': 'admin',
    'secret_key': 'admin123456',
    'secure': False,
    'bucket_name': 'nyc-taxi-data-2025'
}

# Конфигурация загрузки
DOWNLOAD_CONFIG = {
    'base_url': 'https://d37ci6vzurychx.cloudfront.net/trip-data',
    'temp_dir': '/tmp/nyc_taxi_2025',
    'max_workers': 3,  # Количество параллельных загрузок
    'timeout': 300,  # Таймаут в секундах
    'retry_attempts': 3,  # Количество попыток при ошибке
    'year': [2024], # Год(а) загрузки
    'months': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], # Месяцы загрузки
    'taxi_types': ['yellow', 'green'], # Типы такси
    'format': 'parquet', # Формат файлов
    'type': 1 # 1 Загрущка за указанный диапазон дат, 2 - проверка доступности данных за указанный диапазон дат
}

# Типы такси для загрузки
TAXI_TYPES = {
    'yellow': 'yellow_tripdata',
    'green': 'green_tripdata'
}

RAW_PREFIX = "raw"


def get_config_years():
    """Нормализует значение year из конфигурации в список лет."""
    years = DOWNLOAD_CONFIG.get('year', [2025])
    if isinstance(years, int):
        return [years]
    return list(years)


def build_minio_object_path(taxi_type, year, month, filename):
    """Единообразная сборка пути объекта в MinIO"""
    return f"{RAW_PREFIX}/{taxi_type}/year={year}/month={month:02d}/{filename}"

class NYCTaxiDownloader2025:
    def __init__(self):
        #Инициализация загрузчика

        # Создание временной директории
        os.makedirs(DOWNLOAD_CONFIG['temp_dir'], exist_ok=True)
        
        # Инициализируем MinIO клиент
        self.minio_client = Minio(
            MINIO_CONFIG['endpoint'],
            access_key=MINIO_CONFIG['access_key'],
            secret_key=MINIO_CONFIG['secret_key'],
            secure=MINIO_CONFIG['secure']
        )
        
        # Создание bucket если не существует
        self._ensure_bucket_exists()
        
        # Статистика загрузки
        self.stats = {
            'successful': 0,
            'failed': 0,
            'skipped': 0,
            'total_size_mb': 0
        }
    
    def _ensure_bucket_exists(self):
        """Проверка и создание bucket"""
        try:
            if not self.minio_client.bucket_exists(MINIO_CONFIG['bucket_name']):
                self.minio_client.make_bucket(MINIO_CONFIG['bucket_name'])
                logger.info(f"✅ Создан bucket: {MINIO_CONFIG['bucket_name']}")            
    
            else:
                logger.info(f"✅ Bucket уже существует: {MINIO_CONFIG['bucket_name']}")
        except S3Error as e:
            logger.error(f"❌ Ошибка при создании bucket: {e}")
            sys.exit(1)
    
    def check_file_exists(self, year, month, taxi_type, format='parquet'):
        """Проверка существования файла на сервере"""
        filename = f"{TAXI_TYPES[taxi_type]}_{year}-{month:02d}.{format}"
        url = f"{DOWNLOAD_CONFIG['base_url']}/{filename}"
        
        try:
            response = requests.head(url, timeout=10)
            if response.status_code == 200:
                content_length = response.headers.get('content-length')
                size_mb = int(content_length) if content_length else 0
                return True, size_mb, filename
            elif response.status_code == 404:
                return False, 0, filename
            else:
                logger.warning(f"⚠️ Неожиданный статус для {filename}: {response.status_code}")
                return False, 0, filename
        except requests.RequestException as e:
            logger.warning(f"⚠️ Ошибка при проверке {filename}: {e}")
            return False, 0, filename
    
    def download_file(self, url, local_path, filename):
        """Скачивание файла и retry"""
        for attempt in range(DOWNLOAD_CONFIG['retry_attempts']):
            try:
                response = requests.get(url, stream=True, timeout=DOWNLOAD_CONFIG['timeout'])
                response.raise_for_status()
                
                total_size = int(response.headers.get('content-length', 0))
                
                # Прогресс-бар 
                with open(local_path, 'wb') as f:
                    with tqdm(
                        total=total_size,
                        unit='B',
                        unit_scale=True,
                        desc=f"{filename} (попытка {attempt + 1})",
                        leave=False
                    ) as pbar:
                        for chunk in response.iter_content(chunk_size=8192):
                            if chunk:
                                f.write(chunk)
                                pbar.update(len(chunk))
                
                return True, total_size
                
            except Exception as e:
                logger.warning(f"⚠️ Попытка {attempt + 1} для {filename} не удалась: {e}")
                if attempt < DOWNLOAD_CONFIG['retry_attempts'] - 1:
                    wait_time = 2 ** attempt 
                    logger.info(f"Ожидание {wait_time} секунд перед следующей попыткой...")
                    time.sleep(wait_time)
                else:
                    logger.error(f"❌ Не удалось скачать {filename} после {DOWNLOAD_CONFIG['retry_attempts']} попыток")
                    return False, 0
    
    def upload_to_minio(self, local_path, object_name):
        """Загрузка файла в MinIO"""
        try:
            self.minio_client.fput_object(
                MINIO_CONFIG['bucket_name'],
                object_name,
                local_path,
                content_type='application/parquet'
            )
            return True
        except S3Error as e:
            logger.error(f"❌ Ошибка загрузки в MinIO: {e}")
            return False
    
    def process_month(self, year, month, taxi_type, format='parquet'):
        """Обработка одного месяца"""
        # Проверка существования файла на сервере
        exists, size_mb, filename = self.check_file_exists(year, month, taxi_type, format)
        
        if not exists:
            logger.warning(f"⚠️ Файл {filename} не найден")
            self.stats['skipped'] += 1
            return False
        
        # Формирование путей
        url = f"{DOWNLOAD_CONFIG['base_url']}/{filename}"
        local_path = os.path.join(DOWNLOAD_CONFIG['temp_dir'], filename)
        minio_path = build_minio_object_path(taxi_type, year, month, filename)
        
        # Проверка существования файла в MinIO
        try:
            self.minio_client.stat_object(MINIO_CONFIG['bucket_name'], minio_path)
            logger.info(f"Файл {filename} уже существует в MinIO, пропускаем")
            self.stats['skipped'] += 1
            return True
        except S3Error:
            pass  # Файла нет в MinIO, продолжаем
        
        logger.info(f"Загрузка {filename} (размер: {size_mb:.2f} MB)")
        
        # Скачивание файл
        success, file_size = self.download_file(url, local_path, filename)
        
        if success:
            # Загружаем в MinIO
            if self.upload_to_minio(local_path, minio_path):
                logger.info(f"✅ Успешно загружен {filename} в MinIO")
                self.stats['successful'] += 1
                self.stats['total_size_mb'] += size_mb
                
                # Удаляем локальный файл
                os.remove(local_path)
                return True
            else:
                logger.error(f"❌ Ошибка загрузки {filename} в MinIO")
                self.stats['failed'] += 1
        else:
            logger.error(f"❌ Ошибка скачивания {filename}")
            self.stats['failed'] += 1
        
        # Очищстка временных файлов в случае ошибки
        if os.path.exists(local_path):
            os.remove(local_path)
        
        return False
    
    def download_year(self):
        """Загрузка данных NYC Taxi за год, указанный в DOWNLOAD_CONFIG, в MinIO (AS IS)"""

        years = get_config_years()
        # Определяем месяцы
        months = DOWNLOAD_CONFIG.get('months')
        if months is None:
            months = list(range(1, 13))
        else:
            months = list(months)
        # Определяем типы такси
        taxi_types = DOWNLOAD_CONFIG.get('taxi_types')
        if taxi_types is None:
            taxi_types = list(TAXI_TYPES.keys())
        else:
            taxi_types = list(taxi_types)
        # Формат файлов
        file_format = DOWNLOAD_CONFIG.get('format', 'parquet')

        logger.info(f"Начало загрузки данных NYC Taxi за годы: {years}")
        logger.info(f"Месяцы: {months}")
        logger.info(f"Типы такси: {taxi_types}")
        logger.info(f"Формат: {file_format}")
        logger.info(f"Максимально параллельных загрузок: {DOWNLOAD_CONFIG['max_workers']}")
        logger.info("=" * 60)

        tasks = []
        for year in years:
            for taxi_type in taxi_types:
                for month in months:
                    tasks.append((year, month, taxi_type, file_format))

        total_tasks = len(tasks)
        logger.info(f"Всего задач: {total_tasks}")

        with ThreadPoolExecutor(max_workers=DOWNLOAD_CONFIG['max_workers']) as executor:
            futures = [executor.submit(self.process_month, *task) for task in tasks]
            completed = 0
            for future in as_completed(futures):
                completed += 1
                if completed % 5 == 0 or completed == total_tasks:
                    logger.info(f"Прогресс: {completed}/{total_tasks} задач обработано")

        self.print_statistics()
        self.save_statistics(years)

    
    def print_statistics(self):
        """Вывод статистики загрузки"""
        logger.info("=" * 60)
        logger.info("СТАТИСТИКА ЗАГРУЗКИ")
        logger.info("=" * 60)
        logger.info(f"✅ Успешно загружено: {self.stats['successful']}")
        logger.info(f"❌ Ошибок: {self.stats['failed']}")
        logger.info(f"Пропущено: {self.stats['skipped']}")
        logger.info(f"Всего загружено: {self.stats['total_size_mb']:.2f} MB")
        
        if self.stats['successful'] > 0:
            avg_size = self.stats['total_size_mb'] / self.stats['successful']
            logger.info(f"Средний размер файла: {avg_size:.2f} MB")
        
        logger.info("=" * 60)
    
    def save_statistics(self, years=None):
        """Сохранение статистики в файл. years — годы загрузки (для отчёта)."""
        import json
        years = years or [2025]
        years_label = "_".join(str(y) for y in years)
        stats_file = f'nyc_taxi_{years_label}_stats_{datetime.now().strftime("%Y%m%d_%H%M%S")}.json'
        stats = {
            'timestamp': datetime.now().isoformat(),
            'config': {
                'minio_bucket': MINIO_CONFIG['bucket_name'],
                'years': years,
                'max_workers': DOWNLOAD_CONFIG['max_workers']
            },
            'results': self.stats
        }
        with open(stats_file, 'w') as f:
            json.dump(stats, f, indent=2)
        logger.info(f"Статистика сохранена в {stats_file}")
    
    def list_downloaded_files(self):
        """Список загруженных файлов в MinIO"""
        try:
            objects = list(self.minio_client.list_objects(
                MINIO_CONFIG['bucket_name'], 
                prefix="raw/",
                recursive=True
            ))
            
            if objects:
                logger.info(f"\nФайлы в MinIO (bucket: {MINIO_CONFIG['bucket_name']}):")
                
                # Группировка по типу такси
                files_by_type = {}
                for obj in objects:
                    parts = obj.object_name.split('/')
                    if len(parts) >= 3:
                        taxi_type = parts[1]
                        if taxi_type not in files_by_type:
                            files_by_type[taxi_type] = []
                        files_by_type[taxi_type].append({
                            'name': obj.object_name,
                            'size_mb': obj.size / (1024 * 1024)
                        })
                
                for taxi_type, files in files_by_type.items():
                    logger.info(f"\n{taxi_type.upper()}:")
                    for f in sorted(files, key=lambda x: x['name']):
                        logger.info(f"  - {f['name']} ({f['size_mb']:.2f} MB)")
                
                total_size = sum(obj.size for obj in objects) / (1024 * 1024 * 1024)
                logger.info(f"\nОбщий размер: {total_size:.2f} GB")
                logger.info(f"Всего файлов: {len(objects)}")
            else:
                logger.info("Нет файлов в bucket")
                
        except Exception as e:
            logger.error(f"Ошибка при получении списка файлов: {e}")

def check_data_availability():
    """Проверка доступности данных"""
    years = get_config_years()
    test_months = DOWNLOAD_CONFIG.get('months', [1, 2, 3])
    test_types = DOWNLOAD_CONFIG.get('taxi_types', ['yellow', 'green'])
    logger.info(f"🔍 Проверка доступности данных за годы: {years}...")
    downloader = NYCTaxiDownloader2025()
    available_data = []
    for year in years:
        for taxi_type in test_types:
            for month in test_months:
                exists, size_mb, filename = downloader.check_file_exists(year, month, taxi_type)
                if exists:
                    available_data.append({
                        'filename': filename,
                        'size_mb': size_mb,
                        'month': month,
                        'year': year,
                        'type': taxi_type
                    })
                    logger.info(f"✅ Доступен: {filename} ({size_mb:.2f} MB)")
                else:
                    logger.info(f"❌ Не доступен: {filename}")
    return available_data

def run_from_config():
    """Выполнение загрузки"""
    downloader = NYCTaxiDownloader2025()
    mode = DOWNLOAD_CONFIG.get('type', 1)
    years = get_config_years()
    months = DOWNLOAD_CONFIG.get('months', None)
    taxi_types = DOWNLOAD_CONFIG.get('taxi_types', None)

    print("\n" + "=" * 50)
    print("NYC TAXI DATA DOWNLOADER → MinIO (S3 AS IS)")
    print("=" * 50)
    print(f"Режим работы (type): {mode}")
    print(f"Год(а) (year): {years}")
    print(f"Месяцы (months): {months if months else 'Все'}")
    print(f"Типы такси (taxi_types): {taxi_types if taxi_types else 'Все'}")
    print("=" * 50)

    if mode == 1:
        logger.info("Режим 1: Загрузка файлов за указанный диапазон дат")
        result = downloader.download_year()
        logger.info("Загрузка завершена.")
    elif mode == 2:
        logger.info("Режим 2: Проверка доступности файлов за указанный диапазон дат")
        available = check_data_availability()
        if available:
            print(f"Доступно {len(available)} файлов для скачивания.")
        else:
            print("Нет доступных файлов для указанного диапазона.")
    else:
        logger.error("❌ Неизвестное значение type в DOWNLOAD_CONFIG. Поддерживаются только 1 и 2.")

    # Вспомогательная опция: показать файлы в bucket
    if DOWNLOAD_CONFIG.get('list_downloaded_files', False):
        downloader.list_downloaded_files()

if __name__ == "__main__":
    print(f"""
    {"=" * 50   }
    NYC TAXI DATA DOWNLOADER → MinIO        
    Загрузка в S3 AS IS {DOWNLOAD_CONFIG.get('year')}        
 {"=" * 50   }
    """)
    run_from_config()