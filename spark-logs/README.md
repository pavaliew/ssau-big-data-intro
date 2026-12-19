# Spark Logs Analysis

Генерация синтетического датасета логов (1 000 000 записей) и выполнение 4 аналитических запросов средствами Apache Spark (`pyspark`) с интеграцией HDFS и YARN.

## Структура проекта

```text
spark-logs/
├── configs/
│   ├── log_config.json      # Параметры генерации CSV-файла логов
│   └── spark_config.json    # Параметры SparkSession и аналитических запросов
├── logs/
│   └── logs.csv             # Сгенерированный датасет логов
├── src/
│   ├── __init__.py          # Экспорт публичных классов пакета
│   ├── generate_logs.py     # Генератор CSV-файла логов
│   └── analyze_logs.py      # Аналитика логов на PySpark
├── pyproject.toml           # Конфигурация проекта и зависимости
├── uv.lock                  # Зафиксированные версии пакетов
└── README.md
```

## Быстрый старт

### 1. Генерация датасета
```powershell
uv run .\src\generate_logs.py
```

### 2. Загрузка `logs.csv` в HDFS
```powershell
hdfs dfs -mkdir -p /lab4/input
hdfs dfs -put -f D:\mapred_code\spark-logs\logs\logs.csv /lab4/input/
hdfs dfs -ls -h /lab4/input
```

### 3. Запуск анализа в Apache Spark
```powershell
$env:TEMP = "D:\spark-tmp"
$env:TMP = "D:\spark-tmp"
$env:SPARK_LOCAL_DIRS = "D:\spark-tmp"
$env:HADOOP_CONF_DIR = "D:\hdp\hadoop-3.2.2\etc\hadoop"
$env:PYSPARK_PYTHON = "D:\mapred_code\spark-logs\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "D:\mapred_code\spark-logs\.venv\Scripts\python.exe"
uv run .\src\analyze_logs.py
```

Во время работы приложения трекер задач **Spark Web UI** доступен на `http://localhost:4040`, а монитор кластера **YARN** — на `http://localhost:8088`.

Источники и на что ориентировался:
https://docs.arenadata.io/ru/ADH/current/spark/architecture.html - Архитектура Spark  
