"""Модуль для работы со статистикой триграмм в Apache HBase.

Реализует создание таблицы с двумя семействами колонок и ретроспективой
хранения в 3 версии, загрузку данных из Parquet/TSV-файлов, чтение всех
записей таблицы и просмотр истории версий.

Пример использования:
    uv run hbase_trigrams.py create
    uv run hbase_trigrams.py load java_result.parquet
    uv run hbase_trigrams.py read
    uv run hbase_trigrams.py history "one two three"
"""

from datetime import datetime
import os
import sys

import happybase
import pyarrow.parquet as pq

TABLE_NAME = "trigrams_stats"
MAX_VERSIONS = 3
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9090


def get_connection(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
) -> happybase.Connection:
    """Создаёт подключение к Thrift-серверу Apache HBase.

    Args:
        host: Имя хоста или IP-адрес Thrift-сервера.
        port: Порт Thrift-сервера.

    Returns:
        Активный объект подключения happybase.Connection.
    """
    return happybase.Connection(host=host, port=port, timeout=10000)


def create_table(conn: happybase.Connection) -> None:
    """Создаёт таблицу для триграмм с ретроспективой 3 изменения.

    Если таблица уже существует, повторное создание пропускается.

    Args:
        conn: Активное подключение к HBase.
    """
    existing_tables = [name.decode("utf-8") for name in conn.tables()]
    if TABLE_NAME in existing_tables:
        print(f"Таблица '{TABLE_NAME}' уже существует.")
        return

    families = {
        "stats": {"max_versions": MAX_VERSIONS},
        "meta": {"max_versions": MAX_VERSIONS},
    }
    conn.create_table(TABLE_NAME, families)
    print(
        f"Таблица '{TABLE_NAME}' создана "
        f"(семейства: stats, meta; версий: {MAX_VERSIONS})."
    )


def read_input_file(file_path: str) -> list[tuple[str, int]]:
    """Считывает триграммы и их частоты из Parquet или TSV-файла.

    Args:
        file_path: Путь к входному файлу (.parquet или текстовому файлу
            с разделителем табуляции).

    Returns:
        Список кортежей вида (триграмма, количество_вхождений).

    Raises:
        FileNotFoundError: Если указанный файл не найден.
    """
    records: list[tuple[str, int]] = []
    if file_path.lower().endswith(".parquet"):
        table = pq.read_table(file_path)
        data = table.to_pydict()
        cols = list(data.keys())
        trigram_col = "trigram" if "trigram" in cols else cols[0]
        count_col = "count" if "count" in cols else cols[1]
        for trigram, count in zip(data[trigram_col], data[count_col]):
            records.append((str(trigram), int(count)))
    else:
        with open(file_path, "r", encoding="utf-8") as file_obj:
            for line in file_obj:
                stripped = line.strip()
                if not stripped:
                    continue
                parts = stripped.split("\t")
                if len(parts) == 2:
                    records.append((parts[0], int(parts[1])))
    return records


def load_file(conn: happybase.Connection, file_path: str) -> None:
    """Загружает данные из одного файла в таблицу HBase с накоплением.

    Для существующих триграмм увеличивает счётчики stats:count и
    stats:file_count, а также обновляет метаданные последнего файла и даты.

    Args:
        conn: Активное подключение к HBase.
        file_path: Путь к файлу с результатами подсчёта триграмм.
    """
    table = conn.table(TABLE_NAME)
    file_name = os.path.basename(file_path)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    records = read_input_file(file_path)

    for trigram, count in records:
        row_key = trigram.encode("utf-8")
        existing = table.row(row_key)

        old_count = int(existing.get(b"stats:count", b"0").decode("utf-8"))
        old_files = int(
            existing.get(b"stats:file_count", b"0").decode("utf-8")
        )

        table.put(
            row_key,
            {
                b"stats:count": str(old_count + count).encode("utf-8"),
                b"stats:file_count": str(old_files + 1).encode("utf-8"),
                b"meta:last_file": file_name.encode("utf-8"),
                b"meta:last_date": now_str.encode("utf-8"),
            },
        )
    print(f"Загружено {len(records)} записей из '{file_name}' ({now_str}).")


def read_all(conn: happybase.Connection) -> None:
    """Выводит все актуальные записи таблицы в стандартный вывод.

    Args:
        conn: Активное подключение к HBase.
    """
    table = conn.table(TABLE_NAME)
    print(f"\n--- Содержимое таблицы '{TABLE_NAME}' ---")
    row_count = 0
    for key, data in table.scan():
        trigram = key.decode("utf-8")
        stat_count = data.get(b"stats:count", b"").decode("utf-8")
        file_count = data.get(b"stats:file_count", b"").decode("utf-8")
        last_file = data.get(b"meta:last_file", b"").decode("utf-8")
        last_date = data.get(b"meta:last_date", b"").decode("utf-8")
        print(
            f"{trigram:<30} | count={stat_count:<5} | files={file_count:<3} "
            f"| last_file={last_file} | last_date={last_date}"
        )
        row_count += 1
    print(f"Всего строк: {row_count}\n")


def read_versions(conn: happybase.Connection, trigram: str) -> None:
    """Выводит историю версий (до 3 изменений) для указанной триграммы.

    Args:
        conn: Активное подключение к HBase.
        trigram: Ключ строки (триграмма), для которой запрашивается история.
    """
    table = conn.table(TABLE_NAME)
    row_key = trigram.encode("utf-8")
    columns = [
        b"stats:count",
        b"stats:file_count",
        b"meta:last_file",
        b"meta:last_date",
    ]
    print(f"\n--- История версий (max {MAX_VERSIONS}) для '{trigram}' ---")
    for col in columns:
        cells = table.cells(
            row_key,
            col,
            versions=MAX_VERSIONS,
            include_timestamp=True,
        )
        formatted = [(val.decode("utf-8"), ts) for val, ts in cells]
        print(f"  {col.decode('utf-8')}: {formatted}")


def main(argv: list[str]) -> None:
    """Точка входа CLI-модуля.

    Args:
        argv: Список аргументов командной строки (без имени скрипта).
    """
    if not argv:
        print("Использование:")
        print("  uv run hbase_trigrams.py create")
        print("  uv run hbase_trigrams.py load <путь_к_файлу>")
        print("  uv run hbase_trigrams.py read")
        print('  uv run hbase_trigrams.py history "<триграмма>"')
        sys.exit(1)

    command = argv[0]
    conn = get_connection()
    try:
        if command == "create":
            create_table(conn)
        elif command == "load" and len(argv) >= 2:
            load_file(conn, argv[1])
        elif command == "read":
            read_all(conn)
        elif command == "history" and len(argv) >= 2:
            read_versions(conn, argv[1])
        else:
            print("Неизвестная команда или не указаны аргументы.")
            sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main(sys.argv[1:])