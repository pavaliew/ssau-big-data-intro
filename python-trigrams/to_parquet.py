"""Конвертация вывода Hadoop Streaming (TSV) в формат Apache Parquet и загрузка в HDFS."""

import subprocess
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def read_hdfs_tsv(hdfs_path: str) -> tuple[list[str], list[int]]:
    """Читает TSV-файл из HDFS и извлекает триграммы и их частоты.

    Args:
        hdfs_path: Путь к файлу результата в HDFS.

    Returns:
        Кортеж из двух списков: список триграмм и список их частот.
    """
    
    proc = subprocess.run(
        ["hdfs.cmd", "dfs", "-cat", hdfs_path],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=True,
    )
    trigrams: list[str] = []
    counts: list[int] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line or "\t" not in line:
            continue
        trigram, count_str = line.split("\t", 1)
        trigrams.append(trigram)
        counts.append(int(count_str))
    return trigrams, counts


def save_to_parquet_and_upload(
    hdfs_input: str, local_parquet: Path, hdfs_output_dir: str
) -> None:
    """Сохраняет статистику триграмм в файл Parquet и загружает его в HDFS.

    Args:
        hdfs_input: Путь к исходному TSV-файлу в HDFS.
        local_parquet: Локальный путь для временного сохранения Parquet-файла.
        hdfs_output_dir: Целевой каталог в HDFS для загрузки Parquet-файла.
    """
    
    trigrams, counts = read_hdfs_tsv(hdfs_input)
    table = pa.table({"trigram": trigrams, "count": counts})
    pq.write_table(table, local_parquet)

    subprocess.run(["hdfs.cmd", "dfs", "-mkdir", "-p", hdfs_output_dir], check=True)
    subprocess.run(
        [
            "hdfs.cmd",
            "dfs",
            "-put",
            "-f",
            str(local_parquet),
            f"{hdfs_output_dir}/{local_parquet.name}",
        ],
        check=True,
    )
    print("Записано строк:", table.num_rows)
    print(pq.read_table(local_parquet).to_pydict())


def main() -> None:
    """Точка входа для конвертации результата Подзадачи 3 в Parquet."""
    
    save_to_parquet_and_upload(
        hdfs_input="/lab2/output_python/part-00000",
        local_parquet=Path("trigrams_python.parquet"),
        hdfs_output_dir="/lab2/output_python_parquet",
    )


if __name__ == "__main__":
    main()