import subprocess
from pathlib import Path

import pyarrow.parquet as pq

FILES = {
    "Java MR API": (
        "/lab2/output_java_parquet/part-r-00000.parquet",
        Path("part-r-00000.parquet"),
    ),
    "Python Streaming": (
        "/lab2/output_python_parquet/trigrams_python.parquet",
        Path("python_result.parquet"),
    ),
}


def fetch_from_hdfs(hdfs_path: str, local_path: Path) -> None:
    """Скачивает Parquet-файл из HDFS на локальный диск."""
    subprocess.run(
        ["hdfs", "dfs", "-get", "-f", hdfs_path, str(local_path)],
        shell=True,
        check=True,
        text=True,
        errors="replace",
    )


def show_parquet(title: str, local_path: Path) -> dict:
    """Читает Parquet-файл и выводит его схему и содержимое."""
    table = pq.read_table(local_path)
    data = table.to_pydict()
    print(f"=== {title} ({local_path}) ===")
    print("Схема:")
    print(table.schema)
    print(f"Строк: {table.num_rows}")
    for trigram, count in zip(data["trigram"], data["count"]):
        print(f"  {trigram}\t{count}")
    print()
    return data


def main() -> None:
    results = {}
    for title, (hdfs_path, local_path) in FILES.items():
        fetch_from_hdfs(hdfs_path, local_path)
        results[title] = show_parquet(title, local_path)

    print("Результаты совпадают:", results["Java MR API"] == results["Python Streaming"])


if __name__ == "__main__":
    main()