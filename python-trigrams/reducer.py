"""Hadoop Streaming Reducer для агрегации статистики по триграммам."""

import sys
from typing import TextIO


def run_reducer(input_stream: TextIO, output_stream: TextIO) -> None:
    """Суммирует счетчики для отсортированных пар "триграмма\\tколичество".

    Args:
        input_stream: Отсортированный по ключу входной поток (обычно sys.stdin).
        output_stream: Выходной текстовый поток (обычно sys.stdout).
    """

    current_trigram: str | None = None
    current_count = 0

    for raw_line in input_stream:
        line = raw_line.strip()
        if not line:
            continue

        trigram, count_str = line.split("\t", 1)
        count = int(count_str)

        if current_trigram == trigram:
            current_count += count
        else:
            if current_trigram is not None:
                output_stream.write(f"{current_trigram}\t{current_count}\n")
            current_trigram = trigram
            current_count = count

    if current_trigram is not None:
        output_stream.write(f"{current_trigram}\t{current_count}\n")


def main() -> None:
    """Точка входа для запуска редьюсера в Hadoop Streaming."""

    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    run_reducer(sys.stdin, sys.stdout)


if __name__ == "__main__":
    main()