"""Hadoop Streaming Mapper для подсчета буквенных триграмм."""

import re
import sys
from typing import Iterator, TextIO

WORD_PATTERN = re.compile(r"[^\W\d_]+", flags=re.UNICODE)


def extract_trigrams(line: str) -> Iterator[str]:
    """Извлекает буквенные триграммы из строки скользящим окном.

    Args:
        line: Исходная строка текста.

    Yields:
        Триграммы длиной 3 символа в верхнем регистре.
    """

    for word in WORD_PATTERN.findall(line.upper()):
        if len(word) >= 3:
            for i in range(len(word) - 2):
                yield word[i : i + 3]


def run_mapper(input_stream: TextIO, output_stream: TextIO) -> None:
    """Читает строки из входного потока и выводит пары "триграмма\\t1".

    Args:
        input_stream: Входной текстовый поток (обычно sys.stdin).
        output_stream: Выходной текстовый поток (обычно sys.stdout).
    """

    for line in input_stream:
        for trigram in extract_trigrams(line):
            output_stream.write(f"{trigram}\t1\n")


def main() -> None:
    """Точка входа для запуска маппера в Hadoop Streaming."""

    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    run_mapper(sys.stdin, sys.stdout)


if __name__ == "__main__":
    main()