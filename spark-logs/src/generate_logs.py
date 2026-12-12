"""Генератор синтетического CSV-файла логов для обработки в Apache Spark."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timedelta
import json
from pathlib import Path
import random

DEFAULT_CONFIG_PATH = Path("configs/log_config.json")


@dataclass(frozen=True)
class GeneratorConfig:
    """Параметры конфигурации для генерации синтетических логов."""

    num_rows: int
    output_file: Path
    seed: int
    batch_size: int
    start_date: datetime
    days_range: int
    users: tuple[str, ...]
    actions: tuple[str, ...]
    resources: tuple[str, ...]
    results: tuple[str, ...]
    result_weights: tuple[float, ...]

    @classmethod
    def from_json(cls, config_path: Path) -> GeneratorConfig:
        """Загружает и разбирает конфигурацию генератора из JSON-файла.

        Args:
            config_path: Путь к JSON-файлу конфигурации.

        Returns:
            Заполненный экземпляр GeneratorConfig.

        Raises:
            FileNotFoundError: Если файл конфигурации не найден.
            KeyError: Если в конфигурации отсутствует обязательный ключ.
            ValueError: Если параметр start_date имеет неверный формат.
        """
        with config_path.open(mode="r", encoding="utf-8-sig") as file_obj:
            raw = json.load(file_obj)

        return cls(
            num_rows=int(raw["num_rows"]),
            output_file=Path(raw["output_file"]),
            seed=int(raw["seed"]),
            batch_size=int(raw["batch_size"]),
            start_date=datetime.strptime(
                raw["start_date"], "%Y-%m-%d %H:%M:%S"
            ),
            days_range=int(raw["days_range"]),
            users=tuple(raw["users"]),
            actions=tuple(raw["actions"]),
            resources=tuple(raw["resources"]),
            results=tuple(raw["results"]),
            result_weights=tuple(float(w) for w in raw["result_weights"]),
        )


class LogCsvGenerator:
    """Генератор CSV-файла с синтетическими записями логов."""

    CSV_HEADERS = (
        "event_time",
        "user",
        "action",
        "resource",
        "result",
        "duration_sec",
    )

    def __init__(self, config: GeneratorConfig) -> None:
        """Инициализирует генератор с заданной конфигурацией.

        Args:
            config: Параметры размера датасета, пути вывода и наборов значений.
        """
        self._config = config

    @staticmethod
    def build_row(
        rng: random.Random,
        config: GeneratorConfig,
        total_seconds: int,
    ) -> tuple[str, str, str, str, str, float]:
        """Формирует одну синтетическую запись лога.

        Args:
            rng: Экземпляр генератора случайных чисел.
            config: Конфигурация с перечислениями и диапазоном дат.
            total_seconds: Длина временного интервала в секундах.

        Returns:
            Кортеж из 6 полей записи лога.
        """
        event_ts = config.start_date + timedelta(
            seconds=rng.randint(0, total_seconds)
        )
        return (
            event_ts.strftime("%Y-%m-%d %H:%M:%S"),
            rng.choice(config.users),
            rng.choice(config.actions),
            rng.choice(config.resources),
            rng.choices(config.results, weights=config.result_weights, k=1)[0],
            round(rng.uniform(0.01, 15.0), 3),
        )

    def generate(self) -> None:
        """Генерирует записи логов и сохраняет их в CSV-файл."""
        rng = random.Random(self._config.seed)
        total_seconds = self._config.days_range * 24 * 3600

        with self._config.output_file.open(
            mode="w", newline="", encoding="utf-8"
        ) as file_obj:
            writer = csv.writer(file_obj)
            writer.writerow(self.CSV_HEADERS)

            batch: list[tuple[str, str, str, str, str, float]] = []
            for _ in range(self._config.num_rows):
                batch.append(self.build_row(rng, self._config, total_seconds))

                if len(batch) >= self._config.batch_size:
                    writer.writerows(batch)
                    batch.clear()

            if batch:
                writer.writerows(batch)

        print(
            f"Готово: сгенерировано {self._config.num_rows} записей "
            f"в {self._config.output_file}"
        )


def main() -> None:
    """Точка входа для генерации CSV-файла с логами."""
    config = GeneratorConfig.from_json(DEFAULT_CONFIG_PATH)
    LogCsvGenerator(config).generate()


if __name__ == "__main__":
    main()