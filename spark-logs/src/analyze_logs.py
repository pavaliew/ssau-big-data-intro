"""Анализ логов в Apache Spark (PySpark) с интеграцией HDFS и YARN."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

DEFAULT_CONFIG_PATH = Path("configs/spark_config.json")


@dataclass(frozen=True)
class SparkJobConfig:
    """Параметры запуска Spark-приложения и аналитических запросов."""

    app_name: str
    master: str
    input_path: str
    since_date: str
    success_status: str
    ui_port: int

    @classmethod
    def from_json(cls, config_path: Path) -> SparkJobConfig:
        """Загружает параметры Spark-задачи из JSON-файла.

        Args:
            config_path: Путь к файлу конфигурации.

        Returns:
            Экземпляр SparkJobConfig.
        """
        with config_path.open(mode="r", encoding="utf-8-sig") as file_obj:
            raw = json.load(file_obj)

        return cls(
            app_name=str(raw["app_name"]),
            master=str(raw["master"]),
            input_path=str(raw["input_path"]),
            since_date=str(raw["since_date"]),
            success_status=str(raw["success_status"]),
            ui_port=int(raw["ui_port"]),
        )


class LogAnalyzer:
    """Анализатор логов на базе Apache Spark (PySpark)."""

    LOG_SCHEMA = StructType([
        StructField("event_time", TimestampType(), nullable=False),
        StructField("user", StringType(), nullable=False),
        StructField("action", StringType(), nullable=False),
        StructField("resource", StringType(), nullable=False),
        StructField("result", StringType(), nullable=False),
        StructField("duration_sec", DoubleType(), nullable=False),
    ])

    def __init__(self, config: SparkJobConfig) -> None:
        """Инициализирует анализатор с заданной конфигурацией.

        Args:
            config: Параметры запуска Spark-приложения.
        """
        self._config = config

    def _create_spark_session(self) -> SparkSession:
        """Создаёт и настраивает сессию SparkSession.

        Returns:
            Активный экземпляр SparkSession.
        """
        return (
            SparkSession.builder.appName(self._config.app_name)
            .master(self._config.master)
            .config("spark.ui.port", str(self._config.ui_port))
            .getOrCreate()
        )

    def _load_logs(self, spark: SparkSession) -> DataFrame:
        """Считывает CSV-файл логов из HDFS с явной схемой данных.

        Args:
            spark: Активная сессия SparkSession.

        Returns:
            Кэшированный DataFrame с записями логов.
        """
        return (
            spark.read.option("header", "true")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(self.LOG_SCHEMA)
            .csv(self._config.input_path)
            .cache()
        )

    @staticmethod
    def daily_event_counts(logs_df: DataFrame) -> DataFrame:
        """Запрос 1: посуточное количество событий по убыванию даты.

        SELECT
            CAST(event_time AS DATE) AS event_date,
            COUNT(*) AS event_count
        FROM logs
        GROUP BY CAST(event_time AS DATE)
        ORDER BY event_date DESC;

        Args:
            logs_df: Исходный DataFrame с логами.

        Returns:
            DataFrame с колонками event_date и event_count.
        """
        return (
            logs_df.withColumn("event_date", F.to_date(F.col("event_time")))
            .groupBy("event_date")
            .agg(F.count("*").alias("event_count"))
            .orderBy(F.col("event_date").desc())
        )

    @staticmethod
    def failed_events_by_user(
        logs_df: DataFrame, success_status: str
    ) -> DataFrame:
        """Запрос 2: количество неуспешных событий у каждого пользователя.

        SELECT
            user,
            COUNT(*) AS failed_count
        FROM logs
        WHERE result != '<success_status>'
        GROUP BY user
        ORDER BY user ASC;

        Args:
            logs_df: Исходный DataFrame с логами.
            success_status: Значение статуса успешного выполнения.

        Returns:
            DataFrame с колонками user и failed_count, отсортированный по user.
        """
        return (
            logs_df.filter(F.col("result") != success_status)
            .groupBy("user")
            .agg(F.count("*").alias("failed_count"))
            .orderBy(F.col("user").asc())
        )

    @staticmethod
    def user_events_since_date(
        logs_df: DataFrame, since_date: str
    ) -> DataFrame:
        """Запрос 3: число событий и время последнего события с заданной даты.

        SELECT
            user,
            COUNT(*) AS event_count,
            MAX(event_time) AS last_event_time
        FROM logs
        WHERE event_time >= TIMESTAMP '<since_date>'
        GROUP BY user
        ORDER BY user ASC;

        Args:
            logs_df: Исходный DataFrame с логами.
            since_date: Нижняя граница времени (YYYY-MM-DD HH:MM:SS).

        Returns:
            DataFrame с колонками user, event_count и last_event_time.
        """
        return (
            logs_df.filter(F.col("event_time") >= F.lit(since_date))
            .groupBy("user")
            .agg(
                F.count("*").alias("event_count"),
                F.max("event_time").alias("last_event_time"),
            )
            .orderBy(F.col("user").asc())
        )

    @staticmethod
    def most_frequent_action_by_user(logs_df: DataFrame) -> DataFrame:
        """Запрос 4: наиболее часто выполняемое действие каждого пользователя.

        WITH action_counts AS (
            SELECT
                user,
                action,
                COUNT(*) AS action_count
            FROM logs
            GROUP BY user, action
        ),
        ranked AS (
            SELECT
                user,
                action,
                action_count,
                ROW_NUMBER() OVER (
                    PARTITION BY user
                    ORDER BY action_count DESC, action ASC
                ) AS rank
            FROM action_counts
        )
        SELECT user, action, action_count
        FROM ranked
        WHERE rank = 1
        ORDER BY user ASC;

        Args:
            logs_df: Исходный DataFrame с логами.

        Returns:
            DataFrame с колонками user, action и action_count.
        """
        action_counts = logs_df.groupBy("user", "action").agg(
            F.count("*").alias("action_count")
        )
        user_window = Window.partitionBy("user").orderBy(
            F.col("action_count").desc(), F.col("action").asc()
        )
        return (
            action_counts.withColumn("rank", F.row_number().over(user_window))
            .filter(F.col("rank") == 1)
            .select("user", "action", "action_count")
            .orderBy(F.col("user").asc())
        )

    def run(self) -> None:
        """Выполняет все 4 запроса и удерживает Spark Web UI открытым."""
        spark = self._create_spark_session()
        spark.sparkContext.setLogLevel("WARN")

        try:
            logs_df = self._load_logs(spark)

            print("\n[OUTPUT] 1. Посуточное количество событий (по убыванию) [OUTPUT]")
            self.daily_event_counts(logs_df).show(50, truncate=False)

            print("\n[OUTPUT] 2. Неуспешные события по пользователям [OUTPUT]")
            self.failed_events_by_user(
                logs_df, self._config.success_status
            ).show(50, truncate=False)

            print(
                f"\n[OUTPUT] 3. События пользователей с {self._config.since_date} "
                f"и время последнего события [OUTPUT] "
            )
            self.user_events_since_date(
                logs_df, self._config.since_date
            ).show(50, truncate=False)

            print("\n[OUTPUT] 4. Самое частое действие каждого пользователя [OUTPUT]")
            self.most_frequent_action_by_user(logs_df).show(
                50, truncate=False
            )

            print(
                f"\nSpark Web UI доступен по адресу: "
                f"{spark.sparkContext.uiWebUrl}"
            )
            input(
                "Для закрытия модуля нажмите Enter"
            )
        finally:
            spark.stop()


def main() -> None:
    """Точка входа для запуска анализа логов в Apache Spark."""
    config = SparkJobConfig.from_json(DEFAULT_CONFIG_PATH)
    LogAnalyzer(config).run()


if __name__ == "__main__":
    main()