import time
import random
from datetime import datetime

import pandas as pd

from cloud_client import CloudDataClient
from chaos_framework import ChaosFramework


class ResilientDataPipeline:
    def __init__(self, use_localstack=True):
        self.client = CloudDataClient(use_localstack)
        self.chaos = ChaosFramework(use_localstack)
        self.chaos.client = self.client
        self.retry_count = 0
        self.max_retries = 3
        self.circuit_breaker_failures = 0
        self.circuit_breaker_opened = None
        self.setup_infrastructure()

    def setup_infrastructure(self):
        """Настраиваем инфраструктуру."""
        print("🏗️ Настраиваем устойчивую инфраструктуру...")

        self.raw_bucket = "resilient-raw-data"
        self.processed_bucket = "resilient-processed-data"
        self.dead_letter_queue = self.client.create_queue(
            "dead-letter-queue"
        )

        self.client.create_bucket(self.raw_bucket)
        self.client.create_bucket(self.processed_bucket)

        print("✅ Инфраструктура настроена")

    def generate_sample_data(self, num_records=20):
        """Генерируем тестовые данные."""
        departments = ["IT", "HR", "Finance", "Marketing"]
        data = []

        for i in range(num_records):
            data.append(
                {
                    "transaction_id": f"TXN_{i + 1:06d}",
                    "customer_id": f"CUST_{random.randint(1000, 9999)}",
                    "amount": round(random.uniform(10.0, 1000.0), 2),
                    "department": random.choice(departments),
                    "timestamp": datetime.now().isoformat(),
                    "status": random.choice(
                        ["PENDING", "COMPLETED", "FAILED"]
                    ),
                }
            )

        return pd.DataFrame(data)

    def upload_with_retry(
        self,
        dataframe,
        bucket_name,
        file_key,
        max_retries=3,
    ):
        """Повторяем загрузку, если произошла ошибка."""
        for attempt in range(max_retries):
            self.retry_count += 1
            print(
                f"🔄 Попытка загрузки "
                f"{attempt + 1}/{max_retries}..."
            )

            try:
                success = self.client.upload_csv_to_s3(
                    dataframe,
                    bucket_name,
                    file_key,
                )

                if success:
                    print("✅ Данные успешно загружены")
                    return True

                print("❌ Загрузка не удалась; повторяем...")
            except Exception as e:
                print(f"❌ Ошибка загрузки: {e}")

            time.sleep(2**attempt)

        print("💀 Попытки закончились; отправляем запись в DLQ")
        error_message = {
            "error_type": "UPLOAD_FAILED",
            "bucket": bucket_name,
            "file_key": file_key,
            "timestamp": datetime.now().isoformat(),
            "attempts": max_retries,
        }

        if self.dead_letter_queue:
            self.client.send_message(
                self.dead_letter_queue,
                error_message,
            )

        return False

    def process_with_circuit_breaker(
        self,
        operation_func,
        *args,
        **kwargs,
    ):
        """Блокируем операцию после нескольких ошибок."""
        max_failures = 3
        reset_timeout = 30

        if self.circuit_breaker_failures >= max_failures:
            opened_at = self.circuit_breaker_opened or time.time()

            if time.time() - opened_at < reset_timeout:
                print("🔴 Circuit Breaker: операция заблокирована")
                return None

            print("🟡 Circuit Breaker: повторная попытка")
            self.circuit_breaker_failures = 0
            self.circuit_breaker_opened = None

        try:
            result = operation_func(*args, **kwargs)
            self.circuit_breaker_failures = 0
            self.circuit_breaker_opened = None
            return result
        except Exception as e:
            self.circuit_breaker_failures += 1
            print(f"❌ Ошибка операции: {e}")

            if self.circuit_breaker_failures >= max_failures:
                self.circuit_breaker_opened = time.time()
                print("🔴 Circuit Breaker открыт после нескольких ошибок")

            raise

    def run_resilient_pipeline(self, enable_chaos=False):
        """Запускаем устойчивый пайплайн."""
        print("🚀 ЗАПУСКАЕМ УСТОЙЧИВЫЙ ПАЙПЛАЙН")

        data = self.generate_sample_data(15)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"transactions_{timestamp}.csv"
        file_key = f"raw/{filename}"

        if enable_chaos:
            self.chaos.data_corruption(0.3)

        try:
            upload_success = self.upload_with_retry(
                data,
                self.raw_bucket,
                file_key,
                max_retries=self.max_retries,
            )
        finally:
            if enable_chaos:
                self.chaos.stop_data_corruption()

        if not upload_success:
            print("💥 Не удалось загрузить данные")
            return False

        try:
            processed_data = self.process_with_circuit_breaker(
                self.process_data,
                filename,
            )

            if processed_data is None:
                print("💥 Пайплайн завершился с ошибками")
                return False

            print("🎉 Пайплайн успешно завершен")
            return True
        except Exception as e:
            print(f"💥 Ошибка обработки: {e}")
            return False

    def process_data(self, filename):
        """Загружаем, проверяем и обрабатываем данные."""
        print(f"🔄 Обрабатываем данные: {filename}")

        raw_data = self.client.download_csv_from_s3(
            self.raw_bucket,
            f"raw/{filename}",
        )

        if raw_data is None:
            raise ValueError("Не удалось скачать данные для обработки")

        self.validate_data(raw_data)
        processed_data = raw_data.copy()

        processed_data["amount_category"] = processed_data["amount"].apply(
            lambda amount: (
                "SMALL" if amount < 100
                else "MEDIUM" if amount < 500
                else "LARGE"
            )
        )
        processed_data["processing_timestamp"] = (
            datetime.now().isoformat()
        )

        success = self.client.upload_csv_to_s3(
            processed_data,
            self.processed_bucket,
            f"processed/{filename}",
        )

        if not success:
            raise ValueError("Не удалось сохранить обработанные данные")

        print("✅ Данные успешно обработаны")
        return processed_data

    def validate_data(self, dataframe):
        """Проверяем обязательные поля и значения."""
        required_columns = [
            "transaction_id",
            "customer_id",
            "amount",
            "department",
        ]

        for column in required_columns:
            if column not in dataframe.columns:
                raise ValueError(
                    f"Отсутствует обязательная колонка: {column}"
                )

        if (dataframe["amount"] <= 0).any():
            raise ValueError("Обнаружены неположительные значения amount")

        if dataframe["transaction_id"].duplicated().any():
            raise ValueError("Обнаружены дубликаты transaction_id")

        print("✅ Данные прошли проверку")

    def monitor_dead_letter_queue(self, duration=10):
        """Проверяем очередь ошибок."""
        print(f"👀 Проверяем DLQ в течение {duration} секунд...")
        start_time = time.time()
        error_count = 0

        while time.time() - start_time < duration:
            messages = self.client.receive_messages(
                self.dead_letter_queue
            )

            for message in messages:
                error_count += 1
                body = message["body"]
                print(f"💀 Ошибка в DLQ: {body.get('error_type')}")
                print(f"📁 Файл: {body.get('file_key', 'N/A')}")

                self.client.delete_message(
                    self.dead_letter_queue,
                    message["receipt_handle"],
                )

            time.sleep(2)

        print(f"📊 Найдено ошибок в DLQ: {error_count}")
        return error_count


if __name__ == "__main__":
    pipeline = ResilientDataPipeline(use_localstack=True)

    print("🎯 ТЕСТ 1: Обычный запуск")
    result_normal = pipeline.run_resilient_pipeline(
        enable_chaos=False
    )

    print("\n🎯 ТЕСТ 2: Запуск с экспериментом порчи данных")
    result_chaos = pipeline.run_resilient_pipeline(
        enable_chaos=True
    )

    print("\n📊 РЕЗУЛЬТАТЫ")
    print(f"Обычный запуск: {result_normal}")
    print(f"Запуск с экспериментом: {result_chaos}")

    pipeline.monitor_dead_letter_queue(5)