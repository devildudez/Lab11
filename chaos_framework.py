import json
import random
import threading
import time
from datetime import datetime

import pandas as pd
import psutil

from cloud_client import CloudDataClient


class ChaosFramework:
    def __init__(self, use_localstack=True):
        self.client = CloudDataClient(use_localstack)
        self.experiments_log = []
        self.current_duration = 0
        self.original_upload = None

    def log_experiment(self, experiment_type, description, success):
        self.experiments_log.append(
            {
                "timestamp": datetime.now().isoformat(),
                "type": experiment_type,
                "description": description,
                "success": bool(success),
                "duration": self.current_duration,
            }
        )
        result = "✅ УСПЕХ" if success else "❌ ПРОВАЛ"
        print(f"📝 {experiment_type}: {description} — {result}")

    def network_latency(self, duration=5, latency_ms=500):
        """Временно добавляем задержку к загрузке файлов."""
        self.current_duration = duration
        original_upload = self.client.upload_csv_to_s3

        def delayed_upload(*args, **kwargs):
            time.sleep(max(latency_ms, 0) / 1000)
            return original_upload(*args, **kwargs)

        try:
            self.client.upload_csv_to_s3 = delayed_upload
            time.sleep(max(duration, 0))
            self.log_experiment(
                "NETWORK_LATENCY",
                f"Задержка {latency_ms} мс в течение {duration} с",
                True,
            )
            return True
        except Exception as error:
            self.log_experiment(
                "NETWORK_LATENCY",
                f"Задержка {latency_ms} мс",
                False,
            )
            print(f"❌ Ошибка: {error}")
            return False
        finally:
            self.client.upload_csv_to_s3 = original_upload

    def service_failure(self, service_type, failure_duration=5):
        """Временно моделируем отказ S3 или SQS."""
        self.current_duration = failure_duration
        originals = {}

        try:
            if service_type == "S3":
                originals["upload"] = self.client.upload_csv_to_s3
                originals["download"] = self.client.download_csv_from_s3

                def fail_s3(*args, **kwargs):
                    raise RuntimeError("S3 недоступен: chaos experiment")

                self.client.upload_csv_to_s3 = fail_s3
                self.client.download_csv_from_s3 = fail_s3

            elif service_type == "SQS":
                originals["send"] = self.client.send_message
                originals["receive"] = self.client.receive_messages

                def fail_sqs(*args, **kwargs):
                    raise RuntimeError("SQS недоступен: chaos experiment")

                self.client.send_message = fail_sqs
                self.client.receive_messages = fail_sqs

            else:
                raise ValueError("service_type должен быть S3 или SQS")

            time.sleep(max(failure_duration, 0))
            self.log_experiment(
                "SERVICE_FAILURE",
                f"Отказ {service_type} в течение {failure_duration} с",
                True,
            )
            return True

        except Exception as error:
            self.log_experiment(
                "SERVICE_FAILURE",
                f"Отказ {service_type}",
                False,
            )
            print(f"❌ Ошибка: {error}")
            return False

        finally:
            if "upload" in originals:
                self.client.upload_csv_to_s3 = originals["upload"]
                self.client.download_csv_from_s3 = originals["download"]

            if "send" in originals:
                self.client.send_message = originals["send"]
                self.client.receive_messages = originals["receive"]

    def high_cpu_load(self, duration=5, load_percent=70):
        """Создаем ограниченную нагрузку и записываем показатель CPU."""
        self.current_duration = duration
        duration = max(duration, 0)
        load_percent = min(max(load_percent, 1), 100)
        end_time = time.monotonic() + duration
        stop_event = threading.Event()

        def stress_cpu():
            busy_time = 0.02 * load_percent / 100
            idle_time = 0.02 - busy_time

            while not stop_event.is_set() and time.monotonic() < end_time:
                busy_until = time.monotonic() + busy_time
                while time.monotonic() < busy_until:
                    pass

                if idle_time > 0:
                    time.sleep(idle_time)

        worker = threading.Thread(target=stress_cpu, daemon=True)

        try:
            worker.start()

            while time.monotonic() < end_time:
                cpu_percent = psutil.cpu_percent(interval=0.5)
                print(f"⚡ Текущая нагрузка CPU: {cpu_percent}%")

            self.log_experiment(
                "HIGH_CPU_LOAD",
                f"Нагрузка CPU до {load_percent}% в течение {duration} с",
                True,
            )
            return True

        except Exception as error:
            self.log_experiment(
                "HIGH_CPU_LOAD",
                f"Нагрузка CPU в течение {duration} с",
                False,
            )
            print(f"❌ Ошибка: {error}")
            return False

        finally:
            stop_event.set()
            if worker.is_alive():
                worker.join(timeout=1)

    def memory_pressure(self, duration=5, memory_mb=100):
        """Временно резервируем память и затем освобождаем её."""
        self.current_duration = duration

        try:
            memory_block = bytearray(max(memory_mb, 0) * 1024 * 1024)
            print(f"💾 Зарезервировано около {memory_mb} МБ")
            time.sleep(max(duration, 0))
            del memory_block

            self.log_experiment(
                "MEMORY_PRESSURE",
                f"Резервирование {memory_mb} МБ на {duration} с",
                True,
            )
            return True

        except Exception as error:
            self.log_experiment(
                "MEMORY_PRESSURE",
                f"Резервирование {memory_mb} МБ",
                False,
            )
            print(f"❌ Ошибка: {error}")
            return False

    def data_corruption(self, probability=0.3):
        """Временно изменяем данные перед загрузкой."""
        if self.original_upload is not None:
            print("⚠️ Порча данных уже включена")
            return False

        self.original_upload = self.client.upload_csv_to_s3
        original_upload = self.original_upload
        probability = min(max(probability, 0), 1)

        def corrupting_upload(dataframe, bucket_name, file_key):
            if random.random() < probability:
                corrupted_data = dataframe.copy()

                if not corrupted_data.empty:
                    corrupted_data.iloc[0, 0] = None

                print("📉 Для эксперимента изменена первая ячейка")
                dataframe_to_upload = corrupted_data
            else:
                dataframe_to_upload = dataframe

            return original_upload(
                dataframe_to_upload,
                bucket_name,
                file_key,
            )

        self.client.upload_csv_to_s3 = corrupting_upload
        self.current_duration = 0
        self.log_experiment(
            "DATA_CORRUPTION",
            f"Вероятность изменения данных {probability * 100:.0f}%",
            True,
        )
        return True

    def stop_data_corruption(self):
        """Восстанавливаем обычную загрузку данных."""
        if self.original_upload is not None:
            self.client.upload_csv_to_s3 = self.original_upload
            self.original_upload = None
            print("✅ Порча данных остановлена")

    def run_chaos_monkey(self, duration=30, interval=5):
        """Запускаем случайные короткие эксперименты."""
        print(f"🐵 Chaos Monkey работает {duration} с")
        start_time = time.time()
        experiment_count = 0

        experiments = [
            lambda: self.network_latency(2, 200),
            lambda: self.service_failure("S3", 2),
            lambda: self.service_failure("SQS", 2),
            lambda: self.high_cpu_load(2, 70),
            lambda: self.memory_pressure(2, 50),
            lambda: self.data_corruption(0.4),
        ]

        try:
            while time.time() - start_time < duration:
                experiment = random.choice(experiments)

                if experiment():
                    experiment_count += 1

                self.stop_data_corruption()

                time_left = duration - (time.time() - start_time)
                if time_left > interval:
                    time.sleep(interval)
                else:
                    break
        finally:
            self.stop_data_corruption()

        print(f"🎉 Выполнено экспериментов: {experiment_count}")
        return experiment_count

    def generate_report(self):
        """Сохраняем результаты экспериментов в JSON."""
        if not self.experiments_log:
            print("Нет данных для отчета")
            return None

        dataframe = pd.DataFrame(self.experiments_log)
        stats = dataframe.groupby("type").agg(
            total=("success", "count"),
            successful=("success", "sum"),
            average_duration=("duration", "mean"),
        )
        stats["success_rate"] = (
                stats["successful"] / stats["total"] * 100
        )

        total_experiments = int(len(dataframe))
        successful_experiments = int(dataframe["success"].sum())
        success_rate = successful_experiments / total_experiments * 100

        report = {
            "timestamp": datetime.now().isoformat(),
            "total_experiments": total_experiments,
            "successful_experiments": successful_experiments,
            "success_rate": success_rate,
            "experiment_details": dataframe.to_dict("records"),
            "statistics": stats.reset_index().to_dict("records"),
        }

        with open("chaos_report.json", "w", encoding="utf-8") as file:
            json.dump(
                report,
                file,
                indent=2,
                ensure_ascii=False,
                default=str,
            )

        print("✅ Отчет сохранен в chaos_report.json")
        return report


if __name__ == "__main__":
    chaos = ChaosFramework(use_localstack=True)
    chaos.network_latency(duration=1, latency_ms=200)
    chaos.service_failure("S3", failure_duration=1)
    chaos.high_cpu_load(duration=2, load_percent=60)
    chaos.data_corruption(probability=0.5)
    chaos.stop_data_corruption()
    chaos.generate_report()