import json
import time
from datetime import datetime

import matplotlib.pyplot as plt
import pandas as pd

from resilient_pipeline import ResilientDataPipeline


class ResilienceMonitor:
    def __init__(self, use_localstack=True):
        self.pipeline = ResilientDataPipeline(use_localstack)
        self.chaos = self.pipeline.chaos
        self.metrics = []

    def collect_metrics(self, duration=30, interval=5):
        """Собираем метрики устойчивости."""
        print(f"📊 Собираем метрики в течение {duration} секунд...")
        start_time = time.time()
        iteration = 0

        while time.time() - start_time < duration:
            iteration += 1
            print(f"\n📈 Итерация {iteration}")

            pipeline_start = time.time()
            success = self.pipeline.run_resilient_pipeline(
                enable_chaos=True
            )
            pipeline_duration = time.time() - pipeline_start

            metrics = {
                "timestamp": datetime.now().isoformat(),
                "iteration": iteration,
                "pipeline_success": bool(success),
                "pipeline_duration": pipeline_duration,
                "retry_count": self.pipeline.retry_count,
                "dlq_errors": self.pipeline.monitor_dead_letter_queue(1),
                "chaos_experiments": len(self.chaos.experiments_log),
            }
            self.metrics.append(metrics)

            print(f"✅ Успех пайплайна: {success}")
            print(f"⏱️ Длительность: {pipeline_duration:.2f} с")
            print(f"🔄 Попытки загрузки: {self.pipeline.retry_count}")

            self.pipeline.retry_count = 0

            time_left = duration - (time.time() - start_time)
            if time_left > interval:
                time.sleep(interval)
            else:
                break

        print(f"\n🎉 Собрано итераций: {len(self.metrics)}")
        return self.metrics

    def generate_resilience_report(self):
        """Создаем отчет об устойчивости."""
        if not self.metrics:
            print("Нет данных для отчета")
            return None

        dataframe = pd.DataFrame(self.metrics)

        success_rate = (
            dataframe["pipeline_success"].sum() / len(dataframe) * 100
        )
        average_duration = dataframe["pipeline_duration"].mean()
        total_retries = int(dataframe["retry_count"].sum())
        total_dlq_errors = int(dataframe["dlq_errors"].sum())

        print("\n📊 ОТЧЕТ ОБ УСТОЙЧИВОСТИ")
        print("=" * 40)
        print(f"Успешность пайплайна: {success_rate:.1f}%")
        print(f"Среднее время выполнения: {average_duration:.2f} с")
        print(f"Всего попыток загрузки: {total_retries}")
        print(f"Ошибок в DLQ: {total_dlq_errors}")
        print(f"Chaos экспериментов: {len(self.chaos.experiments_log)}")

        self.create_visualizations(dataframe)

        report = {
            "timestamp": datetime.now().isoformat(),
            "success_rate": float(success_rate),
            "average_duration": float(average_duration),
            "total_retries": total_retries,
            "total_dlq_errors": total_dlq_errors,
            "total_chaos_experiments": len(self.chaos.experiments_log),
            "detailed_metrics": self.metrics,
        }

        with open(
            "resilience_report.json",
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(
                report,
                file,
                indent=2,
                ensure_ascii=False,
                default=str,
            )

        print("✅ Отчет сохранен в resilience_report.json")
        return report

    def create_visualizations(self, dataframe):
        """Сохраняем графики метрик устойчивости."""
        print("📈 Создаем графики...")

        figure, axes = plt.subplots(2, 2, figsize=(12, 8))

        success_by_iteration = (
            dataframe["pipeline_success"].astype(int).cumsum()
            / dataframe["iteration"]
        )
        axes[0, 0].plot(
            dataframe["iteration"],
            success_by_iteration,
            marker="o",
        )
        axes[0, 0].set_title("Успешность пайплайна")
        axes[0, 0].set_xlabel("Итерация")
        axes[0, 0].set_ylabel("Доля успешных запусков")
        axes[0, 0].grid(True)

        axes[0, 1].plot(
            dataframe["iteration"],
            dataframe["pipeline_duration"],
            marker="s",
        )
        axes[0, 1].set_title("Время выполнения")
        axes[0, 1].set_xlabel("Итерация")
        axes[0, 1].set_ylabel("Секунды")
        axes[0, 1].grid(True)

        axes[1, 0].bar(
            dataframe["iteration"],
            dataframe["retry_count"],
        )
        axes[1, 0].set_title("Попытки загрузки")
        axes[1, 0].set_xlabel("Итерация")
        axes[1, 0].set_ylabel("Количество")

        axes[1, 1].bar(
            dataframe["iteration"],
            dataframe["dlq_errors"],
        )
        axes[1, 1].set_title("Ошибки в DLQ")
        axes[1, 1].set_xlabel("Итерация")
        axes[1, 1].set_ylabel("Количество")

        figure.tight_layout()
        figure.savefig(
            "resilience_metrics.png",
            dpi=200,
            bbox_inches="tight",
        )
        plt.close(figure)

        print("✅ График сохранен в resilience_metrics.png")


if __name__ == "__main__":
    monitor = ResilienceMonitor(use_localstack=True)
    monitor.collect_metrics(duration=30, interval=5)
    monitor.generate_resilience_report()