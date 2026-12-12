import time

from start_localstack import start_localstack
from resilient_pipeline import ResilientDataPipeline
from resilience_monitor import ResilienceMonitor


def run_chaos_engineering_system():
    print("🎲 ЗАПУСКАЕМ СИСТЕМУ CHAOS ENGINEERING")
    print("=" * 50)

    if not start_localstack():
        print("❌ Не удалось запустить LocalStack")
        return False

    time.sleep(5)

    pipeline = ResilientDataPipeline(use_localstack=True)

    print("\n🎯 ЭТАП 1: ОБЫЧНЫЙ ЗАПУСК")
    normal_success = pipeline.run_resilient_pipeline(
        enable_chaos=False
    )

    print("\n🎯 ЭТАП 2: CHAOS ENGINEERING")
    chaos = pipeline.chaos
    chaos.run_chaos_monkey(duration=12, interval=2)

    print("\n🎯 ЭТАП 3: МОНИТОРИНГ")
    monitor = ResilienceMonitor(use_localstack=True)
    monitor.collect_metrics(duration=15, interval=5)

    print("\n🎯 ЭТАП 4: ОТЧЕТЫ")
    chaos_report = chaos.generate_report()
    resilience_report = monitor.generate_resilience_report()

    print("\n📊 ИТОГОВЫЕ РЕЗУЛЬТАТЫ")
    print(f"Обычный запуск: {normal_success}")
    print(
        "Chaos экспериментов: "
        f"{chaos_report['total_experiments'] if chaos_report else 0}"
    )

    if resilience_report:
        print(
            "Успешность пайплайна: "
            f"{resilience_report['success_rate']:.1f}%"
        )

    print("\n✅ Система завершила работу")
    print("Созданы отчеты и график в папке проекта")
    return True


if __name__ == "__main__":
    try:
        run_chaos_engineering_system()
    except KeyboardInterrupt:
        print("\n🛑 Остановлено пользователем")
    except Exception as error:
        print(f"❌ Ошибка: {error}")