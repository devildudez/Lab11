import subprocess
import time

import requests


def start_localstack():
    try:
        subprocess.run(
            ["docker", "--version"],
            check=True,
            capture_output=True,
        )
    except (FileNotFoundError, subprocess.SubprocessError) as error:
        print(f"❌ Docker is unavailable: {error}")
        return False

    try:
        print("Запускаем контейнеры...")
        subprocess.run(
            ["docker", "compose", "up", "-d"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (FileNotFoundError, subprocess.SubprocessError) as error:
        stderr = getattr(error, "stderr", None)
        message = stderr.strip() if stderr else str(error)
        print(f"❌ Ошибка запуска: {message}")
        return False

    print("Ожидаем запуск LocalStack...")
    for _ in range(30):
        try:
            response = requests.get(
                "http://localhost:4566/_localstack/health",
                timeout=2,
            )
            if response.status_code == 200:
                print("✅ LocalStack запущен")
                return True
        except requests.RequestException:
            pass

        time.sleep(1)

    print("❌ Не удалось дождаться запуска LocalStack")
    return False


def stop_localstack():
    """Останавливаем LocalStack."""
    try:
        subprocess.run(
            ["docker", "compose", "down"],
            check=True,
        )
        print("✅ LocalStack остановлен")
    except (FileNotFoundError, subprocess.SubprocessError) as error:
        print(f"❌ Ошибка остановки: {error}")


if __name__ == "__main__":
    start_localstack()