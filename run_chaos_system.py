import threading
import time

from chaos_framework import ChaosFramework
from resilient_pipeline import ResilientDataPipeline
from resilience_monitor import ResilienceMonitor


def run_chaos_engineering_system():
    print("  ЗАПУСКАЕМ СИСТЕМУ CHAOS ENGINEERING")
    print("=" * 60)

    # 1. Компоненты (общий клиент!)
    pipeline = ResilientDataPipeline(use_localstack=True)
    chaos = ChaosFramework(use_localstack=True)
    chaos.client = pipeline.client
    chaos._original_upload = pipeline.client.upload_csv_to_s3
    chaos._original_download = pipeline.client.download_csv_from_s3
    chaos._original_send = pipeline.client.send_message
    chaos._original_receive = pipeline.client.receive_messages

    monitor = ResilienceMonitor(use_localstack=True)
    monitor.pipeline = pipeline
    monitor.chaos = chaos

    print("\n  ЭТАП 1: БАЗОВОЕ ТЕСТИРОВАНИЕ")
    success_normal = pipeline.run_resilient_pipeline(enable_chaos=False)
    print(f"  Результат без хаоса: {'УСПЕХ' if success_normal else 'ПРОВАЛ'}")

    print("\n  ЭТАП 2: CHAOS ENGINEERING")
    def run_chaos_monkey():
        chaos.run_chaos_monkey(duration=30, interval=10)  # демо: 30с

    chaos_thread = threading.Thread(target=run_chaos_monkey, daemon=True)
    chaos_thread.start()

    print("\n  ЭТАП 3: МОНИТОРИНГ УСТОЙЧИВОСТИ")
    monitor.collect_metrics(duration=30, interval=10)  # демо: 30с

    chaos_thread.join(timeout=35)

    print("\n  ЭТАП 4: АНАЛИЗ РЕЗУЛЬТАТОВ")
    chaos_report = chaos.generate_report()
    resilience_report = monitor.generate_resilience_report()

    print("\n  ИТОГОВЫЕ РЕЗУЛЬТАТЫ:")
    print("=" * 40)
    if chaos_report and resilience_report:
        print(f"  Chaos экспериментов: {chaos_report['total_experiments']}")
        print(f"  Успешность системы: {resilience_report['success_rate']:.1f}%")
        print(f"  Среднее время ответа: {resilience_report['avg_duration']:.2f}с")
        print(f"  Всего retry: {resilience_report['total_retries']}")
        print(f"  Ошибок в DLQ: {resilience_report['total_dlq_errors']}")

        if resilience_report["success_rate"] >= 85:
            print("\n  ВЫСОКАЯ УСТОЙЧИВОСТЬ: Система надежно работает под нагрузкой!")
        elif resilience_report["success_rate"] >= 70:
            print("\n  СРЕДНЯЯ УСТОЙЧИВОСТЬ: Система работает, но нужны улучшения")
        else:
            print("\n  НИЗКАЯ УСТОЙЧИВОСТЬ: Система требует значительных улучшений")

    print("\n  СИСТЕМА CHAOS ENGINEERING ЗАВЕРШИЛА РАБОТУ")


if __name__ == "__main__":
    try:
        run_chaos_engineering_system()
    except KeyboardInterrupt:
        print("\n  Ручная остановка системы")
    except Exception as e:
        print(f"  Ошибка: {e}")