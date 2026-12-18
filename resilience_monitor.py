import time
import json
from datetime import datetime
import pandas as pd
import matplotlib
matplotlib.use("Agg")  # headless-режим
import matplotlib.pyplot as plt

from resilient_pipeline import ResilientDataPipeline
from chaos_framework import ChaosFramework


class ResilienceMonitor:
    def __init__(self, use_localstack=True):
        self.pipeline = ResilientDataPipeline(use_localstack)
        self.chaos = ChaosFramework(use_localstack)
        # ВАЖНО: один и тот же клиент, чтобы хаос влиял на пайплайн
        self.chaos.client = self.pipeline.client
        self.chaos._original_upload = self.pipeline.client.upload_csv_to_s3
        self.chaos._original_download = self.pipeline.client.download_csv_from_s3
        self.chaos._original_send = self.pipeline.client.send_message
        self.chaos._original_receive = self.pipeline.client.receive_messages
        self.metrics = []

    def _quick_dlq_check(self):
        """Неблокирующая проверка DLQ — просто считаем сообщения."""
        msgs = self.pipeline.client.receive_messages(self.pipeline.dead_letter_queue)
        count = len(msgs)
        for m in msgs:
            self.pipeline.client.delete_message(
                self.pipeline.dead_letter_queue, m["receipt_handle"]
            )
        return count

    def collect_metrics(self, duration=60, interval=5):
        print(f"  Собираем метрики устойчивости в течение {duration}с...")
        start_time = time.time()
        iteration = 0

        while time.time() - start_time < duration:
            iteration += 1
            print(f"\n  Итерация {iteration}")

            pipeline_start = time.time()
            success = self.pipeline.run_resilient_pipeline(enable_chaos=True)
            pipeline_duration = time.time() - pipeline_start

            dlq_errors = self._quick_dlq_check()

            metrics = {
                "timestamp": datetime.now().isoformat(),
                "iteration": iteration,
                "pipeline_success": bool(success),
                "pipeline_duration": pipeline_duration,
                "retry_count": self.pipeline.retry_count,
                "dlq_errors": dlq_errors,
                "chaos_experiments": len(self.chaos.experiments_log),
            }
            self.metrics.append(metrics)

            print(f"    Успех пайплайна: {success}")
            print(f"    Длительность: {pipeline_duration:.2f}с")
            print(f"    Retry попытки: {self.pipeline.retry_count}")
            print(f"    Ошибок в DLQ: {dlq_errors}")

            # сброс счётчика retry на итерацию
            self.pipeline.retry_count = 0

            time_left = duration - (time.time() - start_time)
            if time_left > interval:
                time.sleep(interval)
            else:
                break

        print(f"\n  Сбор метрик завершен: {len(self.metrics)} итераций")
        return self.metrics

    def generate_resilience_report(self):
        if not self.metrics:
            print("  Нет данных для отчета")
            return None

        df = pd.DataFrame(self.metrics)

        success_rate = (df["pipeline_success"].sum() / len(df)) * 100
        avg_duration = df["pipeline_duration"].mean()
        total_retries = int(df["retry_count"].sum())
        total_dlq_errors = int(df["dlq_errors"].sum())

        print("\n  ОТЧЕТ ОБ УСТОЙЧИВОСТИ")
        print("=" * 50)
        print(f"  Успешность пайплайна: {success_rate:.1f}%")
        print(f"  Среднее время выполнения: {avg_duration:.2f}с")
        print(f"  Всего retry попыток: {total_retries}")
        print(f"  Ошибок в DLQ: {total_dlq_errors}")
        print(f"  Chaos экспериментов: {len(self.chaos.experiments_log)}")

        self.create_visualizations(df)

        report = {
            "timestamp": datetime.now().isoformat(),
            "success_rate": success_rate,
            "avg_duration": avg_duration,
            "total_retries": total_retries,
            "total_dlq_errors": total_dlq_errors,
            "total_chaos_experiments": len(self.chaos.experiments_log),
            "detailed_metrics": df.to_dict("records"),
        }

        with open("resilience_report.json", "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

        print("  Отчет сохранен в resilience_report.json")
        return report

    def create_visualizations(self, df):
        print("  Создаем визуализации...")
        try:
            plt.figure(figsize=(12, 8))

            # 1. Кумулятивная успешность
            plt.subplot(2, 2, 1)
            cum_success = df["pipeline_success"].astype(int).cumsum() / df["iteration"]
            plt.plot(df["iteration"], cum_success, marker="o")
            plt.title("Кумулятивная успешность пайплайна")
            plt.xlabel("Итерация")
            plt.ylabel("Успешность")
            plt.grid(True)

            # 2. Время выполнения
            plt.subplot(2, 2, 2)
            plt.plot(df["iteration"], df["pipeline_duration"], marker="s", color="orange")
            plt.title("Время выполнения пайплайна")
            plt.xlabel("Итерация")
            plt.ylabel("Секунды")
            plt.grid(True)

            # 3. Retry
            plt.subplot(2, 2, 3)
            plt.bar(df["iteration"], df["retry_count"], color="red", alpha=0.7)
            plt.title("Retry попытки по итерациям")
            plt.xlabel("Итерация")
            plt.ylabel("Количество retry")
            plt.grid(True)

            # 4. DLQ
            plt.subplot(2, 2, 4)
            plt.bar(df["iteration"], df["dlq_errors"], color="purple", alpha=0.7)
            plt.title("Ошибки в DLQ по итерациям")
            plt.xlabel("Итерация")
            plt.ylabel("Ошибки в DLQ")
            plt.grid(True)

            plt.tight_layout()
            plt.savefig("resilience_metrics.png", dpi=150, bbox_inches="tight")
            plt.close()
            print("  Визуализации сохранены в resilience_metrics.png")
        except Exception as e:
            print(f"  Не удалось создать визуализации: {e}")


if __name__ == "__main__":
    monitor = ResilienceMonitor(use_localstack=True)
    print("  ЗАПУСКАЕМ МОНИТОРИНГ УСТОЙЧИВОСТИ")
    print("=" * 50)

    # для демо — 60с с интервалом 5с (в оригинале 300/30)
    monitor.collect_metrics(duration=60, interval=5)
    report = monitor.generate_resilience_report()

    if report:
        print(f"\n  МОНИТОРИНГ ЗАВЕРШЕН")
        print(f"  Успешность системы: {report['success_rate']:.1f}%")
        if report["success_rate"] >= 80:
            print("  Система демонстрирует высокую устойчивость!")
        elif report["success_rate"] >= 60:
            print("  Система имеет среднюю устойчивость, нужны улучшения")
        else:
            print("  Система имеет низкую устойчивость, требуется доработка")