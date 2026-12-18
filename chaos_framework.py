import time
import random
import json
import threading
from datetime import datetime
import psutil
import pandas as pd

from cloud_client import CloudDataClient


class ChaosFramework:
    def __init__(self, use_localstack=True):
        self.client = CloudDataClient(use_localstack)
        self.experiments_log = []
        self.current_duration = 0
        self._original_upload = self.client.upload_csv_to_s3
        self._original_download = self.client.download_csv_from_s3
        self._original_send = self.client.send_message
        self._original_receive = self.client.receive_messages

    # ---------- логирование ----------
    def log_experiment(self, experiment_type, description, success):
        experiment = {
            "timestamp": datetime.now().isoformat(),
            "type": experiment_type,
            "description": description,
            "success": bool(success),
            "duration": self.current_duration,
        }
        self.experiments_log.append(experiment)
        status = "УСПЕХ" if success else "ПРОВАЛ"
        print(f"  [{experiment_type}] {description} -> {status}")

    # ---------- сетевая задержка ----------
    def network_latency(self, duration=30, latency_ms=1000):
        print(f"  Добавляем сетевую задержку {latency_ms}мс на {duration}с...")
        self.current_duration = duration
        original = self.client.upload_csv_to_s3

        def delayed_upload(*args, **kwargs):
            time.sleep(latency_ms / 1000.0)
            return original(*args, **kwargs)

        try:
            self.client.upload_csv_to_s3 = delayed_upload
            time.sleep(duration)
            self.log_experiment(
                "NETWORK_LATENCY",
                f"Задержка {latency_ms}мс в течение {duration}с",
                True,
            )
            return True
        except Exception as e:
            self.log_experiment(
                "NETWORK_LATENCY",
                f"Задержка {latency_ms}мс в течение {duration}с",
                False,
            )
            print(f"  Ошибка: {e}")
            return False
        finally:
            self.client.upload_csv_to_s3 = original

    # ---------- отказ сервиса ----------
    def service_failure(self, service_type, failure_duration=20):
        print(f"  Эмулируем отказ {service_type} на {failure_duration}с...")
        self.current_duration = failure_duration
        try:
            if service_type == "S3":
                def failing_upload(*args, **kwargs):
                    raise Exception("S3 service unavailable - chaos experiment")

                def failing_download(*args, **kwargs):
                    raise Exception("S3 service unavailable - chaos experiment")

                self.client.upload_csv_to_s3 = failing_upload
                self.client.download_csv_from_s3 = failing_download

                time.sleep(failure_duration)

                self.client.upload_csv_to_s3 = self._original_upload
                self.client.download_csv_from_s3 = self._original_download

            elif service_type == "SQS":
                def failing_send(*args, **kwargs):
                    raise Exception("SQS service unavailable - chaos experiment")

                def failing_receive(*args, **kwargs):
                    raise Exception("SQS service unavailable - chaos experiment")

                self.client.send_message = failing_send
                self.client.receive_messages = failing_receive

                time.sleep(failure_duration)

                self.client.send_message = self._original_send
                self.client.receive_messages = self._original_receive

            else:
                raise ValueError(f"Неизвестный сервис: {service_type}")

            self.log_experiment(
                "SERVICE_FAILURE",
                f"Отказ {service_type} в течение {failure_duration}с",
                True,
            )
            return True
        except Exception as e:
            # всегда восстанавливаем методы
            self.client.upload_csv_to_s3 = self._original_upload
            self.client.download_csv_from_s3 = self._original_download
            self.client.send_message = self._original_send
            self.client.receive_messages = self._original_receive
            self.log_experiment(
                "SERVICE_FAILURE",
                f"Отказ {service_type} в течение {failure_duration}с",
                False,
            )
            print(f"  Ошибка: {e}")
            return False

    # ---------- высокая нагрузка CPU ----------
    def high_cpu_load(self, duration=30, load_percent=80):
        print(f"  Создаем нагрузку на CPU ({load_percent}%) на {duration}с...")
        self.current_duration = duration
        start_time = time.time()
        stop_flag = {"stop": False}

        def cpu_stress():
            while not stop_flag["stop"]:
                # активное сжигание CPU
                _ = [x ** 2 for x in range(50000)]

        threads = []
        # число потоков пропорционально желаемой нагрузке
        num_threads = max(1, int(psutil.cpu_count() * load_percent / 100))
        try:
            for _ in range(num_threads):
                t = threading.Thread(target=cpu_stress, daemon=True)
                t.start()
                threads.append(t)

            while time.time() - start_time < duration:
                cpu_percent = psutil.cpu_percent(interval=1)
                print(f"    Текущая нагрузка CPU: {cpu_percent}%")

            stop_flag["stop"] = True
            self.log_experiment(
                "HIGH_CPU_LOAD",
                f"Нагрузка CPU {load_percent}% в течение {duration}с",
                True,
            )
            return True
        except Exception as e:
            stop_flag["stop"] = True
            self.log_experiment(
                "HIGH_CPU_LOAD",
                f"Нагрузка CPU {load_percent}% в течение {duration}с",
                False,
            )
            print(f"  Ошибка: {e}")
            return False

    # ---------- давление на память ----------
    def memory_pressure(self, duration=30, memory_mb=500):
        print(f"  Создаем давление на память ({memory_mb}MB) на {duration}с...")
        self.current_duration = duration
        memory_blocks = []
        try:
            block_size = 1024 * 1024  # 1 MB
            for i in range(memory_mb):
                try:
                    memory_blocks.append(bytearray(block_size))
                    if i % 50 == 0 and i > 0:
                        print(f"    Зарезервировано {i}MB из {memory_mb}MB")
                except MemoryError:
                    print("    Достигнут лимит памяти")
                    break

            print(f"    Зарезервировано {len(memory_blocks)}MB памяти")
            time.sleep(duration)
            memory_blocks.clear()
            self.log_experiment(
                "MEMORY_PRESSURE",
                f"Давление на память {memory_mb}MB в течение {duration}с",
                True,
            )
            return True
        except Exception as e:
            memory_blocks.clear()
            self.log_experiment(
                "MEMORY_PRESSURE",
                f"Давление на память {memory_mb}MB в течение {duration}с",
                False,
            )
            print(f"  Ошибка: {e}")
            return False

    # ---------- коррупция данных ----------
    def data_corruption(self, probability=0.3):
        print(f"  Эмулируем коррупцию данных (вероятность {probability*100:.0f}%)...")
        self.current_duration = 0
        try:
            original_upload = self._original_upload

            def corrupting_upload(dataframe, bucket_name, file_key):
                if random.random() < probability:
                    corruption_type = random.choice(
                        ["null_values", "duplicates", "wrong_format", "truncated"]
                    )
                    corrupted = dataframe.copy()

                    if corruption_type == "null_values":
                        for col in corrupted.columns:
                            if random.random() < 0.2:
                                corrupted[col] = None
                    elif corruption_type == "duplicates":
                        dup = corrupted.sample(n=min(5, len(corrupted)))
                        corrupted = pd.concat([corrupted, dup], ignore_index=True)
                    elif corruption_type == "wrong_format":
                        if "amount" in corrupted.columns:
                            corrupted["amount"] = "INVALID_" + corrupted["amount"].astype(str)
                        elif "salary" in corrupted.columns:
                            corrupted["salary"] = "INVALID_" + corrupted["salary"].astype(str)
                    elif corruption_type == "truncated":
                        corrupted = corrupted.head(max(1, len(corrupted) // 2))

                    print(f"    Применена коррупция: {corruption_type}")
                    return original_upload(corrupted, bucket_name, file_key)
                return original_upload(dataframe, bucket_name, file_key)

            self.client.upload_csv_to_s3 = corrupting_upload
            self.log_experiment(
                "DATA_CORRUPTION",
                f"Коррупция данных с вероятностью {probability*100:.0f}%",
                True,
            )
            return True
        except Exception as e:
            self.log_experiment(
                "DATA_CORRUPTION",
                f"Коррупция данных с вероятностью {probability*100:.0f}%",
                False,
            )
            print(f"  Ошибка: {e}")
            return False

    def stop_data_corruption(self):
        """Восстанавливаем оригинальный upload."""
        self.client.upload_csv_to_s3 = self._original_upload
        print("  Коррупция данных остановлена")

    # ---------- Chaos Monkey ----------
    def run_chaos_monkey(self, duration=300, interval=30):
        print(f"  Запускаем Chaos Monkey на {duration}с (интервал {interval}с)...")
        start_time = time.time()
        experiment_count = 0

        experiments = [
            ("NETWORK_LATENCY", lambda: self.network_latency(5, 500)),
            ("SERVICE_FAILURE_S3", lambda: self.service_failure("S3", 5)),
            ("SERVICE_FAILURE_SQS", lambda: self.service_failure("SQS", 5)),
            ("HIGH_CPU_LOAD", lambda: self.high_cpu_load(5, 70)),
            ("MEMORY_PRESSURE", lambda: self.memory_pressure(5, 100)),
            ("DATA_CORRUPTION", lambda: self.data_corruption(0.4)),
        ]

        while time.time() - start_time < duration:
            name, func = random.choice(experiments)
            print(f"\n  Запускаем эксперимент: {name}")
            if func():
                experiment_count += 1
            # после DATA_CORRUPTION обязательно останавливаем
            if name == "DATA_CORRUPTION":
                self.stop_data_corruption()

            time_left = duration - (time.time() - start_time)
            if time_left > interval:
                print(f"  Следующий эксперимент через {interval}с...")
                time.sleep(interval)
            else:
                break

        print(f"\n  Chaos Monkey завершил работу. Экспериментов: {experiment_count}")
        return experiment_count

    # ---------- отчёт ----------
    def generate_report(self):
        print("\n  ГЕНЕРИРУЕМ ОТЧЕТ ПО CHAOS ENGINEERING")
        print("=" * 50)

        if not self.experiments_log:
            print("  Нет данных для отчета")
            return None

        df = pd.DataFrame(self.experiments_log)

        # Статистика по типам
        stats = df.groupby("type").agg(
            count=("success", "count"),
            successes=("success", "sum"),
            avg_duration=("duration", "mean"),
        ).round(2)
        stats["success_rate"] = (stats["successes"] / stats["count"] * 100).round(1)

        print("  СТАТИСТИКА ЭКСПЕРИМЕНТОВ:")
        print(stats)

        total = len(df)
        successful = int(df["success"].sum())
        success_rate = successful / total * 100 if total else 0

        print(f"\n  ОБЩАЯ СТАТИСТИКА:")
        print(f"    Всего экспериментов: {total}")
        print(f"    Успешных: {successful}")
        print(f"    Успешность: {success_rate:.1f}%")

        report = {
            "timestamp": datetime.now().isoformat(),
            "total_experiments": total,
            "successful_experiments": successful,
            "success_rate": success_rate,
            "experiment_details": df.to_dict("records"),
            "statistics": stats.to_dict(),
        }

        with open("chaos_report.json", "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

        print("  Отчет сохранен в chaos_report.json")
        return report


if __name__ == "__main__":
    chaos = ChaosFramework(use_localstack=True)
    print("  ДЕМОНСТРАЦИЯ CHAOS ENGINEERING")
    print("=" * 40)

    chaos.network_latency(3, 800)
    chaos.service_failure("S3", 3)
    chaos.high_cpu_load(5, 60)
    chaos.memory_pressure(3, 50)
    chaos.data_corruption(0.5)
    chaos.stop_data_corruption()

    chaos.generate_report()