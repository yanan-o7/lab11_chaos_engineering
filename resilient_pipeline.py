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
        # важно: chaos использует ТОТ ЖЕ клиент, чтобы подмена методов работала
        self.chaos.client = self.client
        self.chaos._original_upload = self.client.upload_csv_to_s3
        self.chaos._original_download = self.client.download_csv_from_s3
        self.chaos._original_send = self.client.send_message
        self.chaos._original_receive = self.client.receive_messages

        self.retry_count = 0
        self.max_retries = 3
        self.circuit_breaker_failures = 0
        self.circuit_breaker_opened = 0
        self.setup_infrastructure()

    def setup_infrastructure(self):
        print("  Настраиваем устойчивую инфраструктуру...")
        self.raw_bucket = "resilient-raw-data"
        self.processed_bucket = "resilient-processed-data"
        self.dead_letter_queue = self.client.create_queue("dead-letter-queue")
        self.client.create_bucket(self.raw_bucket)
        self.client.create_bucket(self.processed_bucket)
        print("  Инфраструктура настроена")

    def generate_sample_data(self, num_records=20):
        departments = ["IT", "HR", "Finance", "Marketing"]
        data = []
        for i in range(num_records):
            data.append({
                "transaction_id": f"TXN_{i+1:06d}_{random.randint(100,999)}",
                "customer_id": f"CUST_{random.randint(1000, 9999)}",
                "amount": round(random.uniform(10.0, 1000.0), 2),
                "department": random.choice(departments),
                "timestamp": datetime.now().isoformat(),
                "status": random.choice(["PENDING", "COMPLETED", "FAILED"]),
            })
        return pd.DataFrame(data)

    def upload_with_retry(self, dataframe, bucket_name, file_key, max_retries=3):
        for attempt in range(max_retries):
            try:
                print(f"    Попытка загрузки {attempt + 1}/{max_retries}...")
                success = self.client.upload_csv_to_s3(dataframe, bucket_name, file_key)
                if success:
                    print("    Данные успешно загружены")
                    return True
                # неудачная попытка — считаем retry
                self.retry_count += 1
                print("    Ошибка загрузки, повторяем...")
                time.sleep(2 ** attempt)
            except Exception as e:
                self.retry_count += 1
                print(f"    Ошибка на попытке {attempt + 1}: {e}")
                time.sleep(2 ** attempt)

        print("    Все попытки не удались, отправляем в DLQ...")
        error_message = {
            "error_type": "UPLOAD_FAILED",
            "bucket": bucket_name,
            "file_key": file_key,
            "timestamp": datetime.now().isoformat(),
            "attempts": max_retries,
        }
        try:
            self.client.send_message(self.dead_letter_queue, error_message)
        except Exception as e:
            print(f"    Не удалось отправить в DLQ: {e}")
        return False

    def process_with_circuit_breaker(self, operation_func, *args, **kwargs):
        """Circuit Breaker: после 3 ошибок блокирует операцию на 30с."""
        max_failures = 3
        reset_timeout = 30

        # если breaker открыт и таймаут ещё не прошёл — блокируем
        if self.circuit_breaker_failures >= max_failures:
            if time.time() - self.circuit_breaker_opened < reset_timeout:
                print("    Circuit Breaker: операция заблокирована")
                return None
            print("    Circuit Breaker: пробуем сбросить...")
            self.circuit_breaker_failures = 0

        try:
            result = operation_func(*args, **kwargs)
            self.circuit_breaker_failures = 0
            return result
        except Exception as e:
            self.circuit_breaker_failures += 1
            if self.circuit_breaker_failures >= max_failures:
                self.circuit_breaker_opened = time.time()
                print("    Circuit Breaker: открыт после множественных ошибок")
            print(f"    Ошибка в операции: {e}")
            raise

    def process_data(self, filename):
        print(f"    Обрабатываем данные: {filename}")
        raw_data = self.client.download_csv_from_s3(
            self.raw_bucket, f"raw/{filename}"
        )
        if raw_data is None:
            raise Exception("Не удалось загрузить данные для обработки")

        self.validate_data(raw_data)

        processed = raw_data.copy()
        processed["amount_category"] = processed["amount"].apply(
            lambda x: "SMALL" if x < 100 else "MEDIUM" if x < 500 else "LARGE"
        )
        processed["processing_timestamp"] = datetime.now().isoformat()

        success = self.client.upload_csv_to_s3(
            processed, self.processed_bucket, f"processed/{filename}"
        )
        if not success:
            raise Exception("Не удалось сохранить обработанные данные")

        print("    Данные успешно обработаны")
        return processed

    def validate_data(self, dataframe):
        print("    Валидируем данные...")
        required = ["transaction_id", "customer_id", "amount", "department"]
        for col in required:
            if col not in dataframe.columns:
                raise Exception(f"Отсутствует обязательная колонка: {col}")

        if dataframe["amount"].isnull().any():
            raise Exception("Обнаружены NULL в amount")

        # amount должен быть числовым и положительным
        try:
            amounts = pd.to_numeric(dataframe["amount"], errors="raise")
        except Exception:
            raise Exception("Колонка amount содержит нечисловые значения")

        if (amounts <= 0).any():
            raise Exception("Обнаружены неположительные значения amount")

        if dataframe["transaction_id"].duplicated().any():
            raise Exception("Обнаружены дубликаты transaction_id")

        print("    Данные прошли валидацию")

    def run_resilient_pipeline(self, enable_chaos=False):
        print("\n  ЗАПУСКАЕМ УСТОЙЧИВЫЙ ПАЙПЛАЙН")
        if enable_chaos:
            print("  CHAOS ENGINEERING ВКЛЮЧЕН")

        data = self.generate_sample_data(15)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"transactions_{timestamp}.csv"

        if enable_chaos:
            self.chaos.data_corruption(0.3)

        upload_success = self.upload_with_retry(
            data, self.raw_bucket, f"raw/{filename}", max_retries=3
        )

        if enable_chaos:
            self.chaos.stop_data_corruption()

        if not upload_success:
            print("  Не удалось загрузить данные")
            return False

        try:
            processed = self.process_with_circuit_breaker(self.process_data, filename)
            if processed is not None:
                print("  Пайплайн успешно завершен!")
                return True
            print("  Пайплайн завершен с ошибками")
            return False
        except Exception as e:
            print(f"  Критическая ошибка обработки: {e}")
            return False

    def monitor_dead_letter_queue(self, duration=10):
        print(f"  Мониторим Dead Letter Queue в течение {duration}с...")
        start_time = time.time()
        error_count = 0

        while time.time() - start_time < duration:
            messages = self.client.receive_messages(self.dead_letter_queue)
            for msg in messages:
                error_count += 1
                body = msg["body"]
                print(f"    Ошибка в DLQ: {body.get('error_type')}")
                print(f"    Файл: {body.get('file_key', 'N/A')}")
                print(f"    Время: {body.get('timestamp')}")
                self.client.delete_message(self.dead_letter_queue, msg["receipt_handle"])
            time.sleep(1)

        print(f"  Найдено ошибок в DLQ: {error_count}")
        return error_count


if __name__ == "__main__":
    pipeline = ResilientDataPipeline(use_localstack=True)

    print("\n  ТЕСТ 1: Нормальная работа")
    success1 = pipeline.run_resilient_pipeline(enable_chaos=False)

    print("\n  ТЕСТ 2: С Chaos Engineering")
    success2 = pipeline.run_resilient_pipeline(enable_chaos=True)

    print("\n  РЕЗУЛЬТАТЫ ТЕСТИРОВАНИЯ:")
    print(f"  Тест 1 (нормальный): {'УСПЕХ' if success1 else 'ПРОВАЛ'}")
    print(f"  Тест 2 (с хаосом):   {'УСПЕХ' if success2 else 'ПРОВАЛ'}")

    pipeline.monitor_dead_letter_queue(5)