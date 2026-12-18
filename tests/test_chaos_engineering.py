import time
import threading
import pytest
import pandas as pd

from chaos_framework import ChaosFramework
from resilient_pipeline import ResilientDataPipeline


class TestChaosEngineering:
    def setup_method(self):
        """Подготовка перед каждым тестом"""
        self.pipeline = ResilientDataPipeline(use_localstack=True)
        self.chaos = ChaosFramework(use_localstack=True)
        # ВАЖНО: chaos должен использовать тот же клиент, что и pipeline
        self.chaos.client = self.pipeline.client
        self.chaos._original_upload = self.pipeline.client.upload_csv_to_s3
        self.chaos._original_download = self.pipeline.client.download_csv_from_s3
        self.chaos._original_send = self.pipeline.client.send_message
        self.chaos._original_receive = self.pipeline.client.receive_messages

    def test_network_latency(self):
        """Сетевая задержка должна увеличивать время upload."""
        data = self.pipeline.generate_sample_data(5)

        # без задержки
        start = time.time()
        self.pipeline.client.upload_csv_to_s3(data, "test-bucket", "normal.csv")
        normal_time = time.time() - start

        # с задержкой 500мс, duration=2с
        t = threading.Thread(target=self.chaos.network_latency, args=(2, 500))
        t.start()
        time.sleep(0.3)  # даём потоку установить подмену

        start = time.time()
        self.pipeline.client.upload_csv_to_s3(data, "test-bucket", "delayed.csv")
        delayed_time = time.time() - start

        t.join()

        assert delayed_time > normal_time + 0.3, (
            f"Задержка не сработала: {normal_time:.2f} -> {delayed_time:.2f}"
        )
        print(f"  Задержка работает: {normal_time:.2f}с -> {delayed_time:.2f}с")

    def test_service_failure(self):
        """Во время отказа S3 upload должен падать."""
        data = self.pipeline.generate_sample_data(3)

        t = threading.Thread(target=self.chaos.service_failure, args=("S3", 2))
        t.start()
        time.sleep(0.3)

        with pytest.raises(Exception):
            self.pipeline.client.upload_csv_to_s3(data, "test-bucket", "fail.csv")

        t.join()
        # после отказа метод восстановлен
        ok = self.pipeline.client.upload_csv_to_s3(data, "test-bucket", "after.csv")
        assert ok is True
        print("  Отказ сервиса корректно эмулируется и восстанавливается")

    def test_data_corruption(self):
        """Коррупция должна менять данные."""
        original = self.pipeline.generate_sample_data(10)
        self.chaos.data_corruption(1.0)  # 100% вероятность

        self.pipeline.client.upload_csv_to_s3(
            original, "test-bucket", "corrupted.csv"
        )
        corrupted = self.pipeline.client.download_csv_from_s3(
            "test-bucket", "corrupted.csv"
        )
        self.chaos.stop_data_corruption()

        assert corrupted is not None
        # данные должны отличаться (по размеру, колонкам или значениям)
        changed = (
            len(corrupted) != len(original)
            or list(corrupted.columns) != list(original.columns)
            or not corrupted.equals(original)
        )
        assert changed, "Данные не были коррумпированы"
        print(f"  Коррупция работает: {len(original)} -> {len(corrupted)} строк")

    def test_memory_pressure(self):
        """Давление на память не должно падать."""
        result = self.chaos.memory_pressure(duration=2, memory_mb=50)
        assert result is True

    def test_circuit_breaker(self):
        """Circuit breaker должен открываться после 3 ошибок."""
        def always_fail():
            raise Exception("boom")

        for _ in range(3):
            with pytest.raises(Exception):
                self.pipeline.process_with_circuit_breaker(always_fail)

        # 4-й вызов должен вернуть None (breaker открыт)
        res = self.pipeline.process_with_circuit_breaker(always_fail)
        assert res is None
        print("  Circuit Breaker корректно открывается")


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])