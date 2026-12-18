# Лабораторная работа 11: Chaos Engineering для data-систем

## 1. Реализованные chaos-эксперименты

| Эксперимент | Метод | Что делает |
|-------------|-------|------------|
| Сетевая задержка | `network_latency(duration, latency_ms)` | Оборачивает `upload_csv_to_s3` в `sleep(latency_ms/1000)`, восстанавливает в `finally` |
| Отказ сервиса | `service_failure("S3"\|"SQS", duration)` | Подменяет методы upload/download или send/receive на функции, бросающие `Exception`; через `duration` восстанавливает |
| Нагрузка на CPU | `high_cpu_load(duration, load_percent)` | Запускает `cpu_count * load_percent / 100` потоков с активными вычислениями, мониторит `psutil.cpu_percent` |
| Давление на память | `memory_pressure(duration, memory_mb)` | Резервирует `memory_mb` блоков `bytearray(1MB)`, через `duration` освобождает |
| Коррупция данных | `data_corruption(probability)` | С вероятностью `probability` портит данные: `null_values`, `duplicates`, `wrong_format`, `truncated`; останавливается `stop_data_corruption()` |
| Chaos Monkey | `run_chaos_monkey(duration, interval)` | Случайно выбирает один из 6 экспериментов каждые `interval` секунд |

## 2. Как работает устойчивый пайплайн

`ResilientDataPipeline` (`resilient_pipeline.py`) реализует 4 паттерна:

- **Retry + экспоненциальный backoff**
- **Circuit Breaker**
- **Валидация**
- **DLQ**

Основной сценарий `run_resilient_pipeline(enable_chaos)`:
1. Генерирует 15 транзакций
2. При `enable_chaos=True` включает `data_corruption(0.3)`
3. Загружает в `raw/` через `upload_with_retry`
4. Выключает коррупцию
5. Обрабатывает через `process_with_circuit_breaker` → `process_data`

## 3. Результаты тестирования устойчивости

**pytest** (`python -m pytest tests/test_chaos_engineering.py -v -s`):

по скринам видно, что все тесты прошли

## 4. Выводы и рекомендации по улучшению

### Выводы
1. Chaos Engineering = Контролируемое создание хаоса в системе
   
2. Circuit Breaker защищает от лавины ошибок

### Рекомендации
1 . **Настраиваемый Circuit Breaker** — вынести `max_failures` и `reset_timeout` в конфиг

2. **Алерты** при `success_rate < 80%`, открытии breaker
   
3. **Изоляция chaos** в отдельном namespace/контейнере
   
4. **Реалистичные данные**.
   
5. **CI/CD** — прогон тестов и `run_chaos_system.py` с порогом `success_rate >= 85%`.

