import uuid
import pandas as pd


class CloudDataClient:
    """Локальный mock-клиент S3/SQS. Интерфейс совместим с Лабой 10."""

    def __init__(self, use_localstack=True):
        self.use_localstack = use_localstack
        self.buckets = {}      # bucket -> {key: DataFrame}
        self.queues = {}       # queue_name -> list
        self.messages = {}     # queue_name -> list[dict]

    # ---------- S3 ----------
    def create_bucket(self, bucket_name):
        if bucket_name not in self.buckets:
            self.buckets[bucket_name] = {}
        print(f"  Bucket '{bucket_name}' создан")
        return True

    def upload_csv_to_s3(self, dataframe, bucket_name, file_key):
        try:
            self.buckets.setdefault(bucket_name, {})
            self.buckets[bucket_name][file_key] = dataframe.copy()
            print(f"  Файл '{file_key}' загружен в S3")
            return True
        except Exception as e:
            print(f"  Ошибка загрузки в S3: {e}")
            return False

    def download_csv_from_s3(self, bucket_name, file_key):
        try:
            df = self.buckets.get(bucket_name, {}).get(file_key)
            if df is None:
                print(f"  Файл '{file_key}' не найден")
                return None
            print(f"  Файл '{file_key}' скачан из S3")
            return df.copy()
        except Exception as e:
            print(f"  Ошибка скачивания из S3: {e}")
            return None

    def list_bucket_files(self, bucket_name):
        files = list(self.buckets.get(bucket_name, {}).keys())
        print(f"  Файлы в bucket '{bucket_name}': {files}")
        return files

    # ---------- SQS ----------
    def create_queue(self, queue_name):
        self.queues.setdefault(queue_name, [])
        self.messages.setdefault(queue_name, [])
        print(f"  Очередь '{queue_name}' создана")
        return queue_name

    def send_message(self, queue_name, message):
        try:
            self.messages.setdefault(queue_name, [])
            self.messages[queue_name].append({
                "body": message,
                "receipt_handle": str(uuid.uuid4())
            })
            return True
        except Exception as e:
            print(f"  Ошибка отправки сообщения: {e}")
            return False

    def receive_messages(self, queue_name, max_messages=10):
        try:
            q = self.messages.get(queue_name, [])
            return q[:max_messages]
        except Exception as e:
            print(f"  Ошибка получения сообщений: {e}")
            return []

    def delete_message(self, queue_name, receipt_handle):
        try:
            q = self.messages.get(queue_name, [])
            self.messages[queue_name] = [
                m for m in q if m["receipt_handle"] != receipt_handle
            ]
            return True
        except Exception as e:
            print(f"  Ошибка удаления сообщения: {e}")
            return False