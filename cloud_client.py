import json
from io import StringIO

import boto3
import pandas as pd


class CloudDataClient:
    def __init__(self, use_localstack=True):
        self.use_localstack = use_localstack
        self.setup_clients()

    def setup_clients(self):
        if self.use_localstack:
            client_options = {
                "endpoint_url": "http://localhost:4566",
                "aws_access_key_id": "test",
                "aws_secret_access_key": "test",
                "region_name": "us-east-1",
            }
            self.s3_client = boto3.client("s3", **client_options)
            self.sqs_client = boto3.client("sqs", **client_options)
        else:
            self.s3_client = boto3.client("s3")
            self.sqs_client = boto3.client("sqs")

    def create_bucket(self, bucket_name):
        try:
            if self.use_localstack:
                self.s3_client.create_bucket(Bucket=bucket_name)
            else:
                self.s3_client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={
                        "LocationConstraint": "us-east-1"
                    },
                )
            print(f"✅ Bucket '{bucket_name}' создан")
            return True
        except Exception as error:
            print(f"❌ Ошибка создания bucket: {error}")
            return False

    def upload_csv_to_s3(self, dataframe, bucket_name, file_key):
        try:
            csv_buffer = StringIO()
            dataframe.to_csv(csv_buffer, index=False)
            self.s3_client.put_object(
                Bucket=bucket_name,
                Key=file_key,
                Body=csv_buffer.getvalue(),
            )
            print(f"✅ Файл '{file_key}' загружен в S3")
            return True
        except Exception as error:
            print(f"❌ Ошибка загрузки в S3: {error}")
            return False

    def download_csv_from_s3(self, bucket_name, file_key):
        try:
            response = self.s3_client.get_object(
                Bucket=bucket_name,
                Key=file_key,
            )
            csv_content = response["Body"].read().decode("utf-8")
            dataframe = pd.read_csv(StringIO(csv_content))
            print(f"✅ Файл '{file_key}' скачан из S3")
            return dataframe
        except Exception as error:
            print(f"❌ Ошибка скачивания из S3: {error}")
            return None

    def list_bucket_files(self, bucket_name):
        try:
            response = self.s3_client.list_objects_v2(Bucket=bucket_name)
            files = [
                item["Key"] for item in response.get("Contents", [])
            ]
            if files:
                print(f"📁 Файлы в bucket '{bucket_name}': {files}")
            else:
                print(f"📁 Bucket '{bucket_name}' пуст")
            return files
        except Exception as error:
            print(f"❌ Ошибка получения списка файлов: {error}")
            return []

    def create_queue(self, queue_name):
        try:
            response = self.sqs_client.create_queue(QueueName=queue_name)
            queue_url = response["QueueUrl"]
            print(f"✅ Очередь '{queue_name}' создана: {queue_url}")
            return queue_url
        except Exception as error:
            print(f"❌ Ошибка создания очереди: {error}")
            return None