import json
import tempfile

from minio import Minio


def create_minio_client(minio_url, access_key, secret_key):
    print("Creating minio client")
    minio = Minio(minio_url, access_key, secret_key,secure=False)
    return minio


def create_minio_bucket(client, bucket_name):
    print(client.bucket_exists(bucket_name))
    if not client.bucket_exists(bucket_name):
        print("Creating bucket " + bucket_name)
        client.make_bucket(bucket_name)


def list_objects(client, bucket_name):
    for obj in client.list_objects(bucket_name):
        print(obj.object_name)


def save_data(client, bucket_name, object_name, data: dict):
    """
    Salva um dict no MinIO como JSON.
    """
    if not client.bucket_exists(bucket_name):
        create_minio_bucket(client, bucket_name)

    # Cria arquivo temporário
    with tempfile.NamedTemporaryFile("w+", delete=False, suffix=".json") as tmp_file:
        json.dump(data, tmp_file)
        tmp_file_path = tmp_file.name

    # Envia para o MinIO
    client.fput_object(bucket_name, object_name, tmp_file_path)
    print(f"{object_name} salvo no bucket {bucket_name}")
