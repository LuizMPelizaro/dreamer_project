import requests

from src.utils.minio_utils import create_minio_client, create_minio_bucket, save_data




def get_intraday_data(params: dict):
    base_url = "https://www.alphavantage.co/query"
    try:
        response = requests.get(base_url, params=params)
        response.raise_for_status()  # lança erro se status != 200
        data = response.json()
        return data
    except requests.exceptions.RequestException as e:
        print(f"Erro na requisição: {e}")
        return {}


if __name__ == '__main__':
    param = {
        "function": "TIME_SERIES_INTRADAY",
        "symbol": "IBM",
        "interval": "5min",
        "apikey": "demo"
    }
    mino_client = create_minio_client("localhost:9000","minioadmin","minioadmin")
    create_minio_bucket(mino_client, "intraday")
    data = get_intraday_data(param)
    save_data(mino_client, "intraday", "intraday.json", data)
    print(get_intraday_data(param))
