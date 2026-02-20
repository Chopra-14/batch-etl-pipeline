import os
import json
import random
import uuid
from datetime import datetime, timedelta
from faker import Faker
import boto3

fake = Faker()

# Configuration
MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin')
BUCKET_NAME = 'bronze'

s3_client = boto3.client(
    's3',
    endpoint_url=f'http://{MINIO_ENDPOINT}',
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    region_name='us-east-1'
)

def generate_event(event_date: datetime) -> dict:
    event_type = random.choice(['page_view', 'click', 'purchase'])
    return {
        'event_id': str(uuid.uuid4()),
        'user_id': random.randint(1, 100000),
        'event_type': event_type,
        'event_timestamp': (event_date + timedelta(seconds=random.randint(0, 86400))).isoformat(),
        'product_id': random.randint(1, 5000) if event_type == 'purchase' else None,
        'price': round(random.uniform(5, 500), 2) if event_type == 'purchase' else None,
        'metadata': {
            'ip_address': fake.ipv4(),
            'user_agent': fake.user_agent()
        }
    }

def main(date_str: str):
    # date_str format: YYYY-MM-DD
    target_date = datetime.strptime(date_str, '%Y-%m-%d')
    os.makedirs('data', exist_ok=True)
    file_path = f'data/events_{date_str}.json'
    with open(file_path, 'w') as f:
        for _ in range(1_000_000):
            event = generate_event(target_date)
            f.write(json.dumps(event) + '\n')
    # Upload to MinIO
    s3_client.create_bucket(Bucket=BUCKET_NAME)
    s3_client.upload_file(file_path, BUCKET_NAME, f'events_{date_str}.json')
    print(f'Uploaded {file_path} to bucket {BUCKET_NAME}')

if __name__ == '__main__':
    import sys
    if len(sys.argv) != 2:
        print('Usage: python generate_data.py <YYYY-MM-DD>')
        sys.exit(1)
    main(sys.argv[1])
