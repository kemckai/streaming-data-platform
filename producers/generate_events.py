import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

fake = Faker()
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def iot_event():
    return {
        'device_id': f"sensor-{random.randint(100,999)}",
        'timestamp': now_iso(),
        'temperature': round(random.uniform(60, 95), 2),
        'humidity': round(random.uniform(20, 90), 2),
        'battery_level': round(random.uniform(5, 100), 2),
        'location': random.choice(['warehouse-a', 'warehouse-b', 'truck-12', 'retail-7'])
    }

def app_event():
    return {
        'user_id': random.randint(1000, 5000),
        'session_id': fake.uuid4(),
        'event_name': random.choice(['login', 'view_item', 'add_to_cart', 'checkout', 'logout']),
        'timestamp': now_iso(),
        'platform': random.choice(['ios', 'android', 'web']),
        'app_version': random.choice(['1.2.0', '1.2.1', '1.3.0'])
    }

def web_log():
    return {
        'ip': fake.ipv4_public(),
        'user_agent': fake.user_agent(),
        'endpoint': random.choice(['/','/login','/search','/product','/checkout','/api/cart']),
        'method': random.choice(['GET','POST']),
        'response_code': random.choice([200,200,200,201,400,401,404,500]),
        'timestamp': now_iso(),
        'latency_ms': random.randint(15, 3500)
    }

if __name__ == '__main__':
    print('Producing events to Kafka... Ctrl+C to stop.')
    while True:
        producer.send('iot_sensor_events', iot_event())
        producer.send('app_events', app_event())
        producer.send('web_logs', web_log())
        producer.flush()
        time.sleep(1)
