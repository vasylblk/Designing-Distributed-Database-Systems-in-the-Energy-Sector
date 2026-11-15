from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

KAFKA_BROKERS = ['localhost:9092']
KAFKA_TOPIC = 'energy.raw'
NUM_METERS = 20
REGIONS = ['Kyiv', 'Lviv', 'Odesa', 'Kharkiv', 'Dnipro']

class SmartMeterSimulator:
    def __init__(self, num_meters=20):
        self.num_meters = num_meters
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.meters = []
        for i in range(num_meters):
            self.meters.append({
                'meter_id': f'SM-{i:04d}',
                'region': random.choice(REGIONS),
                'base_voltage': random.gauss(220, 2),
                'base_current': random.gauss(25, 5)
            })
        self.stats = {'total_sent': 0, 'anomalies': 0}

    def generate_reading(self, meter, inject_anomaly=False):
        now = datetime.now()
        voltage = meter['base_voltage'] + random.gauss(0, 3)
        current = meter['base_current'] + random.gauss(0, 2)
        frequency = 50 + random.gauss(0, 0.1)

        if inject_anomaly or random.random() < 0.10:
            if random.random() < 0.5:
                voltage += random.choice([35, -35])
            else:
                current *= 2.5

        power = voltage * current * 0.95
        return {
            'meter_id': meter['meter_id'],
            'timestamp': int(now.timestamp() * 1000),
            'region': meter['region'],
            'voltage': round(voltage, 2),
            'current': round(current, 2),
            'power': round(power, 2),
            'frequency': round(frequency, 2),
            'temperature': round(random.gauss(25, 3), 1)
        }

    def run(self, duration_sec=180):
        print(f"\nStarting {self.num_meters} meters for {duration_sec}s...")
        print(f"Kafka topic: {KAFKA_TOPIC}\n")
        end_time = time.time() + duration_sec
        while time.time() < end_time:
            for meter in self.meters:
                reading = self.generate_reading(meter)
                self.producer.send(KAFKA_TOPIC, reading)
                self.stats['total_sent'] += 1
            if self.stats['total_sent'] % 100 == 0:
                print(f"Sent {self.stats['total_sent']:,} readings")
            time.sleep(1)
        self.producer.flush()
        print(f"\nTotal sent: {self.stats['total_sent']:,} readings\n")

if __name__ == '__main__':
    simulator = SmartMeterSimulator(num_meters=20)
    simulator.run(duration_sec=180)
