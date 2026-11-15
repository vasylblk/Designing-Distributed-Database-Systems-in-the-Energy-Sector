from bytewax.dataflow import Dataflow
from bytewax import operators as op
from kafka_connectors import KafkaSource, KafkaSink
from datetime import datetime
from collections import defaultdict
import time
import threading
import json

KAFKA_BROKERS = ["localhost:9092"]
INPUT_TOPIC = "energy.raw"
AGG_TOPIC = "energy.aggregated"
ANOMALY_TOPIC = "energy.anomalies"
WINDOW_SIZE_SEC = 60

class WindowManager:
    def __init__(self, window_size=60):
        self.window_size = window_size
        self.windows = defaultdict(lambda: {
            'voltages': [],
            'powers': [],
            'currents': [],
            'meters': set()
        })
        self.lock = threading.Lock()

    def add_reading(self, reading):
        timestamp = reading['timestamp'] / 1000
        window_key = int(timestamp // self.window_size)
        region = reading['region']
        key = (region, window_key)
        with self.lock:
            window = self.windows[key]
            window['voltages'].append(reading['voltage'])
            window['powers'].append(reading['power'])
            window['currents'].append(reading['current'])
            window['meters'].add(reading['meter_id'])

    def get_completed_windows(self):
        current_time = time.time()
        current_window = int(current_time // self.window_size)
        result = []
        with self.lock:
            for key in list(self.windows.keys()):
                region, window_key = key
                if window_key < current_window - 1:
                    data = self.windows.pop(key)
                    if data['voltages']:
                        window_start = window_key * self.window_size
                        window_end = window_start + self.window_size
                        metrics = {
                            'region': region,
                            'window_start': int(window_start * 1000),
                            'window_end': int(window_end * 1000),
                            'window_start_iso': datetime.fromtimestamp(window_start).isoformat(),
                            'avg_voltage': round(sum(data['voltages']) / len(data['voltages']), 2),
                            'max_voltage': round(max(data['voltages']), 2),
                            'min_voltage': round(min(data['voltages']), 2),
                            'avg_current': round(sum(data['currents']) / len(data['currents']), 2),
                            'max_current': round(max(data['currents']), 2),
                            'total_power': round(sum(data['powers']), 2),
                            'avg_power': round(sum(data['powers']) / len(data['powers']), 2),
                            'active_meters': len(data['meters']),
                            'readings_count': len(data['voltages'])
                        }
                        result.append(metrics)
        return result

window_manager = WindowManager(WINDOW_SIZE_SEC)
stats = {'processed': 0, 'anomalies': 0, 'windows': 0}

def process_reading(reading):
    stats['processed'] += 1
    if stats['processed'] % 100 == 0:
        print(f"Processed: {stats['processed']:,} readings | Anomalies: {stats['anomalies']:,} | Windows: {stats['windows']:,}")
    window_manager.add_reading(reading)
    return reading

def detect_anomaly(reading):
    voltage = reading['voltage']
    current = reading['current']
    if voltage > 240 or voltage < 200:
        severity = 'critical' if (voltage > 250 or voltage < 190) else 'warning'
        anomaly = {
            **reading,
            'anomaly_type': 'voltage_anomaly',
            'severity': severity,
            'deviation_score': round(abs(voltage - 220.0) / 10.0, 2),
            'description': f'Voltage: {voltage:.1f}V (normal: 200-240V)',
            'detected_at': datetime.now().isoformat()
        }
        stats['anomalies'] += 1
        print(f"ANOMALY [{severity.upper()}]: {anomaly['region']} | {anomaly['description']} | Meter: {anomaly['meter_id']}")
        return anomaly

    if current > 60:
        anomaly = {
            **reading,
            'anomaly_type': 'current_surge',
            'severity': 'warning',
            'deviation_score': round((current - 25.0) / 10.0, 2),
            'description': f'Current: {current:.1f}A (normal: <50A)',
            'detected_at': datetime.now().isoformat()
        }
        stats['anomalies'] += 1
        print(f"ANOMALY [WARNING]: {anomaly['region']} | {anomaly['description']} | Meter: {anomaly['meter_id']}")
        return anomaly
    return None

def format_for_kafka(data):
    if data is None:
        return None
    return (data['region'], data)

def window_publisher_thread():
    from kafka import KafkaProducer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )
    print("Window publisher thread started...")
    while True:
        time.sleep(10)
        completed = window_manager.get_completed_windows()
        for metrics in completed:
            producer.send(AGG_TOPIC, key=metrics['region'], value=metrics)
            producer.flush()
            stats['windows'] += 1
            print(f"WINDOW PUBLISHED: {metrics['region']} | {metrics['readings_count']} readings | Voltage: {metrics['min_voltage']}-{metrics['max_voltage']}V (avg: {metrics['avg_voltage']}V) | Power: {metrics['avg_power']:.0f}W")

def create_dataflow():
    thread = threading.Thread(target=window_publisher_thread, daemon=True)
    thread.start()
    flow = Dataflow("energy_processor")
    print("BYTEWAX ENERGY STREAM PROCESSOR")
    print(f"Input Topic: {INPUT_TOPIC}")
    print(f"Output Topic: {AGG_TOPIC}")
    print(f"Output Topic: {ANOMALY_TOPIC}")
    print(f"Window Size: {WINDOW_SIZE_SEC}s | Grace Period: {WINDOW_SIZE_SEC}s\n")
    stream = op.input("kafka_input", flow, KafkaSource(KAFKA_BROKERS, INPUT_TOPIC))
    processed = op.map("process", stream, process_reading)
    anomalies = op.map("detect", processed, detect_anomaly)
    filtered = op.filter("filter_anomalies", anomalies, lambda x: x is not None)
    formatted = op.map("format", filtered, format_for_kafka)
    op.output("anomaly_output", formatted, KafkaSink(KAFKA_BROKERS, ANOMALY_TOPIC))
    return flow

if __name__ == "__main__":
    print("Use: python3 -m bytewax.run energy_stream_processor:create_dataflow")
