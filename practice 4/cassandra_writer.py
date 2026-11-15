from kafka import KafkaConsumer
from cassandra.cluster import Cluster
import json
from datetime import datetime
import sys

KAFKA_BROKERS = ['localhost:9092']
CASSANDRA_HOSTS = ['127.0.0.1']
KEYSPACE = 'energy_monitoring4'

class SimpleCassandraWriter:
    def __init__(self):
        print("Connecting to Cassandra...")
        self.cluster = Cluster(CASSANDRA_HOSTS)
        self.session = self.cluster.connect(KEYSPACE)

        self.insert_raw = self.session.prepare("""
            INSERT INTO raw_readings
            (meter_id, hour_bucket, reading_time, region, voltage, current, power, frequency, temperature)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            USING TTL 604800
        """)
        self.insert_agg = self.session.prepare("""
            INSERT INTO regional_metrics
            (region, window_time, avg_voltage, max_voltage, min_voltage, total_power, active_meters, readings_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            USING TTL 2592000
        """)
        self.insert_anomaly = self.session.prepare("""
            INSERT INTO anomalies
            (region, hour_bucket, detected_at, meter_id, anomaly_type, severity, voltage, current, frequency, deviation_score)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            USING TTL 7776000
        """)
        self.stats = {'raw': 0, 'agg': 0, 'anomaly': 0}

    def write_raw(self):
        print("\n=== Writing Raw Readings ===\n")
        consumer = KafkaConsumer(
            'energy.raw',
            bootstrap_servers=KAFKA_BROKERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='cassandra-raw-writer',
            auto_offset_reset='earliest'
        )
        for message in consumer:
            reading = message.value
            ts = datetime.fromtimestamp(reading['timestamp'] / 1000)
            hour_bucket = ts.replace(minute=0, second=0, microsecond=0)
            self.session.execute(self.insert_raw, (
                reading['meter_id'],
                hour_bucket,
                ts,
                reading['region'],
                reading['voltage'],
                reading['current'],
                reading['power'],
                reading['frequency'],
                reading.get('temperature', 25.0)
            ))
            self.stats['raw'] += 1
            if self.stats['raw'] % 50 == 0:
                print(f"Written {self.stats['raw']} raw readings")

    def write_aggregates(self):
        print("\n=== Writing Aggregates ===\n")
        consumer = KafkaConsumer(
            'energy.aggregated',
            bootstrap_servers=KAFKA_BROKERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='cassandra-agg-writer',
            auto_offset_reset='earliest'
        )
        for message in consumer:
            agg = message.value
            window_time = datetime.fromtimestamp(agg['window_start'] / 1000)
            self.session.execute(self.insert_agg, (
                agg['region'],
                window_time,
                agg['avg_voltage'],
                agg['max_voltage'],
                agg['min_voltage'],
                agg['total_power'],
                agg['active_meters'],
                agg['readings_count']
            ))
            self.stats['agg'] += 1
            print(f"Aggregate {self.stats['agg']}: {agg['region']} - {window_time}")

    def write_anomalies(self):
        print("\n=== Writing Anomalies ===\n")
        consumer = KafkaConsumer(
            'energy.anomalies',
            bootstrap_servers=KAFKA_BROKERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='cassandra-anomaly-writer',
            auto_offset_reset='earliest'
        )
        for message in consumer:
            anomaly = message.value
            detected_at = datetime.fromtimestamp(anomaly['timestamp'] / 1000)
            hour_bucket = detected_at.replace(minute=0, second=0, microsecond=0)
            self.session.execute(self.insert_anomaly, (
                anomaly['region'],
                hour_bucket,
                detected_at,
                anomaly['meter_id'],
                anomaly['anomaly_type'],
                anomaly['severity'],
                anomaly['voltage'],
                anomaly['current'],
                anomaly.get('frequency', 50.0),
                anomaly.get('deviation_score', 0.0)
            ))
            self.stats['anomaly'] += 1
            print(f"[{anomaly['severity'].upper()}] {anomaly['region']} - {anomaly['meter_id']}")

    def close(self):
        print(f"\n=== Final Stats ===")
        print(f"Raw: {self.stats['raw']}")
        print(f"Aggregates: {self.stats['agg']}")
        print(f"Anomalies: {self.stats['anomaly']}\n")
        self.cluster.shutdown()

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("Usage: python3 cassandra_writer.py [raw|agg|anomaly]")
        sys.exit(1)
    mode = sys.argv[1]
    writer = SimpleCassandraWriter()
    try:
        if mode == 'raw':
            writer.write_raw()
        elif mode == 'agg':
            writer.write_aggregates()
        elif mode == 'anomaly':
            writer.write_anomalies()
    except KeyboardInterrupt:
        print("\nStopped")
    finally:
        writer.close()
