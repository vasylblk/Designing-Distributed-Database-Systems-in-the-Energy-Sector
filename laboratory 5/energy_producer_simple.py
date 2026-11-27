from kafka import KafkaProducer
from prometheus_client import Counter, Gauge, start_http_server
import json
import time
import random

messages_sent = Counter(
    'energy_messages_sent_total',
    'Загальна кількість відправлених повідомлень',
    ['station', 'status']
)
current_power = Gauge('energy_power_mw', 'Поточна потужність станції в МВт', ['station'])
current_voltage = Gauge('energy_voltage_kv', 'Поточна напруга в кВ', ['station'])
current_frequency = Gauge('energy_frequency_hz', 'Поточна частота в Гц', ['station'])

# Специфічні метрики Дніпровського каскаду
water_level_upper = Gauge('hydro_water_level_upper_m', 'Рівень верхнього б єфа (м)', ['station'])
water_level_lower = Gauge('hydro_water_level_lower_m', 'Рівень нижнього б єфа (м)', ['station'])
water_flow = Gauge('hydro_water_flow_m3s', 'Витрата води через ГЕС (м3/с)', ['station'])
water_inflow = Gauge('hydro_water_inflow_m3s', 'Приток води у водосховище (м3/с)', ['station'])
flow_diff = Gauge('hydro_flow_diff_m3s', 'Різниця витрати між сусідніми ГЕС (м3/с)', ['station'])
turbine_rpm = Gauge('hydro_turbine_rpm', 'Обороти турбін (об/хв)', ['station'])
active_turbines = Gauge('hydro_active_turbines', 'Кількість активних турбін', ['station'])
cascade_inflow = Gauge('hydro_cascade_inflow_m3s', 'Загальний приток у каскад (м3/с)')
cascade_outflow = Gauge('hydro_cascade_outflow_m3s', 'Загальний відтік з каскаду (м3/с)')

# 6 ГЕС Дніпровського каскаду
STATIONS = [
    {'name': 'Київська_ГЕС',          'upper': 103.0, 'lower': 91.5, 'min_p': 360, 'max_p': 440,  'turbines': 20, 'rpm': 68.2},
    {'name': 'Канівська_ГЕС',         'upper': 91.5,  'lower': 81.0, 'min_p': 360, 'max_p': 444,  'turbines': 24, 'rpm': 53.6},
    {'name': 'Кременчуцька_ГЕС',      'upper': 81.0,  'lower': 64.0, 'min_p': 450, 'max_p': 700,  'turbines': 12, 'rpm': 62.5},
    {'name': 'Дніпродзержинська_ГЕС', 'upper': 64.0,  'lower': 51.4, 'min_p': 360, 'max_p': 390,  'turbines': 8,  'rpm': 51.7},
    {'name': 'Дніпровська_ГЕС',       'upper': 51.4,  'lower': 16.0, 'min_p': 950, 'max_p': 1548, 'turbines': 18, 'rpm': 83.3},
    {'name': 'Каховська_ГЕС',         'upper': 16.0,  'lower': 5.0,  'min_p': 360, 'max_p': 380,  'turbines': 6,  'rpm': 62.5},
]

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

def main():
    start_http_server(8000)
    print("Prometheus метрики доступні на http://localhost:8000/metrics")
    producer = create_producer()
    print("Kafka producer створено")

    levels = {s['name']: s['upper'] for s in STATIONS}
    cycle = 0

    print("\nПОЧАТОК ГЕНЕРАЦІЇ ДАНИХ ДНІПРОВСЬКОГО КАСКАДУ\n")
    while True:
        cycle += 1
        # Витрата верхньої стає притоком нижньої (зв'язок по каскаду)
        upstream_outflow = random.uniform(720, 880)
        top_inflow = upstream_outflow

        for idx, st in enumerate(STATIONS):
            name = st['name']
            inflow = upstream_outflow + random.uniform(20, 65)
            outflow = inflow * random.uniform(0.96, 1.03)

            # Динаміка рівня верхнього і нижнього б'єфа
            levels[name] = round(levels[name] + (inflow - outflow) * 0.001 + random.uniform(-0.05, 0.06), 2)
            lower_lvl = round(st['lower'] + (outflow - 750) * 0.0005, 2)

            head = max(5.0, levels[name] - lower_lvl)
            power_mw = round(max(st['min_p'], min(st['max_p'], (9.81 * outflow * head * 0.90) / 1000.0)), 1)
            voltage_kv = round(random.uniform(218.5, 221.5), 2)
            freq_hz = round(random.uniform(49.93, 50.07), 3)
            act_turb = max(2, min(st['turbines'], int(round((power_mw / st['max_p']) * st['turbines']))))
            rpm = round(st['rpm'] + random.uniform(-0.3, 0.3), 1)
            diff = round(outflow - upstream_outflow, 1)

            data = {
                'station': name,
                'power_mw': power_mw,
                'voltage_kv': voltage_kv,
                'frequency_hz': freq_hz,
                'water_level_upper_m': levels[name],
                'water_level_lower_m': lower_lvl,
                'flow_m3s': round(outflow, 1),
                'inflow_m3s': round(inflow, 1),
                'turbine_rpm': rpm,
                'active_turbines': act_turb,
                'timestamp': time.time()
            }

            try:
                producer.send('energy.telemetry', value=data)
                messages_sent.labels(station=name, status='success').inc()

                current_power.labels(station=name).set(power_mw)
                current_voltage.labels(station=name).set(voltage_kv)
                current_frequency.labels(station=name).set(freq_hz)
                water_level_upper.labels(station=name).set(levels[name])
                water_level_lower.labels(station=name).set(lower_lvl)
                water_flow.labels(station=name).set(round(outflow, 1))
                water_inflow.labels(station=name).set(round(inflow, 1))
                flow_diff.labels(station=name).set(diff)
                turbine_rpm.labels(station=name).set(rpm)
                active_turbines.labels(station=name).set(act_turb)

                print(f"Відправлено: {name} - {power_mw} МВт | Рівень: {levels[name]} м | Витрата: {outflow:.1f} м3/с | Турбін: {act_turb}/{st['turbines']}")
            except Exception as e:
                messages_sent.labels(station=name, status='error').inc()
                print(f"Помилка: {e}")

            upstream_outflow = outflow  # Передача витрати на наступну ГЕС каскаду

        producer.flush()
        cascade_inflow.set(round(top_inflow, 1))
        cascade_outflow.set(round(upstream_outflow, 1))
        print(f"Цикл #{cycle} завершено | Приток: {top_inflow:.1f} м3/с -> Відтік: {upstream_outflow:.1f} м3/с\n")
        time.sleep(30)

if __name__ == '__main__':
    main()
