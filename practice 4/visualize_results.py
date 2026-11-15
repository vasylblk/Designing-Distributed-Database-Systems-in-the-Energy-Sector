import matplotlib.pyplot as plt
from cassandra.cluster import Cluster
import pandas as pd

cluster = Cluster(['127.0.0.1'])
session = cluster.connect('energy_monitoring4')

rows = session.execute("""
    SELECT region, window_time, avg_voltage, total_power
    FROM regional_metrics
    LIMIT 100
""")

df = pd.DataFrame(list(rows))
if df.empty:
    print("No data found in regional_metrics!")
    cluster.shutdown()
    exit(1)

target_region = 'Kyiv' if 'Kyiv' in df['region'].values else df['region'].iloc[0]
df_region = df[df['region'] == target_region].copy()
df_region['window_time'] = pd.to_datetime(df_region['window_time'])
df_region = df_region.sort_values('window_time')

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12, 8))

ax1.plot(df_region['window_time'], df_region['avg_voltage'], marker='o', linewidth=2)
ax1.set_title(f'Average Voltage Over Time - {target_region}')
ax1.set_ylabel('Voltage (V)')
ax1.grid(True)

ax2.plot(df_region['window_time'], df_region['total_power'], marker='o', color='orange', linewidth=2)
ax2.set_title(f'Total Power Consumption - {target_region}')
ax2.set_ylabel('Power (W)')
ax2.set_xlabel('Time (UTC)')
ax2.grid(True)

plt.tight_layout()
plt.savefig('energy_metrics.png', dpi=300)
print(f"Saved: energy_metrics.png (Region: {target_region}, Points: {len(df_region)})")
cluster.shutdown()
