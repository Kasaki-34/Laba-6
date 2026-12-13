import json
from sensors import CsvDataSource, JsonDataSource
from data_processor import DataProcessor

with open("data.csv", "w", encoding="utf-8") as f:
    f.write("sensor_type,value,timestamp\n")
    f.write("temperature,23.5,2026-12-09T10:00:00\n")
    f.write("humidity,58.1,2026-12-09T10:05:00\n")
    f.write("temperature,31.2,2026-12-09T10:10:00\n")

with open("data.json", "w", encoding="utf-8") as f:
    json.dump([
        {"sensor_type": "pressure", "value": 1013.2, "timestamp": "2026-12-09T10:00:00"},
        {"sensor_type": "temperature", "value": 22.8, "timestamp": "2026-12-09T10:05:00"},
        {"sensor_type": "pressure", "value": 950.0, "timestamp": "2026-12-09T10:15:00"},
    ], f, ensure_ascii=False)

# агрегирующий класс и конфигурация порогов (dict)
processor = DataProcessor()
processor.add_threshold("temperature", 15.0, 30.0)
processor.add_threshold("humidity", 30.0, 70.0)
processor.add_threshold("pressure", 980.0, 1040.0)

sources = [CsvDataSource("data.csv"), JsonDataSource("data.json")]
for source in sources:
    processor.push_many(source.read_data())

print(f"В очереди измерений: {processor.pending_count}")
# обработка потока
results = processor.process_stream()

print("\n=== Результаты обработки ===")
for r in results:
    print(f"{r.measurement} -> [{r.status}] {r.message}")

print("\n=== Сводка ===")
print(processor.stats())
# демонстрация поиска/удаления по ключу (dict)
print("\nПороги для 'pressure':", processor.find_threshold("pressure"))
print("Удалён 'humidity':", processor.remove_threshold("humidity"))
print("Пороги для 'humidity':", processor.find_threshold("humidity"))
