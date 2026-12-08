import random
import time
import uuid
from dataclasses import dataclass, asdict
from typing import Optional, Dict, Any, Tuple

# Структура даних та генератор

@dataclass
class SensorReading:
    event_id: str
    sensor_id: str
    timestamp: float
    temperature: Optional[float]
    humidity: Optional[float]

# Клас для генерації даних з помилками
class UnreliableSensorGenerator:
    
    def __init__(self, error_rate: float = 0.3):
        self.error_rate = error_rate
        self.generated_ids = []

    def generate_event(self) -> Dict[str, Any]:
        # Випадкове створення дублікатів
        if self.generated_ids and random.random() < 0.15:
            event_id = random.choice(self.generated_ids)
        else:
            event_id = str(uuid.uuid4())
            self.generated_ids.append(event_id)

        # Нормальні значення
        temp = round(random.uniform(18.0, 30.0), 2)
        hum = round(random.uniform(40.0, 80.0), 2)

        # Введення помилок
        if random.random() < self.error_rate:
            error_type = random.choice(["missing_field", "corrupted_type", "out_of_bounds"])
            
            if error_type == "missing_field":
                temp = None  # Пропущене значення
            elif error_type == "corrupted_type":
                temp = "INVALID_TEMP"  # Некоректний тип
            elif error_type == "out_of_bounds":
                temp = 150.0  # Фізично неможливе значення

        return {
            "event_id": event_id,
            "sensor_id": f"sensor-{random.randint(1, 5)}",
            "timestamp": time.time(),
            "temperature": temp,
            "humidity": hum
        }

# Валідація та обробка помилок
# Перевірка відповідності схемі
class DataValidator:

    MIN_TEMP = -40.0
    MAX_TEMP = 85.0

    @classmethod
    def validate(cls, raw_data: Dict[str, Any]) -> Tuple[bool, Optional[str], Optional[SensorReading]]:
        # Перевірка наявності обов'язкових полів
        required_fields = ["event_id", "sensor_id", "timestamp", "temperature", "humidity"]
        for field in required_fields:
            if field not in raw_data or raw_data[field] is None:
                return False, f"Відсутнє обов'язкове поле або значення: {field}", None

        # Перевірка типів даних та діапазонів
        try:
            temp = float(raw_data["temperature"])
            hum = float(raw_data["humidity"])
        except (ValueError, TypeError):
            return False, "Некоректний тип даних температур або вологості", None

        if not (cls.MIN_TEMP <= temp <= cls.MAX_TEMP):
            return False, f"Температура поза допустимим діапазоном [{cls.MIN_TEMP}, {cls.MAX_TEMP}]: {temp}", None

        reading = SensorReading(
            event_id=str(raw_data["event_id"]),
            sensor_id=str(raw_data["sensor_id"]),
            timestamp=float(raw_data["timestamp"]),
            temperature=temp,
            humidity=hum
        )
        return True, None, reading

# Виведення помилок в DLQ
class DeadLetterQueue:
    
    def __init__(self):
        self.dlq_store = []

    def push(self, raw_data: Dict[str, Any], reason: str):
        record = {
            "failed_at": time.time(),
            "reason": reason,
            "raw_payload": raw_data
        }
        self.dlq_store.append(record)
        print(f"[DLQ] Запис відхилено: {reason}")


# Процесор
# Обробка валідованих даних
class IdempotentPipelineProcessor:
   

    def __init__(self, dlq: DeadLetterQueue):
        self.processed_ids = set()  
        self.processed_storage = []
        self.dlq = dlq

    def process(self, raw_data: Dict[str, Any]):
        # Валідація
        is_valid, error_msg, reading = DataValidator.validate(raw_data)
        if not is_valid:
            self.dlq.push(raw_data, error_msg)
            return

        # Перевірка на дублікати
        if reading.event_id in self.processed_ids:
            print(f"[Пропущено дублікат] Повідомлення з ID {reading.event_id} вже було оброблено.")
            return

        # Обробка та збереження
        self.processed_ids.add(reading.event_id)
        self.processed_storage.append(asdict(reading))
        print(f"[Успішно оброблено] Sensor: {reading.sensor_id} | Temp: {reading.temperature}°C")




if __name__ == "__main__":
    generator = UnreliableSensorGenerator(error_rate=0.4)
    dlq = DeadLetterQueue()
    processor = IdempotentPipelineProcessor(dlq=dlq)

    print("Запуск стійкого конвеєра даних (10 подій)\n")
    
    for i in range(1, 11):
        print(f"Подія #{i}:")
        raw_event = generator.generate_event()
        processor.process(raw_event)
        time.sleep(0.1)

    print("\nПідсумок:")
    print(f"Успішно збережено записів: {len(processor.processed_storage)}")
    print(f"Записів у Dead Letter Queue: {len(dlq.dlq_store)}")
