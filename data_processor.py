from dataclasses import dataclass
from queue import Queue, Empty
from typing import Dict, List, Optional

from sensors import Measurement

@dataclass(frozen=True)
class Threshold:
    "Конфигурация порогов"
    min_value: float
    max_value: float

    def check(self, value: float) -> Optional[str]:
        "Возвращает описание нарушения или None"
        if value < self.min_value:
            return f"ниже минимума ({value} < {self.min_value})"
        if value > self.max_value:
            return f"выше максимума ({value} > {self.max_value})"
        return None

@dataclass
class ProcessingResult:
    "Результат обработки одного измерения."
    measurement: Measurement
    status: str          # "OK" | "WARNING" | "UNKNOWN_SENSOR"
    message: str

class DataProcessor:
    "Агрегирующий класс"
    def __init__(self) -> None:
        # Структура 1: очередь — имитация потока измерений (FIFO).
        self._stream: Queue[Measurement] = Queue()

        # Структура 2: словарь — быстрый поиск порогов по типу сенсора.
        self._thresholds: Dict[str, Threshold] = {}

        # История обработанных результатов (список — упорядоченное хранение).
        self._history: List[ProcessingResult] = []

    #управление конфигурацией порогов (dict)

    def add_threshold(self, sensor_type: str, min_value: float, max_value: float) -> None:
        """Добавить/заменить конфигурацию порогов для типа сенсора."""
        if min_value >= max_value:
            raise ValueError("min_value должен быть меньше max_value")
        self._thresholds[sensor_type] = Threshold(min_value, max_value)

    def remove_threshold(self, sensor_type: str) -> bool:
        """Удалить конфигурацию порогов. Возвращает True, если запись была."""
        return self._thresholds.pop(sensor_type, None) is not None

    def find_threshold(self, sensor_type: str) -> Optional[Threshold]:
        """Быстрый поиск конфигурации по ключу (O(1))."""
        return self._thresholds.get(sensor_type)
    #управление потоком (queue)
    def push_measurement(self, measurement: Measurement) -> None:
        """Добавить измерение в очередь потока."""
        self._stream.put(measurement)

    def push_many(self, measurements: List[Measurement]) -> None:
        """Добавить пачку измерений (например, прочитанных из источника)."""
        for m in measurements:
            self.push_measurement(m)

    #обработка
    def process_stream(self) -> List[ProcessingResult]:
    
        session_results: List[ProcessingResult] = []

        while True:
            try:
                measurement = self._stream.get_nowait()
            except Empty:
                break

            threshold = self._thresholds.get(measurement.sensor_type)

            if threshold is None:
                result = ProcessingResult(
                    measurement=measurement,
                    status="UNKNOWN_SENSOR",
                    message=f"нет конфигурации порогов для '{measurement.sensor_type}'",
                )
            else:
                violation = threshold.check(measurement.value)
                if violation is None:
                    result = ProcessingResult(
                        measurement=measurement,
                        status="OK",
                        message="в пределах нормы",
                    )
                else:
                    result = ProcessingResult(
                        measurement=measurement,
                        status="WARNING",
                        message=f"значение {violation}",
                    )

            session_results.append(result)
            self._history.append(result)
            self._stream.task_done()

        return session_results
    #доступ к данным
    @property
    def pending_count(self) -> int:
        "Сколько измерений ещё не обработано."
        return self._stream.qsize()

    @property
    def history(self) -> List[ProcessingResult]:
        "Копия истории обработанных результатов."
        return list(self._history)

    def stats(self) -> Dict[str, int]:
        "Сводка по статусам в истории."
        summary = {"OK": 0, "WARNING": 0, "UNKNOWN_SENSOR": 0}
        for r in self._history:
            summary[r.status] += 1
        return summary
