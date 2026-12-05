import random

from core.uid_generator import UIDGenerator
from models.car import Car


class CarsGenerator:
    def __init__(self):
        self._gen_7_uid = UIDGenerator(digits=7)
        self._gen_9_uid = UIDGenerator(digits=9)

    def generate_cars_batch(self, batch_size: int = 20) -> list[Car]:
        return [self._generate_car() for _ in range(batch_size)]

    def _generate_car(self) -> Car:
        # no leading zeros to since they're truncated (e.g. 0001234 becomes 1234)
        car_id = self._gen_7_uid.next_id()

        driver_id = self._gen_9_uid.next_id()

        model_id = random.randint(1, 7)
        color_id = random.randint(1, 7)

        return Car(
            car_id=car_id, driver_id=driver_id, model_id=model_id, color_id=color_id
        )
