import random

from models.car import Car


class CarsGenerator:
    def __init__(self):
        self._generated_car_ids = set()
        self._generated_cars = list()

    def generate_cars_batch(self, batch_size: int) -> list[Car]:
        cars_batch = []
        for _ in range(batch_size):
            car = self._generate_car()
            cars_batch.append(car)
            self._generated_cars.append(car)
        return cars_batch

    def _generate_car(self) -> Car:
        # no leading zeros to since they're truncated (e.g. 0001234 becomes 1234)
        car_id = self._get_random_car_id()

        driver_id = random.randint(100000000, 999999999)

        model_id = random.randint(1, 7)
        color_id = random.randint(1, 7)

        return Car(
            car_id=car_id, driver_id=driver_id, model_id=model_id, color_id=color_id
        )

    def _get_random_car_id(self):
        # no leading zeros to since they're truncated (e.g. 0001234 becomes 1234)
        for _ in range(10):  # Try up to 10 times to find a unique car_id
            car_id = random.randint(1000000, 9999999)
            if car_id not in self._generated_car_ids:
                self._generated_car_ids.add(car_id)
                return car_id
        raise ValueError("Unable to generate a unique car ID")
