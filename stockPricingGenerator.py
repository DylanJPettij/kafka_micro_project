import random


class Generator:
    lowerBound: float
    upperBound: float
    volatility: float

    def __init__(self, lowerBound: float, upperBound: float, volatility: float) -> None:
        self.lowerBound = lowerBound
        self.upperBound = upperBound
        self.volatility = volatility

    def generate_stock_price(self, last: float) -> float:

        pricing = last * (1 + random.uniform(-self.volatility, self.volatility))

        return round(pricing, 2)
