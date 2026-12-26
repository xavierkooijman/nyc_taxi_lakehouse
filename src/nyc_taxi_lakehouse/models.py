from dataclasses import dataclass


@dataclass(frozen=True)
class StoragePaths:
    bronze_yellow_taxi: str
    bronze_taxi_zones: str
    silver_yellow_taxi: str


@dataclass(frozen=True)
class StorageConfig:
    paths: StoragePaths


@dataclass(frozen=True)
class QualityThresholds:
    min_passenger_count: int
    max_passenger_count: int
    min_trip_distance_exclusive: float
    min_fare_amount_exclusive: float
    min_extra: float
    min_mta_tax: float
    min_tip_amount: float
    min_tolls_amount: float
    min_improvement_surcharge: float
    min_total_amount_exclusive: float
    min_congestion_surcharge: float
    min_airport_fee: float
    min_cbd_congestion_fee: float


@dataclass(frozen=True)
class SilverConfig:
    quality_thresholds: QualityThresholds


@dataclass(frozen=True)
class PipelineConfig:
    storage: StorageConfig
    silver: SilverConfig