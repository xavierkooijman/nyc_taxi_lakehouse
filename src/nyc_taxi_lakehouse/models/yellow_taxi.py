from nyc_taxi_lakehouse.models.base import ConfigBase, TableName


class Buckets(ConfigBase):
    bronze: str

class Paths(ConfigBase):
    bronze_yellow_taxi: str
    bronze_taxi_zones: str

class Tables(ConfigBase):
    silver_yellow_taxi: TableName
    gold_yellow_taxi: TableName
    gold_dim_location: TableName

class StorageConfig(ConfigBase):
    buckets: Buckets
    paths: Paths
    tables: Tables

class SourceConfig(ConfigBase):
    yellow_taxi_url_without_date: str

class QualityThresholds(ConfigBase):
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

class CategoricalValues(ConfigBase):
    vendor_id: list[int]
    rate_code_id: list[int]
    store_and_fwd_flag: list[str]
    payment_type_id: list[int]

class QualityConfig(ConfigBase):
    thresholds: QualityThresholds
    categorical_values: CategoricalValues

class SilverConfig(ConfigBase):
    quality: QualityConfig

class MappingsConfig(ConfigBase):
    vendor_id: dict[int, str]
    rate_code_id: dict[int, str | None]
    payment_type_id: dict[int, str | None]

class GoldConfig(ConfigBase):
    mappings: MappingsConfig

class YellowTaxiConfig(ConfigBase):
    storage: StorageConfig
    source: SourceConfig
    silver: SilverConfig
    gold: GoldConfig