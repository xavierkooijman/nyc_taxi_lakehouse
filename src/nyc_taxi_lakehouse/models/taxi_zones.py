from nyc_taxi_lakehouse.models.base import ConfigBase, TableName


class Paths(ConfigBase):
    bronze_taxi_zones: str

class Tables(ConfigBase):
    silver_taxi_zones: TableName
    gold_taxi_zones: TableName

class StorageConfig(ConfigBase):
    paths: Paths
    tables: Tables

class QualityConfig(ConfigBase):
    valid_boroughs: list[str]
    valid_service_zones: list[str]
    location_id_range: tuple[int, int]

class SilverConfig(ConfigBase):
    quality: QualityConfig

class TaxiZonesConfig(ConfigBase):
    storage: StorageConfig
    silver: SilverConfig