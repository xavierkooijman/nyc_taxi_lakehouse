from nyc_taxi_lakehouse.models.base import ConfigBase, TableName


class Buckets(ConfigBase):
    bronze: str

class Paths(ConfigBase):
    bronze_taxi_zones: str

class Tables(ConfigBase):
    silver_taxi_zones: TableName
    gold_taxi_zones: TableName

class StorageConfig(ConfigBase):
    buckets: Buckets
    paths: Paths
    tables: Tables

class SourceConfig(ConfigBase):
    taxi_zones_url: str

class QualityConfig(ConfigBase):
    valid_boroughs: list[str]
    valid_service_zones: list[str]
    location_id_range: tuple[int, int]

class SilverConfig(ConfigBase):
    quality: QualityConfig

class TaxiZonesConfig(ConfigBase):
    storage: StorageConfig
    source: SourceConfig
    silver: SilverConfig