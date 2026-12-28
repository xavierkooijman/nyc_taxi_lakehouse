# Data Dictionary - NYC Taxi Lakehouse

## Silver Layer 

### `yellow_taxi`

Partitioned by: Year and month

| Column | Type | Description |
|---|---|---|
| `vendor_id` | INT | A code indicating the TPEP provider that provided the record |
| `pickup_datetime` | TIMESTAMP | Pickup time and date |
| `dropoff_datetime` | TIMESTAMP |  Dropoff time and date |
| `passenger_count` | INT | The number of passengers in the vehicle |
| `trip_distance` | DOUBLE | Trip distance in miles |
| `rate_code_id` | INT | The final rate code in effect at the end of the trip |
| `store_and_fwd_flag` | STRING | This flag indicates whether the trip record was held in vehicle memory before sending to the vendor because the vehicle did not have a connection to the server. <br>Y = store and forward trip <br>N = not a store and forward trip |
| `pickup_location_id` | INT | Pickup TLC Taxi Zone Location ID |
| `dropoff_location_id` | INT | Dropoff TLC Taxi Zone Location ID |
| `payment_type_id` | INT | A numeric code signifying how the passenger paid for the trip |
| `fare_amount` | DOUBLE | Fare amount |
| `extra` | DOUBLE |  Miscellaneous extras and surcharges |
| `mta_tax` | DOUBLE | MTA Tax amount |
| `tip_amount` | DOUBLE | Tip amount – This field is automatically populated for credit card tips. Cash tips are not included. |
| `tolls_amount` | DOUBLE | Tolls amount charged |
| `improvement_surcharge` | DOUBLE | Improvement surcharge amount |
| `total_amount` | DOUBLE | Total amount charged |
| `congestion_surcharge` | DOUBLE | Congestion surcharge amount |
| `airport_fee` | DOUBLE | Fee amount for pick up at LaGuardia and John F. Kennedy Airports |
| `cbd_congestion_fee` | DOUBLE | Fee amount for MTA's Congestion Relief Zone. |
| `trip_duration_minutes` | DOUBLE | Trip duration in minutes |
| `speed_mph` | DOUBLE | Average trip speed in miles per hour |
| `fare_per_mile` | DOUBLE | Fare per mile travelled |
| `fare_per_minute` | DOUBLE | Fare amount per minute of trip duration |
| `tip_percentage` | DOUBLE | Tip amount as a percentage of fare amount |


### `taxi_zones`

| Column | Type | Description |
|---|---|---|
| `location_id` | INT | TLC zone ID (1-265) |
| `borough` | STRING | Borough associated with the taxi zone |
| `zone` | STRING | Name of the taxi zone |
| `service_zone` | STRING | Yellow Zone / Boro Zone / Airports |
| `is_airport` | BOOLEAN | Indicates whether the zone represents an airport |

## Gold Layer

### `fct_yellow_taxi_trips`

Partitioned by: Year and month 

| Column | Type | Description |
|---|---|---|
| `vendor_id` | INT | A code indicating the TPEP provider that provided the record |
| `vendor` | STRING | Vendor name |
| `pickup_datetime` | TIMESTAMP | Pickup time and date |
| `dropoff_datetime` | TIMESTAMP |  Dropoff time and date |
| `passenger_count` | INT | The number of passengers in the vehicle |
| `trip_distance` | DOUBLE | Trip distance in miles |
| `rate_code_id` | INT | The final rate code identifier in effect at the end of the trip |
| `rate_code` | INT | The final rate code in effect at the end of the trip |
| `store_and_fwd_flag` | STRING | This flag indicates whether the trip record was held in vehicle memory before sending to the vendor because the vehicle did not have a connection to the server. <br>Y = store and forward trip <br>N = not a store and forward trip |
| `is_store_and_forward` | BOOLEAN | Boolean representation of the store-and-forward flag. Y becomes true, N becomes false, and other values become NULL. |
| `pickup_location_id` | INT | Pickup TLC Taxi Zone Location ID |
| `pickup_location_sk` | INT | Surrogate key referencing `gold.dim_taxi_zones.location_sk` for the pickup location. |
| `dropoff_location_id` | INT | Dropoff TLC Taxi Zone Location ID |
| `dropoff_location_sk` | INT | Surrogate key referencing `gold.dim_taxi_zones.location_sk` for the drop-off location. |
| `payment_type_id` | INT | A numeric code signifying how the passenger paid for the trip |
| `payment_type` | INT | How the passenger paid for the trip |
| `fare_amount` | DOUBLE | Fare amount |
| `extra` | DOUBLE |  Miscellaneous extras and surcharges |
| `mta_tax` | DOUBLE | MTA Tax amount |
| `tip_amount` | DOUBLE | Tip amount – This field is automatically populated for credit card tips. Cash tips are not included. |
| `tolls_amount` | DOUBLE | Tolls amount charged |
| `improvement_surcharge` | DOUBLE | Improvement surcharge amount |
| `total_amount` | DOUBLE | Total amount charged |
| `congestion_surcharge` | DOUBLE | Congestion surcharge amount |
| `airport_fee` | DOUBLE | Fee amount for pick up at LaGuardia and John F. Kennedy Airports |
| `cbd_congestion_fee` | DOUBLE | Fee amount for MTA's Congestion Relief Zone. |
| `trip_duration_minutes` | DOUBLE | Trip duration in minutes |
| `speed_mph` | DOUBLE | Average trip speed in miles per hour |
| `fare_per_mile` | DOUBLE | Fare per mile travelled |
| `fare_per_minute` | DOUBLE | Fare amount per minute of trip duration |
| `tip_percentage` | DOUBLE | Tip amount as a percentage of fare amount |

### `dim_location`

| Column | Type | Description |
|---|---|---|
| `location_sk` | INT | Surrogate key identifying the taxi zone. Currently uses the same value as location_id. |
| `location_id` | INT | TLC zone ID (1-265) |
| `borough` | STRING | Borough associated with the taxi zone |
| `zone` | STRING | Name of the taxi zone |
| `service_zone` | STRING | Yellow Zone / Boro Zone / Airports |
| `is_airport` | BOOLEAN | Indicates whether the taxi zone is an airport zone |