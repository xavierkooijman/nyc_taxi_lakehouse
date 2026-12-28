# Yellow Taxi Dataset Documentation

## Overview

**What does one row represent?**
<br>One row represents one taxi trip. Taxi trip records include fields capturing pickup and drop-off dates/times, pickup and drop-off locations, trip distances, itemized fares, rate types, payment types, and passenger counts.

**Where does the data come from?**
<br>[nyc.gov website](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

**In what format is it delivered?**
<br>Parquet 

**How frequently is it updated?**
<br>The dataset is published in monthly files

## Schema

| Column | Type | Description | Classification | Expected values |
| ------ | ---- | ------- | -------------- | --------------- |
| VendorID | Integer | A code indicating the TPEP provider that provided the record. <br>1 = Creative Mobile Technologies, LLC <br>2 = Curb Mobility, LLC <br>6 = Myle Technologies Inc <br>7 = Helix | Categorical | [1, 2, 6, 7] |
| tpep_pickup_datetime | Timestamp | Pickup time and date | Temporal | Timestamp that is in the same month as the file month |
| tpep_dropoff_datetime | Timestamp | Dropoff time and date | Temporal | Timestamp that is in the same month as the file month or the first day of the next month 
| passenger_count | Integer | The number of passengers in the vehicle. | Measure | 0-12 |
| trip_distance | Double | Trip distance in miles | Measure | 0-20 |
| RatecodeID | Integer | The final rate code in effect at the end of the trip. <br>1 = Standard rate <br>2 = JFK <br>3 = Newark <br>4 = Nassau or Westchester <br>5 = Negotiated fare <br>6 = Group ride <br>99 = Null/unknown | Categorical | [1, 2, 3, 4, 5, 6, 99] |
| store_and_fwd_flag | String | This flag indicates whether the trip record was held in vehicle memory before sending to the vendor, aka “store and forward,” because the vehicle did not have a connection to the server. <br>Y = store and forward trip <br>N = not a store and forward trip | Categorical | [Y, N] |
| PULocationID | Integer | Pickup TLC Taxi Zone Location ID | Foreign Key | 1-265 |
| DOLocationID | Integer | Dropoff TLC Taxi Zone Location ID | Foreign Key | 1-265 |
| payment_type | Integer | A numeric code signifying how the passenger paid for the trip. <br>0 = Flex Fare trip <br>1 = Credit card <br>2 = Cash <br>3 = No charge <br>4 = Dispute <br>5 = Unknown <br>6 = Voided trip | Categorical | [0, 1, 2, 3, 4, 5, 6] |
| fare_amount | Double | Fare amount | Measure | 0-50 |
| extra | Double | Miscellaneous extras and surcharges | Measure | 0-5 |
| mta_tax | Double | MTA Tax amount | Measure | 0-2 |
| tip_amount | Double | Tip amount – This field is automatically populated for credit card tips. Cash tips are not included. | Measure | 0-10 |
| tolls_amount | Double | Tolls amount charged | Measure | 0-5 |
| improvement_surcharge | Double | Improvement surcharge amount | Measure | 0-2 |
| total_amount | Double | Total amount charged | Measure | 0-100 |
| congestion_surcharge | Double | Congestion surcharge amount | Measure | 0-3 |
| airport_fee | Double | Fee amount for pick up at LaGuardia and John F. Kennedy Airports. | Measure | 0-2 |
| cbd_congestion_fee | Double | Fee amount for MTA's Congestion Relief Zone. | Measure | 0-1 |
| request_source | String | Request source | Categorical | |

## Data Quality Rules

| Rule ID | Column | Condition |
|---|---|---|
| DQ001 | tpep_pickup_datetime | NOT NULL |
| DQ002 | tpep_dropoff_datetime | NOT NULL |
| DQ003 | PULocationID | NOT NULL |
| DQ004 | DOLocationID | NOT NULL |
| DQ005 | fare_amount | NOT NULL |
| DQ006 | VendorID | IN (1, 2, 6, 7) |
| DQ007 | RatecodeID | IN (1, 2, 3, 4, 5, 6, 99) OR NULL |
| DQ008 | store_and_fwd_flag | IN ('Y', 'N') OR NULL |
| DQ009 | payment_type | IN (0, 1, 2, 3, 4, 5, 6) |
| DQ010 | passenger_count | > 0 |
| DQ011 | trip_distance | > 0 |
| DQ012 | passenger_count | <= 8 |
| DQ013 | fare_amount | > 0 |
| DQ014 | extra | >= 0 |
| DQ015 | mta_tax | >= 0 |
| DQ016 | tip_amount | >= 0 |
| DQ017 | tolls_amount | >= 0 |
| DQ018 | improvement_surcharge | >= 0 |
| DQ019 | total_amount | > 0 |
| DQ020 | congestion_surcharge | >= 0 |
| DQ021 | airport_fee | >= 0 |
| DQ022 | cbd_congestion_fee | >= 0 |
| DQ023 | tpep_dropoff_datetime, tpep_pickup_datetime | dropoff >= pickup |
| DQ024 | tpep_pickup_datetime | Within expected reporting period |
| DQ025 | tpep_dropoff_datetime | Within expected reporting period plus the first day of the next month |
| DQ026 | PULocationID | EXISTS in taxi zone lookup |
| DQ027 | DOLocationID | EXISTS in taxi zone lookup |