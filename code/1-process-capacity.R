library(tidyverse)
library(tidylog)

# Stated capacity figures compiled by hand from ICE, government, court, and
# operator documents. One row per facility, with the source of each figure.
# Facilities not yet in our data have a blank code and are dropped here.
facility_capacity <-
  read_csv(
    "inputs/facility_capacity.csv",
    col_types = cols(
      capacity_ice_beds = col_integer(),
      capacity_ice_beds_year = col_integer(),
      capacity_facility = col_integer(),
      capacity_facility_year = col_integer(),
      .default = col_character()
    )
  ) |>
  filter(!is.na(detention_facility_code)) |>
  select(
    detention_facility_code,
    # beds available to ICE
    capacity_ice_beds,
    capacity_ice_beds_year,
    # beds in the whole building, whoever uses them
    capacity_facility,
    capacity_facility_year
  )

stopifnot(!anyDuplicated(facility_capacity$detention_facility_code))

arrow::write_parquet(
  facility_capacity,
  "data/facilities-capacity.parquet"
)
