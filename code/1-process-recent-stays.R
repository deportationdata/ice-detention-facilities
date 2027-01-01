library(tidyverse)

# stays per facility with a book-in on or after Jan 1 2025, used in
# 8-format-dataset.R to check that facilities we exclude as booking errors
# haven't come into real use

recent_stays <-
  sf::st_read(
    "/vsicurl/https://github.com/deportationdata/ice/raw/refs/heads/main/data/detention-stints-latest.parquet",
    query = str_c(
      "SELECT detention_facility_code, book_in_date_time, \"stay_ID\" ",
      "FROM \"detention-stints-latest\""
    ),
    quiet = TRUE
  ) |>
  as_tibble() |>
  filter(as.Date(book_in_date_time, tz = "UTC") >= as.Date("2025-01-01")) |>
  summarize(
    # rows without a stay ID can't be grouped, so count each as its own stay
    n_stays_since_2025 = n_distinct(stay_ID, na.rm = TRUE) +
      sum(is.na(stay_ID)),
    .by = detention_facility_code
  ) |>
  arrange(detention_facility_code)

arrow::write_parquet(recent_stays, "data/facilities-recent-stays.parquet")
