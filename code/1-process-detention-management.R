library(tidyverse)
library(readxl)

# ICE's detention statistics releases, parsed in the ice-detention-management
# repo (clone it alongside this one, with LFS files): one row per facility
# per release
dtm_dir <- "~/github/ice-detention-management"

facilities <-
  arrow::read_parquet(file.path(dtm_dir, "data/facilities.parquet")) |>
  as_tibble() |>
  rename(date = file_date)

# that file leaves out the 2021-01-07 release, a one-off full list of 1,882
# facilities that is the only release to cover hold rooms, hospitals,
# juvenile and ORR sites
full_list_path <- file.path(
  dtm_dir,
  "spreadsheets/2021-01-07_FY21-detentionstats.xlsx"
)
full_list_sheet <- excel_sheets(full_list_path) |> str_subset("^Facilities")
# cell_rows() keeps leading blank rows, which read_excel() otherwise drops
full_list_header_row <-
  read_excel(
    full_list_path,
    sheet = full_list_sheet,
    col_types = "text",
    col_names = FALSE,
    range = cell_rows(1:30)
  ) |>
  mutate(row = row_number()) |>
  filter(if_any(-row, \(x) x %in% "Name")) |>
  pull(row) |>
  first()

facilities_full_list <-
  read_excel(
    full_list_path,
    sheet = full_list_sheet,
    col_types = "text",
    skip = full_list_header_row - 1
  ) |>
  janitor::clean_names() |>
  select(any_of(names(facilities))) |>
  mutate(date = as.Date("2021-01-07"))

facilities_df <-
  bind_rows(facilities, facilities_full_list) |>
  filter(!is.na(name), !is.na(address))

# correct data errors
facilities_df <-
  facilities_df |>
  mutate(
    # remove footnote markers ("CENTER3", "Jail***"), keep digits that are
    # part of the name ("SUPER 8", "#2", "T7")
    name = name |>
      str_remove("(?<=[A-Za-z]{3})\\d$") |>
      str_remove("\\*+$"),
    # misspelling
    city = case_match(
      city,
      "COTTONWOOD FALL" ~ "COTTONWOOD FALLS",
      "Cottonwood Fall" ~ "COTTONWOOD FALLS",
      .default = city
    ),
    name = case_match(
      name,
      "NORTHWEST ICE PROCESSSING CENTER" ~ "NORTHWEST ICE PROCESSING CENTER",
      "NORTHWEST ICE PROCSESING CENTER" ~ "NORTHWEST ICE PROCESSING CENTER",
      .default = name
    ),
    city = case_match(
      city,
      "BINGHAMPTON" ~ "BINGHAMTON",
      "COTTONWOOD FALL" ~ "COTTONWOOD FALLS",
      "SAULT STE MARIE" ~ "SAULT SAINTE MARIE",
      .default = city
    ),
    address = case_match(
      address,
      "911 PARR BLVD 775 328 3308" ~ "911 PARR BOULEVARD",
      "1001 CENTER WAY" ~ "1001 CENTRE WAY",
      "11866 HASTINGS BRIDGE ROAD" ~ "11866 HASTINGS BRIDGE ROAD P.O. BOX 429",
      "4909 Fm 2826" ~ "4909 Fm (farm To Market) 2826",
      "203 ASPINAL AVE. PO BOX 3236" ~ "203 ASPINALL AVE",
      "3130 OAKLAND ST" ~ "3130 N OAKLAND ST",
      "11866 HASTINGS BRIDGE ROAD P.O. BOX 429" ~ "11866 HASTINGS BRIDGE RD",
      "11866 Hastings Bridge Road P.o. Box 429" ~ "11866 HASTINGS BRIDGE RD",
      "RD. 2, BOX 1" ~ "112 NORTHERN REGIONAL CORRECTIONAL DR", # po box can't be geocoded
      .default = address
    ),
    city = case_when(
      name %in%
        c("RICHWOOD CORRECTIONAL CENTER", "Richwood Correctional Center") &
        city %in% c("Richwood", "RICHWOOD") &
        state == "LA" ~
        "MONROE",
      TRUE ~ city
    ),
    address = case_when(
      address %in%
        c("419 SHOEMAKER ROAD", "419 Shoemaker Road") &
        city %in% c("LOCK HAVEN", "Lock Haven") &
        state == "PA" ~
        "58 PINE MOUNTAIN ROAD",
      TRUE ~ address
    ),
    city = case_when(
      address %in%
        c("58 PINE MOUNTAIN ROAD") &
        city %in% c("LOCK HAVEN", "Lock Haven") &
        state == "PA" ~
        "MCELHATTAN",
      TRUE ~ city
    ),
    # the 2026-02-02 release labels Eastern Regional Jail's row with the name
    # of a Kentucky jail
    name = case_when(
      name == "DAVIESS COUNTY DETENTION" &
        city == "MARTINSBURG" &
        state == "WV" ~
        "EASTERN REGIONAL JAIL",
      TRUE ~ name
    ),
  ) |>
  # a few rows have no state: take it from the same facility's other releases
  mutate(
    state = if_else(
      is.na(state) & n_distinct(state, na.rm = TRUE) == 1,
      first(state, na_rm = TRUE),
      state
    ),
    .by = c(name, city)
  )

# names where the digit is part of the name; stop on any new one
names_with_digits_reviewed <- c(
  "CASA GUADALUPE #2",
  "CASA GUADALUPE #3",
  "JFK INTERNATIONAL AP - T7",
  "MARYVILLE 1 DES PLAINES",
  "MARYVILLE 2 EISENBURG",
  "SOUTHWEST KEY #946",
  "SUPER 8 BY WYNDHAM",
  "THOMAS HAVINS SA (TH/82)"
)

names_with_digits_unreviewed <-
  facilities_df |>
  filter(str_detect(name, "\\d"), !name %in% names_with_digits_reviewed) |>
  distinct(name) |>
  pull(name)

if (length(names_with_digits_unreviewed) > 0) {
  stop(
    "Detention statistics names with a digit to review (footnote marker or ",
    "part of the name?): ",
    str_c(names_with_digits_unreviewed, collapse = "; ")
  )
}

# average daily population, summed over ICE's four sex by criminality
# columns; NA where a release lists a facility with all four cells blank
population_columns <- c(
  "male_crim",
  "male_non_crim",
  "female_crim",
  "female_non_crim"
)

facilities_df <-
  facilities_df |>
  mutate(
    across(all_of(population_columns), as.numeric),
    average_daily_population = if_else(
      if_all(all_of(population_columns), is.na),
      NA,
      coalesce(male_crim, 0) +
        coalesce(male_non_crim, 0) +
        coalesce(female_crim, 0) +
        coalesce(female_non_crim, 0)
    )
  )

# only the latest release per facility is kept below, so first record whether
# any 2025+ release reports a population
facilities_df <-
  facilities_df |>
  mutate(
    any_population_since_2025 = any(
      date >= as.Date("2025-01-01") & average_daily_population > 0,
      na.rm = TRUE
    ),
    .by = c(name, city, state)
  )

facilities_df <-
  facilities_df |>
  slice_max(
    order_by = date,
    n = 1,
    with_ties = FALSE,
    by = c("name", "city", "state")
  )

arrow::write_parquet(
  facilities_df,
  "data/facilities-detention-management.parquet"
)
