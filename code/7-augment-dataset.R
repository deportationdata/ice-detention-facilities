library(tidyverse)
library(sf)
library(tigris)

options(tigris_use_cache = TRUE)

source("code/functions.R")

county_sf <-
  tigris::counties(
    # cb = TRUE,
    year = 2024,
    # resolution = "5m",
    class = "sf",
    progress = FALSE
  ) |>
  left_join(
    tigris::fips_codes |>
      distinct(state_code = state_code, STATE_NAME = state_name),
    by = c("STATEFP" = "state_code")
  ) |>
  st_transform(crs = 4326) |>
  select(
    county_name = NAME,
    state_name = STATE_NAME,
    county_fips_code = GEOID,
    state_fips_code = STATEFP,
    geometry
  )

cbsa_sf <-
  tigris::core_based_statistical_areas(
    year = 2024,
    class = "sf",
    progress = FALSE
  ) |>
  st_transform(crs = 4326) |>
  select(
    core_based_statistical_area = NAME,
    core_based_statistical_area_code = GEOID,
    core_based_statistical_area_type = LSAD,
    geometry
  ) |>
  mutate(
    core_based_statistical_area_type = recode_values(
      core_based_statistical_area_type,
      "M1" ~ "Metro",
      "M2" ~ "Micro"
    )
  )

csa_sf <-
  tigris::combined_statistical_areas(
    year = 2024,
    class = "sf",
    progress = FALSE
  ) |>
  st_transform(crs = 4326) |>
  select(
    combined_statistical_area = NAME,
    combined_statistical_area_code = GEOID,
    geometry
  )

# bring in all facilities in detention file plus in any ICE source (DTM, web site, etc.)
facility_list <-
  arrow::read_parquet(
    "data/facilities-attributes-cleaned-with-codes.parquet"
  ) |>
  filter(
    source %in% ice_sources,
    date >= as.Date("2025-01-01")
  ) |>
  distinct(detention_facility_code) |>
  union(tibble(detention_facility_code = facility_list_exceptions))

facility_latest_values <-
  arrow::read_parquet(
    "data/facilities-latest-values-long.parquet"
  )

facility_latest_values_wide <-
  facility_latest_values |>
  pivot_wider(
    id_cols = c(detention_facility_code, detention_facility_code_alt),
    names_from = variable,
    values_from = value
  ) |>
  left_join(
    facility_latest_values |>
      filter(variable %in% c("type", "type_detailed")) |>
      mutate(variable = str_c(variable, "_all")) |>
      pivot_wider(
        id_cols = detention_facility_code,
        names_from = variable,
        values_from = value_all
      ),
    by = "detention_facility_code"
  )

# facilities_open_dates <-
#   arrow::read_parquet(
#     "data/facilities-from-detentions.parquet"
#   ) |>
#   as_tibble() |>
#   select(detention_facility_code, first_book_in, last_book_in)

facilities_geocoded_df <- arrow::read_parquet(
  "data/facilities-geocoded-exact.parquet"
)

facilities_manual_latlon <-
  arrow::read_parquet("data/facilities-manual.parquet") |>
  filter(!is.na(latitude), !is.na(longitude)) |>
  select(
    detention_facility_code,
    latitude_manual = latitude,
    longitude_manual = longitude
  )

# bring in court data

federal_circuit_courts_sf <-
  sf::st_read("data/federal-court-circuits.parquet")

federal_district_courts_sf <-
  sf::st_read("data/federal-court-districts.parquet")

# bring in ICE field office — remote parquet
ice_field_offices <-
  sf::st_read(
    "https://github.com/deportationdata/ice-offices/raw/refs/heads/main/data/ice-aor-shp.parquet"
  ) |>
  sf::st_transform(crs = 4326)

# # rolling 365-day window stats computed from detention stints (covers
# # hospitals and other facilities missing from the ICE daily-population feed).
# # See code/1-process-individual-count.R for the computation.
# facility_window_stats <-
#   arrow::read_parquet(
#     "data/facility-individual-counts-2025-2026.parquet"
#   )

name_code_match <-
  arrow::read_parquet(
    "data/facilities-name-code-match.parquet"
  )

# hold rooms with a hand-verified address and the evidence for each; every
# other hold room's address is blanked below
hold_rooms_checked <-
  read_csv(
    "inputs/hold-rooms-verified.csv",
    col_types = cols(verified = col_logical(), .default = col_character())
  )

if (anyDuplicated(hold_rooms_checked$detention_facility_code) > 0) {
  stop("inputs/hold-rooms-verified.csv lists a hold room more than once")
}

hold_rooms_verified <-
  hold_rooms_checked |>
  filter(verified) |>
  pull(detention_facility_code)

facility_final <-
  facility_list |>
  as_tibble() |>
  left_join(
    facility_latest_values_wide,
    by = "detention_facility_code"
  ) |>
  rename(state_orig = state) |>
  left_join(
    name_code_match |>
      distinct(
        detention_facility_code,
        state
      ),
    by = "detention_facility_code"
  ) |>
  # Prefer name_code_match's state (canonical), but fall back to the source
  # state when the code isn't in name_code_match — e.g. synthetic XX-prefix
  # placeholders generated for new website facilities that haven't been
  # manually coded yet.
  mutate(state = coalesce(state, state_orig)) |>
  select(-state_orig) |>
  # left_join(facilities_open_dates, by = "detention_facility_code") |>
  # left_join(
  #   stats_from_detention_stints |>
  #     select(
  #       detention_facility_code,
  #       first_book_in,
  #       latest_book_in = last_book_in
  #     ),
  #   by = "detention_facility_code"
  # ) |>
  relocate(
    detention_facility_code,
    name,
    address,
    city,
    state,
    zip,
    aor,
    type,
    type_detailed
  ) |>
  left_join(
    facilities_geocoded_df |>
      select(detention_facility_code, latitude, longitude),
    by = "detention_facility_code"
  ) |>
  left_join(facilities_manual_latlon, by = "detention_facility_code") |>
  mutate(
    latitude = coalesce(latitude_manual, latitude),
    longitude = coalesce(longitude_manual, longitude)
  ) |>
  select(-latitude_manual, -longitude_manual) |>
  select(-aor) |>
  # Hold rooms whose current address is not hand-verified. Their address
  # and everything placed from it is blanked after the spatial joins below, so
  # that city and county can be kept where they hold for any plausible address.
  # MSF and BIINCCO are flagged too: no ICE source gives their address.
  mutate(
    address_unverified = detention_facility_code %in%
      c("MSF", "BIINCCO") |
      str_ends(detention_facility_code, "HOLD") &
        !detention_facility_code %in% hold_rooms_verified
  ) |>
  st_as_sf(
    coords = c("longitude", "latitude"),
    na.fail = FALSE,
    crs = 4326,
    remove = FALSE
  ) |>
  st_join(
    federal_circuit_courts_sf |>
      select(federal_court_circuit_of_confinement = NAME),
    join = st_within
  ) |>
  st_join(
    federal_district_courts_sf |>
      select(federal_court_district_of_confinement = NAME),
    join = st_within
  ) |>
  st_join(
    ice_field_offices |>
      filter(area_of_responsibility_name != "HQ") |>
      select(field_office = office_name),
    join = st_within
  ) |>
  st_join(
    county_sf |> select(-state_name) |> rename(county = county_name),
    join = st_within
  ) |>
  st_join(cbsa_sf, join = st_within) |>
  st_join(csa_sf, join = st_within) |>
  mutate(
    across(
      c(address_full, address, zip, latitude, longitude),
      ~ if_else(address_unverified, NA, .x)
    ),
    # the rest stay only if every plausible location is in the same one; city
    # means inside the city limits, not just the mailing address. Each of these
    # applies only while the address is unverified: once a code is on the
    # hand-verified list above, its city, county and the rest are kept.
    city = if_else(
      (address_unverified &
        detention_facility_code %in%
          c(
            "MSF",
            "BIINCCO",
            "ATTHOLD", # GSA sought replacement space well beyond Athens in 2022
            "CMDHOLD", # Town of Batavia (outside the City) or Cheektowaga
            "PDNHOLD", # El Paso or Del Rio
            "SNJHOLD", # San Jose, Morgan Hill or Stockton
            # mailing city only: site is, or may be, outside the city limits
            "CRPHOLD", # on the Corpus Christi city line
            "GRRHOLD", # outside Greer
            "NBGHOLD", # Town of Newburgh, not the City
            "PKEHOLD", # Blooming Grove Township, not Hawley
            "SAGHOLD" # one possible site is outside San Angelo
          )) |
        # verified or not: St. Thomas is an island, not a city
        detention_facility_code == "CHAHOLD",
      NA,
      city
    ),
    across(
      c(county, county_fips_code, state_fips_code),
      ~ if_else(
        address_unverified &
          detention_facility_code %in%
            c(
              "MSF",
              "BIINCCO",
              "ATTHOLD", # GSA search area covered several counties
              "CMDHOLD", # Genesee or Erie County
              "PDNHOLD", # El Paso or Val Verde County
              "SNJHOLD" # Santa Clara or San Joaquin County
            ),
        NA,
        .x
      )
    ),
    across(
      starts_with("core_based_statistical_area"),
      ~ if_else(
        address_unverified &
          detention_facility_code %in%
            c(
              "MSF",
              "BIINCCO",
              "ATTHOLD", # Athens, Tyler, Palestine or none
              "CMDHOLD", # Batavia or Buffalo-Cheektowaga
              "PDNHOLD", # El Paso or Del Rio
              "SNJHOLD" # San Jose or Stockton
            ),
        NA,
        .x
      )
    ),
    across(
      starts_with("combined_statistical_area"),
      ~ if_else(
        address_unverified &
          detention_facility_code %in%
            c(
              "MSF",
              "BIINCCO",
              "ATTHOLD", # Dallas-Fort Worth, Tyler or none
              "CMDHOLD", # Rochester-Batavia-Seneca Falls or Buffalo-Cheektowaga-Olean
              "PDNHOLD" # El Paso or none
            ),
        NA,
        .x
      )
    ),
    field_office = if_else(
      address_unverified &
        detention_facility_code %in%
          c("MSF", "BIINCCO", "PDNHOLD"), # PDNHOLD: El Paso or San Antonio
      NA,
      field_office
    ),
    federal_court_district_of_confinement = if_else(
      address_unverified &
        detention_facility_code %in%
          c("MSF", "BIINCCO", "SNJHOLD"), # SNJHOLD: Northern or Eastern California
      NA,
      federal_court_district_of_confinement
    ),
    # the circuit is the same for every plausible hold room location
    federal_court_circuit_of_confinement = if_else(
      address_unverified &
        detention_facility_code %in% c("MSF", "BIINCCO"),
      NA,
      federal_court_circuit_of_confinement
    )
  ) |>
  select(-address_unverified) |>
  mutate(
    federal_court_circuit_of_confinement = case_when(
      # 48 USC 1613(a) specifies that the Virgin Islands are in the 3st Circuit
      state == "VI" ~ "THIRD CIRCUIT",
      # Rasul v Bush specifies that the Guantanamo Bay detention facility is in the District of Columbia Circuit
      detention_facility_code %in%
        c("GTMOBCU", "GTMODCU", "GTMOACU") ~ "DISTRICT OF COLUMBIA CIRCUIT",
      TRUE ~ federal_court_circuit_of_confinement
    ),
    federal_court_district_of_confinement = case_when(
      # 48 USC 1611(b) specifies that the Virgin Islands are served by the Virgin Islands District Court
      state == "VI" ~ "Virgin Islands District Court",
      # Rasul v Bush specifies that the Guantanamo Bay detention facility is in the jurisdiction of the District of District of Columbia
      detention_facility_code %in%
        c("GTMOBCU", "GTMODCU", "GTMOACU") ~ "District of District of Columbia",
      TRUE ~ federal_court_district_of_confinement
    ),
    # simplify circuit names
    federal_court_circuit_of_confinement = federal_court_circuit_of_confinement |>
      str_remove(" CIRCUIT") |>
      recode_values(
        "FIRST" ~ "1",
        "SECOND" ~ "2",
        "THIRD" ~ "3",
        "FOURTH" ~ "4",
        "FIFTH" ~ "5",
        "SIXTH" ~ "6",
        "SEVENTH" ~ "7",
        "EIGHTH" ~ "8",
        "NINTH" ~ "9",
        "TENTH" ~ "10",
        "ELEVENTH" ~ "11",
        "DISTRICT OF COLUMBIA" ~ "DC"
      ),
    # Guantanamo Bay detention facility is served by the Miami field office see:
    # https://www.ice.gov/detain/detention-facilities/naval-station-guantanamo-bay
    field_office = case_when(
      detention_facility_code %in% c("GTMOBCU", "GTMODCU", "GTMOACU") ~ "Miami",
      TRUE ~ field_office
    )
  ) |>
  st_drop_geometry() |>
  as_tibble() |>
  relocate(
    county,
    county_fips_code,
    core_based_statistical_area,
    core_based_statistical_area_code,
    core_based_statistical_area_type,
    combined_statistical_area,
    combined_statistical_area_code,
    .before = state
  ) |>
  relocate(state_fips_code, .after = state) |>
  relocate(detention_facility_code_alt, .after = detention_facility_code)

# a hold room marked verified must be in the dataset once, with an address and
# coordinates to publish
hold_rooms_verified_incomplete <-
  tibble(detention_facility_code = hold_rooms_verified) |>
  left_join(
    facility_final |>
      select(
        detention_facility_code,
        address,
        address_full,
        latitude,
        longitude
      ),
    by = "detention_facility_code"
  ) |>
  filter(
    n() > 1 | if_any(c(address, address_full, latitude, longitude), is.na),
    .by = detention_facility_code
  )

if (nrow(hold_rooms_verified_incomplete) > 0) {
  stop(
    "Hold rooms in hold_rooms_verified that are listed twice, missing from ",
    "the dataset, or missing an address or coordinates: ",
    str_c(
      unique(hold_rooms_verified_incomplete$detention_facility_code),
      collapse = ", "
    )
  )
}

duplicate_facilities_to_remove <-
  facility_final |>
  filter(!is.na(detention_facility_code_alt)) |>
  select(detention_facility_code = detention_facility_code_alt, name) |>
  distinct()

# remove the extra rows for facilities that have two codes
facility_final <-
  facility_final |>
  anti_join(duplicate_facilities_to_remove, by = "detention_facility_code")
# left_join(facility_window_stats, by = "detention_facility_code")

arrow::write_parquet(
  facility_final,
  "data/facilities-augmented.parquet"
)
