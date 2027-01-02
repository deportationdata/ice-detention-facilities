library(tidyverse)
library(sf)

source("code/functions.R")

facility_augmented <-
  arrow::read_parquet(
    "data/facilities-augmented.parquet"
  ) |>
  as_tibble()

# format data

make_abbr_caps <- function(x, abbr) {
  pattern <- paste0("\\b(", paste(abbr, collapse = "|"), ")\\b")
  str_replace_all(
    x,
    regex(pattern, ignore_case = TRUE),
    ~ str_to_upper(.x)
  )
}

# manual classifications where ICE's type fields are missing, stale, or misleading;
# refer to dataset codebook for additional discussion and sources:
# https://deportationdata.org/docs/ice/codebook-facilities.html
classification_overrides <-
  tribble(
    ~detention_facility_code , ~type_simplified_override , ~contracting_party_override          , ~note                 ,
    "JFKTSNY"                , "CBP"                     , "CBP"                                , "typed In Transit"    ,
    "UCBPMCA"                , "CBP"                     , "CBP"                                , "untyped; USBP"       ,
    "BIINCCO"                , "Unknown"                 , "Private company"                    , "untyped; BI (GEO)"   ,
    "BOPCNV"                 , "Unknown"                 , "Bureau of Prisons"                  , "BOP field office"    ,
    "CVANXCA"                , "Dedicated facility"      , "Private company"                    , "typed CDF; GEO"      ,
    "OAK"                    , "Non-dedicated facility"  , "Bureau of Prisons"                  , "typed IGSA; BOP"     ,
    "JENADLA"                , "Dedicated facility"      , "State, county, or local government" , "typed IGSA; DIGSA"   ,
    "JKPCCLA"                , "Dedicated facility"      , "State, county, or local government" , "typed IGSA; DIGSA"   ,
    "NASTRNY"                , "Hold room"               , "ICE"                                , "untyped; ICE intake" ,
    "JENATLA"                , "Staging facility"        , "State, county, or local government" , "typed STAGING; IGSA" ,
    "GCPFCKS"                , "Staging facility"        , "State, county, or local government" , "typed STAGING; IGSA" ,
    "LEXFCKY"                , "Staging facility"        , "US Marshals Service"                , "typed STAGING; USMS" ,
    "EPSSFTX"                , "Staging facility"        , "Department of Defense"              , "typed STAGING; Army" ,
    "XXALXFM"                , "Staging facility"        , "State, county, or local government" , "untyped; IGSA"       ,
    "XXAPPLE"                , "Dedicated facility"      , "Private company"                    , "untyped; CoreCivic"  ,
    "XXWINTO"                , "Dedicated facility"      , "Private company"                    , "untyped; GEO"
  ) |>
  select(-note)

# codes in ICE's booking data that we leave out of the dataset, with the reason
# and evidence for each, in inputs/excluded-facilities.csv; that file also
# records codes we considered excluding and kept, which stay in the dataset
excluded_facilities_checked <-
  read_csv(
    "inputs/excluded-facilities.csv",
    col_types = cols(.default = col_character())
  )

if (anyDuplicated(excluded_facilities_checked$detention_facility_code) > 0) {
  stop("inputs/excluded-facilities.csv lists a facility more than once")
}

excluded_facilities <-
  excluded_facilities_checked |>
  filter(str_starts(decision, "excluded")) |>
  select(detention_facility_code, note = category)

# a few stray bookings are expected at the booking errors
# check if there are more than a few
max_stays_booking_error <- 10

recent_stays <- arrow::read_parquet("data/facilities-recent-stays.parquet")

booking_errors_in_use <-
  recent_stays |>
  inner_join(
    excluded_facilities |> filter(note == "booking error"),
    by = "detention_facility_code"
  ) |>
  filter(n_stays_since_2025 > max_stays_booking_error)

if (nrow(booking_errors_in_use) > 0) {
  stop(
    "Excluded as booking errors but with more than ",
    max_stays_booking_error,
    " stays since Jan 1 2025: ",
    str_c(
      booking_errors_in_use$detention_facility_code,
      " (",
      booking_errors_in_use$n_stays_since_2025,
      ")",
      collapse = ", "
    ),
    ". Review whether to keep them in excluded_facilities."
  )
}

# where we learned of each facility: ICE's detention records wherever it has a
# 2025+ row in them; otherwise the source in functions.R or ICE's website
recent_ice_attributes <-
  arrow::read_parquet(
    "data/facilities-attributes-cleaned-with-codes.parquet"
  ) |>
  filter(
    source %in% c("detentions", "detention_management", "website"),
    date >= as.Date("2025-01-01")
  )

recent_ice_sources <-
  recent_ice_attributes |>
  distinct(detention_facility_code, source)

facilities_in_records <-
  recent_ice_sources |>
  filter(source != "website")

non_record_sources <-
  bind_rows(
    facility_list_exception_sources,
    recent_ice_sources |>
      filter(source == "website") |>
      mutate(source = "ICE website: https://www.ice.gov/detention-facilities")
  ) |>
  anti_join(facilities_in_records, by = "detention_facility_code") |>
  distinct(detention_facility_code, .keep_all = TRUE)

# ICE's detention statistics list some facilities with a blank or zero
# population in every 2025+ release. drop those with no other 2025+ source
detention_management_no_population <-
  recent_ice_attributes |>
  filter(source == "detention_management") |>
  summarize(
    no_population = !any(any_population_since_2025),
    .by = detention_facility_code
  ) |>
  filter(no_population)

unused_detention_management_only <-
  recent_ice_sources |>
  filter(
    all(source == "detention_management"),
    .by = detention_facility_code
  ) |>
  distinct(detention_facility_code) |>
  semi_join(
    detention_management_no_population,
    by = "detention_facility_code"
  ) |>
  # safeguards: never drop a facility with stays since Jan 1 2025 or one we
  # added by hand in functions.R
  anti_join(recent_stays, by = "detention_facility_code") |>
  filter(!detention_facility_code %in% facility_list_exceptions)

if (nrow(unused_detention_management_only) > 0) {
  message(
    "Dropped, listed in ICE's detention statistics with no population and ",
    "no other 2025+ source: ",
    str_c(
      sort(unused_detention_management_only$detention_facility_code),
      collapse = ", "
    )
  )
}

facility_formatted <-
  facility_augmented |>
  left_join(non_record_sources, by = "detention_facility_code") |>
  mutate(source = coalesce(source, "ICE detention records")) |>
  left_join(classification_overrides, by = "detention_facility_code") |>
  mutate(
    name = name |>
      # trailing "CO" is the state in Colorado, county everywhere else
      str_replace(
        regex("\\bco\\.?$", ignore_case = TRUE),
        if_else(str_to_upper(state) %in% "CO", "Colorado", "co")
      ) |>
      # typo: "Crt" -> "Ctr" ("Chavez Det Crt")
      str_replace_all("\\b[Cc][Rr][Tt]\\b", "Ctr") |>
      # typo in ICE's records for BIINCCO
      str_replace_all(
        regex("\\bincororated\\b", ignore_case = TRUE),
        "Incorporated"
      ) |>
      # typo in ICE's records for BKLHOLD
      str_replace_all(
        regex("\\bbakerfield\\b", ignore_case = TRUE),
        "Bakersfield"
      ) |>
      str_replace_all(
        regex("\\bmanhat\\b", ignore_case = TRUE),
        "Manhattan"
      ) |>
      str_replace_all(
        regex("\\blackawana\\b", ignore_case = TRUE),
        "Lackawanna"
      ) |>
      # space after a period between letters ("FED.CORR." -> "FED. CORR.")
      str_replace_all("(?<=[A-Za-z])\\.(?=[A-Za-z])", ". ") |>
      # strip periods from single-letter acronyms (U.S., C.F.), not St./Jr.
      str_replace_all("(?<=\\b[A-Za-z])\\.", " ") |>
      str_to_lower() |>
      # squish first so spaced-initial expansions ("c i") still match
      str_squish() |>
      str_replace_all(c(
        abbrev_expansions
      )) |>
      # strip periods trailing expanded abbreviations ("medical."); 4+ letters
      # spares St., Ste., Jr., Mt.
      str_replace_all("(?<=[a-z]{4})\\.", "") |>
      # normalize all apostrophes to curly ’ so the fixes below catch them
      str_replace_all("[‘’`']", "’") |>
      str_squish() |>
      # collapse spaced single letters ("u s" -> "US")
      str_replace_all("(?:^|(?<= ))([a-z]( [a-z])+)(?= |$)", function(m) {
        str_to_upper(str_replace_all(m, " ", ""))
      }) |>
      tools::toTitleCase() |>
      # capitalize after apostrophe (O’hare -> O’Hare)
      str_replace_all("’([a-z])", function(m) {
        str_c("’", str_to_upper(str_sub(m, 2, 2)))
      }) |>
      # Mccreary -> McCreary
      str_replace_all("\\bMc([a-z])", function(m) {
        str_c("Mc", str_to_upper(str_sub(m, 3, 3)))
      }) |>
      # uppercase single-letter initials ("Dale g Haile")
      str_replace_all("\\b([a-z])\\b", str_to_upper) |>
      # undo the possessive ’S the step above creates
      str_replace_all("’S\\b", "’s") |>
      make_abbr_caps(
        abbr = c(
          "BI",
          "CCA",
          "CCNO",
          "CNMI",
          "DSMC",
          "HCA",
          "IAH",
          "LTAC",
          "NYC",
          "THOP",
          "F",
          "PD",
          "POE",
          "PDN",
          "SNJ",
          "HEL",
          "PHI",
          "SFR",
          "SND",
          "YMCA",
          "APSO",
          "LBJ",
          "US",
          "SSM",
          "CF",
          "C",
          "WD",
          "NE",
          "NW",
          "SE",
          "SW",
          "ICE",
          "USBP",
          "BHC",
          "JFK",
          "EGP",
          "CPC",
          "INS",
          "FMC",
          "CSP",
          "EOR",
          "SMC",
          "CBP",
          "MDC",
          "NWIPC",
          "NWRCC",
          "USM",
          "AROCC",
          "MCF",
          "MCC",
          "TGK",
          "JTF",
          "ABG",
          "GEO",
          state.abb
        )
      ) |>
      # "LA" before another word is a Spanish article, not Louisiana, unless it
      # follows a comma ("LA Palma" -> "La Palma")
      str_replace_all("(?<!, )\\bLA(?= [A-Z][a-z])", "La") |>
      str_replace_all("\\bCorecivic\\b", "CoreCivic") |>
      # punctuation spacing: hyphens, commas, parentheses
      str_replace_all(" -(?=\\S)", " - ") |>
      str_replace_all("(?<=\\S)- ", " - ") |>
      str_replace_all(
        "\\b(Prison|Jail|Detention|Auth|Authority|Hospital|Center|Facility|Institution|Penitentiary|Complex|Annex)-(?=\\S)",
        "\\1 - "
      ) |>
      str_replace_all(",([^ ])", ", \\1") |>
      str_replace_all("([^ ])\\(", "\\1 (") |>
      str_replace_all("\\)([^ ])", ") \\1") |>
      str_replace_all(",\\s*$", "") |>
      str_replace_all("\\s+,", ",") |>
      # strip period after a trailing state abbrev ("MS.")
      str_replace_all(
        paste0("\\b(", paste(state.abb, collapse = "|"), ")\\.\\s*$"),
        "\\1"
      ) |>
      # Parish/County SO -> Sheriff’s Office
      str_replace_all(
        "\\b(Parish|County)\\s+[Ss][Oo]\\b",
        "\\1 Sheriff’s Office"
      ) |>
      # uppercase any remaining standalone SO
      str_replace_all("\\b[Ss][Oo]\\b", "SO") |>
      # St Luke’s -> St. Luke’s
      str_replace_all("\\bSt\\b(?=\\s+[A-Z])", "St.") |>
      str_squish(),
    address = address |>
      str_to_title() |>
      # uppercase NE/NW/SE/SW and the state abbrev before a zip
      str_replace_all("\\b(Ne|Nw|Se|Sw)\\b", toupper) |>
      str_replace_all("(?<=, )[A-Za-z]{2}(?=(?: \\d{5}|$))", toupper),
    address_full = address_full |>
      str_to_title() |>
      str_replace_all("\\b(Ne|Nw|Se|Sw)\\b", toupper) |>
      str_replace_all("(?<=, )[A-Za-z]{2}(?=(?: \\d{5}|$))", toupper),
    city = city |> clean_city() |> str_to_title(),
    state = str_to_upper(state),

    # most recent ICE designation: type_detailed runs through 2026, type stops
    # in 2024; upper-cased because sources differ in case
    type_latest = coalesce(type_detailed, type) |> str_to_upper(),

    # CBP, staging, hold room, medical, dedicated, non-dedicated
    type_simplified = coalesce(
      type_simplified_override,
      case_when(
        str_starts(detention_facility_code, "CBP") |
          str_detect(type_latest, "CBP|USBP") |
          str_detect(
            name,
            "Border Patrol|Centralized Processing|\\bCPC\\b"
          ) ~ "CBP",

        str_detect(type_latest, "STAGING") ~ "Staging facility",

        str_ends(detention_facility_code, "HOLD") |
          str_ends(type_latest, "HOLD") ~ "Hold room",

        type_latest == "HOSPITAL" ~ "Medical",

        # dedicated = holds only ICE detainees. Exact matches so "USMS CDF"
        # (shared Marshals contract) stays non-dedicated; "STATE" is Florida's
        # immigration-only state sites
        type_latest %in%
          c(
            "SPC",
            "CDF",
            "DIGSA",
            "FAMILY",
            "STATE"
          ) ~ "Dedicated facility",

        str_starts(detention_facility_code, "GTMO") |
          str_starts(detention_facility_code, "BOP") |
          str_starts(detention_facility_code_alt, "BOP") |
          str_detect(
            type_latest,
            "IGSA|IGA|USMS CDF|JUVENILE|COUNTY|POLICE|STATE|BOP|DOD|MOC"
          ) ~ "Non-dedicated facility",

        str_detect(
          name,
          "Hospital|Medical|Health|Memorial|Rehab|\\bMc\\b"
        ) ~ "Medical",

        str_detect(
          name,
          "County|Parish|Jail|Police|PD|BRRJ|Correctional|Detention Center"
        ) ~ "Non-dedicated facility",

        TRUE ~ "Unknown"
      )
    ),

    contracting_party = coalesce(
      contracting_party_override,
      case_when(
        str_detect(type_latest, "USMS") ~ "US Marshals Service",
        str_starts(detention_facility_code, "GTMO") |
          str_detect(type_latest, "DOD|MOC") ~ "Department of Defense",
        type_simplified == "CBP" ~ "CBP",
        type_latest == "SPC" |
          type_simplified %in% c("Hold room", "Staging facility") ~ "ICE",
        type_simplified == "Medical" ~ "Medical",
        str_detect(type_latest, "CDF") ~ "Private company",
        str_detect(detention_facility_code, "BOP") |
          str_detect(type_latest, "BOP") ~ "Bureau of Prisons",
        type_simplified %in%
          c(
            "Dedicated facility",
            "Non-dedicated facility"
          ) ~ "State, county, or local government",
        TRUE ~ "Unknown"
      )
    ),

    detainee_population = case_when(
      # offices where families are briefly booked, not detention facilities
      detention_facility_code %in% c("BIINCCO", "BOPCNV") ~ "Mixed",
      detention_facility_code == "KCCDCTX" ~ "Adult",
      detention_facility_code == "JENATLA" ~ "Adult",
      str_detect(type_latest, "JUV") |
        str_detect(name, "Juvenile") ~ "Juvenile",
      str_detect(type_latest, "FAM") ~ "Family",
      type_simplified %in%
        c("CBP", "Hold room", "Staging facility") ~ "Mixed",
      type_simplified == "Unknown" ~ "Unknown",
      TRUE ~ "Adult"
    ),

    stay_time_rule = case_when(
      type_simplified == "Unknown" ~ "Unknown",
      type_simplified == "Hold room" ~ "Under 12",
      type_simplified %in% c("CBP", "Staging facility") ~ "Under 72",
      type_simplified == "Dedicated facility" ~ "Over 72",
      contracting_party %in%
        c("Bureau of Prisons", "Department of Defense") ~ "Over 72",
      type_simplified == "Non-dedicated facility" &
        !is.na(over_under_72) ~ str_to_title(over_under_72),
      TRUE ~ "Unknown"
    )
  ) |>
  arrange(name) |>
  anti_join(excluded_facilities, by = "detention_facility_code") |>
  anti_join(unused_detention_management_only, by = "detention_facility_code")

# facilities no rule could classify, other than those we marked Unknown by hand
unclassified_facilities <-
  facility_formatted |>
  filter(type_simplified == "Unknown", is.na(type_simplified_override))

if (nrow(unclassified_facilities) > 0) {
  stop(
    "Facilities with type_simplified Unknown to add to ",
    "classification_overrides: ",
    str_c(
      unclassified_facilities$detention_facility_code,
      " (",
      unclassified_facilities$name,
      ")",
      collapse = "; "
    )
  )
}

unreviewed_hyphens <-
  facility_formatted |>
  filter(str_detect(name, "(?<!\\bSub)(?<=\\S)-(?=\\S)")) |>
  pull(name)

if (length(unreviewed_hyphens) > 0) {
  warning(
    "Names with unspaced hyphens to review: ",
    str_c(unreviewed_hyphens, collapse = "; ")
  )
}

facility_formatted <-
  facility_formatted |>
  select(
    detention_facility_code,
    # detention_facility_code_alt, # not needed for the 2025 forward period
    name,
    source,
    address,
    city,
    county,
    county_fips_code,
    core_based_statistical_area,
    core_based_statistical_area_code,
    core_based_statistical_area_type,
    combined_statistical_area,
    combined_statistical_area_code,
    state,
    state_fips_code,
    zip,
    address_full,
    latitude,
    longitude,
    field_office,
    federal_court_district_of_confinement,
    federal_court_circuit_of_confinement,
    type_simplified,
    detainee_population,
    contracting_party,
    stay_time_rule
  )

facility_formatted <-
  facility_formatted |>
  mutate(
    detention_facility_code = if_else(
      str_starts(detention_facility_code, "XX"),
      NA_character_,
      detention_facility_code
    )
  )

# hospitals are saved separately from the main dataset, without the source and
# classification columns
hospitals_formatted <-
  facility_formatted |>
  filter(type_simplified == "Medical") |>
  select(
    -source,
    -type_simplified,
    -detainee_population,
    -contracting_party,
    -stay_time_rule
  )

arrow::write_parquet(
  hospitals_formatted,
  "data/facilities-latest-hospitals.parquet"
)

# drop hospitals
facility_formatted <-
  facility_formatted |>
  filter(is.na(type_simplified) | type_simplified != "Medical")

arrow::write_parquet(
  facility_formatted,
  "data/facilities-latest.parquet"
)

facility_formatted_sf <-
  facility_formatted |>
  st_as_sf(
    coords = c("longitude", "latitude"),
    na.fail = FALSE,
    crs = 4326,
    remove = FALSE
  )

sf::st_write(
  facility_formatted_sf,
  "data/facilities-latest-sf.parquet",
  delete_dsn = TRUE,
  # newer GDAL versions add a geometry_bbox column by default
  layer_options = "WRITE_COVERING_BBOX=NO"
)

temp_dir <- tempdir()
temp_shp_path <- file.path(temp_dir, "facilities-latest.shp")
st_write(
  facility_formatted_sf |>
    set_names(
      ~ .x |>
        janitor::make_clean_names() |>
        abbreviate(minlength = 8, strict = TRUE) |>
        make.unique()
    ),
  temp_shp_path,
  append = FALSE,
  # the default encoding has no curly apostrophe and writes "?" instead
  layer_options = "ENCODING=UTF-8"
)

# create a zip file with all necessary shapefile components
if (file.exists("data/facilities-latest-shp.zip")) {
  file.remove("data/facilities-latest-shp.zip")
}
zip(
  zipfile = "data/facilities-latest-shp.zip",
  files = c(
    file.path(temp_dir, "facilities-latest.shp"),
    file.path(temp_dir, "facilities-latest.dbf"),
    file.path(temp_dir, "facilities-latest.prj"),
    file.path(temp_dir, "facilities-latest.shx"),
    file.path(temp_dir, "facilities-latest.cpg")
  ),
  flags = "-j"
)
