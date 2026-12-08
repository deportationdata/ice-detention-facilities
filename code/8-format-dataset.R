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

# manual classifications where ICE's type fields are missing, stale, or
# misleading; these win over the pattern rules below
classification_overrides <-
  tribble(
    ~detention_facility_code , ~type_simplified_override , ~contracting_party_override          , ~note                  ,
    "JFKTSNY"                , "CBP"                     , "CBP"                                , "typed In Transit"     ,
    "BIINCCO"                , "Dedicated facility"      , "Private company"                    , "untyped; Denver CDF"  ,
    "CVANXCA"                , "Dedicated facility"      , "Private company"                    , "untyped; GEO"         ,
    "COLCASC"                , "Non-dedicated facility"  , "Private company"                    , "typed Hospital"       ,
    "NASTRNY"                , "Hold room"               , "State, county, or local government" , "untyped"
  ) |>
  select(-note)

# codes in ICE's booking data that are not detention facilities
excluded_facilities <-
  tribble(
    ~detention_facility_code , ~note                    ,
    "UCBPMCA"                , "administrative code"    ,
    "BPC"                    , "closed"                 ,
    "LIRSFCO"                , "ORR foster care"
  )

facility_formatted <-
  facility_augmented |>
  # TODO: need to remove things from dtm that have 0 people detained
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
      str_replace_all(
        regex("\\bmanhat\\b", ignore_case = TRUE),
        "Manhattan"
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
          state.abb
        )
      ) |>
      # punctuation spacing: hyphens, commas, parentheses
      str_replace_all(" -(?=\\S)", " - ") |>
      str_replace_all("(?<=\\S)- ", " - ") |>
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

        TRUE ~ type_latest
      )
    ),

    contracting_party = coalesce(
      contracting_party_override,
      case_when(
        detention_facility_code == "AFRC" ~ "ICE",
        str_detect(type_latest, "USMS") ~ "USMS",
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
          ) ~ "State, county, or local government"
      )
    ),

    detainee_population = case_when(
      str_detect(type_latest, "JUV") |
        str_detect(name, "Juvenile") ~ "Juvenile",
      str_detect(type_latest, "FAM") ~ "Family",
      type_simplified %in%
        c("CBP", "Hold room", "Staging facility") ~ "Mixed",
      TRUE ~ "Adult"
    ),

    stay_time_rule = case_when(
      type_simplified == "Hold room" ~ "Under 12",
      type_simplified %in% c("CBP", "Staging facility") ~ "Under 72",
      type_simplified == "Dedicated facility" ~ "Over 72",
      contracting_party %in%
        c("Bureau of Prisons", "Department of Defense") ~ "Over 72",
      type_simplified == "Non-dedicated facility" &
        !is.na(over_under_72) ~ str_to_title(over_under_72),
      is.na(over_under_72) ~ "Unknown"
    )
  ) |>
  arrange(name) |>
  anti_join(excluded_facilities, by = "detention_facility_code") |>
  # drop hospitals, keeping facilities whose type could not be classified
  filter(is.na(type_simplified) | type_simplified != "Medical")

facility_formatted <-
  facility_formatted |>
  select(
    detention_facility_code,
    # detention_facility_code_alt, # not needed for the 2025 forward period
    name,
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

st::st_write(
  facility_formatted_sf,
  "data/facilities-latest-sf.parquet",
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
  append = FALSE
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
    file.path(temp_dir, "facilities-latest.shx")
  ),
  flags = "-j"
)
