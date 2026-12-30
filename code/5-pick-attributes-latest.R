library(tidyverse)
library(tidylog)

source("code/functions.R")

# analysis on all fields
all_fields <- c(
  "name",
  "address",
  "city",
  "state",
  "zip",
  "aor",
  "type",
  "type_detailed",
  "male_female",
  # "circuit",
  # "docket",
  # "ice_funded",
  "over_under_72"
  # "operator"
  # "eoir_base_city",
  # "eoir_detention_facility_code"
)

facility_attributes <-
  arrow::read_parquet(
    "data/facilities-attributes-raw.parquet"
  )

# first, for those w/o codes, get codes from name-city-state match

name_code_match <-
  arrow::read_parquet(
    "data/facilities-name-code-match.parquet"
  )

hospitals_name_match <-
  arrow::read_parquet(
    "data/hospitals-name-match.parquet"
  )

last_detentions_date_per_code <-
  facility_attributes |>
  filter(source == "detentions") |>
  group_by(detention_facility_code) |>
  summarize(last_detentions_date = max(date, na.rm = TRUE), .groups = "drop")

# these are different facilities with the same name or ICE treats them separately,
# so do not collapse them
do_not_collapse_codes <- tribble(
  ~code_a   , ~code_b   ,
  "OAK"     , "BOPOAD"  ,
  "GREENMA" , "MAFRKHC" ,
  "USMS2TX" , "USMS3TX" ,
) |>
  unlist()

facilities_with_multiple_codes <-
  name_code_match |>
  mutate(name_join = clean_text(name)) |>
  filter(!is.na(name_join), name_join != "") |>
  filter(!detention_facility_code %in% do_not_collapse_codes) |>
  distinct(name_join, state, detention_facility_code, .keep_all = TRUE) |>
  filter(n() > 1, .by = c("name_join", "state")) |>
  left_join(last_detentions_date_per_code, by = "detention_facility_code") |>
  arrange(
    state,
    name_join,
    desc(last_detentions_date),
    desc(date_facility_code)
  ) |>
  mutate(ID = factor(str_c(name_join, state)) |> as.numeric()) |>
  mutate(n = row_number(), .by = "ID") |>
  pivot_wider(
    id_cols = c(name_join, state),
    names_from = n,
    values_from = detention_facility_code,
    names_glue = "detention_facility_code_{.name}"
  )

facility_attributes_nocodes <-
  facility_attributes |>
  filter(
    is.na(detention_facility_code)
  ) |>
  select(-detention_facility_code) |>
  mutate(
    name_join = clean_text(name)
  ) |>
  left_join(
    name_code_match |>
      mutate(name_join = clean_text(name)) |>
      group_by(state, name_join) |>
      slice_max(date_facility_code, n = 1, with_ties = FALSE) |>
      ungroup() |>
      select(-name) |>
      rename(detention_facility_code_nc = detention_facility_code),
    by = c("state", "name_join")
  ) |>
  left_join(
    hospitals_name_match |>
      mutate(name_join = clean_text(name)) |>
      distinct(state, name_join, detention_facility_code) |>
      rename(detention_facility_code_hm = detention_facility_code),
    by = c("state", "name_join")
  ) |>
  mutate(
    detention_facility_code = coalesce(
      detention_facility_code_nc,
      detention_facility_code_hm
    ),
    .keep = "unused"
  ) |>
  select(-name_join) |>
  distinct() # check this

# Auto-matched (name, state) -> code from code/0-match-website-new-facilities.R.
# This file is regenerated daily by the scrape workflow. The hand-curated
# tribble below wins ties on (name, state).
website_matches <-
  arrow::read_parquet("data/facilities-website-matches.parquet") |>
  filter(!is.na(detention_facility_code)) |>
  distinct(name, state, detention_facility_code)

facility_attributes_unmatched_manual <-
  tribble(
    ~name                                                                       , ~state        , ~detention_facility_code ,
    "JUVENILE FACILITY"                                                         , "IL"          , ""                       ,
    "GUAYNABO ADC (SAN JUAN)"                                                   , "PR"          , "BOPGUA"                 ,
    "CCA CHER-TAZ DET.CTR."                                                     , "AZ"          , ""                       ,
    "AIRPORT DDP"                                                               , "PR"          , ""                       ,
    "U.S IMMIGRATION"                                                           , "MI"          , ""                       ,
    "JOHNSON COUNTY DETENTION CENTER"                                           , "NC"          , ""                       ,
    "CENTE"                                                                     , "WA"          , ""                       ,
    "MARSHFIELD E. CENTER"                                                      , "TX"          , ""                       ,
    "Broome County Correctional Facility"                                       , "NY"          , "BROMMNY"                ,
    "Burleigh County Detention Center"                                          , "ND"          , "BURLEND"                ,
    "DOW Detention Facility at Fort Bliss"                                      , "TX"          , "EROFCB"                 ,
    "Diamondback Correctional Facility"                                         , "OK"          , "OKDBACK"                ,
    "FCI Lewisburg"                                                             , "PA"          , "BOPLEW"                 ,
    "Lincoln County Detention Center"                                           , "NE"          , "LINCONE"                ,
    "McCook Detention Center"                                                   , "NE"          , "NEMCCOI"                ,
    "Naval Station Guantanamo Bay (JTF Camp Six and Migrant Ops Center Main A)" , NA_character_ , "GTMODCU"                ,
    "Sarpy County Department of Corrections"                                    , "NE"          , "SARPYNE"                ,
    "Uinta County Detention Center"                                             , "WY"          , "UINTAWY"                ,
    "CBP SAN YSIDRO POE"                                                        , "CA"          , "XXSANYD"                ,
    "CTR FAM SVS JUNTOS PRF"                                                    , "NJ"          , "XXSVSJU"                ,
    "BEST WESTERN PLUS EL PASO AIRPORT HOTEL & CONFEREN"                        , "TX"          , "XXBESTW"                ,
    "SUPER  BY WYNDHAM"                                                         , "TX"          , "XXSUPER"                ,
    "PHARR POLICE DEPT"                                                         , "TX"          , "XXPHARR"                ,
    "OMDC ENV USBP OFO TRNSPT"                                                  , "CA"          , "XXOMDCE"                ,
    "TIMBER RIDGE SCHOOL"                                                       , "VA"          , "XXTIMBR"                ,
    "JTF CAMP SIX"                                                              , "FL"          , "GTMODCU"                ,
    "MIGRANT OPS CENTER MAIN A"                                                 , "FL"          , "GTMODCU"                ,
    "WICHITA COUNTY JAIL"                                                       , "TX"          , "WICHTTX"                ,
    "DOD DETENTION FACILITY AT FORT BLISS"                                      , "TX"          , "EROFCB"                 ,
    "BAKER CORRECTIONAL INSTITUTION"                                            , "FL"          , "FLBAKCI"                ,
    "CALIFORNIA CITY IMMIGRATION PROCESSING CENTER"                             , "CA"          , "CACTYCA"                ,
    "CAMBRIA COUNTY PRISON"                                                     , "PA"          , "CAMBRPA"                ,
    "DAVIESS COUNTY DETENTION"                                                  , "KY"          , "DVCSDKY"                ,
    "DILLEY PROCESSING SINGLE ADULT FEMALE"                                     , "TX"          , "DILLSAF"                ,
    "FLORIDA SOFT-SIDED FACILITY"                                               , "FL"          , "FLDSSFS"                ,
    "SOUTHERN REGIONAL"                                                         , "WV"          , "WVSOUTH"                ,
    "WASHINGTON COUNTY JAIL (PURGATORY CORRECTIONAL FACILITY)"                  , "UT"          , "WASHCUT"                ,
    "WESTERN REGIONAL JAIL AND CORRECTIONAL FACILITY"                           , "WV"          , "WVWESTR"
  )

facility_attributes_unmatched_manual <-
  bind_rows(facility_attributes_unmatched_manual, website_matches) |>
  distinct(name, state, .keep_all = TRUE)

facility_attributes_unmatched <-
  facility_attributes_nocodes |>
  filter(is.na(detention_facility_code)) |>
  anti_join(
    name_code_match,
    by = c("name", "state")
  ) |>
  # keep only ICE sources (NOTE: I selected the ICE ones based on currently the only ones that match)
  filter(
    source %in% c("51185", "detention_management", "website"),
    date >= as.Date("2025-01-01")
  ) |>
  select(-detention_facility_code) |>
  left_join(
    facility_attributes_unmatched_manual |>
      filter(!is.na(state)),
    by = c("name", "state")
  ) |>
  left_join(
    facility_attributes_unmatched_manual |>
      filter(is.na(state)) |>
      select(-state),
    by = "name"
  ) |>
  mutate(
    detention_facility_code = coalesce(
      detention_facility_code.x,
      detention_facility_code.y
    ),
    .keep = "unused"
  )

facility_attributes <-
  bind_rows(
    facility_attributes,
    facility_attributes_nocodes,
    facility_attributes_unmatched
  ) |>
  filter(!is.na(detention_facility_code)) |>
  left_join(
    facilities_with_multiple_codes |> select(-state),
    by = c("detention_facility_code" = "detention_facility_code_2")
  ) |>
  mutate(
    # detention_facility_code_orig = detention_facility_code,
    detention_facility_code = case_when(
      !is.na(detention_facility_code_1) ~ detention_facility_code_1,
      TRUE ~ detention_facility_code
    )
  ) |>
  select(-detention_facility_code_1)

# same site, ICE books under active_code for all stints after jan 1 2025
superseded_codes <- tribble(
  ~detention_facility_code , ~active_code ,
  "TASTDTX"                , "STFRCTX"    ,
  "BOPNEO"                 , "CCANOOH"    ,
  "NWSCFVT"                , "VTSTALB"    ,
  "XXNORTH"                , "NWRCCMN"    ,
)

facility_attributes <-
  facility_attributes |>
  left_join(superseded_codes, by = "detention_facility_code") |>
  mutate(
    detention_facility_code = if_else(
      !is.na(active_code) &
        source %in% c("detention_management", "website") &
        date >= as.Date("2025-01-01"),
      active_code,
      detention_facility_code
    )
  ) |>
  select(-active_code) |>
  # ICE's website calls the Monroe, MI dorm at 7000 E Dunbar (MONROMI) "Monroe
  # County Jail", which name-matches to the main jail at 100 E 2nd St (MNROEMI)
  mutate(
    detention_facility_code = if_else(
      detention_facility_code %in% "MNROEMI" &
        source %in% "website" &
        str_detect(coalesce(address, ""), regex("dunbar", ignore_case = TRUE)),
      "MONROMI",
      detention_facility_code
    )
  )

arrow::write_parquet(
  facility_attributes,
  "data/facilities-attributes-cleaned-with-codes.parquet"
)

is_likely_street_address <- function(values) {
  precomma <- stringr::str_split_i(values, ",", 1)
  !(str_detect(str_to_upper(values), "\\bP\\s*\\.?\\s*O\\s*\\.?\\s*BOX\\b") |
    !str_detect(precomma, "\\d"))
}

facility_pivot <-
  facility_attributes |>
  mutate(
    address_full = case_when(
      !is.na(address) ~ glue::glue(
        "{address}, {city}, {state}{if_else(!is.na(zip), str_c(' ', zip), '')}"
      ),
      TRUE ~ NA_character_
    )
  ) |>
  select(
    detention_facility_code,
    date,
    source,
    all_of(all_fields),
    address_full
  ) |>
  relocate(address_full, .after = name) |>
  pivot_longer(
    cols = all_of(c(all_fields, "address_full")),
    names_to = "variable",
    values_to = "value"
  ) |>
  filter(!is.na(value) & value != "")

arrow::write_parquet(
  facility_pivot,
  "data/facilities-values-long.parquet"
)

cells_with_errors <-
  tribble(
    ~detention_facility_code , ~source   , ~date                 , ~variable      , ~notes                                                                                     ,
    "CBENDTX"                , "website" , as.Date("2026-02-21") , "address_full" , "address is wrong; should be 4909 FM (Farm to Market) 2826, Robstown, TX 78380"            ,
    "WALWOWI"                , "eoir"    , as.Date("2025-12-01") , "address"      , "WEST 4054 HIGHWAY NN is wrong; 2017/41855/vera/marshall agree on 1770 County Road NN"     ,
    "WALWOWI"                , "eoir"    , as.Date("2025-12-01") , "address_full" , "built from the bad eoir address above"                                                    ,
    "WALWOWI"                , "eoir"    , as.Date("2025-12-01") , "zip"          , "malformed zip 531210000; should be 53121"                                                 ,
    "WASHCID"                , "eoir"    , as.Date("2025-12-01") , "address"      , "placeholder 1111111111111111; HIFLD/ICPSR agree on 262 East Court Street"                 ,
    "WASHCID"                , "eoir"    , as.Date("2025-12-01") , "address_full" , "built from the placeholder eoir address above"                                            ,
    "WASHCID"                , "eoir"    , as.Date("2025-12-01") , "zip"          , "malformed zip 836720000; should be 83672"                                                 ,
    "ANDERSC"                , "eoir"    , as.Date("2025-12-01") , "address"      , "1009 COUNTY HOME RD. is the old road name; now 1009 David Lee Coffee Place (HIFLD/ICPSR)" ,
    "ANDERSC"                , "eoir"    , as.Date("2025-12-01") , "address_full" , "built from the outdated eoir address above"                                               ,
    "ANDERSC"                , "eoir"    , as.Date("2025-12-01") , "zip"          , "malformed zip 296250000; should be 29625"                                                 ,
    "BERGENJ"                , "eoir"    , as.Date("2025-12-01") , "address_full" , "built from the malformed eoir zip below"                                                  ,
    "BERGENJ"                , "eoir"    , as.Date("2025-12-01") , "zip"          , "malformed zip 076010000; should be 07601 (05655/41855/HIFLD agree)"
  )

facility_latest_values <-
  facility_pivot |>
  anti_join(
    cells_with_errors,
    by = c("detention_facility_code", "date", "source", "variable")
  ) |>
  # ICE's website titles the dorm "Monroe County Jail", which reads as the main
  # jail (MNROEMI); not in cells_with_errors because website dates change
  filter(
    !(detention_facility_code == "MONROMI" &
      source == "website" &
      variable == "name" &
      str_to_lower(value) == "monroe county jail")
  ) |>
  mutate(
    source_hierarchy = case_when(
      # EOIR is not an ICE source, but its addresses are current, so it ranks
      # with them
      source %in% c(ice_sources, "eoir") ~ 1,
      source %in% c("manual", "noccc_hold_rooms") ~ 2,
      TRUE ~ 0
    )
  ) |>
  filter(
    variable == "address_full" |
      !source %in% c("vera", "marshall", 'noccc_hold_rooms')
  ) |>
  # facility type is ICE's own designation, so take it only from ICE sources;
  # others (e.g. HIFLD's COUNTY / STATE / FEDERAL) use a different vocabulary
  filter(
    !variable %in% c("type", "type_detailed") | source %in% ice_sources
  ) |>
  arrange(
    detention_facility_code,
    variable,
    (variable %in%
      c("address", "address_full") &
      is_likely_street_address(value)) |
      source == "manual",
    # hold rooms: after a manual entry, take the location from the 2022
    # authorized list ahead of every other source. Later ICE lists (22955,
    # 05655, 41855) often repeat an older hold room address, and this keeps
    # address, address_full, city and zip coming from the same source. The
    # list's zips are added in 1-process-authorized-list-2022.R.
    case_when(
      source == "manual" ~ 2,
      str_ends(detention_facility_code, "HOLD") &
        source == "authorized_list_2022" &
        variable %in% c("address", "address_full", "city", "zip") ~
        1,
      TRUE ~ 0
    ),
    source_hierarchy,
    variable == "name" & source == "website",
    date,
    # on a tied date, prefer the detentions data, whose names come with a code
    source == "detentions"
  ) |>
  group_by(detention_facility_code, variable) |>
  summarize(
    value_all = str_c(
      sort(unique(str_squish(value[
        !is.na(value) & value != "" & source %in% ice_sources
      ]))),
      collapse = "; "
    ),
    value = last(value[!is.na(value)]),
    source = last(source[!is.na(value)]),
    date = last(date[!is.na(value)]),
    .groups = "drop"
  ) |>
  left_join(
    facilities_with_multiple_codes |>
      select(detention_facility_code_1, detention_facility_code_2),
    by = c("detention_facility_code" = "detention_facility_code_1")
  ) |>
  rename(detention_facility_code_alt = detention_facility_code_2) |>
  relocate(detention_facility_code_alt, .after = detention_facility_code) |>
  mutate(value = str_squish(value))

arrow::write_parquet(
  facility_latest_values,
  "data/facilities-latest-values-long.parquet"
)
