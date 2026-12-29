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
    source %in%
      c(
        "05655",
        "2015",
        "2017",
        "22955",
        "41855",
        "51185",
        "dedicated",
        "detention_management",
        "detentions",
        # "eoir",
        "hrw",
        "website"
      ),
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
  # Hold rooms whose currently-picked address is not hand-verified. Flag them here; their address
  # and everything placed from it is blanked after the spatial joins below, so
  # that city and county can be kept where they hold for any plausible address.
  # MSF and BIINCCO are flagged too: no ICE source gives their address.
  mutate(
    address_unverified = detention_facility_code %in%
      c("MSF", "BIINCCO") |
      str_ends(detention_facility_code, "HOLD") &
        # don't blank out hand-verified hold facilities
        !detention_facility_code %in%
          c(
            "SNDHOLD",
            "VENHOLD",
            "ALMHOLD",
            "DENHOLD",
            "DURHOLD",
            "GSCHOLD",
            "ORLHOLD",
            "ATLHOLD",
            "BOSHOLD",
            "BALHOLD",
            "SPMHOLD",
            "EUGHOLD",
            "POOHOLD",
            "YRKHOLD",
            "PROHOLD",
            "OGUHOLD",
            "STAHOLD",
            "OKCHOLD",
            "LOSHOLD",
            "BSAHOLD",
            "RMKHOLD",
            "PRLHOLD",
            "SEAHOLD",
            "HOUHOLD",
            "JAXHOLD",
            "WASHOLD",
            "OMAHOLD",
            "NORHOLD",
            "IMPHOLD",
            "NYCHOLD",
            "YAKHOLD",
            "MEDHOLD",
            "HHWHOLD",
            "ANCHOLD",
            "IWAHOLD",
            "SAJHOLD",
            "RCMHOLD",
            "CBPHOLD",
            "FSAHOLD",
            "LRAHOLD",
            "PHOHOLD",
            "FREHOLD",
            "REDHOLD",
            "SAAHOLD",
            "SACHOLD",
            "SFRHOLD",
            "SMAHOLD",
            "KROHOLD",
            "CRIHOLD",
            "WICHOLD",
            "NOLHOLD",
            "SALHOLD",
            "POMHOLD",
            "STLHOLD",
            "HELHOLD",
            "ALBHOLD",
            "CIPHOLD",
            "PITHOLD",
            "WPOHOLD",
            "COAHOLD",
            "MEMHOLD",
            "NSVHOLD",
            "DALHOLD",
            "SNAHOLD",
            "YUMHOLD",
            "SBDHOLD",
            "PUEHOLD",
            "DVDHOLD",
            "FMYHOLD",
            "MIAHOLD",
            "TAMHOLD",
            "AGAHOLD",
            "BOIHOLD",
            "CHIHOLD",
            "OAKHOLD",
            "BILHOLD",
            "CLTHOLD",
            "RDUHOLD",
            "GRIHOLD",
            "MLJHOLD",
            "LASHOLD",
            "BUFHOLD",
            "CHMHOLD",
            "CMDHOLD",
            "KNXHOLD",
            "MCAHOLD",
            "MTGHOLD",
            "STDHOLD",
            "SLCHOLD",
            "FDLHOLD",
            "RICHOLD",
            "SPOHOLD",
            "WNTHOLD",
            "MILHOLD",

            # dec 2026 verification based on single document tying address to detentions
            "HARHOLD", # 450 Main Street, Hartford, CT 06103 - ICE kiosk list; https://storage.courtlistener.com/recap/gov.uscourts.ctd.170101/gov.uscourts.ctd.170101.30.0.pdf
            "TUCHOLD", # 6431 South Country Club Road, Tucson, AZ 85706 - ICE field office list; https://tucson.com/news/local/border/article_d5339053-fab9-4c10-b2cd-6a8e485477ff.html
            "BKLHOLD", # 800 Truxtun Avenue, Bakersfield, CA 93301 - ICE field office list; https://www.ice.gov/doclib/foia/prea_audit/bakersfieldHoldRoom_Feb7-8_2023.pdf;  no other ICE offices in city
            "CINHOLD", # 9875 Redhill Drive, Blue Ash, OH 45242 - ICE kiosk list; https://habeasdockets.org/dockets/docket/5200/document/50948/; https://habeasdockets.org/dockets/docket/3314/document/33399/; https://www.patreon.com/elisehendrick/posts/who-profits-1-la-28157579
            "CNGHOLD", # 2150 Stein Drive, Chattanooga, TN 37421 - ICE kiosk list; https://habeasdockets.org/dockets/docket/46770/document/406367/; https://habeasdockets.org/media/documents/74956190/001_16706688437-0555689b2202.pdf
            "DSMHOLD", # 210 walnut st, des moines, ia - ICE kiosk list; https://www.iowapublicradio.org/political-news/2025-12-05/ice-detention-of-afghan-man-heightens-fears-in-iowas-immigrant-community
            "HLGHOLD", # 1717 Zoy Street, Harlingen, TX 78552 - https://www.ice.gov/doclib/foia/prea_audit/harlingenResOfficeHoldRoom_May24-25_2022.pdf
            "IEPHOLD", # 11541 Montana Avenue, El Paso, Texas 79936 - https://www.ice.gov/doclib/foia/prea_audit/iceElPasoHold%20Room_Apr11-12_2023.pdf
            "IFIHOLD", # 2075 North Boulevard, Idaho Falls, ID 83402 - Lease notice 3ID0134, award LID07467 and LID00436; https://storage.courtlistener.com/recap/gov.uscourts.wawd.369616/gov.uscourts.wawd.369616.12.0.pdf
            "JAKHOLD", # 202 Metroplex Boulevard, Pearl, MS 39208 - ICE kiosk list; https://mississippitoday.org/2025/09/15/immigrant-detained-despite-work-permit-no-criminal-history/;
            "LOUHOLD", # 654 South 7th Street, Louisville, KY 40203 - https://storage.courtlistener.com/recap/gov.uscourts.kywd.140755/gov.uscourts.kywd.140755.23.9.pdf
            "LVGHOLD", # 501 S. Las Vegas Blvd, Las Vegas, NV 89101 - https://habeasdockets.org/dockets/docket/25256/document/212798/; https://habeasdockets.org/dockets/docket/3027/document/52268/
            "BHMHOLD", # 107 Frankfurt Circle, Birmingham, AL 35211 - https://habeasdockets.org/media/documents/73381547/001_01907228718-42dd53fafde2.pdf
            "PHIHOLD", # 114 North 8th Street, Philadelphia, PA 19107 - https://habeasdockets.org/dockets/docket/5788/document/54151/ and atty communication
            "ABQHOLD", # 5441 Watson Drive SE, Albuquerque, NM 87106 - lease LNM16726 (notice 8NM2119 names ICE, requires sallyport); https://www.ice.gov/doclib/foia/prea_audit/2021-AlbuquerqueHoldRoom-Nov.pdf
            "CLMHOLD", # 675 Brooksedge Blvd, Westerville, OH 43081 - lease LOH19330 (same number as notice, requires bus sally port); https://habeasdockets.org/dockets/docket/7239/document/78422/; https://habeasdockets.org/dockets/docket/38203/document/328874/
            "CSDHOLD", # 415 E. Pikes Peak Ave., Colorado Springs - https://gazette.com/2026/07/09/shackled-ice-detainees-seen-escorted-from-downtown-colorado-springs-bank-building/
            "DETHOLD", # 985 Michigan Ave, Detroit, Michigan - ERO office - https://www.ice.gov/contact/field-offices?state=All&office=All&keyword=detroit; https://habeasdockets.org/media/documents/71602924/001_097014508961-4c02e0b36195.pdf
            "KANHOLD", # 11125 North Ambassador Drive, Kansas City, MO - ICE kiosk list; https://www.courtlistener.com/docket/73422523/1/uddin-v-puter/; https://habeasdockets.org/media/documents/69938399/017_07907160039-190f50d54ac8.pdf
            "NEWHOLD", # 970 Broad St, 11th floor, Newark NJ - ICE kiosk list; https://habeasdockets.org/dockets/docket/3233/document/32857/
            "PCSHOLD", # 260 E Palmer St, Pecos, TX - https://www.ice.gov/doclib/foia/prea_audit/pecosHoldRoom_Jul26-27_2022.pdf
            "INPHOLD", # 7355 Woodland Dr., Indianapolis, IN - ICE kiosk list; https://habeasdockets.org/media/documents/71988188/013_08305826953-12d0fca4b012.pdf
            "LSFHOLD", # 27991 Buena Vista Blvd, Los Fresnos, TX - https://www.ice.gov/doclib/foia/dfra-ero/2011PortIsabelServiceProcessingCenterG324A.pdf; https://www.ice.gov/doclib/foia/prea_audit/portIsabel_SPC_Jun11-13_2024.pdf; https://assets.aclu.org/live/uploads/2024/09/2024-8-9-ICE-detention-expansion-FOIA-FILED47.pdf
            "SFDHOLD", # 2708 N. 1st Ave., Sioux Falls, SD - GSA notice 7SD2005; Declaration D. Minn 26-cv-01393 #12 pg. 3; lease LSD14570 (notice 7SD2005 names ICE, requires sally port); govt filing, taken to ICE office in Sioux Falls for processing: https://habeasdockets.org/dockets/docket/21093/document/196599/
            "SJUHOLD", # Luis Muñoz Marín International Airport, international arrivals terminal area, Carolina, PR 00979 (manual entry in inputs/addresses_manual2.csv; ICE sources say San Juan, the airport is in Carolina) - ICE facility list (FOIA 22955); https://www.cbp.gov/newsroom/local-media-release/cbp-announces-renovations-sju-federal-inspection-station
            "SAIHOLD", # Joeten Gualo Rai Center, Unit 2, Chalan Pale Arnold & Europa Pl, Gualo Rai, Saipan, MP 96950 (ICE office in Saipan) - address: https://www.ice.gov/contact/check-in?page=4; https://sam.gov/workspace/contract/opp/6c67d511c7b939b47916363e040507bf/view; https://sam.gov/workspace/contract/opp/fada1fcc97ae4e20b48ce1fcbeb89d16/view; https://www.doi.gov/sites/default/files/uploads/CNMI_Immigration_Dec_2012_Presidential_Report_FINAL.pdf; https://www.mvariety.com/news/local/ice-custody-continues-for-israeli-national-updated/article_cc9e024d-a425-59fb-8fb9-246237bc0152.html
            "CHSHOLD", # 36 Jacobson Drive, Unit 4, Poca, WV 25159 - https://www.wvgazettemail.com/news/legal_affairs/west-virginias-ice-processing-center-moves-from-charleston-to-poca-heres-why/article_ab76e896-5a31-5495-bb07-14e3c7f4d424.html; https://www.courtlistener.com/docket/75311578/29/dominguez-dominguez-v-venturella/

            # based on ICE connection and sallyport and no direct tie to detention
            "FRDHOLD", # 3770 Puritan Way, Unit J, Frederick, CO 80516 - ICE check-in list; Lease notice 3CO0621-A, award LCO14840; https://fbo.gov.surf/FBO/Solicitation/3CO0621-A; https://www.ice.gov/node/62138
            "RENHOLD", # 6999 Sierra Center Parkway, Reno, NV 89511 - Lease notice 4NV0102, award GS-09B-02417 and LNV03490; https://fbo.gov.surf/FBO/Solicitation/4NV0102; https://fbo.gov.surf/FBO/Solicitation/4NV0102C
            "STUHOLD" # 3500 SE Commerce Avenue, Stuart, FL 34997 - Lease notice 20-REG04_8FL2543, award LFL01337; https://www.courtlistener.com/docket/74777814/10/destin-v-elliston/; https://sam.gov/workspace/contract/opp/b0a7de81acde4fe3865ed74c13fc97d1/view
          )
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
    # means inside the city limits, not just the mailing address
    city = if_else(
      detention_facility_code %in%
        c(
          "MSF",
          "BIINCCO",
          "ATTHOLD", # GSA sought replacement space well beyond Athens in 2022
          "AUSHOLD", # Austin or Pflugerville
          "CLEHOLD", # Cleveland or Brooklyn Heights
          "PDNHOLD", # El Paso or Del Rio
          "PRUHOLD", # Orem or Spanish Fork
          "SNJHOLD", # San Jose, Morgan Hill or Stockton
          "SPGHOLD", # Springfield or Strafford
          "SYRHOLD", # office is now in Mattydale, outside Syracuse
          "VVSHOLD", # Shreveport or Bossier City
          # mailing city only: site is, or may be, outside the city limits
          "AMTHOLD", # one possible site is outside Amarillo
          "CRPHOLD", # on the Corpus Christi city line
          "GRRHOLD", # outside Greer
          "NBGHOLD", # Town of Newburgh, not the City
          "PKEHOLD", # Blooming Grove Township, not Hawley
          "SAGHOLD", # one possible site is outside San Angelo
          "CHAHOLD" # St. Thomas is an island, not a city
        ),
      NA,
      city
    ),
    across(
      c(county, county_fips_code, state_fips_code),
      ~ if_else(
        detention_facility_code %in%
          c(
            "MSF",
            "BIINCCO",
            "AMTHOLD", # Potter or Randall County
            "ATTHOLD", # GSA search area covered several counties
            "PDNHOLD", # El Paso or Val Verde County
            "SNJHOLD", # Santa Clara or San Joaquin County
            "VVSHOLD" # Caddo or Bossier Parish
          ),
        NA,
        .x
      )
    ),
    across(
      starts_with("core_based_statistical_area"),
      ~ if_else(
        detention_facility_code %in%
          c(
            "MSF",
            "BIINCCO",
            "ATTHOLD", # Athens, Tyler, Palestine or none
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
        detention_facility_code %in%
          c(
            "MSF",
            "BIINCCO",
            "ATTHOLD", # Dallas-Fort Worth, Tyler or none
            "PDNHOLD" # El Paso or none
          ),
        NA,
        .x
      )
    ),
    field_office = if_else(
      detention_facility_code %in%
        c("MSF", "BIINCCO", "PDNHOLD"), # PDNHOLD: El Paso or San Antonio
      NA,
      field_office
    ),
    federal_court_district_of_confinement = if_else(
      detention_facility_code %in%
        c("MSF", "BIINCCO", "SNJHOLD"), # SNJHOLD: Northern or Eastern California
      NA,
      federal_court_district_of_confinement
    ),
    # the circuit is the same for every plausible hold room location
    federal_court_circuit_of_confinement = if_else(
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
