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

# Hold rooms whose address has been verified by hand. Every other hold room's
# address is blanked in facility_final below. Each entry needs an address and
# coordinates, usually from inputs/addresses_manual2.csv; this is checked after
# facility_final is built.
hold_rooms_verified <- c(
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
  # "FSAHOLD",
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
  # "OAKHOLD",
  "BILHOLD",
  "CLTHOLD", # 6130 Tyvola Centre Drive, Charlotte, NC 28217 - ICE list; https://habeasdockets.org/dockets/docket/5577/document/58665/; https://www.govinfo.gov/content/pkg/USCOURTS-ncwd-3_25-cv-00876/pdf/USCOURTS-ncwd-3_25-cv-00876-0.pdf
  "RDUHOLD", # 140 Centrewest Court, Cary, NC 27513 - ICE list; https://ncnewsline.com/2026/06/15/qa-what-deborah-ross-saw-inside-the-ice-processing-facility-in-cary/; https://ncnewsline.com/2026/02/24/reports-of-ice-expansion-in-cary-spark-outcry/; https://habeasdockets.org/dockets/docket/1167/document/12550/; https://stateswithoutnations.blogspot.com/2009/11/clandestine-ice-subfield-offices.html
  "GRIHOLD",
  "MLJHOLD",
  "LASHOLD",
  "BUFHOLD",
  "CHMHOLD",
  # "CMDHOLD", # question is whether it's near the cbp place or near batavia, currently placing at batavia
  "KNXHOLD",
  "MCAHOLD",
  "MTGHOLD",
  "STDHOLD",
  "SLCHOLD",
  "FDLHOLD",
  "RICHOLD",
  "SPOHOLD",
  "WNTHOLD",
  "MILHOLD", # may have moved after april 1 2026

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
  "KANHOLD", # 11125 North Ambassador Drive, Suite 100, Kansas City, MO 64153 - atty communication; ICE check-in list; Lease notice 3MO0362, award LMO11099; https://sam.gov/workspace/contract/opp/f42951ca9d131ff5b87bd782b3aff8fb/view; https://sam.gov/workspace/contract/opp/b6524371a37fc34c97bc80ddc3684a9b/view; https://www.courtlistener.com/docket/69361386/1/1/united-states-v-in-the-matter-of-the-search-of-a-samsung-s23-galaxy/; https://www.courtlistener.com/docket/73422523/1/uddin-v-puter/; https://www.ice.gov/contact/check-in?state=MO&office=&keyword=
  "NEWHOLD", # 970 Broad St, 11th floor, Newark NJ - ICE kiosk list; https://habeasdockets.org/dockets/docket/3233/document/32857/
  "PCSHOLD", # 250 E Palmer St, Pecos, TX - https://www.ice.gov/doclib/foia/prea_audit/pecosHoldRoom_Jul26-27_2022.pdf
  "INPHOLD", # 7355 Woodland Dr., Indianapolis, IN - ICE kiosk list; https://habeasdockets.org/media/documents/71988188/013_08305826953-12d0fca4b012.pdf
  "LSFHOLD", # 27991 Buena Vista Blvd, Los Fresnos, TX - https://www.ice.gov/doclib/foia/dfra-ero/2011PortIsabelServiceProcessingCenterG324A.pdf; https://www.ice.gov/doclib/foia/prea_audit/portIsabel_SPC_Jun11-13_2024.pdf; https://assets.aclu.org/live/uploads/2024/09/2024-8-9-ICE-detention-expansion-FOIA-FILED47.pdf
  "SFDHOLD", # 2708 N. 1st Ave., Sioux Falls, SD - GSA notice 7SD2005; Declaration D. Minn 26-cv-01393 #12 pg. 3; lease LSD14570 (notice 7SD2005 names ICE, requires sally port); govt filing, taken to ICE office in Sioux Falls for processing: https://habeasdockets.org/dockets/docket/21093/document/196599/
  "SJUHOLD", # Luis Muñoz Marín International Airport, international arrivals terminal area, Carolina, PR 00979 (manual entry in inputs/addresses_manual2.csv; ICE sources say San Juan, the airport is in Carolina) - ICE facility list (FOIA 22955); https://www.cbp.gov/newsroom/local-media-release/cbp-announces-renovations-sju-federal-inspection-station
  "SAIHOLD", # Joeten Gualo Rai Center, Unit 2, Chalan Pale Arnold & Europa Pl, Gualo Rai, Saipan, MP 96950 (ICE office in Saipan) - address: https://www.ice.gov/contact/check-in?page=4; https://sam.gov/workspace/contract/opp/6c67d511c7b939b47916363e040507bf/view; https://sam.gov/workspace/contract/opp/fada1fcc97ae4e20b48ce1fcbeb89d16/view; https://www.doi.gov/sites/default/files/uploads/CNMI_Immigration_Dec_2012_Presidential_Report_FINAL.pdf; https://www.mvariety.com/news/local/ice-custody-continues-for-israeli-national-updated/article_cc9e024d-a425-59fb-8fb9-246237bc0152.html
  "CHSHOLD", # 36 Jacobson Drive, Unit 4, Poca, WV 25159 - https://www.wvgazettemail.com/news/legal_affairs/west-virginias-ice-processing-center-moves-from-charleston-to-poca-heres-why/article_ab76e896-5a31-5495-bb07-14e3c7f4d424.html; https://www.courtlistener.com/docket/75311578/29/dominguez-dominguez-v-venturella/

  # based on ICE connection and sallyport and no direct tie to detention
  "FRDHOLD", # 3770 Puritan Way, Unit J, Frederick, CO 80516 - ICE check-in list; Lease notice 3CO0621-A, award LCO14840; https://fbo.gov.surf/FBO/Solicitation/3CO0621-A; https://www.ice.gov/node/62138
  "RENHOLD", # 6999 Sierra Center Parkway, Reno, NV 89511 - Lease notice 4NV0102, award GS-09B-02417 and LNV03490; https://fbo.gov.surf/FBO/Solicitation/4NV0102; https://fbo.gov.surf/FBO/Solicitation/4NV0102C
  "STUHOLD", # 3500 SE Commerce Avenue, Stuart, FL 34997 - Lease notice 20-REG04_8FL2543, award LFL01337; https://www.courtlistener.com/docket/74777814/10/destin-v-elliston/; https://sam.gov/workspace/contract/opp/b0a7de81acde4fe3865ed74c13fc97d1/view
  "CLEHOLD", # 925 Keynote Circle, Brooklyn Heights, OH 44131 - ICE check-in list; Lease notice GS-05B-18735, lease LOH18735; https://www.ice.gov/contact/check-in?state=OH&office=&keyword=; https://fbo.gov.surf/FBO/Solicitation/GS-05B-18735; https://www.businesswire.com/news/home/20210726005184/en/Easterly-Government-Properties-Acquires-61384-SF-Multi-Tenanted-Facility-in-Cleveland-OH
  "MLDHOLD", # 1515 Idlewilde Drive, Midland, TX 79703 - ICE check-in list; Lease notices 3TX1083B, 3TX1083 and 1TX2726, lease LTX17351; Texas filing TABS2019001138; https://www.ice.gov/contact/check-in?state=TX&office=&keyword=Midland; https://sam.gov/workspace/contract/opp/bd9f683408fa7ab168c6c8e2d9b31a24/view; https://sam.gov/workspace/contract/opp/3fab20aafb7f0393dab9f13747d26f8f/view; https://sam.gov/workspace/contract/opp/576aa1cea25041bba28bbda97da8651a/view; https://www.tdlr.texas.gov/TABS/Projects/TABS2019001138
  "HBGHOLD", # 282 Neff Avenue, Harrisonburg, VA 22801 - Lease notice 3VA0456, lease LVA12190; https://fbo.gov.surf/FBO/Solicitation/3VA0456; https://hburgcitizen.com/2019/05/10/in-crossing-the-road-ice-causes-a-stir/
  "BSCHOLD", # 1901 W 16th Street, Big Spring, TX 79720 - ICE staff list; Lease notice 4TX0977, award LTX17478; https://deportationresearchclinic.org/StaffList.pdf; https://sam.gov/opp/176cbbe86adec0798e310bd685aa8c0a/view; https://sam.gov/opp/10669e8b5a870f3297a25120c7ccf63a/view
  "TFIHOLD", # 212 Deere Street, Twin Falls, ID 83301 - ICE check-in list; Lease notice 5ID0118, award LID07446; https://www.ice.gov/contact/check-in?state=ID&office=&keyword=; https://sam.gov/opp/24d7e87b9163d74ed0099637c0875d6c/view; https://sam.gov/opp/31588d40e5a6df29fa25b8d422f1044a/view
  "AMTHOLD", # 8375 E Amarillo Boulevard, Amarillo, TX 79107 - ICE staff list; Lease notice 6TX0579, award LTX00048; https://sam.gov/workspace/contract/opp/b0413e49b63653db18db43403027d0db/view; https://sam.gov/workspace/contract/opp/83a60858b7c31d18eaf8c1cf054f4699/view; https://deportationresearchclinic.org/StaffList.pdf
  "RPCHOLD", # 1516 Fountain Plaza Drive, Rapid City, SD 57702 - ICE check-in list; Lease notices 8SD2034 and 9SD2117, awards LSD14322 and LSD00683; https://sam.gov/workspace/contract/opp/db9863aa52c6f9a734df1be62479a35b/view; https://sam.gov/workspace/contract/opp/4b0f6177cc3e4699838bda01e64ee1e6/view; https://www.ice.gov/contact/check-in?state=SD&office=&keyword=
  "CSPHOLD", # 150 E. B Street, Room 1014, Casper, WY 82601 - ICE check-in list; Contract 47PJ0021F0401; https://www.usaspending.gov/award/CONT_AWD_47PJ0021F0401_4740_47PJ0021D0020_4740; https://www.ice.gov/contact/check-in?state=WY&office=&keyword=
  "SYRHOLD", # 100 Northern Concourse, Salina, NY - Lease notice 6NY0708A, award LNY00775; https://www.courtlistener.com/docket/71464456/1/united-states-v-maldonado-cabrera/; https://sam.gov/opp/c6f0c05af9ba49983d6b7b345c4d0613/view; https://sam.gov/opp/bbe60b6ec60b4b6c816761b3f48bac22/view
  "TULHOLD", # 1603 S 101st East Avenue, Tulsa, OK 74128 - ICE staff list; ICE contract 70CDCR21DIG000001; Lease notice 3OK0143, lease LOK17357; https://www2.tulsacounty.org/media/wxdevbl0/sheriff-us-department-of-homeland-security-us-immigration-and-customs-enforcement-cmf-20202473.pdf; https://images1.showcase.com/d2/tMJD3mf0d6FDT4nAOHfmhnklr8qGQvOpCleTu1ANV7A/document.pdf; https://sam.gov/workspace/contract/opp/a66ad529291dccdebcbc30f3ec40dc23/view; https://deportationresearchclinic.org/StaffList.pdf

  "CRGHOLD", # 466 Tucker Street, Craig, CO 81626 - email from atty; ICE kiosk list; ICE check-in list; Lease notice 8CO2138, lease LCO00776; https://imlive.s3.amazonaws.com/Federal%20Government/ID17321129728093393267698147015658451769/03.05_DFD_RFI_12042018.pdf; https://www.ice.gov/contact/check-in?state=CO&office=&keyword=; https://sam.gov/workspace/contract/opp/b76cded9acd6ba295b1c3e32be2ef9b4/view; https://www.courtlistener.com/docket/16917873/1/united-states-v-hernandez-voliz/

  # dec 29 2026 manual checks - sallyport and/or detention documentation plus address
  "CHLHOLD", # 3950 Faber Place Dr, North Charleston, SC 29405 - ICE detention statistics FY2021 (Jan 7, 2021); ICE solicitation 70CMSD21Q00000044; https://sam.gov/workspace/contract/opp/5d6e7470fd8e4188966dae5ab1ee6303/view
  "CHAHOLD", # Crown Mountain Radar Site Building 2804, Rt. 33, St. Thomas, VI 00802; -64.97280, 18.35717  - ICE solicitations HSCECR-15-Q-00010 and HSCECR-12-Q-00013; ICE notice 70CMSW22I00000003; ICE forecast F2022057515; https://sam.gov/workspace/contract/opp/a89361843a89f067b0fca754a1240a02/view; https://sam.gov/workspace/contract/opp/06c71c23f5bfab8399c0eac2156876c5/view; https://sam.gov/workspace/contract/opp/67ed16fbeb7a4eaaae4ea8fc4fc96d53/view; https://www.highergov.com/contract-forecast/u-s-virgin-islands-hub-st-thomas-ice-facility-1011809/; https://www.vid.uscourts.gov/sites/vid/files/opinions/UnitedStatesvSaintilmond25-cv-35102825.pdf
  "ELPHOLD", # 8915 Montana Ave, El Paso, TX 79925 - DHS PREA audit May 2022; ICE contract 70CDCR19DIG000009; https://www.ice.gov/doclib/foia/prea_audit/2022-ElPasoHoldRoom.pdf; https://www.documentcloud.org/documents/24602008-highlighted-copy-of-0000_-70cdcr19dig000009_mod-log-2/; https://www.courtlistener.com/docket/69573663/15/united-states-v-lopez-cedeno/
  "AUSHOLD", # 20200 Algreg Street, Pflugerville, TX 78660 - Lease notice 9TX3197, lease LTX00794; https://sam.gov/workspace/contract/opp/493e3f79b85a4905813f797a9b4b0896/view; https://sam.gov/workspace/contract/opp/9b80f5fb96364c54ada6171a8989bf8f/view; https://jmadstudio.com/institutional/dhsaustin; https://www.courtlistener.com/docket/74658503/7/diaz-rangel-v-warden/; https://www.courtlistener.com/docket/73467772/12/contreras-llanas-v-mullin/
  # old building before ~jan 2025:  "AUSHOLD", # 300 E 8th Street, Austin, TX 78701 - ICE hold room list 2022 (70CDCR22R00000002); ICE meals request HSCECR-15-Q-00017; ICE phone contract HSCEDM-16-C-HS002; https://cbsaustin.com/news/local/federal-building-in-austin-used-as-ice-detainment-center-according-to-mexican-consulate; https://www.kxan.com/investigations/source-downtown-austin-federal-building-used-as-ice-detention-center/; https://sam.gov/workspace/contract/opp/9f23c6ba2abdb3a25f6224629216bfc4/view; https://www.muckrock.com/foi/united-states-of-america-10/talton-ice-detention-contracts-74611/; https://sam.gov/workspace/contract/opp/6ba76a08381644b082be2579787e85cf/view
  "CHYHOLD", # 7052 Commerce Circle, Suite 130, Cheyenne, WY 82007 - ICE check-in list; https://www.wyomingnews.com/news/local_news/ice-facility-relocating-to-east-cheyenne/article_9b0d3aee-b0cf-11e8-b40a-c36e5df37b7f.html; https://www.ice.gov/contact/check-in?state=WY&office=&keyword=
  "NRPHOLD", # 300 E. 3rd Street, Suite 110, North Platte, NE 69101 - ICE hold room list 2022 (70CDCR22R00000002); GSA notice 47PG0723R0040, order 47PD5126F0359; https://sam.gov/workspace/contract/opp/2d7109fcea5e4b0295ada421b38b7d9f/view; https://www.usaspending.gov/award/CONT_AWD_47PD5126F0359_4740_47PG0122A0005_4740; https://sam.gov/workspace/contract/opp/6ba76a08381644b082be2579787e85cf/view
  "GRFHOLD", # 124 N 6th Street, Grand Forks, ND 58203 - ICE detention statistics FY2021 (Jan 7, 2021); GSA notice GS-08-P-17-VJ-C-0001, contracts GS08P09JCC0017 and 47PJ0025P0001; https://sam.gov/workspace/contract/opp/ae6bf952d570c2cfc29ba5646cb45a07/view; https://www.usaspending.gov/award/CONT_AWD_GS08P09JCC0017_4740_-NONE-_-NONE-; https://www.usaspending.gov/award/CONT_AWD_47PJ0025P0001_4740_-NONE-_-NONE-; https://storage.courtlistener.com/recap/gov.uscourts.mnd.237369/gov.uscourts.mnd.237369.10.0.pdf
  "MGAHOLD", # 500 Interstate Park Dr, Suite 529, Montgomery, AL 36109 - ICE office list 2025 (70CDCR25R00000005); https://www.courtlistener.com/docket/75497855/15/martinez-euceda-v-bullock/; https://habeasdockets.org/dockets/docket/47613/document/436235/; https://www.courtlistener.com/docket/74749509/48/cebada-v-cunningham/; https://sam.gov/workspace/contract/opp/eb0fc5c7014d4468a69aecefe6b322f6/view
  "DLRHOLD", # 100 Avenue T (866 Texas Spur 239, Suite 6), Del Rio, TX 78840 - ICE office list 2026 (70CDCR26R00000021); Lease notice 0TX2703, award GS-07B-17249; Texas filing TABS2027002965; https://sam.gov/workspace/contract/opp/3856285ed0b8493a8753cbee1f5cd39e/view; https://sam.gov/workspace/contract/opp/949b35aff52f93b7e049f91a1a49a13e/view; https://www.tdlr.texas.gov/TABS/Projects/TABS2027002965; https://sam.gov/workspace/contract/opp/9dbee0a52f834c80be9403078b8ecf02/view
  "FAYHOLD", # 2887 N Point Circle, Fayetteville, AR 72701 - ICE detention statistics FY2021 (Jan 7, 2021); ICE site list 2018; Lease notices 3AR0195 and 4AR0151; GSA lease inventory June 2020, LAR00070; GSA order 47PH0521F0092; https://sam.gov/workspace/contract/opp/18be32d2543b45bfb7d9bd7086c6d5c3/view; https://sam.gov/workspace/contract/opp/f5812a9b1b39f091ae293e903d66f5df/view; https://www.gsa.gov/system/files/FY20%20Lease%20Inventory.zip; https://imlive.s3.amazonaws.com/Federal%20Government/ID17321129728093393267698147015658451769/03.05_DFD_RFI_12042018.pdf; https://www.usaspending.gov/award/CONT_AWD_47PH0521F0092_4740_GS07F225CA_4732
  "SGUHOLD", # 389 N. Industrial Road, Suite 4, St. George, UT 84770 - ICE office list 2024; ICE site list 2018; ICE request HSCEDM-11-Q-00040; Lease notice 6UT0153; https://www.courtlistener.com/docket/73349165/25/sananes-hernandez-v-leyva/; https://www.courtlistener.com/docket/73385977/15/diaz-flores-v-leyva/; https://www.courtlistener.com/docket/74640764/20/torres-moreno-v-mullin/; https://www.courtlistener.com/docket/69186020/18/1/american-civil-liberties-union-foundation-v-united-states-immigration-and/; https://imlive.s3.amazonaws.com/Federal%20Government/ID17321129728093393267698147015658451769/03.05_DFD_RFI_12042018.pdf; https://sam.gov/workspace/contract/opp/13dc201133ca521f2d4757c7f55a85e4/view; https://www.courtlistener.com/docket/70321620/10/united-states-v-gaines/; https://sam.gov/workspace/contract/opp/bc31560f124743aabe8187c1815cbf88/view
  "SXCHOLD", # 3301 Singing Hills Blvd, Suite B, Sioux City, IA 51106 - Lease notices 5IA0108 and 6IA0095, lease LIA00130; GSA order 47PG0419F0034; https://sam.gov/workspace/contract/opp/47ee5f84a7e7c3a7bf50d686c16c9f95/view; https://sam.gov/workspace/contract/opp/90d0d68ef4d6a272c7d2a8906028ba39/view; https://sam.gov/workspace/contract/opp/34231066ebfb1dd5bcb718566ca07dbc/view; https://www.usaspending.gov/award/CONT_AWD_47PG0419F0034_4740_GS06P17TCA0001_4740
  "VVSHOLD", # 4460 Viking Dr, Bossier City, LA 71111 - ICE staff list; ICE office list 2025 (70CDCR25R00000005); Lease notice 17-REG07_5LA0396R2; GSA order 47PH0520F0099; https://sam.gov/workspace/contract/opp/ca50c2e7e891d9bb97a274c2458386b8/view; https://www.usaspending.gov/award/CONT_AWD_47PH0520F0099_4740_GS33F0055Y_4732; https://deportationresearchclinic.org/StaffList.pdf; https://sam.gov/workspace/contract/opp/eb0fc5c7014d4468a69aecefe6b322f6/view; https://www.indeed.com/viewjob?jk=25016d1dee2b16c9
  "RIIHOLD", # 211 19th Street, Suite M4, Rock Island, IL 61201 - ICE hold room lists 2022 and 2023 (70CDCR22R00000002, 70CDCR23R00000005); ICE phone contracts HSCEDM-09-C-00009 and HSCEDM-16-C-HS002; https://www.muckrock.com/foi/united-states-of-america-10/talton-ice-detention-contracts-74611/; https://sam.gov/workspace/contract/opp/6ba76a08381644b082be2579787e85cf/view; https://sam.gov/workspace/contract/opp/932a86f96d6c484194c2e614a4b376f6/view; https://www.courtlistener.com/docket/16516908/35/1/castillo-v-snyders/ --  move expected late 2026 but not confirmed "RIIHOLD", # 320 18th Street, Rock Island, IL 61201 - Lease notice 8IL2363; GSA order 47PF0025F0753; https://www.usaspending.gov/award/CONT_AWD_47PF0025F0753_4740_47PF0022D0007_4740; https://sam.gov/workspace/contract/opp/f4e5bc60e203bdefa29f5edbb72c313c/view
  "WCTHOLD", # 800 Franklin Avenue, Suite 153, Waco, TX 76701 - ICE facility list Nov 2017; ICE office list 2026 (70CDCR26R00000021); ICE phone contract HSCEDM-09-C-00009; ICE solicitation 70CDCR20R00000005; https://www.muckrock.com/foi/united-states-of-america-10/talton-ice-detention-contracts-74611/; https://sam.gov/workspace/contract/opp/9dbee0a52f834c80be9403078b8ecf02/view; https://sam.gov/workspace/contract/opp/d2382cc030a244ad942ac6b4a7332499/view; https://www.kwbu.org/news/2025-08-06/detention-of-waco-construction-worker-draws-community-pushback-legal-questions
  "LBKHOLD", # 1205 Texas Ave, Lubbock, TX 79401 - ICE office list 2026 (70CDCR26R00000021); ICE requests HSCEDM-10-Q-00004 and HSCEDM-12-R-00006; GSA notice 7PQC-FTW-11-0003; https://sam.gov/workspace/contract/opp/2ec03091d2e60860823983036ce928ec/view; https://sam.gov/workspace/contract/opp/80d09283ff4975d3c60d278cfc9987c1/view; https://sam.gov/workspace/contract/opp/539bf8b85e36e68ce021ee73ac44a573/view; https://sam.gov/workspace/contract/opp/9dbee0a52f834c80be9403078b8ecf02/view -- note we need to not have a suite # for that one check it
  "TALHOLD", # 1530 Commonwealth Business Dr, Tallahassee, FL 32303 - ICE site list 2018; https://www.yahoo.com/news/undocumented-immigrants-tallahassee-area-red-101418873.html; https://buildwithhernandez.com/portfolio/immigrations-customs-and-enforcement-ice/; https://search.leonpa.gov/Property/Details/2120310000040; https://imlive.s3.amazonaws.com/Federal%20Government/ID17321129728093393267698147015658451769/03.05_DFD_RFI_12042018.pdf
  "PRUHOLD", # 1793 W. Business Park Drive, Orem, UT 84058 - ICE list; Lease LUT14479 (GS-08P-14479); GSA contract GS08P16JCC7017; ICE order HSCEMD14F00113; https://storage.courtlistener.com/recap/gov.uscourts.caed.506296/gov.uscourts.caed.506296.9.0.pdf; https://habeasdockets.org/dockets/docket/27477/document/307758/; https://storage.courtlistener.com/recap/gov.uscourts.utd.167225/gov.uscourts.utd.167225.34.0.pdf; https://habeasdockets.org/dockets/docket/16176/document/137336/; https://www.ice.gov/contact/check-in?state=UT&office=&keyword=; https://web.archive.org/web/20241005174750/https://www.gsa.gov/system/files/LUT14479-SLA-01-_Z.pdf; https://www.usaspending.gov/award/CONT_AWD_GS08P16JCC7017_4740_-NONE-_-NONE-; https://www.usaspending.gov/award/CONT_AWD_HSCEMD14F00113_7012_GS03FPM011_4732
  "MANHOLD", # 275 Chestnut Street, Manchester, NH 03101 - ICE notice 70CDCR26R00000018; GSA orders GS01P14NFC0028 and GSP0111BZ5003; https://www.usaspending.gov/award/CONT_AWD_GS01P14NFC0028_4740_-NONE-_-NONE-; https://coastandharbor.com/project/norris-cotton-federal-bldg-manchester-go/; https://www.usaspending.gov/award/CONT_AWD_GSP0111BZ5003_4740_GS01P08BZD0024_4740; https://sam.gov/workspace/contract/opp/7904b2d598574c7ea87c7fa303e169a2/view; https://www.courtlistener.com/docket/63589744/8/5/umejesi-v-fci-berlin-warden/; https://www.courtlistener.com/docket/72147499/1/16/american-civil-liberties-union-foundation-of-new-hampshire-v-us/
  "GRMHOLD", # 517 Ottawa Ave NW, Grand Rapids, MI 49503 - ICE detention statistics FY2021 (Jan 7, 2021); GSA request 47PF0023Q0201; https://thecollegiatelive.com/2026/09/five-protesters-arrested-after-kent-county-indivisible-ice-rally/; https://griid.org/2026/09/20/the-community-will-once-again-present-concrete-evidence-that-the-grpd-is-coordinating-and-collaborating-with-ice-during-the-city-commission-meeting/; https://griid.org/2026/10/01/it-would-appear-that-the-gr-chamber-of-commerce-doesnt-believe-that-the-grpd-is-collaborating-with-ice/; https://www.courtlistener.com/docket/69194217/1/1/united-states-v-reyes-tellez/; https://sam.gov/workspace/contract/opp/d366b08078834c9da5d96a921f5492b5/view
  "GJCHOLD", # 569 S. Commercial Drive, Grand Junction, CO 81505 - The Criterion, "ICE Watch on the look-out", Oct 5, 2026; Lease notice 9CO2488; https://www.courtlistener.com/docket/71592542/13/4/ramirez-ovando-v-noem/; https://www.courtlistener.com/docket/71592542/13/3/ramirez-ovando-v-noem/; https://www.jacquelinestevens.org/ICEvisit123109.pdf; https://sam.gov/workspace/contract/opp/2635d5587539c8991021b2cbc264e640/view
  "SPGHOLD" # 4715 W Junction Street, Springfield, MO 65802 - personal communication with atty; ICE hold room lists 2022 and 2023 (70CDCR22R00000002, 70CDCR23R00000005); ICE office list 2024; Lease LMO00083; GSA order 47PG0820F0024; https://sam.gov/workspace/contract/opp/6ba76a08381644b082be2579787e85cf/view; https://sam.gov/workspace/contract/opp/932a86f96d6c484194c2e614a4b376f6/view; https://www.courtlistener.com/docket/69186020/18/1/american-civil-liberties-union-foundation-v-united-states-immigration-and/; https://www.usaspending.gov/award/CONT_AWD_47PG0820F0024_4740_GS06P17TCA0001_4740; https://www.ice.gov/contact/check-in?state=MO&office=&keyword=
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
      select(detention_facility_code, address, address_full, latitude, longitude),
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
