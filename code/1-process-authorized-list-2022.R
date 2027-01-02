library(tidyverse)
library(readxl)

# "Attachment B - Authorized List of Facilities": facilities covered by
# ICE's Detainee Telephone Service. See inputs/ice-authorized-facilities-2022/manifest.csv
f <- "inputs/ice-authorized-facilities-2022/Attachment_B_-_Authorized_List_of_Facilities_raw.xlsx"

# one sheet per facility type (PRIMARY, IGSA, TERTIARY), same columns in each
facilities_authorized_2022 <-
  excel_sheets(f) |>
  set_names() |>
  map(\(sheet) read_excel(f, sheet = sheet, col_types = "text")) |>
  list_rbind(names_to = "sheet") |>
  janitor::clean_names() |>
  mutate(row_original = row_number(), .by = sheet, .before = 0) |>
  mutate(across(where(is.character), str_squish))

facilities_authorized_2022 <-
  facilities_authorized_2022 |>
  rename(
    detention_facility_code = detloc,
    aor = field_office,
    # Primary / IGSA / Tertiary is this list's own grouping, not ICE's facility
    # type (IGSA, SPC, CDF, ...), so it is kept out of `type`
    authorized_list_category = facility_type
  ) |>
  mutate(
    # wrong code names
    code_name_conflict = detention_facility_code %in%
      c("KARNETX", "KCCDCTX", "BROOKTX", "SAJHOLD", "BOPMVC", "CCANOOH"),
    name_original = name,
    # hold rooms are listed as "HOLDING - Charlotte Hold Room"
    name = str_remove(name, "^HOLDING\\s*-\\s*"),
    # data entry errors in the file
    address = case_when(
      # stray word: "Save 7340 Hwy 26 West"
      detention_facility_code == "APPSCLA" ~ str_remove(address, "^Save\\s+"),
      TRUE ~ address
    ),
    city = case_when(
      # Yuba County Jail: no address, city reads "Regular SD List"
      detention_facility_code == "YUBAJCA" ~ NA_character_,
      # Hidalgo County Adult Detention Facility: street address repeated as city
      city == address ~ NA_character_,
      TRUE ~ city
    )
  ) |>
  # the workbook's last-modified date
  mutate(date = as.Date("2022-10-24"))

# add zips
hold_room_zips <-
  read_csv(
    "inputs/ice-authorized-facilities-2022/hold-room-zips.csv",
    col_types = cols(.default = col_character())
  ) |>
  select(detention_facility_code, zip)

facilities_authorized_2022 <-
  facilities_authorized_2022 |>
  left_join(
    hold_room_zips,
    by = "detention_facility_code",
    na_matches = "never"
  )

arrow::write_parquet(
  facilities_authorized_2022,
  "data/facilities-authorized-list-2022.parquet"
)
