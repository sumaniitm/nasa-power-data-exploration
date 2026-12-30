# NASA POWER datastore inventory
Generated 2026-12-01 11:11 UTC by scripts/inspect_power.py

## Years under s3://power-datastore/v10/daily/
46 prefixes: 1981 … 2026
All: 1981, 1982, 1983, 1984, 1985, 1986, 1987, 1988, 1989, 1990, 1991, 1992, 1993, 1994, 1995, 1996, 1997, 1998, 1999, 2000, 2001, 2002, 2003, 2004, 2005, 2006, 2007, 2008, 2009, 2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026

## Sources per month (sampled)

### 1981/01: 62 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| merra2 | lst | 31 | 19810101 | 19810131 | 12.0 MB | 372.0 MB |
| merra2 | utc | 31 | 19810101 | 19810131 | 11.9 MB | 370.2 MB |

### 1984/01: 124 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| merra2 | lst | 31 | 19840101 | 19840131 | 12.2 MB | 377.8 MB |
| merra2 | utc | 31 | 19840101 | 19840131 | 12.1 MB | 376.2 MB |
| srb | lst | 31 | 19840101 | 19840131 | 0.7 MB | 23.1 MB |
| srb | utc | 31 | 19840101 | 19840131 | 0.8 MB | 24.7 MB |

### 2000/01: 124 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| merra2 | lst | 31 | 20000101 | 20000131 | 12.1 MB | 376.2 MB |
| merra2 | utc | 31 | 20000101 | 20000131 | 12.1 MB | 374.6 MB |
| srb | lst | 31 | 20000101 | 20000131 | 0.9 MB | 28.9 MB |
| srb | utc | 31 | 20000101 | 20000131 | 0.9 MB | 28.8 MB |

### 2015/01: 124 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| merra2 | lst | 31 | 20150101 | 20150131 | 12.1 MB | 374.4 MB |
| merra2 | utc | 31 | 20150101 | 20150131 | 12.0 MB | 372.7 MB |
| syn1deg | lst | 31 | 20150101 | 20150131 | 2.7 MB | 83.0 MB |
| syn1deg | utc | 31 | 20150101 | 20150131 | 2.6 MB | 82.1 MB |

### 2024/01: 189 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| flashflux | lst | 31 | 20240101 | 20240131 | 0.2 MB | 7.2 MB |
| geosit | lst | 17 | 20240115 | 20240131 | 12.0 MB | 203.2 MB |
| geosit | utc | 17 | 20240115 | 20240131 | 11.9 MB | 202.4 MB |
| merra2 | lst | 31 | 20240101 | 20240131 | 12.1 MB | 373.9 MB |
| merra2 | utc | 31 | 20240101 | 20240131 | 12.0 MB | 372.2 MB |
| syn1deg | lst | 31 | 20240101 | 20240131 | 2.7 MB | 83.1 MB |
| syn1deg | utc | 31 | 20240101 | 20240131 | 2.7 MB | 82.2 MB |

### 2025/01: 216 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| flashflux | lst | 31 | 20250101 | 20250131 | 0.2 MB | 7.0 MB |
| geosit | lst | 31 | 20250101 | 20250131 | 12.0 MB | 371.5 MB |
| geosit | utc | 31 | 20250101 | 20250131 | 11.9 MB | 370.1 MB |
| merra2 | lst | 31 | 20250101 | 20250131 | 12.1 MB | 375.1 MB |
| merra2 | utc | 31 | 20250101 | 20250131 | 12.0 MB | 373.4 MB |
| syn1deg | lst | 31 | 20250101 | 20250131 | 2.7 MB | 83.2 MB |
| syn1deg | utc | 30 | 20250101 | 20250130 | 2.7 MB | 79.5 MB |

### 2026/11: 84 objects
| source | time std | days | min day | max day | avg size | total |
|---|---|---|---|---|---|---|
| flashflux | lst | 26 | 20261101 | 20261126 | 0.2 MB | 5.5 MB |
| geosit | lst | 28 | 20261101 | 20261128 | 11.9 MB | 333.0 MB |
| geosit | utc | 29 | 20261101 | 20261129 | 11.9 MB | 343.7 MB |
| merra2 | utc | 1 | 20261101 | 20261101 | 12.1 MB | 12.1 MB |

## Variables per source (from 2026/11)

#### `power_10_daily_20261126_flashflux_lst.nc`  (lat=180, lon=360; lat -89.5..89.5 step 1; lon -179.5..179.5 step 1)
| variable | long_name | units |
|---|---|---|
| ALLSKY_SFC_LW_DWN | All Sky Surface Longwave Downward Irradiance | W m-2 |
| ALLSKY_SFC_SW_DWN | All Sky Surface Shortwave Downward Irradiance | W m-2 |
| CLRSKY_SFC_LW_DWN | Clear Sky Surface Longwave Downward Irradiance | W m-2 |
| CLRSKY_SFC_SW_DWN | Clear Sky Surface Shortwave Downward Irradiance | W m-2 |
| TOA_SW_DWN | Top-Of-Atmosphere Shortwave Downward Irradiance | W m-2 |

#### `power_10_daily_20261128_geosit_lst.nc`  (lat=361, lon=576; lat -90.0..90.0 step 0.5; lon -180.0..179.375 step 0.625)
| variable | long_name | units |
|---|---|---|
| CDD0 | Cooling Degree Days Above 0 C | degree-day-c |
| CDD10 | Cooling Degree Days Above 10 C | degree-day-c |
| CDD18_3 | Cooling Degree Days Above 18.3 C | degree-day-c |
| DISPH | Zero Plane Displacement Height | m |
| EVLAND | Evaporation Land | mm/day |
| EVPTRNS | Evapotranspiration Energy Flux | W m-2 |
| FROST_DAYS | Frost Days | Days |
| FRSEAICE | Ice Covered Fraction | 1 |
| FRSNO | Land Snowcover Fraction | 1 |
| GWETPROF | Profile Soil Wetness | 1 |
| GWETROOT | Root Zone Soil Wetness | 1 |
| GWETTOP | Surface Soil Wetness | 1 |
| HDD0 | Heating Degree Days Below 0 C | degree-day-c |
| HDD10 | Heating Degree Days Below 10 C | degree-day-c |
| HDD18_3 | Heating Degree Days Below 18.3 C | degree-day-c |
| PRECSNO | Snow Precipitation | mm/day |
| PRECTOTCORR | Precipitation Corrected | mm/day |
| PS | Surface Pressure | hPa |
| QV10M | Specific Humidity at 10 Meters | g/kg |
| QV2M | Specific Humidity at 2 Meters | g/kg |
| RH2M | Relative Humidity at 2 Meters | % |
| RHOA | Surface Air Density | kg m-3 |
| SLP | Sea Level Pressure | hPa |
| SNODP | Snow Depth | cm |
| T10M | Temperature at 10 Meters | C |
| T10M_MAX | Temperature at 10 Meters Maximum | C |
| T10M_MIN | Temperature at 10 Meters Minimum | C |
| T10M_RANGE | Temperature at 10 Meters Range | C |
| T2M | Temperature at 2 Meters | C |
| T2MDEW | Dew/Frost Point at 2 Meters | C |
| T2MWET | Wet Bulb Temperature at 2 Meters | C |
| T2M_MAX | Temperature at 2 Meters Maximum | C |
| T2M_MIN | Temperature at 2 Meters Minimum | C |
| T2M_RANGE | Temperature at 2 Meters Range | C |
| TO3 | Total Column Ozone | Dobsons |
| TQV | Total Column Precipitable Water | kg m-2 |
| TROPPB | Tropopause Pressure based on blended estimate. | hPa |
| TROPQ | Tropopause Specific Humidity using blended TROPP estimate. | g/kg |
| TROPT | Tropopause Temperature using blended TROPP estimate. | C |
| TS | Earth Skin Temperature | C |
| TSOIL1 | Soil Temperatures Layer 1 | C |
| TSOIL2 | Soil Temperatures Layer 2 | C |
| TSOIL3 | Soil Temperatures Layer 3 | C |
| TSOIL4 | Soil Temperatures Layer 4 | C |
| TSOIL5 | Soil Temperatures Layer 5 | C |
| TSOIL6 | Soil Temperatures Layer 6 | C |
| TSURF | Surface Temperature of Land and Snow | C |
| TS_MAX | Earth Skin Temperature Maximum | C |
| TS_MIN | Earth Skin Temperature Minimum | C |
| TS_RANGE | Earth Skin Temperature Range | C |
| U10M | Eastward Wind at 10 Meters | m/s |
| U2M | Eastward Wind at 2 Meters | m/s |
| U50M | Eastward Wind at 50 Meters | m/s |
| V10M | Northward Wind at 10 Meters | m/s |
| V2M | Northward Wind at 2 Meters | m/s |
| V50M | Northward Wind at 50 Meters | m/s |
| WD10M | Wind Direction at 10 Meters | Degrees |
| WD2M | Wind Direction at 2 Meters | Degrees |
| WD50M | Wind Direction at 50 Meters | Degrees |
| WS10M | Wind Speed at 10 Meters | m/s |
| WS10M_MAX | Wind Speed at 10 Meters Maximum | m/s |
| WS10M_MIN | Wind Speed at 10 Meters Minimum | m/s |
| WS10M_RANGE | Wind Speed at 10 Meters Range | m/s |
| WS2M | Wind Speed at 2 Meters | m/s |
| WS2M_MAX | Wind Speed at 2 Meters Maximum | m/s |
| WS2M_MIN | Wind Speed at 2 Meters Minimum | m/s |
| WS2M_RANGE | Wind Speed at 2 Meters Range | m/s |
| WS50M | Wind Speed at 50 Meters | m/s |
| WS50M_MAX | Wind Speed at 50 Meters Maximum | m/s |
| WS50M_MIN | Wind Speed at 50 Meters Minimum | m/s |
| WS50M_RANGE | Wind Speed at 50 Meters Range | m/s |
| Z0M | Surface Roughness | m |

#### `power_10_daily_20261129_geosit_utc.nc`  (lat=361, lon=576; lat -90.0..90.0 step 0.5; lon -180.0..179.375 step 0.625)
| variable | long_name | units |
|---|---|---|
| CDD0 | Cooling Degree Days Above 0 C | degree-day-c |
| CDD10 | Cooling Degree Days Above 10 C | degree-day-c |
| CDD18_3 | Cooling Degree Days Above 18.3 C | degree-day-c |
| DISPH | Zero Plane Displacement Height | m |
| EVLAND | Evaporation Land | mm/day |
| EVPTRNS | Evapotranspiration Energy Flux | W m-2 |
| FROST_DAYS | Frost Days | Days |
| FRSEAICE | Ice Covered Fraction | 1 |
| FRSNO | Land Snowcover Fraction | 1 |
| GWETPROF | Profile Soil Wetness | 1 |
| GWETROOT | Root Zone Soil Wetness | 1 |
| GWETTOP | Surface Soil Wetness | 1 |
| HDD0 | Heating Degree Days Below 0 C | degree-day-c |
| HDD10 | Heating Degree Days Below 10 C | degree-day-c |
| HDD18_3 | Heating Degree Days Below 18.3 C | degree-day-c |
| PRECSNO | Snow Precipitation | mm/day |
| PRECTOTCORR | Precipitation Corrected | mm/day |
| PS | Surface Pressure | hPa |
| QV10M | Specific Humidity at 10 Meters | g/kg |
| QV2M | Specific Humidity at 2 Meters | g/kg |
| RH2M | Relative Humidity at 2 Meters | % |
| RHOA | Surface Air Density | kg m-3 |
| SLP | Sea Level Pressure | hPa |
| SNODP | Snow Depth | cm |
| T10M | Temperature at 10 Meters | C |
| T10M_MAX | Temperature at 10 Meters Maximum | C |
| T10M_MIN | Temperature at 10 Meters Minimum | C |
| T10M_RANGE | Temperature at 10 Meters Range | C |
| T2M | Temperature at 2 Meters | C |
| T2MDEW | Dew/Frost Point at 2 Meters | C |
| T2MWET | Wet Bulb Temperature at 2 Meters | C |
| T2M_MAX | Temperature at 2 Meters Maximum | C |
| T2M_MIN | Temperature at 2 Meters Minimum | C |
| T2M_RANGE | Temperature at 2 Meters Range | C |
| TO3 | Total Column Ozone | Dobsons |
| TQV | Total Column Precipitable Water | kg m-2 |
| TROPPB | Tropopause Pressure based on blended estimate. | hPa |
| TROPQ | Tropopause Specific Humidity using blended TROPP estimate. | g/kg |
| TROPT | Tropopause Temperature using blended TROPP estimate. | C |
| TS | Earth Skin Temperature | C |
| TSOIL1 | Soil Temperatures Layer 1 | C |
| TSOIL2 | Soil Temperatures Layer 2 | C |
| TSOIL3 | Soil Temperatures Layer 3 | C |
| TSOIL4 | Soil Temperatures Layer 4 | C |
| TSOIL5 | Soil Temperatures Layer 5 | C |
| TSOIL6 | Soil Temperatures Layer 6 | C |
| TSURF | Surface Temperature of Land and Snow | C |
| TS_MAX | Earth Skin Temperature Maximum | C |
| TS_MIN | Earth Skin Temperature Minimum | C |
| TS_RANGE | Earth Skin Temperature Range | C |
| U10M | Eastward Wind at 10 Meters | m/s |
| U2M | Eastward Wind at 2 Meters | m/s |
| U50M | Eastward Wind at 50 Meters | m/s |
| V10M | Northward Wind at 10 Meters | m/s |
| V2M | Northward Wind at 2 Meters | m/s |
| V50M | Northward Wind at 50 Meters | m/s |
| WD10M | Wind Direction at 10 Meters | Degrees |
| WD2M | Wind Direction at 2 Meters | Degrees |
| WD50M | Wind Direction at 50 Meters | Degrees |
| WS10M | Wind Speed at 10 Meters | m/s |
| WS10M_MAX | Wind Speed at 10 Meters Maximum | m/s |
| WS10M_MIN | Wind Speed at 10 Meters Minimum | m/s |
| WS10M_RANGE | Wind Speed at 10 Meters Range | m/s |
| WS2M | Wind Speed at 2 Meters | m/s |
| WS2M_MAX | Wind Speed at 2 Meters Maximum | m/s |
| WS2M_MIN | Wind Speed at 2 Meters Minimum | m/s |
| WS2M_RANGE | Wind Speed at 2 Meters Range | m/s |
| WS50M | Wind Speed at 50 Meters | m/s |
| WS50M_MAX | Wind Speed at 50 Meters Maximum | m/s |
| WS50M_MIN | Wind Speed at 50 Meters Minimum | m/s |
| WS50M_RANGE | Wind Speed at 50 Meters Range | m/s |
| Z0M | Surface Roughness | m |

#### `power_10_daily_20261101_merra2_utc.nc`  (lat=361, lon=576; lat -90.0..90.0 step 0.5; lon -180.0..179.375 step 0.625)
| variable | long_name | units |
|---|---|---|
| CDD0 | Cooling Degree Days Above 0 C | degree-day-c |
| CDD10 | Cooling Degree Days Above 10 C | degree-day-c |
| CDD18_3 | Cooling Degree Days Above 18.3 C | degree-day-c |
| DISPH | Zero Plane Displacement Height | m |
| EVLAND | Evaporation Land | mm/day |
| EVPTRNS | Evapotranspiration Energy Flux | W m-2 |
| FROST_DAYS | Frost Days | Days |
| FRSEAICE | Ice Covered Fraction | 1 |
| FRSNO | Land Snowcover Fraction | 1 |
| GWETPROF | Profile Soil Wetness | 1 |
| GWETROOT | Root Zone Soil Wetness | 1 |
| GWETTOP | Surface Soil Wetness | 1 |
| HDD0 | Heating Degree Days Below 0 C | degree-day-c |
| HDD10 | Heating Degree Days Below 10 C | degree-day-c |
| HDD18_3 | Heating Degree Days Below 18.3 C | degree-day-c |
| PBLTOP | Planetary Boundary Layer Top Pressure | hPa |
| PRECSNO | Snow Precipitation | mm/day |
| PRECSNOLAND | Snow Precipitation Land | mm/day |
| PRECTOTCORR | Precipitation Corrected | mm/day |
| PS | Surface Pressure | hPa |
| QV10M | Specific Humidity at 10 Meters | g/kg |
| QV2M | Specific Humidity at 2 Meters | g/kg |
| RH2M | Relative Humidity at 2 Meters | % |
| RHOA | Surface Air Density | kg m-3 |
| SLP | Sea Level Pressure | hPa |
| SNODP | Snow Depth | cm |
| T10M | Temperature at 10 Meters | C |
| T10M_MAX | Temperature at 10 Meters Maximum | C |
| T10M_MIN | Temperature at 10 Meters Minimum | C |
| T10M_RANGE | Temperature at 10 Meters Range | C |
| T2M | Temperature at 2 Meters | C |
| T2MDEW | Dew/Frost Point at 2 Meters | C |
| T2MWET | Wet Bulb Temperature at 2 Meters | C |
| T2M_MAX | Temperature at 2 Meters Maximum | C |
| T2M_MIN | Temperature at 2 Meters Minimum | C |
| T2M_RANGE | Temperature at 2 Meters Range | C |
| TO3 | Total Column Ozone | Dobsons |
| TQV | Total Column Precipitable Water | kg m-2 |
| TROPPB | Tropopause Pressure based on blended estimate. | hPa |
| TROPQ | Tropopause Specific Humidity using blended TROPP estimate. | g/kg |
| TROPT | Tropopause Temperature using blended TROPP estimate. | C |
| TS | Earth Skin Temperature | C |
| TSOIL1 | Soil Temperatures Layer 1 | C |
| TSOIL2 | Soil Temperatures Layer 2 | C |
| TSOIL3 | Soil Temperatures Layer 3 | C |
| TSOIL4 | Soil Temperatures Layer 4 | C |
| TSOIL5 | Soil Temperatures Layer 5 | C |
| TSOIL6 | Soil Temperatures Layer 6 | C |
| TSURF | Surface Temperature of Land and Snow | C |
| TS_MAX | Earth Skin Temperature Maximum | C |
| TS_MIN | Earth Skin Temperature Minimum | C |
| TS_RANGE | Earth Skin Temperature Range | C |
| U10M | Eastward Wind at 10 Meters | m/s |
| U2M | Eastward Wind at 2 Meters | m/s |
| U50M | Eastward Wind at 50 Meters | m/s |
| V10M | Northward Wind at 10 Meters | m/s |
| V2M | Northward Wind at 2 Meters | m/s |
| V50M | Northward Wind at 50 Meters | m/s |
| WD10M | Wind Direction at 10 Meters | Degrees |
| WD2M | Wind Direction at 2 Meters | Degrees |
| WD50M | Wind Direction at 50 Meters | Degrees |
| WS10M | Wind Speed at 10 Meters | m/s |
| WS10M_MAX | Wind Speed at 10 Meters Maximum | m/s |
| WS10M_MIN | Wind Speed at 10 Meters Minimum | m/s |
| WS10M_RANGE | Wind Speed at 10 Meters Range | m/s |
| WS2M | Wind Speed at 2 Meters | m/s |
| WS2M_MAX | Wind Speed at 2 Meters Maximum | m/s |
| WS2M_MIN | Wind Speed at 2 Meters Minimum | m/s |
| WS2M_RANGE | Wind Speed at 2 Meters Range | m/s |
| WS50M | Wind Speed at 50 Meters | m/s |
| WS50M_MAX | Wind Speed at 50 Meters Maximum | m/s |
| WS50M_MIN | Wind Speed at 50 Meters Minimum | m/s |
| WS50M_RANGE | Wind Speed at 50 Meters Range | m/s |
| Z0M | Surface Roughness | m |

## Variables of interest
- **temperature**: `T2M` (geosit_lst/geosit_utc/merra2_utc), `T2MDEW` (geosit_lst/geosit_utc/merra2_utc), `T2MWET` (geosit_lst/geosit_utc/merra2_utc), `T2M_MAX` (geosit_lst/geosit_utc/merra2_utc), `T2M_MIN` (geosit_lst/geosit_utc/merra2_utc), `T2M_RANGE` (geosit_lst/geosit_utc/merra2_utc), `TS` (geosit_lst/geosit_utc/merra2_utc), `TSOIL1` (geosit_lst/geosit_utc/merra2_utc), `TSOIL2` (geosit_lst/geosit_utc/merra2_utc), `TSOIL3` (geosit_lst/geosit_utc/merra2_utc), `TSOIL4` (geosit_lst/geosit_utc/merra2_utc), `TSOIL5` (geosit_lst/geosit_utc/merra2_utc), `TSOIL6` (geosit_lst/geosit_utc/merra2_utc), `TSURF` (geosit_lst/geosit_utc/merra2_utc), `TS_MAX` (geosit_lst/geosit_utc/merra2_utc), `TS_MIN` (geosit_lst/geosit_utc/merra2_utc), `TS_RANGE` (geosit_lst/geosit_utc/merra2_utc)
- **precipitation**: `PRECSNO` (geosit_lst/geosit_utc/merra2_utc), `PRECSNOLAND` (merra2_utc), `PRECTOTCORR` (geosit_lst/geosit_utc/merra2_utc)
- **soil**: `EVLAND` (geosit_lst/geosit_utc/merra2_utc), `GWETPROF` (geosit_lst/geosit_utc/merra2_utc), `GWETROOT` (geosit_lst/geosit_utc/merra2_utc), `GWETTOP` (geosit_lst/geosit_utc/merra2_utc), `TSOIL1` (geosit_lst/geosit_utc/merra2_utc), `TSOIL2` (geosit_lst/geosit_utc/merra2_utc), `TSOIL3` (geosit_lst/geosit_utc/merra2_utc), `TSOIL4` (geosit_lst/geosit_utc/merra2_utc), `TSOIL5` (geosit_lst/geosit_utc/merra2_utc), `TSOIL6` (geosit_lst/geosit_utc/merra2_utc)
- **cloud**: _none found_

## Zarr ARD bucket s3://nasa-power/ (top two levels)
- `flashflux/` → `spatial/`, `temporal/`
- `geosit/` → `spatial/`, `temporal/`
- `gwm/` → (objects only)
- `imerg/` → `spatial/`, `temporal/`
- `merra2/` → `spatial/`, `temporal/`
- `srb/` → `spatial/`, `temporal/`
- `syn1deg/` → `spatial/`, `temporal/`
