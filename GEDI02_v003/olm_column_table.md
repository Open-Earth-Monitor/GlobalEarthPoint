# Column Information of OpenLandMap GEDI Level 2 (v003)

OpenLandMap GEDI Level 2 columns are selected from:

1. LP DAAC GEDI02_A v003 (<https://www.earthdata.nasa.gov/data/catalog/lpcloud-gedi02-a-003>) [1]
2. LP DAAC GEDI02_B v003 (<https://www.earthdata.nasa.gov/data/catalog/lpcloud-gedi02-b-003>) [2]

*Table: OpenLandMap GEDI Level 2 (v003) Metadata, including scaling, no data, data type and description.*

| **Variable** | **Source** | **Unit** | **Scale** | **Data type** | **Valid range (before scaling)** | **NoData** | **Description / Usage** |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| delta_time | L2A | second | N/A | Int64 | N/A | N/A | Second count from 2018-01-01 00:00:00 |
| beamname | L2A | number | N/A | Uint8 | 0 to 7 | N/A | Beam names as integers. BEAM0000 is a Coverage beam as 0; BEAM0001 as 1; BEAM0010 as 2; BEAM0011 as 3; BEAM0101 as 4; BEAM0110 as 5; BEAM1000 as 6; BEAM1011 as 7 |
| shotnumber | L2A | number | N/A | Int64 | N/A | N/A | Shot number |
| latitude | L2A | degree | N/A | Float64 | -55 to 55 | na | Latitude of the center of lowest mode in WGS84 |
| longitude | L2A | degree | N/A | Float64 | -180 to 180 | na | Longitude of the center of lowest mode in WGS84 |
| elev_lowestmode | L2A | m | 0.01 | Int32 | -100000 to 2500000 | -2147483648 | Elevation of lowest return/terrain height in WGS84 |
| sensitivity | L2A | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Maximum canopy cover that can be penetrated. Sensitivity has been pre-filtered by excluding <95% |
| night_flag | L2A | binary | N/A | Boolean | True, False | N/A | Using solar elevation to flag day/night (≥0: day; <0: night). Night=True and Day=False |
| sensitivity_a1 | L2A | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Maximum canopy cover that can be penetrated using algorithm setting group 1 |
| sensitivity_a2 | L2A | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Maximum canopy cover that can be penetrated using algorithm setting group 2 |
| sensitivity_a5 | L2A | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Maximum canopy cover that can be penetrated using algorithm setting group 5 |
| sensitivity_a10 | L2A | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Maximum canopy cover that can be penetrated using algorithm setting group 10 |
| elev_lowestmode_a1 | L2A | m | 0.01 | Int32 | -100000 to 2500000 | -2147483648 | Elevation of lowest return/terrain height in WGS84 using algorithm setting group 1 |
| elev_lowestmode_a2 | L2A | m | 0.01 | Int32 | -100000 to 2500000 | -2147483648 | Elevation of lowest return/terrain height in WGS84 using algorithm setting group 2 |
| elev_lowestmode_a5 | L2A | m | 0.01 | Int32 | -100000 to 2500000 | -2147483648 | Elevation of lowest return/terrain height in WGS84 using algorithm setting group 5 |
| elev_lowestmode_a10 | L2A | m | 0.01 | Int32 | -100000 to 2500000 | -2147483648 | Elevation of lowest return/terrain height in WGS84 using algorithm setting group 10 |
| cover | L2B | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Total canopy cover in percent |
| num_detectedmodes | L2B | number | N/A | Uint8 | 0 to 20 | 255 | Number of detected modes in received (RX) waveform |
| omega | L2B | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Foliage Clumping Index |
| pai | L2B | m²/m² | 0.001 | Int16 | N/A | -32768 | Total Plant Area Index |
| pgap_theta | L2B | percent | 0.0001 | Int16 | 0 to 10000 | -32768 | Total Gap Probability (theta) |
| rg | L2B | number | 0.1 | Int32 | 0 to Inf | -2147483648 | Integral of the ground component in the RX waveform |
| rv | L2B | number | 0.1 | Int32 | 0 to Inf | -2147483648 | Integral of the vegetation component in the RX waveform |
| rhov_rhog | L2B | ratio | 0.0001 | Int32 | 0 to Inf | -2147483648 | Ratio of canopy to ground reflectance (rhov / rhog) at 1064 nm |
| selected_rg_algorithm | L2B | number | N/A | Uint8 | 0 to 6 | 255 | Selected R (ground) algorithm |
| selected_l2a_algorithm | L2B | number | N/A | Uint8 | 1, 2, 5, 10 | 255 | Selected L2A algorithm setting group |
| fhd_normal | L2B | index | 0.01 | Int16 | N/A | -32768 | Foliage Height Diversity |
| surface_flag | L2B | binary | N/A | Boolean | True, False | N/A | Surface flag indicating if elev_lowestmode is within 300 m of DEM or MSS. True = within and False = outside |
| leaf_off_flag | L2B | binary | N/A | Boolean | True, False | N/A | GEDI 1 km EASE 2.0 grid flag derived from leaf_off_doy, leaf_on_doy and pft_class, indicating if the observation was recorded during leaf-off conditions in deciduous forests and woodlands. True = leaf-off and False = leaf-on |
| l2b_quality_flag_rel2 | L2B | binary | N/A | Boolean | True, False | N/A | L2B quality flag using Release 2 criteria. True = qualified L2B points; False = not qualified L2B points |
| l2b_quality_flag_rel3 | L2B | binary | N/A | Boolean | True, False | N/A | L2B quality flag using Release 3 criteria. True = qualified L2B points; False = not qualified L2B points |
| rh | L2A | cm | N/A | Int16 | N/A | 0 | Relative height values for the energy levels of 0–100% (scaled from meters to cm) |
| rh_a1 | L2A | cm | N/A | Int16 | N/A | 0 | Relative height values for the energy levels of 0–100% using algorithm setting group 1 |
| rh_a2 | L2A | cm | N/A | Int16 | N/A | 0 | Relative height values for the energy levels of 0–100% using algorithm setting group 2 |
| rh_a5 | L2A | cm | N/A | Int16 | N/A | 0 | Relative height values for the energy levels of 0–100% using algorithm setting group 5 |
| rh_a10 | L2A | cm | N/A | Int16 | N/A | 0 | Relative height values for the energy levels of 0–100% using algorithm setting group 10 |
| lon | Generated | degree | N/A | Int16 | -180 to 180 | N/A | Floor of the actual longitude to the nearest multiple of five |
| lat | Generated | degree | N/A | Int16 | -55 to 50 | N/A | Floor of the actual latitude to the nearest multiple of five |
| year | Generated | year | N/A | Uint16 | 2019 onwards | N/A | Year of the data coverage |
| geometry | Generated | coordinates | N/A | WKB | N/A | N/A | Geometry of the point in WGS84/EPSG:4326 |

### References

*1. Dubayah, R., Hofton, M., Blair, J., Armston, J., Tang, H., Luthcke, S. (2026). GEDI L2A Elevation and Height Metrics Data Global Footprint Level V003 [Data set]. NASA Land Processes Distributed Active Archive Center. <https://doi.org/10.5067/GEDI/GEDI02_A.003>*

*2. Dubayah, R., Tang, H., Armston, J., Luthcke, S., Hofton, M., Blair, J. (2026). GEDI L2B Canopy Cover and Vertical Profile Metrics Data Global Footprint Level V003 [Data set]. NASA Land Processes Distributed Active Archive Center. <https://doi.org/10.5067/GEDI/GEDI02_B.003>*