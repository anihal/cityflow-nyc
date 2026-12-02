# CityFlow NYC: Taxi and Ride-Hail Demand, Congestion Pricing, and Real-Time Monitoring

**Final project report, NYU Big Data.** Team: Likhith Goruputi, Praneeth Kadem, Bhavana Peruri, Nihal Ajayakumar.

**Data period:** January 2024 to June 2025 (18 months). **Congestion pricing start:** 5 January 2025.

## Executive summary

CityFlow is a data pipeline and analytics service for street-level travel demand in New York City. It joins about 427 million raw taxi and ride-hail trip records from the Taxi and Limousine Commission (TLC) with MTA subway ridership, hourly Central Park weather and the federal holiday calendar, across all 263 taxi zones. The batch path runs Spark on NYU's Dataproc cluster under a monthly Airflow schedule. A streaming path replays trips through Kafka and flags unusual 15-minute demand as it happens. Results go to PostgreSQL and a Streamlit dashboard.

**Key findings**

1. **Congestion pricing reduced pickups inside the toll zone by about 5%.** We compared the 38 taxi zones in the Congestion Relief Zone with the rest of the city over the same January–June window in 2025 and 2024. Pickups across all services fell about 5.0% relative to other zones (95% CI −6.1% to −3.9%), and the pre-toll placebo test passes. Uber/Lyft (high-volume for-hire) pickups fell more, about 9%, but part of that drop had started before the toll.
2. **Trips that start in the zone look slightly faster, but this is not proven.** Average trip time for pickups in the zone fell about 0.47 minutes (about 2.5%) relative to other zones. The placebo test moves in the opposite direction, so this result is only suggestive. We found no detectable shift to the subway at the zone level and no fare change beyond normal seasonal drift.
3. **A silent change in taxi vendor reporting nearly biased the toll study.** In 2025 two yellow-cab technology vendors changed how they record trips. Our original cleaning rules threw those trips away, so 2025 yellow volumes were undercounted by up to about 6% a month, starting in the same month as the toll. Monitoring the drop rate of each cleaning rule caught the problem. After the fix, yellow drop rates are 2–3% in both years.
4. **Yellow-cab-only toll estimates are not reliable.** App-booked yellow trips roughly tripled in Brooklyn, Queens and the Bronx in 2025. That change happened outside the toll zone and has nothing to do with the toll, so a yellow-only comparison badly overstates the effect (−52%) and also fails its placebo test.
5. **Rain raises demand by about 8.5%, and holidays shorten trips by almost a minute.** Rainy hours (at least 0.5 mm) bring 8.5% more pickups per zone-hour (95% CI +6.3% to +10.7%), and trips do not get measurably longer. Snow had no detectable effect in this period, which had only 83 snow hours.
6. **Demand one hour ahead can be forecast 20% better than a simple rule.** A gradient-boosted tree model cuts the mean absolute error of zone-hour pickup forecasts from 19.5 to 15.6 trips (−20%) one hour ahead, compared with a "same hour last week" rule, on April–June 2025 data it never saw in training. The gain shrinks to 8% at three hours. A streaming monitor flags demand spikes of more than 3 standard deviations within the 15-minute window.

**Recommendations**

1. **Watch for changes in how data providers report trips.** Track the share of records each cleaning rule removes, by provider and month, and alert when it moves. Ask TLC to publish a change log of vendor reporting practices and to define app-booked ("flex fare") yellow trips in its data dictionary.
2. **Evaluate pricing policies with same-season comparisons, and include for-hire vehicles.** Taxis are now a small and changing share of trips in the zone, and Uber/Lyft trips carry most of the signal. Add January–June 2023 data to get a clean year-over-year placebo test.
3. **Use the 1-hour forecast and rain alerts for curb and dispatch planning.** Expect roughly 8–9% more pickups when it rains. Add a holiday calendar to the anomaly monitor so that known surges such as New Year's Eve do not swamp real alerts.

---

## 1. Questions from the proposal and how we answered them

The proposal set one main question, the effect of congestion pricing, and four supporting questions. The table shows where each one is answered.

| Proposal question | Method | Short answer | Section |
|---|---|---|---|
| Did taxi and ride-share trips into the toll zone drop? | Difference-in-differences (DiD): CBD vs other zones, 2025 vs the same season of 2024 | Yes: about −5% for all services, and about −9% for Uber/Lyft (part of it pre-existing) | 4.2 |
| Did travel times inside the zone improve? | Same DiD on average trip time | Suggestive only: −0.47 min per CBD trip, but the placebo test is not clean | 4.2 |
| Did subway ridership at nearby stations go up? | Same DiD on subway entries per zone | No detectable change (+8.8%, and the CI includes 0) | 4.2 |
| (a) Which zones have the highest demand, and how does it vary by hour, day and season? | Aggregates over 409.6M clean trips | Airports and Midtown lead; Friday and Saturday evenings peak; demand dips in summer | 4.1 |
| (b) How much do rain, snow and holidays change trip volume and travel time? | Zone-hour fixed-effects regression | Rain: +8.5% pickups. Snow: no effect detected. Holidays: trips 0.9 min shorter | 4.3 |
| (c) Where are travel times long, or car demand high but transit use low? | Zone rankings of trip time and of pickups per subway entry | Trip time: airports and Lower Manhattan. Car over transit: several Bronx and Brooklyn zones | 4.1 |
| (d) Which zones will see a jump in demand in the next 1–3 hours? | Spark MLlib GBT forecast vs a last-week baseline; streaming z-score monitor | 1-hour error 20% lower than the baseline; spikes flagged within the window | 4.4, 4.5 |

The proposal also promised pipeline statistics (records processed, completeness, late records). These are in Sections 2 and 3. We did not build the stretch goals (live MTA GTFS-Realtime feed, 311 complaints, vehicle repositioning suggestions); see Section 6.

## 2. Data and architecture

### 2.1 Data sources

| Source | Content used | Volume in this study |
|---|---|---|
| TLC yellow taxi trips | Pickup and drop-off time and zone, distance, fare, tolls, CBD fee | 65.3M raw records, 63.6M kept |
| TLC green taxi trips | Same fields | 0.96M raw, 0.94M kept |
| TLC high-volume for-hire trips (Uber, Lyft) | Same fields (base passenger fare) | 360.5M raw, 345.1M kept |
| MTA subway hourly ridership (data.ny.gov) | Entries per station per hour, assigned to taxi zones | 1.85 billion entries in the 154 zones that have stations |
| Central Park hourly weather | Temperature, precipitation, snow | 13,069 hours |
| US federal holidays | Actual and observed dates | 2024–2025 |
| TLC taxi zones and the MTA Congestion Relief Zone list (data.ny.gov `yfdc-w5jh`) | 263 zones; 38 inside the toll zone ("CBD") | — |

The final pipeline pass read **426.7 million raw trip records and kept 409.6 million (96.0%)**, with pickups in 262 zones. Over the whole project, reruns included, the cleaning job processed 895.6 million records in 111 runs without a failure, and the aggregation job read 843.6 million records (from the `pipeline_runs` table).

### 2.2 Architecture

```mermaid
flowchart LR
  TLC[TLC trip files] --> AF[Airflow monthly DAG]
  MTA[MTA ridership] --> AF
  WX[Weather + holidays] --> AF
  AF -->|stage, spark-submit| RAW[(HDFS raw)]
  RAW --> CLEAN[(HDFS clean trips)]
  CLEAN --> AGG[(HDFS agg: zone-hour, features)]
  AGG --> PG[(PostgreSQL)]
  AGG --> ML[MLlib GBT forecast + anomaly baseline]
  ML --> PG
  CLEAN -.replay.-> K[Kafka topic]
  K --> SS[Spark Structured Streaming: 15-min windows, 30-min watermark]
  SS --> PG
  PG --> DASH[Streamlit dashboard, 8 pages]
```

- **Batch (Dataproc).** Spark 3.5 jobs run in YARN cluster mode on NYU's shared Dataproc cluster. The data lives on HDFS in three Parquet layers: `raw` (TLC files as published), `clean` (one schema for all services, partitioned by service, year and month) and `agg` (zone-hour demand joined with weather and subway entries, plus model features).
- **Orchestration.** The Airflow DAG `cityflow_monthly` processes one month per run: stage, clean and aggregate each service, then stage the context data, join, pull the aggregates and load PostgreSQL. We backfilled all 18 months with it.
- **Streaming.** A replay producer sends historical trips to Kafka in pickup-time order at an accelerated rate. Spark Structured Streaming counts pickups per zone in 15-minute tumbling windows with a 30-minute watermark and scores each window against a historical baseline.
- **Serving.** PostgreSQL holds zone-hour demand (6.4 million rows), model outputs, analysis results and a `pipeline_runs` table. That table records the records in, out, dropped and late for every job run. The Streamlit dashboard has eight pages: overview, demand map, trends, congestion pricing, weather, forecast, live stream and pipeline health.

![Pipeline volumes per job](figures/pipeline_volumes.png)

*Figure 1. Records in and out per pipeline job, summed over successful runs (log scale). Cleaning and aggregation each handle close to a billion records over the project. The analysis jobs reduce millions of zone-hours or zone-days to a few dozen estimates.*

## 3. Data quality: the 2025 yellow-taxi reporting change

This section matters to anyone who uses TLC data to evaluate the toll. The problem starts in the same month as the toll, so it looks like a toll effect.

**What we saw.** The cleaning job drops a trip when it breaks a rule: a zone outside 1–263, a duration that is not between 0 and 240 minutes, a distance over 200 miles, a negative fare, or a pickup outside the file's month. Each run records how many rows it dropped. In 2024 the yellow drop rate held steady at 2.4–3.1% a month. In January 2025 it rose to 5.0%. It was 5.9–6.3% in February–April, then 9.2% in May and 8.7% in June (Figure 2, red line). Green (about 2–3%) and high-volume for-hire (3.8–4.7%) stayed flat.

**Why.** Two yellow-cab vendors changed how they report trips in 2025:

- **Vendor 7** is new in 2025 and has about 1.6% of yellow trips. It records the drop-off time as equal to the pickup time on every trip, so our rule "duration must be positive" removed all of its trips.
- **Vendor 2** began to report many ordinary trips with a negative `fare_amount` but a positive `total_amount`. In 2024, rows with a negative fare were refunds, with a negative total. In 2025, 73% of rows with a negative fare have a positive total, so they are real, paid trips. Our rule "fare must not be negative" removed them.

**Effect.** In 2025 the job kept between 2.4% (January) and 6.3% (June) fewer yellow trips than it should have. The loss started with the toll and hit only yellow cabs, so an analyst who did not check would have read part of it as a toll effect.

**Fix.** We now keep these trips and mark the bad field as unknown. A zero-duration trip that moved gets an unknown duration, and a negative fare with a positive total gets an unknown fare. True refunds (negative total) are still dropped. After the fix, yellow drop rates are 2.2–3.0% in 2024 and 2.3–3.2% in 2025 (Figure 2, blue line). For June 2025 the job now keeps 4.21 million of 4.32 million raw yellow records; before the fix it kept 3.95 million. Averages of trip time and fare skip the unknown values.

![Drop rates by month](figures/report_drop_rates.png)

*Figure 2. Share of raw records the cleaning job removed, per month. Under the original rules (red) the yellow drop rate tripled in 2025. Under the fixed rules (blue) it matches 2024. Green and high-volume for-hire are shown under the fixed rules; both rule sets give nearly the same values for them.*

**Lesson.** Nothing failed: every job succeeded and the totals looked plausible. The only signal was a change in a drop rate. Recording the records in, out and dropped for every run, and plotting the drop rate by service and month, costs little. Here it caught a bias that would otherwise have reached the policy result.

## 4. Findings

### 4.1 Demand patterns

**Scale and mix.** The 409.6 million clean trips average about 749,000 pickups a day. High-volume for-hire vehicles (Uber, Lyft) make up 84% of trips (345.1M), yellow taxis 16% (63.6M) and green taxis 0.2% (0.94M).

**Where.** The 38 taxi zones in the toll zone produce 30.6% of all pickups (125.3M of 409.6M). The busiest single zones are LaGuardia Airport (8.07M pickups, 2.0% of the total), JFK Airport (7.88M), Midtown Center (6.79M), Times Square/Theatre District (6.08M) and East Village (5.99M). Seven of the top twelve zones are in the toll zone. Yellow cabs depend far more on the CBD than ride-hail does: in 2024, 59% of yellow pickups were in the toll zone, against 26% for high-volume for-hire.

**When.** Demand follows a clear weekly rhythm (Figure 3). Weekdays have a morning peak at 8 a.m. and a larger evening peak at 5–7 p.m. Friday and Saturday evenings are the busiest hours of the week: Saturday at 7 p.m. averages about 52,800 pickups an hour citywide. The quietest hours are 3–4 a.m., at about 10,000–10,500 pickups an hour. Saturday is the busiest day (about 865,000 pickups) and Monday the quietest (about 645,000). On weekend nights demand stays high past midnight.

![Pickups by hour and day](figures/demand_hour_dow.png)

*Figure 3. Average pickups per hour, all services, by day of week and hour of day (New York time).*

**Season.** Weekly pickups (Figure 4) dip in early July and through August, and fall sharply in the week after Christmas, both in the CBD and in the rest of the city. Holiday weeks (July 4, Thanksgiving, Christmas–New Year) show up as one-week drops. The CBD stays roughly flat at about 1.5–1.75 million pickups a week before and after the toll, while the rest of the city drifts upward in 2025. Over January 5–June 30, CBD pickups were 41.43M in 2024 and 41.32M in 2025 (−0.3%). The rest of the city grew from 92.31M to 95.38M (+3.3%). That gap is the raw form of the toll effect that Section 4.2 measures.

![Weekly pickups CBD vs rest](figures/cbd_weekly.png)

*Figure 4. Weekly pickups, all services, in the Congestion Relief Zone (top) and in the rest of the city (bottom). The dashed line marks the start of the toll.*

**Long trips and car-over-transit zones (proposal question c).** The citywide average trip time, weighted by trips, is 18.7 minutes. Among zones with more than one million pickups, the longest average trips start at JFK (42.1 min) and LaGuardia (31.5 min), then World Trade Center (23.3), Financial District South (22.5) and North (22.2), Brooklyn Heights (21.2), Boerum Hill (21.1) and Times Square (20.9). Most of these trips leave the airports or Lower Manhattan for distant destinations, or cross bridges and tunnels. Citywide there are about 0.22 taxi or ride-hail pickups per subway entry. Leaving out JFK, the zones where car pickups most exceed subway entries are all in the outer boroughs: Canarsie (2.2 pickups per subway entry), Co-Op City (1.5), Van Nest/Morris Park (1.1), East Concourse/Concourse Village (1.1) and Morrisania/Melrose (1.0). These are candidates for a transit service review. Subway entries are assigned to the zone that contains the station, so 109 zones have no station, including busy Manhattan zones such as East Chelsea and Murray Hill. For those zones the ratio has no meaning.

### 4.2 Congestion pricing

**Did the toll reach the trips?** Yes. In the TLC records, CBD pickups after 5 January 2025 carry an average CBD fee of $1.25 per trip ($1.49 for high-volume for-hire, $0.74 for yellow). Before that date the fee is effectively $0.

**Method.** We use a difference-in-differences design on zone-days. Each outcome (log trips, average trip time, average fare, log subway entries) is regressed on an "inside CBD × after toll" indicator, with zone fixed effects and week fixed effects. Zone effects remove permanent differences between zones. Week effects remove anything that hit the whole city in a given week. Standard errors are clustered by zone. Each zone counts equally, so the estimate describes a typical zone, not the busiest ones. The sample is **5 January–30 June 2025, compared with the same calendar days of 2024**.

**A lesson in method.** Our first version used all 18 months, and its placebo test failed clearly. The CBD and the rest of the city have different seasonal patterns (tourism, summer office lulls), and week effects remove only the seasonality the two groups share. Comparing the same calendar days in both years removes that problem. We keep the full-range results only as a robustness check.

**Placebo test.** We run the same model on 2024 data only, with a fake toll start of 1 April 2024. An estimate far from zero means the CBD and other zones were already moving apart before the toll. This test also compares spring with winter, so it is a warning sign, not proof.

**Results.** Percentages are exp(b) − 1. The 95% confidence interval is b ± 1.96·SE.

| Outcome (CBD vs rest, same season) | Estimate (SE) | Effect | 95% CI | Placebo (fake start 2024-04-01) | Verdict |
|---|---|---|---|---|---|
| Trips, all services (log) | −0.0516 (0.0058) | **−5.0%** | −6.1% to −3.9% | −1.6% (CI −4.2% to +1.1%), not significant | **Credible; the headline** |
| Trips, high-volume for-hire (log) | −0.0982 (0.0070) | −9.3% | −10.6% to −8.1% | −4.3% (CI −6.7% to −1.9%), significant | Likely real, but part pre-existing; net of the placebo, roughly −5% |
| Trips, yellow taxi (log) | −0.7245 (0.0381) | −51.5% | −55.0% to −47.8% | −14.1% (CI −17.4% to −10.6%), significant | **Not reliable** (see below) |
| Trip time, all services (min) | −0.47 (0.049) | about −2.5% | −0.56 to −0.37 min | +0.41 min (CI +0.30 to +0.52), significant, opposite sign | Suggestive only |
| Trip time, high-volume for-hire (min) | −0.26 (0.047) | about −1.3% | −0.36 to −0.17 min | +0.64 min, significant, opposite sign | Suggestive only |
| Average fare, all services ($) | +0.83 (0.07) | +3.3% | +$0.69 to +$0.97 | +$0.77 (CI +$0.62 to +$0.92) | No effect beyond seasonal drift |
| Subway entries in CBD zones (log) | +0.085 (0.077) | +8.8% | −6.4% to +26.6% | +3.6%, not significant | No detectable change |

![Congestion pricing estimates](figures/congestion_did.png)

*Figure 5. All difference-in-differences estimates (blue) and their placebo tests (gray), in percent, with 95% confidence intervals. Placebo estimates should be near zero. The yellow-taxi rows are shown for completeness but are not reliable.*

**What the results mean.**

- **Trips.** Across all services, a typical taxi zone in the toll zone lost about 5% of its pickups relative to zones outside, and the placebo test is clean. This is our main result. Ride-hail trips fell more (about 9%), but ride-hail was already drifting out of the CBD in spring 2024 (placebo −4.3%), so a cautious reading is also about −5% for ride-hail. The full-range robustness check points the same way: −3.2% for all services (b = −0.033, SE 0.007) and −7.0% for ride-hail (b = −0.073).
- **Yellow taxis.** In 2025, app-booked yellow trips ("flex fare", recorded as `payment_type` 0) roughly tripled in the outer boroughs. Yellow pickups in Brooklyn, Queens and the Bronx (airports excluded) rose from about 116,000 in June 2024 to 355,000 in June 2025, and 76% of the 2025 outer-borough yellow trips are flex-fare. Yellow pickups outside the CBD and the airports rose from 1.14 million to 1.55 million over the same months. This growth outside the toll zone has nothing to do with the toll, but it makes the comparison group grow much faster than the CBD and breaks the parallel-trends assumption. The yellow placebo fails as well. We therefore report no yellow-only toll effect. For the same reason, the yellow trip-time estimate (+5.4 minutes) and fare estimate (+$2.94) reflect a changed mix of yellow trips, not the toll.
- **Travel time.** Trips that start in the CBD got about half a minute shorter relative to other zones, about 2.5% of the 18.7-minute average. That direction agrees with published reports of faster traffic in the zone after the toll. But the placebo moves the other way by a similar amount (+0.41 min), which shows that trip times in the CBD and elsewhere follow different seasonal paths. We treat the travel-time result as suggestive, not established. Trip time by pickup zone is also a rough proxy for road speed, because it depends on where people go as well as on traffic.
- **Fares.** The fare estimate (+$0.83) is almost the same as its placebo (+$0.77), so it reflects seasonal fare drift, not the toll. The TLC fare fields do not include the CBD fee, which is reported separately.
- **Subway.** We see no significant change in subway entries at CBD stations relative to other stations. The estimate is positive (+8.8%) but very imprecise. A shift to transit may exist at a scale this zone-level design cannot detect.
- **Green taxis.** Green cabs may not pick up in most of the CBD, so we do not estimate a green-only effect. Green trips are included in the all-services results.

### 4.3 Weather and holidays

**Method.** We regress zone-hour outcomes on indicators for rain (at least 0.5 mm of precipitation in the hour and no snow; 659 hours), snow (any snowfall; 83 hours) and federal holidays (observed days included). Fixed effects for each zone × hour of week (263 × 168) remove each zone's normal weekly profile, and week fixed effects remove season and trend. Standard errors are clustered by date, because weather hits all zones at once. The sample is 3.3 million zone-hours for pickups and 3.27 million for trip time. Zones that average less than one pickup an hour are left out.

| Factor | Pickups: effect (95% CI) | Trip time: change in minutes (95% CI) |
|---|---|---|
| Rain | **+8.5%** (+6.3% to +10.7%) | +0.04 (−0.07 to +0.15), not significant |
| Snow | −1.0% (−5.3% to +3.5%), not significant | +0.42 (−0.34 to +1.17), not significant |
| Holiday | +0.6% (−3.2% to +4.6%), not significant | **−0.91** (−1.16 to −0.66) |

![Weather and holiday effects](figures/weather_effects.png)

*Figure 6. Weather and holiday effects on pickups (left, percent) and average trip time (right, minutes), with 95% confidence intervals.*

**What the results mean.** Rain clearly raises demand: a rainy hour brings about 8.5% more pickups than the same zone and hour of the week normally sees. Trip times do not change measurably, so rain creates a supply problem (more riders for the same fleet), not a congestion problem. Snow had no detectable effect, but the two winters in the data were mild and had only 83 snow hours, so the interval is wide; a heavier winter could look different. Holidays do not change the number of pickups per zone-hour on average, but trips are almost a minute shorter, which fits lighter traffic.

### 4.4 Short-term demand forecasting

**Method.** For each of the 263 zones we forecast total pickups (all services) 1, 2 and 3 hours ahead with a gradient-boosted tree model (GBT) in Spark MLlib. Inputs are the current hour's pickups; pickups 1, 2 and 3 hours ago and one week ago; hour, day of week and hour of week; a holiday flag; temperature, precipitation and snow; subway entries in the previous hour; and pickups at the target hour last week. The comparison is the simple rule the proposal named: predict the count at the same hour last week. The model trains on target hours before 1 April 2025 and is tested on every zone-hour from 1 April to 30 June 2025, which is 574,392 zone-hours per horizon (263 zones × 2,184 hours). In the test period a zone-hour averages 122.9 pickups. MAE is the average absolute error in trips. MAPE is the average percentage error, over zone-hours with at least one pickup.

| Horizon | GBT MAE (trips) | Baseline MAE | Change in MAE | GBT MAPE | Baseline MAPE |
|---|---|---|---|---|---|
| 1 hour | **15.6** | 19.5 | **−19.9%** | 22.4% | 25.8% |
| 2 hours | 17.1 | 19.5 | −12.1% | 24.1% | 25.8% |
| 3 hours | 17.9 | 19.5 | −8.0% | 25.3% | 25.8% |

![Forecast error by horizon](figures/forecast_error.png)

*Figure 7. Forecast error by horizon for the GBT model (blue) and the same-hour-last-week baseline (orange): MAE in pickups per zone-hour (left) and MAPE (right). The baseline is the same at every horizon because it always uses the target hour of the previous week.*

**What the results mean.** One hour ahead, the model cuts the error by about a fifth, from 19.5 to 15.6 trips per zone-hour. Most of the gain comes from recent demand: the last few hours tell the model about today's weather, events and level, which last week's count cannot know. That information ages quickly, so the gain falls to 12% at two hours and 8% at three hours. At three hours the percentage error is almost the same as the baseline's (25.3% vs 25.8%). The gain holds in the busiest areas: in the 38 CBD zones the 1-hour MAE is 30.1 trips against 38.7 for the baseline, and in the other zones 13.2 against 16.2. An earlier, smaller test (trained on January–April 2024, tested on May 2024) gave nearly the same 1-hour result, 15.4 against 19.3, so the gain is stable across seasons. A typical error of about a fifth of demand is useful for staffing and positioning, but it is not precise enough to promise a car in every zone every hour. Percentage errors are largest in quiet zones, where a few trips make a large percentage.

### 4.5 Real-time anomaly detection

**Baseline.** For every zone and each of the 168 hours of the week, we computed the mean and standard deviation of 15-minute yellow-taxi pickup counts over the full 18 months (44,184 zone × hour-of-week rows). We used yellow because the demo stream replays yellow trips.

**Rule.** The streaming job scores each 15-minute zone window against its baseline. A window with a z-score above 3 is flagged as a **spike** at once, while the window is still open: counts only grow, so more trips cannot undo a spike. **Drops** (z below −3) and trip-time anomalies wait until the window is final, that is, until the 30-minute watermark has passed it. A coverage guard ignores windows in which the whole city has less than 20% of its normal volume, so a gap in the stream does not create false drops in every zone. Events that arrive after the watermark are counted as late in `pipeline_runs`, not silently lost.

**Tests.** In a demo replay with an injected spike, the monitor caught the spike at z = 3.31. The replay of New Year's Day 2024 is a useful natural test. At the time of writing, the stored results hold 1,173 flags from that replay: 722 pickup spikes, 68 pickup drops and 383 trip-time anomalies. 666 of the spikes fall between midnight and 6 a.m. on 1 January. For example, Central Park had 65 pickups in one 15-minute window, against a normal 1.8 for that hour of the week (z = 12.6). The monitor did what it should: it found a real, citywide surge. The test also shows a limit. The baseline knows the hour of the week but not the calendar, so every New Year's Eve will flag hundreds of zones. A baseline that knows holidays and events would separate the expected unusual from the unexpected. The coverage guard also absorbed a stray raw record dated 2002 that would otherwise have opened an empty window.

## 5. Recommendations for the agency

1. **Add drop-rate alerts to every pipeline that uses TLC data.** For each provider, service and month, record how many records each validation rule removes, and alert when a rate moves more than about one percentage point outside its 12-month range. In this project that one check found a 2025 reporting change that cut yellow volumes by up to about 6% from the month the toll started. Ask TLC to publish a change log when a vendor changes how it records times or fares.
2. **Ask TLC to define the flex-fare (app-booked) yellow trip in its data dictionary.** Trips with `payment_type` 0 tripled in the outer boroughs in 2025. Analysts need to know what these trips are and how their fare and time fields are filled, or they will misread yellow-cab trends.
3. **Evaluate congestion pricing with same-season comparisons and with for-hire trips, not taxis alone.** Full-year comparisons confuse the toll with seasonal differences between Manhattan and the rest of the city. Ride-hail is 84% of trips and carries most of the signal. Before the next review, add January–June 2023 trip data so that 2023 vs 2024 can serve as a clean year-over-year placebo.
4. **Treat the travel-time benefit as unproven until it is measured on road speeds.** Trip time by pickup zone is a weak proxy. Combine trip records with DOT traffic-speed sensors or bus GPS data and measure speeds by road segment.
5. **Plan for rain.** Rain raises pickups by about 8.5% citywide without slowing trips. Use the weather forecast to trigger curb management and taxi-stand staffing at the airports and in Midtown, and to tell fleets when to expect a surge.
6. **Use the 1-hour forecast and the anomaly monitor in operations.** The 1-hour forecast is 20% more accurate than last week's pattern, and the gain is largest in absolute terms in the CBD. Use it for curb allocation, taxi relief-stand staffing and event-day dispatch. For 3-hour planning, last week's pattern is almost as good. Add a holiday and event calendar to the anomaly baseline before using its flags as alerts.
7. **Review transit service in car-heavy outer-borough zones.** Canarsie, Co-Op City and several South and Central Bronx zones have as many car pickups as subway entries, or more. They are candidates for bus priority or a service-frequency review.

## 6. Limitations and next steps

- **No 2023 data.** The placebo test uses a fake start inside 2024, so it also compares spring with winter. Adding January–June 2023 would allow a placebo over the same calendar days, which is a stronger test.
- **Zone level, not trip level.** We count pickups by zone, so we do not see trips that enter the CBD from outside: a trip from Brooklyn to Midtown counts as a non-CBD trip. Analyses by drop-off zone or by origin and destination would measure the toll on trips *into* the zone more directly.
- **Spillovers.** Zones on the CBD border, such as Upper East Side South just north of 60th Street, may gain trips when people walk across the boundary to avoid the fee. That would make the comparison group grow and overstate the effect. Leaving out the border zones is a simple next check.
- **Equal zone weighting.** Each zone counts equally. The effect on total trips, which gives busy Midtown zones more weight, can differ.
- **Short post-period.** Six months of toll data cannot show long-run adjustment, and the January–June window leaves out summer.
- **Subway mapping.** Subway entries are assigned to the taxi zone that contains the station, and 109 zones have no station. Entries also do not show where riders go.
- **Yellow-cab measures.** Two 2025 reporting changes and the growth of flex-fare trips mean that yellow-only trends across 2024–2025 need care. The fixed cleaning rules restore volumes, but trip times and fares for vendor 7 trips and for some vendor 2 trips are now unknown.
- **Forecast scope.** The model is tested on one spring quarter. It has not been tested in winter storms or on major event days, and it does not yet produce forecast intervals.
- **Stretch goals not built.** The live MTA GTFS-Realtime feed, 311 complaint signals and vehicle repositioning suggestions remain future work. The streaming path was tested on replayed trips, not on a live feed.

---

## Appendix A. Method details

**Cleaning rules (`src/cityflow/batch/clean_trips.py`).** Each TLC service is mapped to one schema: service, pickup and drop-off time, zones, miles, duration, fare, tolls and CBD fee. A row is dropped if a zone is outside 1–263 (264 and 265 are "Unknown" and "Outside NYC"); if the duration is not in (0, 240] minutes, except a zero-duration trip with miles > 0, which is kept with an unknown duration; if miles are outside 0–200; if the fare is negative, except a negative fare with a positive total, which is kept with an unknown fare; or if the pickup is outside the file's month. The CBD fee is 0 where the column does not exist (before 2025).

**Congestion DiD (`src/cityflow/analysis/congestion_did.py`).** Zone-day panel; `metric ~ in_cbd:post + C(zone_id) + C(week)`; fixed effects absorbed by a within-transformation; standard errors clustered by zone. Trip metrics use log(trips + 1). Zones with a pre-period mean below one trip (or one subway entry) per day are dropped, based on the pre-period only. Trip time and fare use zone-days with at least one trip, and "all services" averages are weighted by trips. CBD means the MTA's list of 38 Congestion Relief Zone taxi zones.

**Weather effects (`src/cityflow/analysis/weather_effects.py`).** Zone-hour panel on a dense grid (a missing zone-hour has 0 pickups); `metric ~ rain + snow + holiday + C(zone_id):C(hour_of_week) + C(week)`; standard errors clustered by date. Only months with every service loaded, and only hours with a weather row, are used.

**Forecast (`src/cityflow/ml/forecast.py`, `src/cityflow/ml/features.py`).** Target: total pickups (all services) per zone at hour t + h, for h = 1, 2, 3, on a dense grid of 263 zones × hours. Features: current pickups; lags of 1, 2 and 3 hours and 1 week; hour, day of week and hour of week; holiday flag; temperature, precipitation and snow; subway entries in the previous hour; zone ID; and pickups at the target hour last week. Model: Spark MLlib `GBTRegressor` (50 iterations, depth 6, step size 0.1, subsampling rate 0.8). Split by target hour: training before 2025-04-01, test from April to June 2025. Baseline: pickups at the same hour one week earlier. MAE over all test rows; MAPE over test rows with actual > 0.

**Anomalies (`src/cityflow/ml/anomaly.py`, `src/cityflow/streaming/zone_demand_stream.py`).** Baseline: mean and sample standard deviation of 15-minute yellow pickups per zone × hour of week, on a dense grid. Stream: Kafka → 15-minute tumbling windows by pickup zone, 30-minute watermark, `update` output mode with upserts into `stream_zone_15min`. Spikes (z > 3) are flagged at once. Drops and trip-time anomalies are scored when the window is final, with a 20% citywide coverage guard.

## Appendix B. Reproducibility

| Step | Command |
|---|---|
| Local setup | `uv venv --python 3.12 && uv pip install -e '.[dev,geo,report]' && cp .env.example .env` |
| Tests | `pytest`; `make test-spark` (needs Java 17) |
| Start the stack (Kafka, PostgreSQL, Spark, Airflow, dashboard) | `make up` |
| Stage raw TLC files on HDFS | `make stage SERVICE=yellow START=2024-01 END=2025-06` |
| Submit a Spark job to Dataproc | `make submit JOB=cityflow.batch.clean_trips ARGS="--service yellow --year 2025 --month 6"` |
| Monthly batch pipeline | Airflow DAG `cityflow_monthly` (one month per run, 2024-01 to 2025-06, one task at a time) |
| Run one step by hand | `python -m cityflow.orchestration run-step clean_green --year 2024 --month 1` |
| Anomaly baseline | `make submit JOB=cityflow.ml.anomaly ARGS="--start 2024-01 --end 2025-06"` |
| Forecast | `make submit JOB=cityflow.ml.forecast ARGS="--eval-start 2025-04-01 --eval-end 2025-07-01"` |
| Congestion and weather analyses | `python -m cityflow.analysis.congestion_did`; `python -m cityflow.analysis.weather_effects` |
| Streaming demo | `make demo` (loads PostgreSQL, starts the stream job, replays trips, opens http://127.0.0.1:8501) |
| Report figures and headline numbers | `make figures` (writes `docs/report/figures/` and `docs/report/results.json`) |

`docs/dataproc.md` describes the cluster, IAP SSH access, the HDFS lake root and YARN cluster mode. Jobs run in cluster mode because the shared master node limits each user to 3 GB of memory. Figure 2 (`figures/report_drop_rates.png`) was made from the `pipeline_runs` and `zone_hour_demand` tables.
