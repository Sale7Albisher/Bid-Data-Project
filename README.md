# HeatWatch

Which NYC ZIP codes show unusually widespread heating and hot-water complaints? HeatWatch replays historical NYC 311 events through Kafka, counts complaints and estimates distinct reporting addresses in Spark, and stores results in MongoDB for Streamlit.

## First run from a clean clone (Windows)

Use the repository root containing build.sbt. Install JDK 17, IntelliJ with the Scala plugin and sbt support, Python 3.11 or 3.12, MongoDB Community Server and Kafka 3.8.0. The project specifies sbt 1.10.7, Scala 2.12.18 and Spark 3.4.1. Select Java 17 for the project and the sbt JVM. sbt downloads Spark dependencies.

### 1. Get the input

Run in PowerShell. The downloader creates data/heat_history.csv. Skip the last command if you have already copied the same normalized snapshot there.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe download_history.py
```

The script requests 2025 HPD HEAT/HOT WATER complaints from [NYC Open Data](https://data.cityofnewyork.us/d/erm2-nwe9) in creation order, drops repeated IDs and invalid locations, and hashes each ZIP and normalized address. Hashing provides pseudonymization. Public records may change. To reproduce an exact snapshot, privately share the same input file with collaborators.

### 2. Start MongoDB

Use a running local MongoDB server on localhost:27017. Compass is an optional viewer. If installed as a stopped Windows service named MongoDB, use elevated PowerShell to run `Start-Service MongoDB`. Otherwise start your installed server normally. No database dump or manual collection creation is required.

Scala and Streamlit both default to mongodb://localhost:27017 and use the heatwatch database. Each teammate can work independently. For a different server set MONGODB_URI in the environment of both IntelliJ and Streamlit before launch. For an alternative Kafka broker set KAFKA_BROKER for sbt. Never commit credentials. A shared database shows the newest run across all users.

### 3. Build and populate the evaluation page

Open the root folder in IntelliJ. Run each line separately in the sbt shell. Kafka is unnecessary for these jobs. The first run may take longer while sbt downloads dependencies.

```text
reload
compile
runMain HeatWatch accuracy
runMain heatwatch.analytics.HeatWatchBenchmark data/heat_history.csv
```

Accuracy writes exact and approximate counts to hll_accuracy. The benchmark saves six measured rounds per method after warm-up to benchmark_results and a local CSV. These jobs are optional for streaming. Repeat them for new input or after clearing evaluation results. Accuracy upserts keys, so use a fresh local database instance for a changed snapshot if old ZIP-days could remain.

### 4. Start Kafka and the dashboard

For Kafka 3.8.0 in ZooKeeper mode, run these in two separate PowerShell windows if the services are stopped. Adjust C:\kafka for your installation. Start ZooKeeper first.

```powershell
Set-Location C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

```powershell
Set-Location C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

From the project root in a third PowerShell window, start Streamlit and open the printed URL.

```powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard.py
```

### 5. Stream the full dataset

In the IntelliJ sbt shell run:

```text
runMain HeatWatch live 2000
```

The producer sends up to 2,000 messages per group and waits one second between acknowledged groups. For a shorter run use `runMain HeatWatch live 250 20000` instead. Kafka must allow topic creation. Every launch creates a dedicated topic, checkpoint and run ID. The application writes progress to live_runs and per-ZIP daily results to live_daily. Overview and Alerts poll the latest run every two seconds. Before the first replay, a waiting message is expected. Spark consumes up to 10,000 messages per five-second trigger. Actual speed depends on workload. At completion, check that sent, processed and expected totals match.

## Results from the original snapshot

315,922 complaints across 365 days and 192 ZIP codes produced 36,953 reporting ZIP-days and 822 flagged ZIP-days. Mean absolute percentage error was 0.4152% with a 50% maximum. Small counts can magnify percentage errors. The included [Windows measurements](results/benchmark-heat_history-1797650975129.csv) give these medians.

| Method | Elapsed time | Largest task peak execution memory |
|---|---:|---:|
| Exact | 992.81 ms | 66.25 MiB |
| HLL++ | 878.14 ms | 33.00 MiB |

This memory metric covers the largest task in each round. Timings vary by system. The evaluation page uses locally generated MongoDB results.

## Code map

Under src/main/scala, HeatWatch.scala dispatches commands. The heatwatch package contains the following files.

| File | Responsibility |
| --- | --- |
| Replay.scala | Start the consumer before publishing, monitor the run and reconcile totals |
| config/Settings.scala | Broker, MongoDB, input file and Spark settings |
| producer/ComplaintProducer.scala | Create the topic and publish paced JSON messages |
| consumer/ComplaintStream.scala | Parse and validate Kafka records, apply event-time windows and HLL++ |
| analytics/Alerts.scala | Evaluate a ZIP's seven previous reporting days, including corrections |
| storage/MongoStore.scala | Persist progress, daily counts, flags and accuracy results |
| analytics/Accuracy.scala | Spark SQL comparison of exact and approximate counts |
| analytics/HeatWatchBenchmark.scala | Runtime, task memory and error measurements |

dashboard.py handles navigation and automatic refresh. ui/database.py reads MongoDB, ui/common.py shares display components, and ui/overview.py, ui/alerts.py and ui/accuracy.py and ui/benchmark.py render individual pages.

## What the numbers mean

The producer counts acknowledged sends. Spark counts reports and estimates distinct addresses with HyperLogLog++ (relative standard deviation 0.05). Its two-hour watermark follows the maximum event time. The 24-hour windows slide hourly. Only midnight windows are published so daily totals count each event once. The input has local New York wall-clock timestamps without offsets. Spark uses a neutral UTC timeline to preserve these calendar labels across clock changes. This treats each reporting day as 24 nominal hours and cannot distinguish repeated local times in autumn.

For each nonempty Spark micro-batch, MongoStore reads live_daily for the current run and affected ZIP codes. Alerts.scala uses a Spark SQL FULL OUTER JOIN on ZIP and day to retain prior history, include new days and replace partial totals. The stream supplies cumulative totals. Adding them to stored values would double-count reports.

The SQL window partitions by ZIP and orders by day. ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING excludes the day under evaluation. Filtering after the window calculation preserves the baseline. The sink upserts changed rows and any following seven reporting days affected by a correction.

 A flag requires seven earlier days with reports in that ZIP, at least ten estimated reporting addresses and at least twice the previous seven-day reporting average. Days with zero reports are skipped. One report can arrive late and change later baselines. The latest day can be incomplete, particularly with a replay limit. Flags are signals to investigate, not confirmed outages.

The dashboard reads heatwatch.live_runs and heatwatch.live_daily. It never mixes earlier replay data with the current run. MongoDB writes are per document, so counters can briefly differ while a batch is being saved. The old daily_history and demo collections are untouched. Optional environment settings are KAFKA_BROKER (localhost:9092) and MONGODB_URI (mongodb://localhost:27017). Set them consistently in IntelliJ and PowerShell when overriding defaults.

## Scope

Each launch is a fresh historical replay. MongoDB holds the run history. Each nonempty batch loads affected ZIP histories through the driver. This adds database reads and Spark SQL processing time as the run grows. Restarting after interruption begins again and does not restore a partially completed alert history. A forced shutdown may leave the old run marked active until another begins. Run-specific Kafka topics, checkpoints and MongoDB rows accumulate. The dashboard reads all ZIP-days for the latest run. This design targets a local course demonstration.
