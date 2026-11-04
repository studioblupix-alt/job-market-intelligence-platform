# Course Book: From Data Engineer to Data & AI Engineer

This is your complete, self-guided course. It takes you from where you are today to a finished portfolio project and job applications, step by step, without needing anyone to guide you.

**The project:** Job Market Intelligence Platform. It collects job postings, processes them on Databricks (Bronze, Silver, Gold), enriches them with an LLM, makes them searchable with Elasticsearch, answers questions with a RAG assistant, and runs in production on Azure.

**The flow:** Data sources → Databricks lakehouse → LLM enrichment → Vector search → API → RAG assistant → Production on Azure → Goal: Data & AI Engineer abroad.

## How to use this book

There are 10 steps and 54 lessons. Do them in order, because every lesson uses what you built before. Each lesson tells you what to learn, what to build, how to know you are done, what to upload to GitHub, and your project progress percentage.

Session counts are minimum estimates of 2-hour sessions. Taking 1.5 to 2 times longer is normal, especially when work is busy. Understanding matters more than speed.

## Your daily 2-hour routine

First 10 minutes: read yesterday's LEARNING_LOG entry and today's lesson. Next 80 minutes: learn and build. Next 20 minutes: upload your work to GitHub and write today's log entry (what you did, what broke, how you fixed it). Last 10 minutes: decide exactly what you will do next session.

Once a week, solve 3 SQL problems on DataLemur or LeetCode to keep SQL sharp.

## Three rules

Never use company code, data, configs or names in this project. Build everything from public or sample data. Never put passwords, tokens or keys in code or GitHub; use environment variables and Key Vault. Finish one learning resource before starting another.

## When you get stuck

Read the error message from the last line upward; the real cause is usually near the end. Search the exact error text online. Check the official documentation for the function you used. Search Stack Overflow and the Databricks Community forum. Ask a colleague; most people like explaining. If you are still stuck after 45 minutes, write the problem in your log, move on, and come back fresh the next day.

## Files in this kit

Day01_How_Spark_Runs, Day02_Bronze_Ingestion and Day03_Silver_Cleaning are ready-made notebooks for lessons 2 to 4. jobs_batch_01.json and companies.csv are used from lesson 3. jobs_batch_02.json (updates, new jobs and job descriptions) and companies_batch_02.csv (company changes) are used in lessons 14, 15 and 37. COURSE.md is this same book as a plain file you can keep in your GitHub repo and read anywhere.

# Step 1: Start and Spark basics
*Weeks 1–2 · Architecture: Lakehouse: Bronze and Silver*

### Lesson 1: Set up your workspace and portfolio
*1 session · Project progress after this lesson: 1%*

**Learn:** What a portfolio repository is and how it will grow. Look around Databricks Free Edition: Workspace, Catalog, Compute, Workflows.

**Build:** Create a free GitHub account and a public repo named job-market-intelligence-platform. Add a README (one paragraph about the goal) and folders: notebooks/, data/, docs/. Add an empty LEARNING_LOG.md. Import this Course Book and run the progress tracker setup cell.

**Done when:** Your repo is public and the tracker shows lesson 1 as done.

**GitHub:** upload your work with the commit message `Initial project structure`.

**Tracker:** in the Databricks Course Book, run `mark_done(1)`.

### Lesson 2: How Spark runs (Day01 notebook)
*1 session · Project progress after this lesson: 2%*

**Learn:** Driver and executors, partitions, transformations vs actions, lazy evaluation, narrow vs wide transformations, shuffles, reading explain() plans.

**Build:** Run Day01_How_Spark_Runs and complete all three exercises.

**Done when:** You can explain in your own words what a shuffle is and why it is expensive.

**GitHub:** upload your work with the commit message `Day 1: Spark fundamentals`.

**Tracker:** in the Databricks Course Book, run `mark_done(2)`.

### Lesson 3: Source ready and Bronze ingestion (Day02 notebook)
*2 sessions · Project progress after this lesson: 5%*

**Learn:** Unity Catalog levels (catalog, schema, table, volume), explicit schemas, nested JSON, read modes, corrupt records, audit columns.

**Build:** Run Day02_Bronze_Ingestion with jobs_batch_01.json and companies.csv. Do all exercises.

**Done when:** bronze_jobs, bronze_jobs_rejected and bronze_companies exist and the counts make sense.

**GitHub:** upload your work with the commit message `Bronze layer: jobs and companies`.

**Tracker:** in the Databricks Course Book, run `mark_done(3)`.

### Lesson 4: Silver cleaning and integration (Day03 notebook)
*2 sessions · Project progress after this lesson: 7%*

**Learn:** Deduplication with window functions, string cleaning, regex, safe date parsing, arrays, broadcast joins, the duplicate join trap.

**Build:** Run Day03_Silver_Cleaning and do all exercises, including Exercise 3 (keep the newest company version).

**Done when:** silver_jobs has one row per job_id and no unknown countries.

**GitHub:** upload your work with the commit message `Silver layer: cleaned and integrated jobs`.

**Tracker:** in the Databricks Course Book, run `mark_done(4)`.

### Lesson 5: Document what you built
*1 session · Project progress after this lesson: 8%*

**Learn:** Why documentation matters to recruiters. How to draw a simple architecture diagram.

**Build:** Draw your architecture so far (Sources, Landing, Bronze, Silver) in draw.io or Excalidraw and add the image to docs/. Update the README: what works, what you learned. Write your first LEARNING_LOG entry.

**Done when:** Someone who opens your repo understands the project in 1 minute.

**GitHub:** upload your work with the commit message `Docs: architecture v1 and README update`.

**Tracker:** in the Databricks Course Book, run `mark_done(5)`.

# Step 2: PySpark in depth
*Weeks 3–5 · Architecture: Lakehouse: Silver*

### Lesson 6: DataFrame essentials drill
*1 session · Project progress after this lesson: 9%*

**Learn:** select, filter, withColumn, when/otherwise, cast, isNull, coalesce, fillna, distinct, orderBy, limit. Read the PySpark DataFrame API guide in the official Spark docs.

**Build:** New notebook Day06_Practice on silver_jobs. Answer 10 questions in PySpark: remote jobs per country, jobs with no salary, jobs per seniority, newest 20 jobs, jobs mentioning kafka, average salary_max for Senior in GB, etc.

**Done when:** All 10 questions answered without looking anything up twice.

**GitHub:** upload your work with the commit message `Practice: DataFrame essentials`.

**Tracker:** in the Databricks Course Book, run `mark_done(6)`.

### Lesson 7: Joins in depth
*1 session · Project progress after this lesson: 10%*

**Learn:** inner, left, right, full, left_semi, left_anti joins. Join keys with different names. Why joins duplicate rows.

**Build:** Find jobs whose company_id is not in companies (left_anti). Find companies with no jobs. Show how many jobs each industry has. Write each answer in PySpark and in SQL.

**Done when:** You can explain when to use left_anti and left_semi.

**GitHub:** upload your work with the commit message `Practice: joins`.

**Tracker:** in the Databricks Course Book, run `mark_done(7)`.

### Lesson 8: Aggregations and window functions
*2 sessions · Project progress after this lesson: 11%*

**Learn:** groupBy with multiple aggregations, rank vs dense_rank vs row_number, lag/lead, running totals, partitionBy and orderBy in windows.

**Build:** Top 3 skills per country. Weekly job count per country with week-over-week change using lag. Highest-paying job per company.

**Done when:** You can write a window function from memory, in both PySpark and SQL.

**GitHub:** upload your work with the commit message `Practice: window functions`.

**Tracker:** in the Databricks Course Book, run `mark_done(8)`.

### Lesson 9: Refactor Silver into reusable functions
*2 sessions · Project progress after this lesson: 12.5%*

**Learn:** Clean code in PySpark: small functions that take and return a DataFrame, df.transform(), constants, docstrings.

**Build:** Move the Silver logic into functions (clean_title, standardise_country, parse_salary, parse_dates, clean_skills, dedupe_latest) in a file src/silver_transforms.py in your workspace and import it in the notebook. Rebuild silver_jobs and check the result is identical.

**Done when:** The Silver notebook is short and readable; logic lives in functions.

**GitHub:** upload your work with the commit message `Refactor: Silver transforms as functions`.

**Tracker:** in the Databricks Course Book, run `mark_done(9)`.

### Lesson 10: Performance basics
*2 sessions · Project progress after this lesson: 14%*

**Learn:** Partitions, repartition vs coalesce, shuffle cost, broadcast joins, data skew and salting, Adaptive Query Execution (AQE), caching. Read the Spark SQL performance tuning page in the official docs.

**Build:** Create a skewed dataset (most rows with one key), join it, and read the plan. Fix it with broadcast and with salting. Note timings and plans in your log. Free Edition is serverless, so use explain() and the query profile instead of the classic Spark UI.

**Done when:** You can explain skew and two ways to fix it.

**GitHub:** upload your work with the commit message `Experiments: performance and skew`.

**Tracker:** in the Databricks Course Book, run `mark_done(10)`.

### Lesson 11: Spark SQL parity and SQL practice
*1 session · Project progress after this lesson: 15%*

**Learn:** CTEs, window functions in SQL, temp views, how SQL and PySpark compile to the same plan.

**Build:** Rewrite the Silver steps as one SQL notebook using CTEs. Solve 3 medium SQL problems on DataLemur or LeetCode.

**Done when:** Same row counts from the SQL version and the PySpark version.

**GitHub:** upload your work with the commit message `Silver logic in Spark SQL`.

**Tracker:** in the Databricks Course Book, run `mark_done(11)`.

### Lesson 12: Step 2 wrap-up
*1 session · Project progress after this lesson: 16%*

**Learn:** How to write a short technical LinkedIn post.

**Build:** Update README and LEARNING_LOG. Write LinkedIn post #1: what you built and one thing you learned (for example, the duplicate join trap).

**Done when:** Post published, repo updated.

**GitHub:** upload your work with the commit message `Docs: Step 2 summary`.

**Tracker:** in the Databricks Course Book, run `mark_done(12)`.

# Step 3: Delta Lake, Gold and real data
*Weeks 6–8 · Architecture: Sources, ingestion, Gold, Power BI*

### Lesson 13: Delta Lake internals
*1 session · Project progress after this lesson: 17%*

**Learn:** Transaction log, ACID, DESCRIBE HISTORY, DESCRIBE DETAIL, time travel (VERSION AS OF), RESTORE, OPTIMIZE, liquid clustering. Read the Delta Lake docs on Databricks.

**Build:** Make three changes to a copy of silver_jobs (update, delete, insert). Use history and time travel to see each version. Restore the first version.

**Done when:** You can explain how Delta knows which files belong to a version.

**GitHub:** upload your work with the commit message `Delta Lake: history and time travel`.

**Tracker:** in the Databricks Course Book, run `mark_done(13)`.

### Lesson 14: Incremental loads with MERGE and schema evolution
*2 sessions · Project progress after this lesson: 19%*

**Learn:** MERGE INTO (upsert): WHEN MATCHED UPDATE, WHEN NOT MATCHED INSERT. Schema evolution (mergeSchema). Idempotency: running twice gives the same result.

**Build:** Upload jobs_batch_02.json to the jobs folder. It has 200 updated jobs, 800 new jobs and a NEW column: description. Append it to Bronze with schema evolution. Change Silver from overwrite to MERGE by job_id, keeping the newest ingested_at. Run it twice and confirm nothing changes the second time.

**Done when:** silver_jobs has about 3,800 rows, descriptions for new jobs, and a rerun changes nothing.

**GitHub:** upload your work with the commit message `Incremental Silver with MERGE`.

**Tracker:** in the Databricks Course Book, run `mark_done(14)`.

### Lesson 15: Slowly Changing Dimension Type 2
*2 sessions · Project progress after this lesson: 20.5%*

**Learn:** SCD Type 1 vs Type 2. Columns: valid_from, valid_to, is_current. Why history matters for reporting.

**Build:** Build dim_company as SCD Type 2. Load companies.csv, then companies_batch_02.csv (12 companies changed size, 5 are new). Expire old rows and insert new versions.

**Done when:** Changed companies have two rows; only one is_current = true.

**GitHub:** upload your work with the commit message `Gold: dim_company SCD Type 2`.

**Tracker:** in the Databricks Course Book, run `mark_done(15)`.

### Lesson 16: Real data from a public API
*2 sessions · Project progress after this lesson: 23%*

**Learn:** REST APIs, HTTP requests in Python (requests library), pagination, rate limits, API terms of use, saving raw responses by date.

**Build:** Write a Python script that calls a free jobs API (for example Remotive, which has a public jobs endpoint; read and follow its terms and attribution rules) and saves raw JSON as jobs/YYYY-MM-DD/file.json in your volume. If Databricks Free Edition blocks outbound internet, run the script on your laptop and upload the file. Map the real fields to your Bronze schema in a new source.

**Done when:** Real jobs appear in Bronze with source_system = 'remotive'.

**GitHub:** upload your work with the commit message `Ingestion: real job API source`.

**Tracker:** in the Databricks Course Book, run `mark_done(16)`.

### Lesson 17: Incremental file ingestion with Auto Loader
*1 session · Project progress after this lesson: 25%*

**Learn:** Auto Loader (cloudFiles), checkpoints, trigger availableNow, how it remembers which files were already loaded.

**Build:** Replace spark.read for jobs with Auto Loader writing to bronze_jobs. Add a new file and run again: only the new file is loaded.

**Done when:** Second run loads only the new file.

**GitHub:** upload your work with the commit message `Bronze with Auto Loader`.

**Tracker:** in the Databricks Course Book, run `mark_done(17)`.

### Lesson 18: Gold layer and data modeling
*2 sessions · Project progress after this lesson: 27.5%*

**Learn:** Star schema: facts and dimensions, bridge tables for many-to-many, date dimension. Read about dimensional modeling (Kimball).

**Build:** Build fact_job_posting, dim_company (from lesson 15), dim_skill, bridge_job_skill, dim_date. Then two aggregate tables: gold_skill_demand_weekly and gold_salary_by_country_seniority.

**Done when:** You can answer 'top skills in Germany last month' with one simple query on Gold.

**GitHub:** upload your work with the commit message `Gold: star schema and aggregates`.

**Tracker:** in the Databricks Course Book, run `mark_done(18)`.

### Lesson 19: Power BI dashboard
*1 session · Project progress after this lesson: 29%*

**Learn:** Connecting Power BI to Databricks (SQL warehouse connection) or exporting Gold tables. Good dashboard design.

**Build:** Build one dashboard page: skill demand trend, salary by country and seniority, jobs by country. Save screenshots to docs/.

**Done when:** Dashboard screenshots are in the repo.

**GitHub:** upload your work with the commit message `Dashboard: job market insights`.

**Tracker:** in the Databricks Course Book, run `mark_done(19)`.

### Lesson 20: Step 3 wrap-up
*1 session · Project progress after this lesson: 30%*

**Learn:** Explaining a pipeline end to end in 2 minutes.

**Build:** Update the architecture diagram and README. LinkedIn post #2 with a dashboard screenshot.

**Done when:** Repo shows a full Bronze to Gold pipeline on real data.

**GitHub:** upload your work with the commit message `Docs: Step 3 summary`.

**Tracker:** in the Databricks Course Book, run `mark_done(20)`.

# Step 4: Production-style pipeline
*Weeks 9–11 · Architecture: Lakehouse and orchestration*

### Lesson 21: Design your metadata-driven framework
*1 session · Project progress after this lesson: 31.5%*

**Learn:** Config-driven pipelines: one generic code path, many sources described as configuration. Compare with how your framework at work behaves (concepts only, never copy work code).

**Build:** Write docs/framework_design.md. Design a config table: source_name, source_path, file_format, schema (JSON), target_table, load_type (append/merge), merge_keys, is_active.

**Done when:** The design doc explains how a new source is added without writing new code.

**GitHub:** upload your work with the commit message `Design: metadata-driven framework`.

**Tracker:** in the Databricks Course Book, run `mark_done(21)`.

### Lesson 22: Build the framework
*3 sessions · Project progress after this lesson: 34.5%*

**Learn:** Reading config with Spark, looping over sources, error handling (try/except per source), run IDs, audit logging.

**Build:** Create the config table with your three sources (sample jobs, real API jobs, companies). Write ingest_source(config) that reads, adds audit columns and writes to Bronze. Write an audit table: run_id, source_name, rows_read, rows_written, rows_rejected, status, started_at, finished_at.

**Done when:** Adding a new source means inserting one config row, nothing else.

**GitHub:** upload your work with the commit message `Framework: config-driven Bronze ingestion`.

**Tracker:** in the Databricks Course Book, run `mark_done(22)`.

### Lesson 23: Data quality rules
*2 sessions · Project progress after this lesson: 37%*

**Learn:** Data quality dimensions: completeness, uniqueness, validity, freshness. Quarantine vs fail the pipeline. Optional: Delta Live Tables / Lakeflow expectations or Great Expectations.

**Build:** Add rules to config: not_null columns, unique keys, accepted values, minimum row count. Failed rows go to a quarantine table. Results go to a dq_results table.

**Done when:** A bad file is caught, logged and quarantined, and the pipeline continues.

**GitHub:** upload your work with the commit message `Framework: data quality checks`.

**Tracker:** in the Databricks Course Book, run `mark_done(23)`.

### Lesson 24: Orchestration with Databricks Workflows
*1 session · Project progress after this lesson: 39%*

**Learn:** Jobs, tasks, dependencies, parameters (widgets), retries, schedules, failure notifications.

**Build:** Create one job: bronze, then silver, then gold tasks, scheduled daily, with a retry and an email on failure.

**Done when:** The job runs on schedule; you received a test failure email.

**GitHub:** upload your work with the commit message `Orchestration: daily workflow`.

**Tracker:** in the Databricks Course Book, run `mark_done(24)`.

### Lesson 25: Testing your code
*2 sessions · Project progress after this lesson: 41%*

**Learn:** Unit tests with pytest, testing PySpark functions with small DataFrames, what to test and what not to.

**Build:** Write tests for parse_salary, parse_dates, clean_title and dedupe_latest. Run them in Databricks with pytest from a notebook, or on your laptop after installing Java, pyspark and pytest.

**Done when:** At least 10 tests pass.

**GitHub:** upload your work with the commit message `Tests: Silver transforms`.

**Tracker:** in the Databricks Course Book, run `mark_done(25)`.

### Lesson 26: Step 4 wrap-up
*1 session · Project progress after this lesson: 42%*

**Learn:** Telling the story of a framework in an interview: problem, design, result.

**Build:** Add a framework section and diagram to the README. LinkedIn post #3.

**Done when:** Your flagship piece is documented.

**GitHub:** upload your work with the commit message `Docs: framework`.

**Tracker:** in the Databricks Course Book, run `mark_done(26)`.

# Step 5: Streaming
*Weeks 12–13 · Architecture: Ingestion: streaming*

### Lesson 27: Streaming basics
*2 sessions · Project progress after this lesson: 45%*

**Learn:** Structured Streaming model, sources and sinks, checkpoints, triggers, exactly-once. On serverless (Free Edition), use trigger availableNow.

**Build:** Write a simulator notebook that drops a small JSON file of new job events (posted, updated, closed) into events/ every few seconds. Read it with Auto Loader as a stream into bronze_job_events.

**Done when:** Stopping and restarting the stream never loads an event twice.

**GitHub:** upload your work with the commit message `Streaming: job events into Bronze`.

**Tracker:** in the Databricks Course Book, run `mark_done(27)`.

### Lesson 28: Stateful streaming
*1 session · Project progress after this lesson: 47%*

**Learn:** Event time vs processing time, windows, watermarks, late data, foreachBatch with MERGE.

**Build:** Count events per country per 10-minute window with a watermark. Use foreachBatch to MERGE closed-job events into silver_jobs (set is_active = false).

**Done when:** Closed jobs are marked inactive in Silver.

**GitHub:** upload your work with the commit message `Streaming: windows and foreachBatch`.

**Tracker:** in the Databricks Course Book, run `mark_done(28)`.

### Lesson 29: Event Hubs and Kafka concepts
*1 session · Project progress after this lesson: 48%*

**Learn:** Topics, partitions, offsets, consumer groups. Azure Event Hubs is Kafka-compatible. Read the Confluent Developer intro course.

**Build:** Write docs/streaming_design.md: how your simulator would be replaced by Event Hubs in production.

**Done when:** You can explain partitions and offsets.

**GitHub:** upload your work with the commit message `Docs: streaming design`.

**Tracker:** in the Databricks Course Book, run `mark_done(29)`.

# Step 6: API, Docker and Azure
*Weeks 14–17 · Architecture: Serving: FastAPI, platform: Azure*

### Lesson 30: Python for engineering and Git on your laptop
*2 sessions · Project progress after this lesson: 50%*

**Learn:** VS Code, virtual environments, project structure, logging, configuration with environment variables, Git command line: clone, branch, commit, push, pull request.

**Build:** Clone your repo to your laptop. From now on, work in branches and merge with pull requests, even alone.

**Done when:** Your last change came in through a pull request.

**GitHub:** upload your work with the commit message `Setup: local development`.

**Tracker:** in the Databricks Course Book, run `mark_done(30)`.

### Lesson 31: Build a FastAPI service
*2 sessions · Project progress after this lesson: 53%*

**Learn:** REST basics, FastAPI routes, Pydantic models, query parameters, pagination. Follow the official FastAPI tutorial.

**Build:** Create api/ with endpoints: /health, /jobs (filter by country, skill, seniority, with pagination), /skills/top, /salaries. Read Gold data with the Databricks SQL connector using a personal access token kept in an environment variable (never in code).

**Done when:** The interactive docs page at /docs works and returns real data.

**GitHub:** upload your work with the commit message `API: FastAPI on Gold tables`.

**Tracker:** in the Databricks Course Book, run `mark_done(31)`.

### Lesson 32: API quality
*1 session · Project progress after this lesson: 55%*

**Learn:** Input validation, error responses, API key authentication, testing with FastAPI TestClient.

**Build:** Add an API key check, clear error messages and 8 API tests.

**Done when:** Tests pass; requests without a key are rejected.

**GitHub:** upload your work with the commit message `API: auth, errors and tests`.

**Tracker:** in the Databricks Course Book, run `mark_done(32)`.

### Lesson 33: Docker
*1 session · Project progress after this lesson: 57%*

**Learn:** Images, containers, Dockerfile, ports, environment variables, docker compose. Follow Docker's official getting-started guide.

**Build:** Write a Dockerfile for the API and a docker-compose.yml. Run the API in a container.

**Done when:** The API runs with one docker compose up command.

**GitHub:** upload your work with the commit message `Docker: containerised API`.

**Tracker:** in the Databricks Course Book, run `mark_done(33)`.

### Lesson 34: Deploy on Azure
*3 sessions · Project progress after this lesson: 59.5%*

**Learn:** Azure basics: subscription, resource group, budget alerts, Container Registry, Container Apps, Key Vault, managed identity. Use Microsoft Learn modules.

**Build:** First create a budget alert. Push your image to Azure Container Registry, deploy to Azure Container Apps, store the Databricks token in Key Vault. Test it, take screenshots, then delete the resource group to stop costs.

**Done when:** Your API worked on a public Azure URL, and resources are deleted afterwards.

**GitHub:** upload your work with the commit message `Deploy: API on Azure Container Apps`.

**Tracker:** in the Databricks Course Book, run `mark_done(34)`.

### Lesson 35: Step 6 wrap-up
*1 session · Project progress after this lesson: 60%*

**Learn:** Explaining serving and deployment choices.

**Build:** README: API section with screenshots and the deployment steps. LinkedIn post #4.

**Done when:** Repo documents how to run and deploy the API.

**GitHub:** upload your work with the commit message `Docs: API and deployment`.

**Tracker:** in the Databricks Course Book, run `mark_done(35)`.

# Step 7: LLM enrichment and search
*Weeks 18–21 · Architecture: Silver, Gold, Elasticsearch*

### Lesson 36: LLM fundamentals and your first API call
*1 session · Project progress after this lesson: 61.5%*

**Learn:** Tokens, context window, temperature, hallucination, cost per token, structured JSON outputs. Read your LLM provider's prompt engineering guide.

**Build:** Get access to one LLM: Azure OpenAI, another provider's API with a small budget, or the AI functions in your Databricks workspace if available. From Python, send one job description and get back JSON with skills, years_experience, visa_sponsorship.

**Done when:** You reliably get valid JSON back.

**GitHub:** upload your work with the commit message `AI: first LLM extraction`.

**Tracker:** in the Databricks Course Book, run `mark_done(36)`.

### Lesson 37: LLM enrichment pipeline
*3 sessions · Project progress after this lesson: 65%*

**Learn:** Batch LLM calls, retries, validating LLM output against a schema, cost control, processing only new or changed text (content hash).

**Build:** Build silver_jobs_enriched: for each job with a description, extract skills, years_experience, visa_sponsorship (yes/no/unknown) and salary if mentioned. Store a hash of the description so unchanged jobs are never sent again. Log tokens used per run.

**Done when:** A rerun sends zero LLM calls; enriched fields look right on 20 spot checks.

**GitHub:** upload your work with the commit message `AI: LLM enrichment in Silver`.

**Tracker:** in the Databricks Course Book, run `mark_done(37)`.

### Lesson 38: Embeddings pipeline
*2 sessions · Project progress after this lesson: 67.5%*

**Learn:** What embeddings are, chunking strategies, embedding models, incremental embedding by content hash.

**Build:** Build gold_job_chunks: job_id, chunk_id, chunk_text, embedding, content_hash. Remove personal data (emails and phone numbers) before embedding. Only new or changed jobs get embedded.

**Done when:** Embeddings exist for all active jobs; a rerun embeds nothing new.

**GitHub:** upload your work with the commit message `AI: incremental embeddings`.

**Tracker:** in the Databricks Course Book, run `mark_done(38)`.

### Lesson 39: Elasticsearch basics
*2 sessions · Project progress after this lesson: 70%*

**Learn:** Indexes, mappings, text vs keyword fields, analyzers, queries, aggregations, dense_vector fields. Use the official Elastic documentation.

**Build:** Run Elasticsearch locally with Docker (add it to your docker-compose). Create an index mapping and bulk-load jobs and embeddings from Gold. Try keyword queries and aggregations.

**Done when:** You can search 'kafka berlin' and get sensible results.

**GitHub:** upload your work with the commit message `Search: Elasticsearch index`.

**Tracker:** in the Databricks Course Book, run `mark_done(39)`.

### Lesson 40: Hybrid search and index freshness
*2 sessions · Project progress after this lesson: 72%*

**Learn:** kNN vector search, BM25 keyword search, combining both, filters. Keeping the index in sync with Gold: upserts and deletes.

**Build:** Add /search to your API with keyword, vector and hybrid modes. Add a sync job that updates changed jobs and removes closed ones from the index.

**Done when:** Closed jobs disappear from search after the sync runs.

**GitHub:** upload your work with the commit message `Search: hybrid search endpoint`.

**Tracker:** in the Databricks Course Book, run `mark_done(40)`.

# Step 8: RAG assistant and evaluation
*Weeks 22–25 · Architecture: Serving and AI: RAG assistant*

### Lesson 41: RAG from scratch
*2 sessions · Project progress after this lesson: 75.5%*

**Learn:** Retrieve, then generate. Prompt construction with context, citing sources, saying 'I don't know' when context is missing.

**Build:** Add /ask to the API: question, hybrid search for the top results, prompt with those jobs, answer with job_id citations. Build it with plain Python first, no framework.

**Done when:** Answers cite real job_ids and refuse when nothing relevant is found.

**GitHub:** upload your work with the commit message `AI: RAG assistant v1`.

**Tracker:** in the Databricks Course Book, run `mark_done(41)`.

### Lesson 42: Evaluation
*3 sessions · Project progress after this lesson: 79%*

**Learn:** Retrieval metrics (hit rate), answer correctness, faithfulness, LLM-as-judge, test sets. Optional: the Ragas library.

**Build:** Write 30 to 50 test questions whose answers you can check from Gold tables. Measure retrieval hit rate and answer correctness. Save results in docs/evaluation.md.

**Done when:** You have numbers that describe how good your assistant is.

**GitHub:** upload your work with the commit message `AI: evaluation report v1`.

**Tracker:** in the Databricks Course Book, run `mark_done(42)`.

### Lesson 43: Improve with evidence
*1 session · Project progress after this lesson: 81%*

**Learn:** Chunk size, top-k, reranking, prompt changes. Change one thing at a time.

**Build:** Try three improvements, rerun the evaluation after each, and keep a results table.

**Done when:** Your results table shows which change helped and by how much.

**GitHub:** upload your work with the commit message `AI: evaluation-driven improvements`.

**Tracker:** in the Databricks Course Book, run `mark_done(43)`.

### Lesson 44: Agent with tool calling
*2 sessions · Project progress after this lesson: 83.5%*

**Learn:** Tool calling, agent loops, step limits, logging every step (tracing). Read about MCP (Model Context Protocol).

**Build:** Build an agent with tools search_jobs and salary_stats that call your API. Limit it to 5 steps. Log each tool call.

**Done when:** The agent answers multi-step questions like 'compare remote data jobs in DE and NL and their salaries'.

**GitHub:** upload your work with the commit message `AI: agent with tools`.

**Tracker:** in the Databricks Course Book, run `mark_done(44)`.

### Lesson 45: Guardrails, privacy and cost
*1 session · Project progress after this lesson: 84%*

**Learn:** Prompt injection, off-topic questions, personal data, rate limits, caching repeated questions.

**Build:** Add input checks, a cache for repeated questions and a daily cost limit. Update README and LinkedIn post #5.

**Done when:** Personal data never reaches the LLM; costs are capped.

**GitHub:** upload your work with the commit message `AI: guardrails and cost control`.

**Tracker:** in the Databricks Course Book, run `mark_done(45)`.

# Step 9: Production hardening
*Weeks 26–29 · Architecture: Platform and operations*

### Lesson 46: Databricks Asset Bundles
*2 sessions · Project progress after this lesson: 87%*

**Learn:** Deploying Databricks jobs as code, databricks.yml, dev and prod targets, the Databricks CLI. Connect your personal repo with Databricks Git folders (personal workspace only, never your work workspace).

**Build:** Define your workflow and notebooks in a bundle with dev and prod targets. Deploy to dev from the CLI.

**Done when:** One command deploys the whole pipeline.

**GitHub:** upload your work with the commit message `Platform: Databricks Asset Bundles`.

**Tracker:** in the Databricks Course Book, run `mark_done(46)`.

### Lesson 47: CI/CD with GitHub Actions
*2 sessions · Project progress after this lesson: 90%*

**Learn:** Workflows, triggers, secrets, jobs and steps, environments with approval.

**Build:** On every pull request: run linting (ruff) and all tests. On merge to main: deploy the bundle to dev. Deploy to prod only after manual approval.

**Done when:** A pull request with a failing test cannot be merged.

**GitHub:** upload your work with the commit message `Platform: CI/CD pipeline`.

**Tracker:** in the Databricks Course Book, run `mark_done(47)`.

### Lesson 48: Infrastructure as code with Terraform
*2 sessions · Project progress after this lesson: 92%*

**Learn:** Providers, resources, variables, state, plan, apply, destroy. Use HashiCorp's official Azure tutorials.

**Build:** Create the resource group, container registry, container app and key vault with Terraform. Apply, test, then destroy.

**Done when:** Your whole Azure setup is created and destroyed with two commands.

**GitHub:** upload your work with the commit message `Platform: Terraform for Azure`.

**Tracker:** in the Databricks Course Book, run `mark_done(48)`.

### Lesson 49: Monitoring and cost
*1 session · Project progress after this lesson: 94%*

**Learn:** What to monitor: job failures, data freshness, row counts, API errors and latency, LLM tokens, cloud cost.

**Build:** Build a monitoring dashboard from your audit and dq_results tables. Add a freshness alert. Write docs/runbook.md: what to do when each alert fires.

**Done when:** You would notice a broken pipeline within a day.

**GitHub:** upload your work with the commit message `Platform: monitoring and runbook`.

**Tracker:** in the Databricks Course Book, run `mark_done(49)`.

# Step 10: Finish and apply
*Weeks 30–32 · Architecture: Whole architecture complete*

### Lesson 50: Final README and design decisions
*1 session · Project progress after this lesson: 95.5%*

**Learn:** Architecture Decision Records (ADRs): short notes on why you chose X over Y.

**Build:** Final architecture diagram, how to run, results and screenshots. Write 5 ADRs in docs/decisions/ (for example: why Delta, why hybrid search, why Elasticsearch).

**Done when:** A recruiter understands your project in 2 minutes.

**GitHub:** upload your work with the commit message `Docs: final README and ADRs`.

**Tracker:** in the Databricks Course Book, run `mark_done(50)`.

### Lesson 51: Demo video
*1 session · Project progress after this lesson: 96.5%*

**Learn:** Showing a system clearly: problem, architecture, live demo, results.

**Build:** Record a 3 to 5 minute demo video and link it in the README.

**Done when:** Video is linked and under 5 minutes.

**GitHub:** upload your work with the commit message `Docs: demo video`.

**Tracker:** in the Databricks Course Book, run `mark_done(51)`.

### Lesson 52: Databricks certification
*4 sessions · Project progress after this lesson: 98%*

**Learn:** Exam guide for Databricks Certified Data Engineer Associate, Databricks Academy courses, practice exams.

**Build:** Study the exam guide topics you have not covered, do practice tests, book and pass the exam.

**Done when:** Certificate added to LinkedIn.

**GitHub:** upload your work with the commit message `Docs: certification badge`.

**Tracker:** in the Databricks Course Book, run `mark_done(52)`.

### Lesson 53: Interview preparation
*3 sessions · Project progress after this lesson: 99%*

**Learn:** SQL rounds, PySpark questions, system design, behavioural questions using the STAR method.

**Build:** Practice 20 SQL problems. Answer all 'interview practice' questions from every notebook out loud. Draw and explain your project architecture in 10 minutes. Prepare 5 STAR stories from work and the project.

**Done when:** You can present your project confidently without notes.

**GitHub:** upload your work with the commit message `Docs: interview notes (optional, keep private if you prefer)`.

**Tracker:** in the Databricks Course Book, run `mark_done(53)`.

### Lesson 54: Resume, LinkedIn and applications
*2 sessions · Project progress after this lesson: 100%*

**Learn:** Tailoring a resume to each country and role, keywords, reaching out to recruiters.

**Build:** Update resume and LinkedIn with the project, metrics and links. Target Data Engineer and Data & AI Engineer roles in your chosen countries. Apply every week and track applications.

**Done when:** Portfolio complete. You are applying.

**GitHub:** upload your work with the commit message `Project complete`.

**Tracker:** in the Databricks Course Book, run `mark_done(54)`.

# Learning resources by step

Use the official sources first. They are free and always up to date.

**Spark and PySpark (Steps 1 and 2):** the official Apache Spark documentation (Spark SQL, DataFrames and Datasets guide, PySpark API reference, performance tuning page); the book *Learning Spark, 2nd Edition* (O'Reilly); free Databricks Academy courses.

**Delta Lake and Databricks (Steps 3 and 4):** Databricks documentation on Delta Lake, MERGE, Auto Loader, Unity Catalog and Workflows; the Delta Lake documentation at delta.io.

**Data engineering foundations (all steps):** *Fundamentals of Data Engineering* by Reis and Housley; *Designing Data-Intensive Applications* by Martin Kleppmann (read slowly over months); the free DataTalksClub Data Engineering Zoomcamp.

**Streaming (Step 5):** the Structured Streaming programming guide in the Spark docs; Confluent Developer free Kafka courses.

**APIs, Docker and Azure (Step 6):** the official FastAPI tutorial; Docker's getting-started guide; Microsoft Learn modules for Azure Container Apps, Container Registry and Key Vault.

**LLMs, search and RAG (Steps 7 and 8):** your LLM provider's documentation and prompt engineering guide; the official Elastic documentation for mappings, kNN and hybrid search; DeepLearning.AI short courses on RAG and vector search; the Ragas documentation for evaluation.

**Production (Step 9):** Databricks Asset Bundles documentation; GitHub Actions documentation; HashiCorp's Terraform Azure tutorials.

**Interviews (Step 10):** DataLemur and LeetCode for SQL; *System Design Interview* by Alex Xu; the Databricks Certified Data Engineer Associate exam guide.
