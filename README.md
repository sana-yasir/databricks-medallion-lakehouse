# Databricks Medallion lakehouse, with a contract in front of it

This is the shape of lakehouse I've built a few times now, written from scratch with sample orders data — the real versions belong to the companies that paid for them, so nothing here is client code.

The layering itself isn't interesting anymore. Everyone has Bronze, Silver, and Gold. What decides whether the platform is still trustworthy a year later is what happens at the boundaries: what gets rejected, where the rejected rows go, who can read what, and whether a rerun is safe. That's where I spent the effort in this repo.

```
landing volume ──► bronze.orders ──► silver.orders ──► gold.daily_revenue
                        │                  ▲
                        └──► bronze.orders_quarantine
                             (bad rows, with the reason attached)
```

## Decisions I'd defend in a review

**The contract is a file, not code.** `contracts/orders.json` lists the columns, which ones can be null, the allowed statuses, and one cross-column rule. When a source team adds a status value — and they will, usually without mentioning it — the fix is a one-line pull request that anyone can review. The sample data has exactly this case: an order with status `on_hold` that isn't in the contract yet.

**Bad rows get quarantined, missing columns fail the run.** These look similar and they're not. A negative amount is dirty data; I don't want one record holding up every dashboard downstream, so it lands in a quarantine table with `_violations` explaining itself. A promised column disappearing is a broken agreement, and quietly continuing past it is how you end up with a Silver table that's been wrong for three weeks. Extra columns, on the other hand, only print a note. Breaking a pipeline because someone added a field just teaches source teams to stop telling you things.

**Bronze keeps everything, including duplicates.** It's the record of what arrived, with `_ingested_at` and `_source_file` on every row. Silver picks the copy that counts. The merge into Silver carries an `_ingested_at` guard, which sounds like a detail until a backfill of an old file overwrites newer rows with stale ones. I've cleaned up after that one before.

**Gold rebuilds from Silver, not from the latest batch.** Aggregates that only know about the most recent file look fine right up until a correction arrives for last Tuesday.

**Currencies stay separate in Gold.** Converting in the pipeline bakes in an exchange rate that nobody can audit six months later. Finance can convert with the rate they trust.

## Governance

`sql/01_unity_catalog.sql` is the layout I start from: a catalog per environment, schemas for the layers, a service principal as the only writer, and analysts limited to Gold. Every time I've left Silver open "just in case," somebody built a dashboard on a table I was about to refactor.

`sql/02_row_filter_and_mask.sql` covers a column mask on `customer_id` and a row filter by channel. Both are left commented out, on purpose — they depend on the groups a workspace actually has, and applying them blind is a good way to lock yourself out of your own table.

## Running it

The contract tests don't need Spark, which is deliberate. A check you can only run on a cluster is a check nobody runs before pushing.

```bash
python -m unittest discover -s tests
```

For the pipeline itself you need Databricks, or a local Spark session with Delta:

```bash
python src/pipeline.py --catalog dev --landing-path /Volumes/dev/raw/orders
```

`databricks.yml` is the Asset Bundle for the job, with dev and prod differing only in catalog name and who gets the failure email. I set `max_retries: 1` rather than three. If a contract check failed, retrying twice more just delays the alert.

The sample data is small and mostly bad on purpose: a negative amount, a null customer, an unknown status, a discount bigger than the order, mixed-case statuses and currencies, plus a resent file in `orders_resend_2026-11-05.jsonl` where one order has moved from `paid` to `shipped`. Four rows should end up quarantined and the resend shouldn't create a duplicate.

## What I'd do differently

The contract checks exist twice — once in Python for tests, once as Spark expressions in `transforms.py`. That's a real drift risk and I don't love it. On a bigger platform I'd generate the Spark expressions from the same definitions the tests use, or move to something like DQX or Lakeflow expectations and keep the JSON as the input. For one dataset, the duplication is short enough to see both sides at once, so I left it.

I'd also add SCD Type 2 history for customer dimensions if this grew past orders. It isn't here because orders are events, and adding history tracking to an event table is the kind of thing that looks thorough and helps nobody.
