# Power BI

Power BI is the consumption layer. Connect it to the ClickHouse Gold database after `dbt build` and reconciliation pass.

Recommended first model:

- fact: `gold.fct_daily_trips`;
- date dimension: a calendar table created in ClickHouse or Power BI;
- zone lookup: the validated taxi zone dimension;
- measures: trip count, total distance, fare amount, total amount and average fare per trip.

Keep business measures in the semantic model or dbt Gold according to one agreed ownership rule. Do not refresh Power BI from Bronze or an unvalidated Silver table.
