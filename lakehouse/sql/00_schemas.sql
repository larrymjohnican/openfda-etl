-- Schemas and volumes. Safe to run on every job start.
-- {catalog} and {prefix} are filled in by lakehouse/setup.py.

CREATE SCHEMA IF NOT EXISTS {catalog}.{prefix}bronze;

CREATE SCHEMA IF NOT EXISTS {catalog}.{prefix}silver;

CREATE SCHEMA IF NOT EXISTS {catalog}.{prefix}gold;

CREATE VOLUME IF NOT EXISTS {catalog}.{prefix}bronze.landing;

CREATE VOLUME IF NOT EXISTS {catalog}.{prefix}bronze.checkpoints;
