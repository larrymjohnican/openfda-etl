"""Shared test setup: one local Spark session for the whole run."""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """One local SparkSession, started once because startup takes seconds.

    The settings match serverless Databricks so local tests behave like the
    real thing: UTC session time zone and ANSI mode on (bad casts raise errors).
    """
    session = (
        SparkSession.builder.master("local[1]")
        .appName("openfda-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
