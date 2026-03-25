"""
Unit tests for the Spark ETL job.
"""

import os
import sys
import shutil
import unittest
from unittest.mock import patch, MagicMock
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, IntegerType
)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from etl_job import (
    generate_geohash,
    geocode_address,
    add_geohash_column,
    fix_null_coordinates,
    join_restaurant_weather,
    save_to_parquet,
)


class SparkTestBase(unittest.TestCase):
    """Base class that provides a shared SparkSession for all tests."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[*]")
            .appName("ETL_Tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()


class TestGeohash(unittest.TestCase):
    """Test geohash generation."""

    def test_valid_coordinates(self):
        result = generate_geohash(45.533, 9.171, precision=4)
        self.assertIsNotNone(result)
        self.assertEqual(len(result), 4)

    def test_none_lat(self):
        result = generate_geohash(None, 9.171)
        self.assertIsNone(result)

    def test_none_lng(self):
        result = generate_geohash(45.533, None)
        self.assertIsNone(result)

    def test_both_none(self):
        result = generate_geohash(None, None)
        self.assertIsNone(result)

    def test_precision(self):
        result = generate_geohash(48.8566, 2.3522, precision=4)
        self.assertEqual(len(result), 4)

    def test_known_geohash(self):
        # Amsterdam ~52.37, 4.89 -> geohash starts with "u173"
        result = generate_geohash(52.37, 4.89, precision=4)
        self.assertTrue(result.startswith("u17"))


class TestGeocoding(unittest.TestCase):
    """Test OpenCage geocoding with mocked API."""

    @patch("etl_job.requests.get")
    def test_successful_geocode(self, mock_get):
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "results": [{"geometry": {"lat": 39.637, "lng": -106.320}}]
        }
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        lat, lng = geocode_address("Dillon", "US", "fake_key")
        self.assertAlmostEqual(lat, 39.637, places=2)
        self.assertAlmostEqual(lng, -106.320, places=2)

    @patch("etl_job.requests.get")
    def test_no_results(self, mock_get):
        mock_response = MagicMock()
        mock_response.json.return_value = {"results": []}
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        lat, lng = geocode_address("NonexistentCity", "XX", "fake_key")
        self.assertIsNone(lat)
        self.assertIsNone(lng)

    def test_empty_city(self):
        lat, lng = geocode_address("", "US")
        self.assertIsNone(lat)
        self.assertIsNone(lng)

    def test_none_inputs(self):
        lat, lng = geocode_address(None, None)
        self.assertIsNone(lat)
        self.assertIsNone(lng)

    @patch("etl_job.requests.get", side_effect=Exception("API timeout"))
    def test_api_error(self, mock_get):
        lat, lng = geocode_address("Dillon", "US", "fake_key")
        self.assertIsNone(lat)
        self.assertIsNone(lng)


class TestAddGeohashColumn(SparkTestBase):
    """Test adding geohash column to a Spark DataFrame."""

    def test_geohash_added(self):
        data = [(1, 45.533, 9.171), (2, 48.873, 2.305)]
        df = self.spark.createDataFrame(data, ["id", "lat", "lng"])

        result = add_geohash_column(df)
        self.assertIn("geohash", result.columns)
        rows = result.collect()
        for row in rows:
            self.assertIsNotNone(row["geohash"])
            self.assertEqual(len(row["geohash"]), 4)

    def test_geohash_null_for_null_coords(self):
        data = [(1, None, None)]
        schema = StructType([
            StructField("id", IntegerType()),
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
        ])
        df = self.spark.createDataFrame(data, schema)

        result = add_geohash_column(df)
        row = result.collect()[0]
        self.assertIsNone(row["geohash"])


class TestFixNullCoordinates(SparkTestBase):
    """Test fixing null coordinates."""

    @patch("etl_job.geocode_address")
    def test_fixes_null_rows(self, mock_geocode):
        mock_geocode.return_value = (39.637, -106.320)

        schema = StructType([
            StructField("id", LongType()),
            StructField("franchise_id", LongType()),
            StructField("franchise_name", StringType()),
            StructField("restaurant_franchise_id", LongType()),
            StructField("country", StringType()),
            StructField("city", StringType()),
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
        ])
        data = [
            (1, 37, "Cafe", 100, "US", "Dillon", None, None),
            (2, 56, "Waffle", 200, "FR", "Paris", 48.873, 2.305),
        ]
        df = self.spark.createDataFrame(data, schema)

        result = fix_null_coordinates(df, "fake_key")
        rows = result.collect()

        self.assertEqual(len(rows), 2)
        fixed_row = [r for r in rows if r["id"] == 1][0]
        self.assertAlmostEqual(fixed_row["lat"], 39.637, places=2)
        self.assertAlmostEqual(fixed_row["lng"], -106.320, places=2)

    def test_no_nulls_no_change(self):
        schema = StructType([
            StructField("id", LongType()),
            StructField("franchise_id", LongType()),
            StructField("franchise_name", StringType()),
            StructField("restaurant_franchise_id", LongType()),
            StructField("country", StringType()),
            StructField("city", StringType()),
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
        ])
        data = [
            (1, 37, "Cafe", 100, "IT", "Milan", 45.533, 9.171),
        ]
        df = self.spark.createDataFrame(data, schema)

        result = fix_null_coordinates(df, "fake_key")
        self.assertEqual(result.count(), 1)


class TestJoinRestaurantWeather(SparkTestBase):
    """Test left-join of restaurant and weather data."""

    def test_left_join(self):
        restaurant_data = [(1, "Milan", "IT", 45.533, 9.171)]
        restaurant_schema = StructType([
            StructField("id", IntegerType()),
            StructField("city", StringType()),
            StructField("country", StringType()),
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
        ])
        restaurant_df = self.spark.createDataFrame(restaurant_data, restaurant_schema)
        restaurant_df = add_geohash_column(restaurant_df)

        # Create weather data with same geohash area
        weather_data = [
            (45.5, 9.2, 15.0, "2016-10-01", 2016, 10, 1),
            (45.5, 9.2, 16.0, "2016-10-02", 2016, 10, 2),
        ]
        weather_schema = StructType([
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
            StructField("avg_tmpr_c", DoubleType()),
            StructField("wthr_date", StringType()),
            StructField("year", IntegerType()),
            StructField("month", IntegerType()),
            StructField("day", IntegerType()),
        ])
        weather_df = self.spark.createDataFrame(weather_data, weather_schema)

        result = join_restaurant_weather(restaurant_df, weather_df)

        self.assertIn("geohash", result.columns)
        self.assertIn("avg_tmpr_c", result.columns)
        self.assertIn("city", result.columns)
        # Should have restaurant fields preserved
        row = result.collect()[0]
        self.assertEqual(row["city"], "Milan")

    def test_no_weather_match(self):
        restaurant_data = [(1, "Milan", "IT", 45.533, 9.171)]
        restaurant_schema = StructType([
            StructField("id", IntegerType()),
            StructField("city", StringType()),
            StructField("country", StringType()),
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
        ])
        restaurant_df = self.spark.createDataFrame(restaurant_data, restaurant_schema)
        restaurant_df = add_geohash_column(restaurant_df)

        # Weather data in a completely different location
        weather_data = [(-33.8, 151.2, 20.0, "2016-10-01", 2016, 10, 1)]
        weather_schema = StructType([
            StructField("lat", DoubleType()),
            StructField("lng", DoubleType()),
            StructField("avg_tmpr_c", DoubleType()),
            StructField("wthr_date", StringType()),
            StructField("year", IntegerType()),
            StructField("month", IntegerType()),
            StructField("day", IntegerType()),
        ])
        weather_df = self.spark.createDataFrame(weather_data, weather_schema)

        result = join_restaurant_weather(restaurant_df, weather_df)
        rows = result.collect()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["city"], "Milan")
        self.assertIsNone(rows[0]["avg_tmpr_c"])


class TestSaveToParquet(SparkTestBase):
    """Test saving to parquet."""

    def test_save_and_read(self):
        data = [(1, "Milan", 45.533, 9.171, "u0nd")]
        df = self.spark.createDataFrame(data, ["id", "city", "lat", "lng", "geohash"])

        output_path = "/tmp/test_etl_parquet_output"
        if os.path.exists(output_path):
            shutil.rmtree(output_path)

        save_to_parquet(df, output_path)

        # Verify we can read it back
        result = self.spark.read.parquet(output_path)
        self.assertEqual(result.count(), 1)
        self.assertIn("geohash", result.columns)

        shutil.rmtree(output_path)


class TestIdempotency(SparkTestBase):
    """Test that running the save twice produces the same result."""

    def test_overwrite_is_idempotent(self):
        data = [(1, "Milan", 45.533, 9.171, "u0nd")]
        df = self.spark.createDataFrame(data, ["id", "city", "lat", "lng", "geohash"])
        output_path = "/tmp/test_idempotent_output"

        if os.path.exists(output_path):
            shutil.rmtree(output_path)

        save_to_parquet(df, output_path)
        save_to_parquet(df, output_path)

        result = self.spark.read.parquet(output_path)
        self.assertEqual(result.count(), 1)

        shutil.rmtree(output_path)


if __name__ == "__main__":
    unittest.main()
