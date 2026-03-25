"""
Spark ETL Job: Restaurant + Weather Data Enrichment

Steps:
1. Read restaurant CSV data
2. Fix null lat/lng using OpenCage Geocoding API
3. Generate 4-character geohash
4. Left-join with weather data on geohash
5. Save enriched data as partitioned parquet
"""

import sys
import requests
import pygeohash as pgh
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, lit
from pyspark.sql.types import StringType, DoubleType, StructType, StructField


OPENCAGE_API_KEY = "YOUR_API_KEY"  # Replace with your OpenCage API key

# Fallback coordinates for known cities (used when API key is not set)
FALLBACK_COORDS = {
    ("Dillon", "US"): (39.6303, -106.0433),
}
GEOHASH_PRECISION = 4


def create_spark_session(app_name="RestaurantWeatherETL"):
    return (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def geocode_address(city, country, api_key=OPENCAGE_API_KEY):
    """Fetch lat/lng from OpenCage Geocoding API for a given city and country."""
    if not city or not country:
        return None, None
    # Use fallback if API key is not configured
    if api_key == "YOUR_API_KEY":
        fallback = FALLBACK_COORDS.get((city, country))
        if fallback:
            return fallback
    try:
        url = "https://api.opencagedata.com/geocode/v1/json"
        params = {"q": f"{city}, {country}", "key": api_key, "limit": 1}
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        if data.get("results"):
            geometry = data["results"][0]["geometry"]
            return float(geometry["lat"]), float(geometry["lng"])
    except Exception as e:
        print(f"Geocoding error for {city}, {country}: {e}")
    return None, None


def generate_geohash(lat, lng, precision=GEOHASH_PRECISION):
    """Generate a geohash string from lat/lng coordinates."""
    if lat is None or lng is None:
        return None
    try:
        return pgh.encode(float(lat), float(lng), precision=precision)
    except Exception:
        return None


def read_restaurant_data(spark, path):
    """Read restaurant CSV data from the given path."""
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(path)
    # Cast lat/lng to double (empty strings become null)
    df = df.withColumn("lat", col("lat").cast(DoubleType()))
    df = df.withColumn("lng", col("lng").cast(DoubleType()))
    return df


def read_weather_data(spark, path):
    """Read weather parquet data (partitioned by year/month/day)."""
    return spark.read.parquet(path)


def fix_null_coordinates(df, api_key=OPENCAGE_API_KEY):
    """
    Find rows with null lat/lng and fill them using OpenCage Geocoding API.
    Collects null rows to driver, geocodes, then updates the DataFrame.
    """
    null_rows = df.filter(col("lat").isNull() | col("lng").isNull())
    not_null_rows = df.filter(col("lat").isNotNull() & col("lng").isNotNull())

    null_count = null_rows.count()
    if null_count == 0:
        print("No null coordinates found.")
        return df

    print(f"Found {null_count} rows with null lat/lng. Geocoding...")

    null_collected = null_rows.collect()
    fixed_rows = []
    for row in null_collected:
        row_dict = row.asDict()
        lat, lng = geocode_address(row_dict.get("city"), row_dict.get("country"), api_key)
        if lat is not None:
            row_dict["lat"] = lat
            row_dict["lng"] = lng
            print(f"  Fixed: {row_dict['city']}, {row_dict['country']} -> ({lat}, {lng})")
        else:
            print(f"  Could not geocode: {row_dict['city']}, {row_dict['country']}")
        fixed_rows.append(row_dict)

    if fixed_rows:
        schema = df.schema
        fixed_df = df.sparkSession.createDataFrame(fixed_rows, schema)
        return not_null_rows.unionByName(fixed_df)

    return df


def add_geohash_column(df, lat_col="lat", lng_col="lng"):
    """Add a 4-character geohash column based on lat/lng."""
    precision = GEOHASH_PRECISION

    def _geohash_udf(lat, lng):
        if lat is None or lng is None:
            return None
        try:
            import pygeohash as pgh
            return pgh.encode(float(lat), float(lng), precision=precision)
        except Exception:
            return None

    geohash_func = udf(_geohash_udf, StringType())
    return df.withColumn("geohash", geohash_func(col(lat_col), col(lng_col)))


def join_restaurant_weather(restaurant_df, weather_df):
    """
    Left-join restaurant and weather data on 4-char geohash.
    Deduplicates weather data by geohash to avoid data multiplication.
    """
    weather_with_geohash = add_geohash_column(
        weather_df, lat_col="lat", lng_col="lng"
    )

    # Deduplicate weather by geohash + date to avoid multiplication
    weather_deduped = weather_with_geohash.dropDuplicates(["geohash", "wthr_date"])

    # Rename weather lat/lng to avoid column name collision
    weather_renamed = (
        weather_deduped
        .withColumnRenamed("lat", "weather_lat")
        .withColumnRenamed("lng", "weather_lng")
    )

    result = restaurant_df.join(weather_renamed, on="geohash", how="left")
    return result


def save_to_parquet(df, output_path):
    """Save DataFrame as parquet, partitioned by geohash."""
    (
        df.write
        .mode("overwrite")
        .partitionBy("geohash")
        .parquet(output_path)
    )
    print(f"Data saved to {output_path}")


def run_etl(restaurant_path, weather_path, output_path, api_key=OPENCAGE_API_KEY):
    """Main ETL pipeline."""
    spark = create_spark_session()

    print("Step 1: Reading restaurant data...")
    restaurant_df = read_restaurant_data(spark, restaurant_path)
    print(f"  Restaurant rows: {restaurant_df.count()}")

    print("Step 2: Fixing null coordinates...")
    restaurant_fixed = fix_null_coordinates(restaurant_df, api_key)

    print("Step 3: Adding geohash column to restaurant data...")
    restaurant_with_geohash = add_geohash_column(restaurant_fixed)
    restaurant_with_geohash.select("id", "city", "country", "lat", "lng", "geohash").show(5)

    print("Step 4: Reading weather data...")
    weather_df = read_weather_data(spark, weather_path)
    print(f"  Weather rows: {weather_df.count()}")

    print("Step 5: Joining restaurant and weather data...")
    enriched_df = join_restaurant_weather(restaurant_with_geohash, weather_df)
    print(f"  Enriched rows: {enriched_df.count()}")

    print("Step 6: Saving enriched data as parquet...")
    save_to_parquet(enriched_df, output_path)

    print("ETL job completed successfully!")
    spark.stop()


if __name__ == "__main__":
    restaurant_path = sys.argv[1] if len(sys.argv) > 1 else "/Users/admin/Downloads/restaurant_csv"
    weather_path = sys.argv[2] if len(sys.argv) > 2 else "/Users/admin/Downloads/weather"
    output_path = sys.argv[3] if len(sys.argv) > 3 else "/Users/admin/spark-etl-task/output/enriched_data"
    api_key = sys.argv[4] if len(sys.argv) > 4 else OPENCAGE_API_KEY

    run_etl(restaurant_path, weather_path, output_path, api_key)
