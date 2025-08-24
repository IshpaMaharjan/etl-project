import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging, format_time

# Define schemas for the movies dataset
MOVIES_SCHEMA = T.StructType([
    T.StructField("adult", T.StringType(), True),
    T.StructField("belongs_to_collection", T.StringType(), True),
    T.StructField("budget", T.StringType(), True),  # Stored as string due to potential formatting
    T.StructField("genres", T.StringType(), True),
    T.StructField("homepage", T.StringType(), True),
    T.StructField("id", T.IntegerType(), True),
    T.StructField("imdb_id", T.StringType(), True),
    T.StructField("original_language", T.StringType(), True),
    T.StructField("original_title", T.StringType(), True),
    T.StructField("overview", T.StringType(), True),
    T.StructField("popularity", T.DoubleType(), True),
    T.StructField("poster_path", T.StringType(), True),
    T.StructField("production_companies", T.StringType(), True),
    T.StructField("production_countries", T.StringType(), True),
    T.StructField("release_date", T.DateType(), True),
    T.StructField("revenue", T.LongType(), True),
    T.StructField("runtime", T.DoubleType(), True),
    T.StructField("spoken_languages", T.StringType(), True),
    T.StructField("status", T.StringType(), True),
    T.StructField("tagline", T.StringType(), True),
    T.StructField("title", T.StringType(), True),
    T.StructField("video", T.StringType(), True),
    T.StructField("vote_average", T.DoubleType(), True),
    T.StructField("vote_count", T.IntegerType(), True)
])

RATINGS_SCHEMA = T.StructType([
    T.StructField("userId", T.IntegerType(), True),
    T.StructField("movieId", T.IntegerType(), True),
    T.StructField("rating", T.DoubleType(), True),
    T.StructField("timestamp", T.LongType(), True)
])

CREDITS_SCHEMA = T.StructType([
    T.StructField("cast", T.StringType(), True),
    T.StructField("crew", T.StringType(), True),
    T.StructField("id", T.IntegerType(), True)
])

def create_spark_session(logger):
    """Initialize Spark session."""
    logger.debug("Initializing Spark Session")
    return SparkSession.builder \
        .appName("MoviesTransform") \
        .getOrCreate()

def load_and_clean_data(logger, spark, input_dir, output_dir):
    """Load and clean the movies dataset."""
    try:
        logger.info("Loading and cleaning data")
        
        # Load movies metadata
        movies_df = spark.read \
            .schema(MOVIES_SCHEMA) \
            .option("quote", "\"") \
            .option("escape", "\"") \
            .csv(os.path.join(input_dir, "movies_metadata.csv"), header=True)
        
        # Load ratings data
        ratings_df = spark.read \
            .schema(RATINGS_SCHEMA) \
            .csv(os.path.join(input_dir, "ratings.csv"), header=True)
        
        # Load credits data
        credits_df = spark.read \
            .schema(CREDITS_SCHEMA) \
            .csv(os.path.join(input_dir, "credits.csv"), header=True)
        
        # Clean movies data
        movies_clean = movies_df \
            .dropDuplicates(["id"]) \
            .filter(F.col("id").isNotNull()) \
            .filter(F.col("adult") == "False")  # Remove adult films
        
        # Clean ratings data
        ratings_clean = ratings_df \
            .dropDuplicates(["userId", "movieId"]) \
            .filter(F.col("rating").isNotNull())
        
        # Clean credits data
        credits_clean = credits_df \
            .dropDuplicates(["id"]) \
            .filter(F.col("id").isNotNull())
        
        # Save cleaned data
        movies_clean.write.mode("overwrite").parquet(os.path.join(output_dir, "stage1", "movies"))
        ratings_clean.write.mode("overwrite").parquet(os.path.join(output_dir, "stage1", "ratings"))
        credits_clean.write.mode("overwrite").parquet(os.path.join(output_dir, "stage1", "credits"))
        
        logger.info("Data cleaning completed")
        return movies_clean, ratings_clean, credits_clean
        
    except Exception as e:
        logger.error(f"Error in data cleaning: {e}")
        raise

def create_master_table(logger, spark, output_dir, movies_df, ratings_df, credits_df):
    """Create master table with enriched movie data."""
    try:
        logger.info("Creating master table")
        
        # Process JSON columns in movies data
        movies_processed = movies_df \
            .withColumn("genres_parsed", F.from_json(F.col("genres"), T.ArrayType(T.MapType(T.StringType(), T.StringType())))) \
            .withColumn("production_companies_parsed", F.from_json(F.col("production_companies"), 
                T.ArrayType(T.MapType(T.StringType(), T.StringType()))))
        
        # Process JSON columns in credits data
        credits_processed = credits_df \
            .withColumn("cast_parsed", F.from_json(F.col("cast"), T.ArrayType(T.MapType(T.StringType(), T.StringType())))) \
            .withColumn("crew_parsed", F.from_json(F.col("crew"), T.ArrayType(T.MapType(T.StringType(), T.StringType()))))
        
        # Join movies with credits
        master_df = movies_processed.join(
            credits_processed,
            movies_processed.id == credits_processed.id,
            "left"
        ).drop(credits_processed.id)
        
        # Calculate average rating per movie
        avg_ratings = ratings_df.groupBy("movieId").agg(
            F.avg("rating").alias("avg_rating"),
            F.count("rating").alias("rating_count")
        )
        
        # Join with ratings data
        master_df = master_df.join(
            avg_ratings,
            master_df.id == avg_ratings.movieId,
            "left"
        ).drop(avg_ratings.movieId)
        
        # Save master table
        master_df.write.mode("overwrite").parquet(os.path.join(output_dir, "stage2", "master_table"))
        
        logger.info("Master table created")
        return master_df
        
    except Exception as e:
        logger.error(f"Error creating master table: {e}")
        raise

def create_analytical_tables(logger, spark, output_dir, master_df):
    """Create tables optimized for analytical queries."""
    try:
        logger.info("Creating analytical tables")
        
        # Create movies dimension table
        movies_dim = master_df.select(
            "id", "title", "original_title", "release_date", 
            "runtime", "vote_average", "vote_count",
            "avg_rating", "rating_count", "popularity",
            "budget", "revenue", "original_language",
            "status", "tagline", "overview"
        )
        movies_dim.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "movies_dim"))
        
        # Create genres bridge table (exploding the genres array)
        genres_exploded = master_df.select(
            "id",
            F.explode(F.col("genres_parsed")).alias("genre")
        ).select(
            "id",
            F.col("genre.name").alias("genre_name"),
            F.col("genre.id").alias("genre_id")
        )
        genres_exploded.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "genres"))
        
        # Create cast information table
        cast_exploded = master_df.select(
            "id",
            F.explode(F.col("cast_parsed")).alias("cast_member")
        ).select(
            "id",
            F.col("cast_member.name").alias("actor_name"),
            F.col("cast_member.character").alias("character"),
            F.col("cast_member.order").alias("cast_order")
        )
        cast_exploded.write.mode("overwrite").parquet(os.path.join(output_dir, "stage3", "cast"))
        
        logger.info("Analytical tables created")
        
    except Exception as e:
        logger.error(f"Error creating analytical tables: {e}")
        raise

if __name__ == "__main__":
    logger = setup_logging("transform_movies.log")
    
    if len(sys.argv) != 3:
        logger.error("Usage: python transform/execute.py <input_dir> <output_dir>")
        sys.exit(1)
    
    try:
        start_time = time.time()
        input_dir = sys.argv[1]
        output_dir = sys.argv[2]
        
        spark = create_spark_session(logger)
        
        # Execute transformation pipeline
        movies_df, ratings_df, credits_df = load_and_clean_data(logger, spark, input_dir, output_dir)
        master_df = create_master_table(logger, spark, output_dir, movies_df, ratings_df, credits_df)
        create_analytical_tables(logger, spark, output_dir, master_df)
        
        end_time = time.time()
        logger.info("Transformation pipeline completed successfully")
        logger.info(f"Total time taken: {format_time(end_time - start_time)}")
        
    except Exception as e:
        logger.error(f"Transformation pipeline failed: {e}")
        sys.exit(1)
    finally:
        spark.stop()
        logger.debug("Spark session stopped")