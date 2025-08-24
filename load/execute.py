import os
import sys
import time
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging, format_time

def create_spark_session(logger):
    """Initialize Spark session with PostgreSQL support."""
    logger.debug("Initializing Spark Session")
    return SparkSession.builder \
        .appName("MoviesLoad") \
        .config("spark.jars", "/home/Ishpa/etl-project/jars/postgresql-42.6.0.jar") \
        .config("spark.driver.extraClassPath", "/home/Ishpa/etl-project/jars/postgresql-42.6.0.jar") \
        .config("spark.executor.extraClassPath", "/home/Ishpa/etl-project/jars/postgresql-42.6.0.jar") \
        .getOrCreate()

def create_postgres_tables(logger, pg_creds):
    """Create tables in PostgreSQL if they don't exist."""
    conn = None
    try:
        conn = psycopg2.connect(
            dbname=pg_creds["dbname"],
            user=pg_creds["user"],
            password=pg_creds["password"],
            host=pg_creds["host"],
            port=pg_creds["port"]
        )
        cursor = conn.cursor()
        
        logger.info("Creating PostgreSQL tables if they don't exist")
        
        # Create movies dimension table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS movies_dim (
            id INTEGER PRIMARY KEY,
            title TEXT,
            original_title TEXT,
            release_date DATE,
            runtime DOUBLE PRECISION,
            vote_average DOUBLE PRECISION,
            vote_count INTEGER,
            avg_rating DOUBLE PRECISION,
            rating_count INTEGER,
            popularity DOUBLE PRECISION,
            budget TEXT,
            revenue BIGINT,
            original_language VARCHAR(10),
            status TEXT,
            tagline TEXT,
            overview TEXT
        )
        """)
        
        # Create genres bridge table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS movie_genres (
            movie_id INTEGER,
            genre_id INTEGER,
            genre_name TEXT,
            PRIMARY KEY (movie_id, genre_id),
            FOREIGN KEY (movie_id) REFERENCES movies_dim(id) ON DELETE CASCADE
        )
        """)
        
        # Create cast information table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS movie_cast (
            movie_id INTEGER,
            actor_name TEXT,
            character TEXT,
            cast_order INTEGER,
            FOREIGN KEY (movie_id) REFERENCES movies_dim(id) ON DELETE CASCADE
        )
        """)
        
        # Create ratings fact table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS movie_ratings (
            user_id INTEGER,
            movie_id INTEGER,
            rating DOUBLE PRECISION,
            timestamp BIGINT,
            PRIMARY KEY (user_id, movie_id),
            FOREIGN KEY (movie_id) REFERENCES movies_dim(id) ON DELETE CASCADE
        )
        """)
        
        conn.commit()
        logger.info("PostgreSQL tables created successfully")
        
    except Exception as e:
        logger.error(f"Error creating PostgreSQL tables: {e}")
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

def load_data_directly(logger, spark, input_dir, pg_creds):
    """Load data directly with proper type handling and conflict resolution."""
    jdbc_url = f"jdbc:postgresql://{pg_creds['host']}:{pg_creds['port']}/{pg_creds['dbname']}"
    
    connection_properties = {
        "user": pg_creds["user"],
        "password": pg_creds["password"],
        "driver": "org.postgresql.Driver"
    }
    
    try:
        # Load movies dimension - use overwrite for first load, then switch to other strategy
        movies_dim = spark.read.parquet(os.path.join(input_dir, "stage3", "movies_dim"))
        
        # Check if movies_dim table exists and has data
        try:
            existing_movies = spark.read.jdbc(
                url=jdbc_url, 
                table="movies_dim", 
                properties=connection_properties
            )
            has_existing_data = existing_movies.count() > 0
        except:
            has_existing_data = False
        
        if has_existing_data:
            # Use temp table approach for movies_dim
            movies_dim.write \
                .jdbc(url=jdbc_url,
                     table="movies_dim_temp",
                     mode="overwrite",
                     properties=connection_properties)
            
            # Perform upsert using SQL
            conn = psycopg2.connect(
                dbname=pg_creds["dbname"],
                user=pg_creds["user"],
                password=pg_creds["password"],
                host=pg_creds["host"],
                port=pg_creds["port"]
            )
            cursor = conn.cursor()
            cursor.execute("""
            INSERT INTO movies_dim
            SELECT * FROM movies_dim_temp
            ON CONFLICT (id) 
            DO UPDATE SET
                title = EXCLUDED.title,
                original_title = EXCLUDED.original_title,
                release_date = EXCLUDED.release_date,
                runtime = EXCLUDED.runtime,
                vote_average = EXCLUDED.vote_average,
                vote_count = EXCLUDED.vote_count,
                avg_rating = EXCLUDED.avg_rating,
                rating_count = EXCLUDED.rating_count,
                popularity = EXCLUDED.popularity,
                budget = EXCLUDED.budget,
                revenue = EXCLUDED.revenue,
                original_language = EXCLUDED.original_language,
                status = EXCLUDED.status,
                tagline = EXCLUDED.tagline,
                overview = EXCLUDED.overview;
            
            DROP TABLE IF EXISTS movies_dim_temp;
            """)
            conn.commit()
            conn.close()
        else:
            # First load, just overwrite
            movies_dim.write \
                .jdbc(url=jdbc_url,
                     table="movies_dim",
                     mode="overwrite",
                     properties=connection_properties)
        
        logger.info("Loaded movies_dim table")
        
        # Load genres - ensure proper type casting
        genres = spark.read.parquet(os.path.join(input_dir, "stage3", "genres"))
        genres = genres.withColumn("genre_id", genres["genre_id"].cast(IntegerType()))
        genres = genres.filter(genres["genre_id"].isNotNull())

        # Use temp table for genres too
        genres.write \
            .jdbc(url=jdbc_url,
                 table="movie_genres_temp",
                 mode="overwrite",
                 properties=connection_properties)
        
        conn = psycopg2.connect(
            dbname=pg_creds["dbname"],
            user=pg_creds["user"],
            password=pg_creds["password"],
            host=pg_creds["host"],
            port=pg_creds["port"]
        )
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO movie_genres
        SELECT * FROM movie_genres_temp
        ON CONFLICT (movie_id, genre_id) 
        DO UPDATE SET
            genre_name = EXCLUDED.genre_name;
        
        DROP TABLE IF EXISTS movie_genres_temp;
        """)
        conn.commit()
        conn.close()
        logger.info("Loaded movie_genres table")
        
        # Load cast - just append since no primary key conflicts expected
        cast = spark.read.parquet(os.path.join(input_dir, "stage3", "cast"))
        cast.write \
            .jdbc(url=jdbc_url,
                 table="movie_cast",
                 mode="append",
                 properties=connection_properties)
        logger.info("Loaded movie_cast table")
        
        # Load ratings - use temp table approach
        ratings = spark.read.parquet(os.path.join(input_dir, "stage1", "ratings"))
        ratings.write \
            .jdbc(url=jdbc_url,
                 table="movie_ratings_temp",
                 mode="overwrite",
                 properties=connection_properties)
        
        conn = psycopg2.connect(
            dbname=pg_creds["dbname"],
            user=pg_creds["user"],
            password=pg_creds["password"],
            host=pg_creds["host"],
            port=pg_creds["port"]
        )
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO movie_ratings
        SELECT * FROM movie_ratings_temp
        ON CONFLICT (user_id, movie_id) 
        DO UPDATE SET
            rating = EXCLUDED.rating,
            timestamp = EXCLUDED.timestamp;
        
        DROP TABLE IF EXISTS movie_ratings_temp;
        """)
        conn.commit()
        conn.close()
        logger.info("Loaded movie_ratings table")
        
    except Exception as e:
        logger.error(f"Error loading data to PostgreSQL: {e}")
        raise

def cleanup_temp_tables(logger, pg_creds):
    """Clean up any temporary tables that might have been left behind."""
    conn = None
    try:
        conn = psycopg2.connect(
            dbname=pg_creds["dbname"],
            user=pg_creds["user"],
            password=pg_creds["password"],
            host=pg_creds["host"],
            port=pg_creds["port"]
        )
        cursor = conn.cursor()
        
        cursor.execute("""
        DROP TABLE IF EXISTS movies_dim_temp;
        DROP TABLE IF EXISTS movie_genres_temp;
        DROP TABLE IF EXISTS movie_ratings_temp;
        """)
        
        conn.commit()
        logger.info("Cleaned up any temporary tables")
        
    except Exception as e:
        logger.warning(f"Warning during cleanup: {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    logger = setup_logging("load_movies.log")
    
    if len(sys.argv) != 7:
        logger.error("Usage: python load/execute.py <input_dir> <dbname> <user> <password> <host> <port>")
        sys.exit(1)
    
    try:
        start_time = time.time()
        input_dir = sys.argv[1]
        
        pg_creds = {
            "dbname": sys.argv[2],
            "user": sys.argv[3],
            "password": sys.argv[4],
            "host": sys.argv[5],
            "port": sys.argv[6]
        }
        
        # Set environment variable for driver
        os.environ['PYSPARK_SUBMIT_ARGS'] = '--jars /home/Ishpa/etl-project/jars/postgresql-42.6.0.jar pyspark-shell'
        
        spark = create_spark_session(logger)
        
        # Verify driver is loaded
        try:
            spark._jvm.Class.forName("org.postgresql.Driver")
            logger.info("PostgreSQL driver successfully loaded")
        except Exception as e:
            logger.error(f"Failed to load PostgreSQL driver: {e}")
            raise
        
        # Clean up any existing temp tables first
        cleanup_temp_tables(logger, pg_creds)
        
        # Create tables if they don't exist
        create_postgres_tables(logger, pg_creds)
        
        # Load data to PostgreSQL using direct approach
        load_data_directly(logger, spark, input_dir, pg_creds)
        
        # Clean up temp tables
        cleanup_temp_tables(logger, pg_creds)
        
        end_time = time.time()
        logger.info("Load to PostgreSQL completed successfully")
        logger.info(f"Total time taken: {format_time(end_time - start_time)}")
        
    except Exception as e:
        logger.error(f"Load to PostgreSQL failed: {e}")
        # Clean up temp tables on failure
        cleanup_temp_tables(logger, pg_creds)
        sys.exit(1)
    finally:
        spark.stop()
        logger.debug("Spark session stopped")