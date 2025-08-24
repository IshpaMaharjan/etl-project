import os
import sys
import time
from pyspark.sql import SparkSession
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging, format_time

def create_spark_session(logger):
    """Initialize Spark session."""
    logger.debug("Initializing Spark Session")
    return SparkSession.builder \
        .appName("MoviesExtract") \
        .getOrCreate()

def validate_files(logger, input_dir):
    """Validate required files exist and are accessible."""
    required_files = [
        'movies_metadata.csv',
        'credits.csv',
        'ratings.csv',
        'keywords.csv',
        'links.csv'
    ]
    
    missing_files = []
    for file in required_files:
        path = os.path.join(input_dir, file)
        if not os.path.exists(path):
            missing_files.append(file)
    
    if missing_files:
        error_msg = f"Missing required files: {', '.join(missing_files)}"
        logger.error(error_msg)
        raise FileNotFoundError(error_msg)
    
    logger.info("All required files present and validated")

def main():
    logger = setup_logging("extract_movies.log")
    
    if len(sys.argv) < 2:
        logger.error("Input directory path is required")
        sys.exit(1)
    
    try:
        logger.info("Starting Movies Dataset Validation")
        start_time = time.time()
        
        INPUT_DIR = sys.argv[1]
        
        # Create Spark session
        spark = create_spark_session(logger)
        
        # Validate files
        validate_files(logger, INPUT_DIR)
        
        # Read sample data to verify
        movies_df = spark.read.csv(
            os.path.join(INPUT_DIR, "movies_metadata.csv"), 
            header=True
        )
        logger.info(f"Successfully read movies data. Sample count: {movies_df.count()}")
        
        end_time = time.time()
        logger.info("Extraction validation completed successfully")
        logger.info(f"Total time taken: {format_time(end_time - start_time)}")
        
    except Exception as e:
        logger.error(f"Extraction failed: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()