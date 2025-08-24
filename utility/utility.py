import logging
import time

def setup_logging(log_file_name):
    """Configure logging to both file and console."""
    log_formatter = logging.Formatter("%(asctime)s [%(threadName)-12.12s] [%(levelname)-5.5s] %(message)s")
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)

    # File handler
    file_handler = logging.FileHandler(log_file_name)
    file_handler.setFormatter(log_formatter)
    root_logger.addHandler(file_handler)

    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(log_formatter)
    root_logger.addHandler(console_handler)
    
    return root_logger

def format_time(seconds):
    """Format seconds into human-readable time."""
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{int(hours)}h {int(minutes)}m {int(seconds)}s"

def parse_json_array(df, column_name):
    """Helper function to parse JSON array columns."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    
    return df.withColumn(
        column_name + "_parsed",
        F.from_json(
            F.col(column_name),
            T.ArrayType(T.MapType(T.StringType(), T.StringType()))
    )
    )