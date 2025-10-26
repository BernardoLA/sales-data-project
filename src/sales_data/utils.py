from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType
from sales_data.config import logger


def join_dataframes(
    df_left: DataFrame, df_right: DataFrame, join_column: str
) -> DataFrame:
    """
    Join two DataFrames on a specified column.

    :param _df1: First DataFrame to join.
    :type _df1: DataFrame
    :param _df2: Second DataFrame to join.
    :type _df2: DataFrame
    :param join_column: Column name to join on.
    :type join_column: str
    :return: Joined DataFrame.
    :rtype: DataFrame
    """
    joined_df = df_left.join(df_right, on=join_column, how="inner")
    return joined_df


def read_csv(
    spark: SparkSession, df_schema: StructType, dataset_path: str
) -> DataFrame:
    """
    Read a CSV file into a Spark DataFrame.
    Args:
        spark (SparkSession): The Spark session.
        input_path (str): The path to the CSV file.
    Returns:
        pyspark.sql.DataFrame: The loaded DataFrame.
    """
    return spark.read.schema(df_schema).option("header", "true").csv(dataset_path)


def write_csv(df: DataFrame, output_name: str, output_dir: str) -> None:
    """
    Write a DataFrame to a CSV file in the specified directory.
    Args:
        df (DataFrame): The DataFrame to be written.
        output_dir (str): The output directory where the file will be saved.
    """
    logger.info(f"Writing Output {output_name} to location: data/output/{output_name}")
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_dir)
