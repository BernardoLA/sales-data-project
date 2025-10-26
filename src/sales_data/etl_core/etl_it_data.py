from sales_data.etl_core.etl_base import ETLBase
from sales_data.mixins.logging_mixin import LoggingMixin
from dataclasses import dataclass
from pyspark.sql import SparkSession, DataFrame
from sales_data.utils import join_dataframes

spark_session = SparkSession.builder.appName("ETL_CSV").getOrCreate()


@dataclass
class File:
    name: str
    ingestion_path: str
    ingestion_format: str

    @property
    def input_full_path(self) -> str:
        return f"{self.relative_path}/{self.name}.{self.format}"


class ETLItData(ETLBase, LoggingMixin):
    def __init__(self, sources: list[File], output_path: str):
        LoggingMixin.__init__(self)
        self.sources = sources
        self.context = None
        self.output_path = output_path

    def _extract(self) -> dict:
        """Extract data from CSV files into DataFrames"""
        if self.context is None:
            # for now creating the dictionary here, but in future we can pass context class from outside
            context_dfs = {}
        for source in self.sources:
            df = spark_session.read.format(source.format).load(source.full_path)
            context_dfs[source.name] = df
        return context_dfs

    def transform(self, context_dfs: dict[str, DataFrame]) -> dict[str, DataFrame]:
        """This is is where we can apply pure transformation on top of our DFs"""
        df_left = context_dfs.get("dataset_one")
        df_right = context_dfs.get("dataset_two")
        joined_df = df_left.transform(join_dataframes, df_right, join_column="id")
        context_dfs["joined_dataset"] = joined_df
        return context_dfs

    def _load(self, context_dfs: dict[str, DataFrame]) -> None:
        """Load the transformation output to a Location"""
        output_df = context_dfs.get("joined_dataset")
        output_df.write.format("csv").mode("overwrite").save(self.output_path)

    def run_etl(self) -> None:
        """Run the ETL process"""
        self.log("INFO", "Starting ETL Process with LoggingMixin")
