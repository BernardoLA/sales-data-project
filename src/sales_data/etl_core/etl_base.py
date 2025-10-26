from abc import ABC, abstractmethod


class ETLBase(ABC):
    @abstractmethod
    def _extract(self):
        """Extract data from source."""
        pass

    @abstractmethod
    def transform(self):
        """Transform the extracted data."""
        pass

    @abstractmethod
    def _load(self):
        """Load the transformed data to destination."""
        pass

    @abstractmethod
    def run_etl(self):
        """Run the ETL process."""
        pass
