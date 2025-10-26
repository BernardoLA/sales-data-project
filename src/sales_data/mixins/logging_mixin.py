import logging
from typing import Union


class LoggingMixin:
    def __init__(self):
        self.logger = self._get_logger()

    def log(self, level: Union[int, str], message: str) -> None:
        self.logger.log(self._level_to_int(level), message)

    def _level_to_int(self, level: Union[str, int]) -> int:
        if isinstance(level, int):
            return level
        return getattr(logging, level.upper(), logging.DEBUG)

    def _get_logger(self) -> logging.Logger:
        logger = logging.getLogger(self.__class__.__name__)
        if not logger.handlers:
            stream_handler = logging.StreamHandler()
            formatter = logging.Formatter(
                "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
            )
            stream_handler.setFormatter(formatter)
            logger.addHandler(stream_handler)
            logger.setLevel(logging.DEBUG)
            logger.propagate = False  # we stop propagation to root log
        return logger
