import contextlib
import logging
import time
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Annotated
from zoneinfo import ZoneInfo

import dotenv
import rich
import typer

from gear.config import EarSettings
from gear.ear import Ear
from gear.utils import (
    EAR_LOG_FORMAT_STR,
    EAR_MESSAGE_LOG_PATH,
    EAR_STATE_LOG_PATH,
    LOG_BACKUPS,
    LOG_DIRECTORY,
    LOG_MESSAGE_BYTES,
    OUTPUT_DIRECTORY,
    STATE_DIRECTORY,
)
from gear.utils import EAR_MESSAGE_LOGGER as LGMSG
from gear.utils import EAR_STATE_LOGGER as LGST

app = typer.Typer(no_args_is_help=True)

VERBOSITY_INFO = 1
VERBOSITY_DEBUG = 2
VERBOSITY_MESSAGES = 3

TICK_SECONDS = 5


class TzFormatter(logging.Formatter):
    """The ear's log line with its stamp in the service's `log_tz`."""

    def __init__(self, tz: ZoneInfo) -> None:
        super().__init__(EAR_LOG_FORMAT_STR)
        self.tz = tz

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:  # noqa: N802 — logging.Formatter's hook
        return datetime.fromtimestamp(record.created, tz=self.tz).strftime(
            datefmt or "%Y-%m-%d %H:%M:%S,%f"
        )[:-3]


def setup_logging(verbose: int, log_tz: str) -> None:
    if verbose >= VERBOSITY_DEBUG:
        log_level = logging.DEBUG
    elif verbose == VERBOSITY_INFO:
        log_level = logging.INFO
    else:
        log_level = logging.WARNING
    logging.basicConfig(level=log_level, format=EAR_LOG_FORMAT_STR)
    LOG_DIRECTORY.mkdir(exist_ok=True, parents=True)
    formatter = TzFormatter(ZoneInfo(log_tz))
    for logger, log_path in [
        (LGST, EAR_STATE_LOG_PATH),
        (LGMSG, EAR_MESSAGE_LOG_PATH),
    ]:
        handler = RotatingFileHandler(
            filename=log_path,
            maxBytes=LOG_MESSAGE_BYTES,
            backupCount=LOG_BACKUPS,
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.propagate = False
        logger.setLevel(logging.INFO)
    LGST.addHandler(logging.StreamHandler())
    if verbose >= VERBOSITY_MESSAGES:
        LGMSG.addHandler(logging.StreamHandler())


@app.callback()
def main_app_callback(
    ctx: typer.Context,
    verbose: Annotated[int, typer.Option("--verbose", "-v", count=True)] = 0,
) -> None:
    """Load the settings once, from the environment and the nearest .env,
    and open the logs in the settings' `log_tz`."""
    env_path = Path(dotenv.find_dotenv())
    ctx.obj = (EarSettings(_env_file=env_path), env_path)
    setup_logging(verbose, ctx.obj[0].log_tz)


@app.command()
def config(ctx: typer.Context) -> None:
    """Show configuration and exit."""
    settings, env_path = ctx.obj
    rich.print(settings)
    rich.print(f"Env file: <{env_path}>  exists: {env_path.exists()}")
    rich.print(f"State directory: {STATE_DIRECTORY}")
    rich.print(f"Output directory: <{OUTPUT_DIRECTORY}>")
    rich.print(f"Log directory: <{LOG_DIRECTORY}>")


@app.command()
def listen(ctx: typer.Context, *, s3: bool = True) -> None:
    """Run the ear."""
    settings, env_path = ctx.obj
    ear = Ear(settings, use_s3=s3)
    rich.print("Running the Ear")
    LGST.info("++ear listen")
    LGST.info(f"Env file: <{env_path}>  exists: {env_path.exists()}")
    LGST.info(f"Consume exchange: {settings.consume_exchange}")
    LGST.info(f"Bucket: {settings.s3.bucket_name}")
    LGST.info(f"use s3?: {s3}")
    ear.start()
    try:
        while ear.main_loop_running:
            time.sleep(TICK_SECONDS)
            ear.periodic_tick()
    except KeyboardInterrupt:
        s = "Ear stopped by keyboard interrupt."
        rich.print(s)
        LGST.info(s)
    finally:
        with contextlib.suppress(Exception):
            ear.stop()
    LGST.info("--ear listen")


if __name__ == "__main__":
    app()
