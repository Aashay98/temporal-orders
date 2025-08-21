import os, asyncio, logging
from fastapi import FastAPI
from .logging_conf import configure as configure_logging

configure_logging()
log = logging.getLogger("app")

app = FastAPI(title="Temporal Orders API")