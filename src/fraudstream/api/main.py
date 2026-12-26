import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from sqlalchemy import Engine, text
from sqlalchemy.exc import SQLAlchemyError

from fraudstream.common.config import Settings
from fraudstream.common.logging import configure_logging
from fraudstream.database.session import make_engine

logger = logging.getLogger(__name__)


def create_app(engine: Engine | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        settings = Settings()
        configure_logging("api", settings.log_level)
        app.state.db = engine or make_engine(settings)
        try:
            yield
        finally:
            if engine is None:
                app.state.db.dispose()

    app = FastAPI(lifespan=lifespan, openapi_url=None)

    @app.get("/health/live")
    def live():
        return {"status": "alive"}

    @app.get("/health/ready")
    def ready():
        try:
            with app.state.db.connect() as connection:
                connection.execute(text("SELECT 1"))
        except SQLAlchemyError:
            logger.warning("database unavailable", extra={"status_code": 503})
            raise HTTPException(503, "database unavailable") from None
        return {"status": "ready"}

    return app


app = create_app()
