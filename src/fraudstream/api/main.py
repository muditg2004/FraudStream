import logging
from contextlib import asynccontextmanager
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from sqlalchemy import Engine, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from fraudstream.api import queries, schemas
from fraudstream.common.config import Settings
from fraudstream.common.logging import configure_logging
from fraudstream.consumer.recovery import transient
from fraudstream.database.models import Base
from fraudstream.database.session import make_engine, session_factory

logger = logging.getLogger(__name__)


def session(request: Request):
    with request.app.state.sessions() as db:
        yield db


DB = Annotated[Session, Depends(session, scope="function")]


class Health(BaseModel):
    status: Literal["alive", "ready"]


class Error(BaseModel):
    detail: str


def unavailable(exc):
    return transient(exc) or (
        isinstance(exc, DBAPIError) and getattr(exc.orig, "sqlstate", None) == "57014"
    )


async def validate_parameters(request: Request):
    params = request.query_params
    # FastAPI otherwise collapses repeated scalar parameters to the last value.
    if params and (
        len(params.multi_items()) != len(params)
        or request.scope["route"].path not in {"/api/v1/transactions", "/api/v1/alerts"}
    ):
        raise HTTPException(422, "invalid request")


def create_app(engine: Engine | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        settings = Settings()
        configure_logging("api", settings.log_level)
        app.state.db = engine if engine is not None else make_engine(settings, api=True)
        app.state.sessions = session_factory(app.state.db)
        try:
            yield
        finally:
            if engine is None:
                app.state.db.dispose()

    app = FastAPI(
        lifespan=lifespan,
        dependencies=[Depends(validate_parameters)],
        title="FraudStream Detection API",
        version="1.0.0",
        description="Read committed synthetic transaction decisions. Alerts indicate policy signals, not confirmed fraud. Scores are uncalibrated.",
        responses={code: {"model": Error} for code in (422, 500, 503)},
    )

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse({"detail": "invalid request"}, 422)

    @app.middleware("http")
    async def safe_errors(request, call_next):
        try:
            return await call_next(request)
        except Exception as exc:
            status = 503 if unavailable(exc) else 500
            logger.error(
                "read failed",
                extra={"status_code": status, "error_type": type(exc).__name__},
            )
            return JSONResponse(
                {
                    "detail": "database unavailable"
                    if status == 503
                    else "internal error"
                },
                status,
            )

    @app.get("/health/live", tags=["Health"])
    def live() -> Health:
        return Health(status="alive")

    @app.get("/health/ready", tags=["Health"])
    def ready(db: DB) -> Health:
        try:
            versions = db.scalars(
                text("SELECT version_num FROM alembic_version LIMIT 2")
            ).all()
            if versions == ["6e50888bd605"]:
                for table in Base.metadata.sorted_tables:
                    db.execute(select(table).limit(0))
                return Health(status="ready")
        except DBAPIError as exc:
            # Missing table, missing column or insufficient schema access.
            if getattr(exc.orig, "sqlstate", None) not in {"42P01", "42703", "42501"}:
                raise
        logger.warning("database unavailable", extra={"status_code": 503})
        raise HTTPException(503, "database unavailable")

    @app.get("/api/v1/transactions", tags=["Transactions"])
    def transactions(
        db: DB, filters: Annotated[schemas.Transactions, Query()]
    ) -> schemas.Page[schemas.TransactionItem]:
        return queries.listing(db, filters)

    @app.get(
        "/api/v1/transactions/{transaction_id}",
        tags=["Transactions"],
        responses={404: {"model": Error}},
    )
    def transaction(transaction_id: UUID, db: DB) -> schemas.Decision:
        return queries.detail(db, transaction_id)

    @app.get("/api/v1/alerts", tags=["Alerts"])
    def alerts(
        db: DB, filters: Annotated[schemas.Alerts, Query()]
    ) -> schemas.Page[schemas.AlertItem]:
        return queries.listing(db, filters)

    @app.get(
        "/api/v1/alerts/{alert_id}", tags=["Alerts"], responses={404: {"model": Error}}
    )
    def alert(alert_id: UUID, db: DB) -> schemas.Decision:
        return queries.detail(db, alert_id, alert=True)

    @app.get("/api/v1/stats", tags=["Statistics"])
    def stats(db: DB) -> schemas.Statistics:
        return queries.statistics(db)

    return app


app = create_app()
