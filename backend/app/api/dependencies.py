"""Things the app creates once at startup, handed to the endpoints that need them."""

from typing import Annotated

from fastapi import Depends, Request

from app.core.config import Settings
from app.domain.routing import PaymentRouter
from app.processors.adapter import ProcessorAdapter
from app.services.processor_metrics import ProcessorMetrics


def get_app_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_processors(request: Request) -> ProcessorAdapter:
    adapter: ProcessorAdapter = request.app.state.processors
    return adapter


def get_payment_router(request: Request) -> PaymentRouter:
    payment_router: PaymentRouter = request.app.state.payment_router
    return payment_router


def get_processor_metrics(request: Request) -> ProcessorMetrics:
    metrics: ProcessorMetrics = request.app.state.processor_metrics
    return metrics


SettingsDep = Annotated[Settings, Depends(get_app_settings)]
ProcessorsDep = Annotated[ProcessorAdapter, Depends(get_processors)]
PaymentRouterDep = Annotated[PaymentRouter, Depends(get_payment_router)]
ProcessorMetricsDep = Annotated[ProcessorMetrics, Depends(get_processor_metrics)]
