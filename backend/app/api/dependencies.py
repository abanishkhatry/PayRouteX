"""Things the app creates once at startup, handed to the endpoints that need them."""

from typing import Annotated

from fastapi import Depends, Request

from app.domain.routing import PaymentRouter
from app.processors.adapter import ProcessorAdapter
from app.services.processor_metrics import ProcessorMetrics


def get_processors(request: Request) -> ProcessorAdapter:
    adapter: ProcessorAdapter = request.app.state.processors
    return adapter


def get_payment_router(request: Request) -> PaymentRouter:
    payment_router: PaymentRouter = request.app.state.payment_router
    return payment_router


def get_processor_metrics(request: Request) -> ProcessorMetrics:
    metrics: ProcessorMetrics = request.app.state.processor_metrics
    return metrics


ProcessorsDep = Annotated[ProcessorAdapter, Depends(get_processors)]
PaymentRouterDep = Annotated[PaymentRouter, Depends(get_payment_router)]
ProcessorMetricsDep = Annotated[ProcessorMetrics, Depends(get_processor_metrics)]
