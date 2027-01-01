"""Things the app creates once at startup, handed to the endpoints that need them."""

from typing import Annotated

from fastapi import Depends, Request

from app.core.config import Settings
from app.domain.routing import PaymentRouter
from app.processors.adapter import ProcessorAdapter
from app.services.circuit_breaker import CircuitBreakers
from app.services.leases import LeaseTerms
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


def get_breakers(request: Request) -> CircuitBreakers:
    breakers: CircuitBreakers = request.app.state.breakers
    return breakers


def get_lease_terms(request: Request) -> LeaseTerms:
    terms: LeaseTerms = request.app.state.lease_terms
    return terms


SettingsDep = Annotated[Settings, Depends(get_app_settings)]
ProcessorsDep = Annotated[ProcessorAdapter, Depends(get_processors)]
PaymentRouterDep = Annotated[PaymentRouter, Depends(get_payment_router)]
ProcessorMetricsDep = Annotated[ProcessorMetrics, Depends(get_processor_metrics)]
BreakersDep = Annotated[CircuitBreakers, Depends(get_breakers)]
LeaseTermsDep = Annotated[LeaseTerms, Depends(get_lease_terms)]
