"""Things the app creates once at startup, handed to the endpoints that need them."""

from typing import Annotated

from fastapi import Depends, Request
from starlette.datastructures import State

from app.services.circuit_breaker import CircuitBreakers
from app.services.execution import PaymentTools
from app.services.processor_metrics import ProcessorMetrics


def get_processor_metrics(request: Request) -> ProcessorMetrics:
    metrics: ProcessorMetrics = request.app.state.processor_metrics
    return metrics


def get_breakers(request: Request) -> CircuitBreakers:
    breakers: CircuitBreakers = request.app.state.breakers
    return breakers


def payment_tools(state: State) -> PaymentTools:
    return PaymentTools(
        processors=state.processors,
        payment_router=state.payment_router,
        metrics=state.processor_metrics,
        breakers=state.breakers,
        lease=state.lease_terms,
        max_attempts=state.settings.max_payment_attempts,
    )


def get_payment_tools(request: Request) -> PaymentTools:
    return payment_tools(request.app.state)


ProcessorMetricsDep = Annotated[ProcessorMetrics, Depends(get_processor_metrics)]
BreakersDep = Annotated[CircuitBreakers, Depends(get_breakers)]
PaymentToolsDep = Annotated[PaymentTools, Depends(get_payment_tools)]
