import random
import time
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import Any, ParamSpec, TypeVar

import httpx

P = ParamSpec("P")
R = TypeVar("R")

CODIGOS_REINTENTABLES = frozenset({429, 500, 502, 503, 504})


class ErrorHttpReintentable(Exception):
    """Excepción interna para disparar reintentos ante códigos HTTP transitorios."""


def reintentar_http(
    max_intentos: int = 3,
    espera_inicial: float = 0.5,
    factor_backoff: float = 2.0,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Decorador de reintentos con backoff exponencial para fallos de red o HTTP 5xx/429."""

    def decorador(func: Callable[P, R]) -> Callable[P, R]:
        @wraps(func)
        def envoltura(*args: P.args, **kwargs: P.kwargs) -> R:
            espera = espera_inicial
            for intento in range(1, max_intentos + 1):
                try:
                    return func(*args, **kwargs)
                except (httpx.TransportError, ErrorHttpReintentable) as error:
                    if intento == max_intentos:
                        print(
                            f"[Error definitivo] Agotados {max_intentos} intentos: {error}"
                        )
                        raise
                    jitter = random.uniform(0, 0.2 * espera)
                    pausa = espera + jitter
                    print(
                        f"[Intento {intento}/{max_intentos}] Fallo transitorio ({error}). "
                        f"Reintentando en {pausa:.2f}s..."
                    )
                    time.sleep(pausa)
                    espera *= factor_backoff
            raise RuntimeError("Flujo inesperado en reintentar_http")

        return envoltura

    return decorador


def crear_cliente_http(base_url: str = "") -> httpx.Client:
    """Construye un cliente httpx con timeouts granulares y cabeceras estándar."""
    timeouts = httpx.Timeout(
        connect=5.0,  # Máximo 5s para establecer conexión TCP/TLS
        read=15.0,  # Máximo 15s esperando datos entre paquetes
        write=10.0,  # Máximo 10s enviando el cuerpo de la petición
        pool=5.0,  # Máximo 5s esperando una conexión disponible en el pool
    )
    limites = httpx.Limits(max_keepalive_connections=10, max_connections=20)
    cabeceras = {"User-Agent": "PythonLabClient/1.0"}

    return httpx.Client(
        base_url=base_url,
        timeout=timeouts,
        limits=limites,
        headers=cabeceras,
        follow_redirects=True,
    )


@reintentar_http(max_intentos=4, espera_inicial=0.5, factor_backoff=2.0)
def obtener_json(cliente: httpx.Client, endpoint: str) -> dict[str, Any]:
    """Realiza una petición GET esperando JSON, reintentando si el servidor devuelve 5xx/429."""
    respuesta = cliente.get(endpoint)
    if respuesta.status_code in CODIGOS_REINTENTABLES:
        raise ErrorHttpReintentable(f"HTTP {respuesta.status_code} en {endpoint}")
    respuesta.raise_for_status()
    datos: dict[str, Any] = respuesta.json()
    return datos


@reintentar_http(max_intentos=3, espera_inicial=1.0, factor_backoff=2.0)
def descargar_archivo_streaming(
    cliente: httpx.Client,
    url: str,
    destino: Path,
    tamano_bloque: int = 8192,
) -> int:
    """Descarga un archivo por streaming directamente a disco y devuelve los bytes escritos."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    bytes_totales = 0

    with cliente.stream("GET", url) as respuesta:
        if respuesta.status_code in CODIGOS_REINTENTABLES:
            raise ErrorHttpReintentable(
                f"HTTP {respuesta.status_code} al descargar {url}"
            )
        respuesta.raise_for_status()

        total_esperado = respuesta.headers.get("Content-Length")
        with destino.open(mode="wb") as archivo_salida:
            for bloque in respuesta.iter_bytes(chunk_size=tamano_bloque):
                archivo_salida.write(bloque)
                bytes_totales += len(bloque)

    print(
        f"[Descarga OK] '{destino.name}' guardado "
        f"({bytes_totales:,} bytes"
        f"{f' / {int(total_esperado):,} esperados' if total_esperado else ''})"
    )
    return bytes_totales
