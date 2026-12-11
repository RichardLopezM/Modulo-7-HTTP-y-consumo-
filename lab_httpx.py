from pathlib import Path

from cliente_http import crear_cliente_http, descargar_archivo_streaming, obtener_json


def ejecutar_laboratorio() -> None:
    carpeta_descargas = Path("descargas_lab")

    with crear_cliente_http(base_url="https://httpbin.org") as cliente:
        print("=== 1. Consulta GET exitosa con timeouts configurados ===")
        datos = obtener_json(cliente, "/json")
        titulo = datos.get("slideshow", {}).get("title", "Sin título")
        print(f"Título recibido desde API: {titulo}\n")

        print("=== 2. Descarga por streaming a disco ===")
        # Descarga 50 KB de bytes aleatorios por streaming en bloques de 8 KB
        archivo_bin = carpeta_descargas / "datos_stream.bin"
        descargar_archivo_streaming(
            cliente=cliente,
            url="/stream-bytes/51200?chunk_size=4096",
            destino=archivo_bin,
            tamano_bloque=8192,
        )

        print("\n=== 3. Prueba de reintentos ante fallo transitorio HTTP 503 ===")
        try:
            obtener_json(cliente, "/status/503")
        except Exception as error:
            print(f"Controlado correctamente tras reintentar: {type(error).__name__}")


if __name__ == "__main__":
    ejecutar_laboratorio()
