# Práctica Introductoria: Orquestación de Datos con Dagster + Polars

En esta práctica vas a construir tu primer pipeline de datos orientado a **Assets** usando **Dagster (Open Source)** y **Polars**, analizando los resultados de las Elecciones Generales de España de 2023 (`elecciones_espana.csv`).

## Requisitos previos

* Tener instalado **Python 3.10+** y **Visual Studio Code**.
* Clonar o descargar este repositorio en tu ordenador y abrir una terminal dentro de la carpeta del repositorio (donde está `elecciones_espana.csv`).

## Paso 1: Crear tu carpeta, el entorno virtual e instalar Dagster + Polars

Primero, crea una carpeta con tu nombre o el nombre que quieras para trabajar ordenado, entra en ella, crea el entorno virtual e instala las librerías:

```bash
mkdir practica_dagster
cd practica_dagster
python -m venv venv
venv\Scripts\activate
pip install dagster dagster-webserver polars
```

*(Si usas Mac o Linux, activa el entorno con `source venv/bin/activate`).*

> **📸 Captura 1:** Haz una captura de pantalla de tu terminal mostrando la carpeta creada y el entorno virtual `(venv)` activado tras la instalación.

## Paso 2: Generar el proyecto de Dagster

Dentro de tu carpeta (`practica_dagster`), genera la estructura base del proyecto y ábrelo en Visual Studio Code:

```bash
dagster project scaffold --name proyecto_elecciones
cd proyecto_elecciones
code .
```

> **📸 Captura 2:** Haz una captura de pantalla de la terminal tras ejecutar `dagster project scaffold` (o de la estructura de carpetas generada en Visual Studio Code).

## Paso 3: Escribir los Assets y el Check de Calidad

En Visual Studio Code, abre el archivo **`proyecto_elecciones/assets.py`**, borra todo su contenido y pega el siguiente código. Fíjate en que los dos últimos assets (`resumen_por_partido` y `partido_ganador`) dependen de `votos_limpios`, lo que hará que Dagster ramifique el grafo en paralelo automáticamente:

```python
import dagster as dg
import polars as pl


# 1. EXTRACCIÓN: Lee el CSV de elecciones desde la raíz del repositorio
@dg.asset(group_name="pipeline_elecciones")
def votos_crudos() -> pl.DataFrame:
    return pl.read_csv("../../elecciones_espana.csv")


# 2. TRANSFORMACIÓN: Limpia nulos y calcula el % de voto por comunidad autónoma
@dg.asset(group_name="pipeline_elecciones")
def votos_limpios(votos_crudos: pl.DataFrame) -> pl.DataFrame:
    return (
        votos_crudos
        .drop_nulls()
        .with_columns([
            (
                pl.col("votos") / pl.col("votos").sum().over("comunidad_autonoma") * 100
            ).round(2).alias("porcentaje_comunidad")
        ])
    )


# 3. CALIDAD DEL DATO (Asset Check): Comprueba que no haya votos negativos
@dg.asset_check(asset=votos_limpios)
def check_votos_validos(votos_limpios: pl.DataFrame) -> dg.AssetCheckResult:
    invalidos = votos_limpios.filter(pl.col("votos") < 0)
    return dg.AssetCheckResult(
        passed=len(invalidos) == 0,
        metadata={"registros_erroneos": len(invalidos)},
    )


# 4. REPORTE GENERAL: Agrupa por partido, exporta CSV y pinta tabla en la UI
@dg.asset(group_name="pipeline_elecciones")
def resumen_por_partido(votos_limpios: pl.DataFrame) -> dg.MaterializeResult:
    resumen = (
        votos_limpios
        .group_by("partido")
        .agg([
            pl.col("votos").sum().alias("total_votos"),
            pl.col("escanos").sum().alias("total_escanos"),
        ])
        .sort("total_votos", descending=True)
    )

    # Exportamos el resultado final a disco
    resumen.write_csv("reporte_elecciones_final.csv")

    # Preparamos una tabla en Markdown para verla dentro de Dagster
    tabla_md = "\n".join([
        "| Partido | Total Votos | Total Escaños |",
        "| :--- | :---: | :---: |",
        *[
            f"| {r['partido']} | {r['total_votos']:,} | {r['total_escanos']} |"
            for r in resumen.to_dicts()
        ],
    ])

    return dg.MaterializeResult(
        metadata={
            "partidos_analizados": len(resumen),
            "vista_previa": dg.MetadataValue.md(tabla_md),
        }
    )


# 5. PARTIDO GANADOR: Rama paralela que calcula quién obtuvo más votos totales
@dg.asset(group_name="pipeline_elecciones")
def partido_ganador(votos_limpios: pl.DataFrame) -> dg.MaterializeResult:
    ganador = (
        votos_limpios
        .group_by("partido")
        .agg([
            pl.col("votos").sum().alias("votos_totales"),
            pl.col("escanos").sum().alias("escanos_totales"),
        ])
        .sort("votos_totales", descending=True)
        .head(1)
        .to_dicts()[0]
    )

    return dg.MaterializeResult(
        metadata={
            "partido_ganador": ganador["partido"],
            "votos_totales": ganador["votos_totales"],
            "escanos_totales": ganador["escanos_totales"],
        }
    )
```

## Paso 4: Registrar los Assets y Checks en `definitions.py`

Abre **`proyecto_elecciones/definitions.py`**, sustituye su contenido por este y guarda ambos archivos (`Ctrl + S`):

```python
import dagster as dg
from proyecto_elecciones import assets

all_assets = dg.load_assets_from_modules([assets])
all_checks = dg.load_asset_checks_from_modules([assets])

defs = dg.Definitions(
    assets=all_assets,
    asset_checks=all_checks,
)
```

## Paso 5: Arrancar Dagster y ejecutar el pipeline

Asegúrate de estar dentro de la carpeta `proyecto_elecciones` con `(venv)` activo y ejecuta:

```bash
dagster dev
```

> **📸 Captura 3:** Haz una captura de pantalla de la terminal mostrando que Dagster ha arrancado correctamente (`Serving dagster-webserver on http://127.0.0.1:3000`).

Abre tu navegador en **`http://localhost:3000`** y sigue estos pasos:

1. Ve a **Assets → View global asset lineage** para ver el grafo ramificado que Dagster ha creado automáticamente (`votos_crudos → votos_limpios` dividiéndose hacia `resumen_por_partido` y `partido_ganador`).
2. Pulsa el botón azul **Materialize all**.
3. Haz clic en **`votos_limpios` → Checks** para comprobar que `check_votos_validos` está en verde.
4. Haz clic en **`resumen_por_partido` → Metadata** para ver la tabla completa de votos y escaños, y comprueba que se ha generado `reporte_elecciones_final.csv` en tu carpeta.
5. Haz clic en **`partido_ganador` → Metadata** para ver qué partido obtuvo más votos totales y cuántos escaños consiguió.

> **📸 Captura 4:** Haz una captura de pantalla del **grafo de linaje (Asset Lineage)** en `localhost:3000` con todos los activos materializados en verde.

## Entrega de la práctica

Para completar la práctica, debes enviar las **4 capturas de pantalla** (en un documento PDF, Word o comprimidas en un `.zip`):

1. Creación de la carpeta y activación del entorno virtual (`venv`).
2. Generación del proyecto de Dagster (`dagster project scaffold`).
3. Arranque del servidor de Dagster en la terminal (`dagster dev`).
4. Vista del grafo de linaje ramificado en `http://localhost:3000` con los assets materializados.

## Retos extra (opcionales, si terminas rápido)

1. **Nuevo Asset:** Crea un activo llamado `partidos_con_escanos` que dependa de `votos_limpios`, filtre solo las filas donde `escanos > 0` y lo guarde en `partidos_con_escanos.csv`. Guarda, pulsa **Reload definitions** en la web y observa la tercera rama del grafo.
2. **Simular un fallo:** Cambia el nombre del archivo CSV en `votos_crudos` por uno que no exista, recarga definiciones y pulsa **Materialize all** para ver cómo Dagster detiene la cadena automáticamente.