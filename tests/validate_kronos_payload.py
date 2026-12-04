import json
import pandas as pd

# Puedes apuntarlo al archivo en tu escritorio
FILE_PATH = r"C:\Users\USUARIO\PycharmProjects\data_platform\data\backups\kronos\json\movimientos_20260923_082120.json"


def analyze_kronos_backup():
    print(f"Leyendo archivo: {FILE_PATH}")
    with open(FILE_PATH, 'r', encoding='utf-8') as f:
        data = json.load(f)

    if not data.get("exitoso"):
        print("El JSON indica que la operación no fue exitosa.")
        return

    # ¡AQUÍ ESTÁ LA MAGIA! Decodificamos el gigantesco String en una lista real de diccionarios
    resultado_str = data.get("resultado", "[]")
    registros = json.loads(resultado_str)

    df = pd.DataFrame(registros)

    if df.empty:
        print("El archivo está vacío, no hay registros.")
        return

    df['FechaDocumento'] = pd.to_datetime(df['FechaDocumento'], format='ISO8601')

    print("\n" + "=" * 40)
    print("📊 RESUMEN DE DATOS EXTRAÍDOS")
    print("=" * 40)
    print(f"Total de registros: {len(df):,}")
    print(f"Fecha mínima extraída: {df['FechaDocumento'].min()}")
    print(f"Fecha máxima extraída: {df['FechaDocumento'].max()}")
    print("=" * 40)


if __name__ == "__main__":
    analyze_kronos_backup()