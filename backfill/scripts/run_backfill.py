from flows.ingestion.flow_on_demand_sync import flow_on_demand_sync

if __name__ == "__main__":
    print("🚀 Iniciando Backfill para Vehiculo...")
    flow_on_demand_sync(table_name="Vehiculo", company="ALPER")

    print("🚀 Iniciando Backfill para KardexProducto...")
    flow_on_demand_sync(table_name="KardexProducto", company="ALPER")

    print("✅ Backfill completado.")
