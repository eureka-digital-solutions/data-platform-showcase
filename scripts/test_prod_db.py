import psycopg2

conn = psycopg2.connect(
    host="100.119.64.12",
    port=5432,
    user="postgres",
    password="Optiplex.2026.Lab",
    dbname="dwh_galanalper"
)
cur = conn.cursor()
cur.execute("SELECT bot_id, bot_name, telegram_token FROM dwh_galan.cfg_bots;")
print("Bots en DWH Producción:", cur.fetchall())

cur.execute("SELECT user_id, nombre, chat_id, is_active FROM dwh_galan.cfg_destinatarios;")
print("Destinatarios en DWH Producción:", cur.fetchall())

cur.execute("SELECT alerta_id, user_id, is_active FROM dwh_galan.cfg_suscripciones;")
print("Suscripciones en DWH Producción:", cur.fetchall())

conn.close()
