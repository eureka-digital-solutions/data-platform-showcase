import os
import yaml
import telebot
from telebot.types import InlineKeyboardMarkup, InlineKeyboardButton, ForceReply
from dotenv import load_dotenv
import sqlalchemy as sa
from sqlalchemy import text
from pathlib import Path

# 1. Cargar Configuración y Credenciales con Rutas Relativas (Anti-Bugs)
BASE_DIR = Path(__file__).resolve().parent.parent  # Sube de /tests a /data_platform

# Cargar .env
load_dotenv(BASE_DIR / ".env")
pg_password = os.getenv("PG_PASSWORD")

if not pg_password:
    print("❌ ERROR: No se encontró PG_PASSWORD en el archivo .env de data_platform")
    os._exit(1)

# Cargar el nuevo YAML
config_path = BASE_DIR / "config" / "alertas_engine.yaml"
try:
    with open(config_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)
except FileNotFoundError:
    print(f"❌ ERROR: No se encontró el archivo {config_path}")
    os._exit(1)

TOKEN = config["alertas_activas"][0]["telegram_token"]

CHAT_ID = config["alertas_activas"][0]["destinatarios"][0]["chat_id"]  # Extrae dinámicamente tu ID

# 2. Conectar a PostgreSQL (DWH)
engine = sa.create_engine(f"postgresql+psycopg2://postgres:{pg_password}@localhost:5432/dwh_galanalper")

bot = telebot.TeleBot(TOKEN)
respuestas_esperadas = 0


def extraer_y_enviar():
    global respuestas_esperadas
    print("Conectando al DWH para extraer anomalías (MTD)...")

    with engine.connect() as conn:
        # Extraer Faltantes
        q1 = """
        SELECT m.nombre_display, a.consumo_real_lts, a.documentos_leche_estandarizada, a.consumo_real_crema_kgs, a.documentos_crema, a.fecha
        FROM dwh_galan.vw_rendimiento_diario a
        LEFT JOIN dwh_galan.vw_master_produccion_sp m ON a.maestro_id::text = m.maestro_id::text
        WHERE (a.is_leche_faltante = 1 OR a.is_crema_faltante = 1)
        AND a.fecha >= date_trunc('month', CURRENT_DATE)::date AND a.fecha <= CURRENT_DATE
        AND a.maestro_id IS NOT NULL AND a.maestro_id::text <> '214'
        """
        faltantes = conn.execute(text(q1)).fetchall()

        if faltantes:
            msg_faltantes = "🔴 *FALTANTES ACUMULADOS MTD (Sep 2026):*\n\n"
            for f in faltantes:
                sublinea, cons_lts, doc_lts, cons_crema, doc_crema, fecha = f
                cons_lts = cons_lts or 0
                cons_crema = cons_crema or 0

                if cons_lts > 0:
                    msg_faltantes += f"• *{sublinea} ({fecha}):* Se reportó un consumo de {cons_lts:,.0f} Lts de leche (Docs: {doc_lts}), pero no se ingresó ninguna producción en kilos.\n\n"
                else:
                    msg_faltantes += f"• *{sublinea} ({fecha}):* Se reportó el consumo de {cons_crema:,.0f} Kgs de crema (Docs: {doc_crema}), pero la producción en kilos está vacía.\n\n"

            msg_faltantes += "Por favor, ingresen inmediatamente al ERP ARCO y ajusten los consumos o producciones faltantes."
            bot.send_message(CHAT_ID, msg_faltantes, parse_mode="Markdown")
            print(f"Alerta Faltantes enviada ({len(faltantes)} registros).")

        # Extraer Atípicos (Q2 con parche anti-spam)
        q2 = """
        SELECT a.fecha, a.maestro_id, m.nombre_display, 
               a.consumo_real_lts, a.documentos_leche_estandarizada, 
               a.consumo_real_crema_kgs, a.documentos_crema, 
               a.prod_kg_real, a.documentos_produccion, 
               a.rendimiento_diario_real_pct, a.rendimiento_leche_corregido, 
               a.rendimiento_crema_real_pct, a.rendimiento_crema_corregido, 
               a.is_leche_outlier, a.is_crema_outlier
        FROM dwh_galan.vw_rendimiento_diario a
        LEFT JOIN dwh_galan.vw_master_produccion_sp m ON a.maestro_id::text = m.maestro_id::text
        WHERE (a.is_leche_outlier = 1 OR a.is_crema_outlier = 1)
        AND a.is_justificado = 0
        AND a.fecha >= date_trunc('month', CURRENT_DATE)::date AND a.fecha <= CURRENT_DATE
        AND a.maestro_id IS NOT NULL AND a.maestro_id::text <> '214'
        """
        atipicos = conn.execute(text(q2)).fetchall()
        respuestas_esperadas = len(atipicos)

        for at in atipicos:
            fecha, maestro_id, sublinea = at[0], at[1], at[2]
            cons_lts, doc_lts, cons_crema, doc_crema = at[3], at[4], at[5], at[6]
            prod_kg, doc_prod = at[7], at[8]
            rend_l_real, rend_l_hist, rend_c_real, rend_c_hist = at[9], at[10], at[11], at[12]
            is_leche_outlier = at[13] == 1

            if is_leche_outlier:
                rend_real = rend_l_real * 100
                rend_hist = rend_l_hist * 100
                cons_val = cons_lts or 0
                cons_docs = doc_lts
                cons_label = "Lts"
            else:
                rend_real = rend_c_real * 100
                rend_hist = rend_c_hist * 100
                cons_val = cons_crema or 0
                cons_docs = doc_crema
                cons_label = "Kgs"

            estado_texto = "alto" if rend_real > rend_hist else "bajo"

            msg = f"🟠 *ATÍPICO ACUMULADO MTD ({fecha}) - {sublinea}:*\n\n"
            msg += f"El rendimiento calculado es {estado_texto} {rend_real:,.2f}% comparado con el promedio de {rend_hist:,.2f}%, validar los datos ingresados:\n"
            msg += f"Producción: {prod_kg:,.2f} Kgs (Docs: {doc_prod})\n"
            msg += f"Consumo: {cons_val:,.2f} {cons_label} (Docs: {cons_docs})\n\n"
            msg += "Selecciona una acción:"

            markup = InlineKeyboardMarkup(row_width=1)
            btn1 = InlineKeyboardButton("📝 Es normal (Justificar)",
                                        callback_data=f"outlier_justify|{fecha}|{maestro_id}|{sublinea}")
            btn2 = InlineKeyboardButton("⚙️ Ajuste ERP ARCO",
                                        callback_data=f"outlier_erp|{fecha}|{maestro_id}|{sublinea}")
            markup.add(btn1, btn2)
            bot.send_message(CHAT_ID, msg, parse_mode="Markdown", reply_markup=markup)
            print(f"Alerta Atípico enviada para {sublinea}.")


def check_exit():
    global respuestas_esperadas
    respuestas_esperadas -= 1
    if respuestas_esperadas <= 0:
        print("\n✅ Prueba End-to-End completada. Apagando listener...", flush=True)
        os._exit(0)


@bot.callback_query_handler(func=lambda call: call.data.startswith('outlier_'))
def handle_outlier_callback(call):
    bot.edit_message_reply_markup(chat_id=call.message.chat.id, message_id=call.message.message_id, reply_markup=None)
    data = call.data.split('|')
    action, fecha, maestro_id, sublinea = data[0], data[1], data[2], data[3]
    user_id = str(call.from_user.id)

    if action == "outlier_erp":
        bot.send_message(call.message.chat.id, f"✅ Compromiso ERP guardado para _{sublinea}_.", parse_mode="Markdown")
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO dwh_galan.justificacion_rendimientos (fecha, maestro_id, user_id, tipo, estado) VALUES (:f, :m, :u, 'Ajuste ERP', 'Pendiente ERP')"),
                         {"f": fecha, "m": maestro_id, "u": user_id})
        print(f"INSERT [Ajuste ERP] completado en PG para {sublinea}.")
        check_exit()
    elif action == "outlier_justify":
        msg = bot.send_message(call.message.chat.id, f"Escribe la justificación técnica para *{sublinea}*:",
                               parse_mode="Markdown", reply_markup=ForceReply(selective=False))
        bot.register_next_step_handler(msg, process_justification_step, fecha, maestro_id, sublinea, user_id)


def process_justification_step(message, fecha, maestro_id, sublinea, user_id):
    bot.send_message(message.chat.id, f"✅ Justificación de _{sublinea}_ insertada en DWH.", parse_mode="Markdown")
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO dwh_galan.justificacion_rendimientos (fecha, maestro_id, user_id, tipo, texto, estado) VALUES (:f, :m, :u, 'Es normal', :t, 'Aprobado Automatico')"),
                     {"f": fecha, "m": maestro_id, "u": user_id, "t": message.text})
    print(f"INSERT [Es normal] completado en PG para {sublinea}.")
    check_exit()


if __name__ == "__main__":
    extraer_y_enviar()
    if respuestas_esperadas > 0:
        print("\n👂 Escuchando respuestas en Telegram (Listener Activo)...")
        bot.infinity_polling()
    else:
        print("\nNo hay Atípicos pendientes. Apagando.")
