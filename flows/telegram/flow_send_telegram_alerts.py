import os
import sys
import datetime

# Inyectar raíz del proyecto
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import telebot
from prefect import task, flow, get_run_logger
import pandas as pd
from sqlalchemy import text
from dotenv import load_dotenv, find_dotenv

from src.extraction.database import get_dwh_engine

# Cargar variables de entorno
env_path = find_dotenv()
load_dotenv(env_path)


def get_dynamic_window(conn, test_2days=False):
    """
    Ventana de control MTD (Month-To-Date) con holgura de 2 días (D-3 respecto a hoy).
    f_fin = CURRENT_DATE - INTERVAL '3 days'
    f_inicio = date_trunc('month', (CURRENT_DATE - INTERVAL '3 days')::date)::date
    Si hoy es 5 nov, f_fin es 2 nov y f_inicio es 1 nov.
    """
    if test_2days:
        f_inicio = datetime.date(2026, 10, 29)
        f_fin = datetime.date(2026, 10, 30)
        label = "Jueves y Viernes (29/10 - 30/10)"
        return f_inicio, f_fin, label

    row = conn.execute(text("""
        SELECT 
            date_trunc('month', (CURRENT_DATE - INTERVAL '3 days')::date)::date as f_inicio,
            (CURRENT_DATE - INTERVAL '3 days')::date as f_fin
    """)).mappings().fetchone()

    f_inicio = row['f_inicio']
    f_fin = row['f_fin']
    label = f"MTD ({f_inicio.strftime('%d/%m')} - {f_fin.strftime('%d/%m')})"
    return f_inicio, f_fin, label


def fetch_faltantes(conn, f_inicio, f_fin):
    query = text("""
        SELECT 
            fecha, maestro_id, sublinea_nombre,
            is_leche_faltante, consumo_real_leche_lts, prod_kg_real_leche, aplica_rendimiento_leche,
            is_crema_faltante, consumo_real_crema_kg, prod_kg_real_con_recortes, aplica_rendimiento_crema,
            is_recortes_faltante, recortes_consumidos_kg, producto_obtenido_kg_recortes, aplica_rendimiento_recortes,
            COALESCE(recortes_netos_kg, 0) as recortes_netos_kg
        FROM dwh_galan.vw_rendimiento_consola_ejecutiva
        WHERE fecha >= :fi AND fecha <= :ff
          AND is_activo_operativo = true
          AND (is_leche_faltante = 1 OR is_crema_faltante = 1 OR is_recortes_faltante = 1)
        ORDER BY fecha DESC, sublinea_nombre
    """)
    rows = conn.execute(query, {"fi": f_inicio, "ff": f_fin}).mappings().fetchall()

    faltantes = {"LECHE": [], "CREMA": [], "RECORTES": []}
    for r in rows:
        fecha_str = str(r['fecha'])
        sublinea = r['sublinea_nombre'] or f"Sublínea {r['maestro_id']}"
        recortes = float(r.get('recortes_netos_kg') or 0)

        if r['is_leche_faltante'] == 1 and (r['aplica_rendimiento_leche'] is True or str(r['aplica_rendimiento_leche']).lower() in ('true', '1', 't')):
            consumo = r['consumo_real_leche_lts'] or 0
            pt = r['prod_kg_real_leche'] or 0
            if recortes > 0:
                pt_texto = f"PT {pt:,.0f} Kg (+ {recortes:,.0f} Kg recortes) ⚠️"
            else:
                pt_texto = f"PT {pt:,.0f} Kg ⚠️"

            faltantes["LECHE"].append({
                "fecha": fecha_str,
                "sublinea": sublinea,
                "consumo": f"{consumo:,.0f} Lts",
                "pt": pt_texto,
                "tipo": "Sin Consumo" if consumo == 0 else "Sin PT"
            })

        if r['is_crema_faltante'] == 1 and (r['aplica_rendimiento_crema'] is True or str(r['aplica_rendimiento_crema']).lower() in ('true', '1', 't')):
            consumo = r['consumo_real_crema_kg'] or 0
            pt = r['prod_kg_real_con_recortes'] or 0
            faltantes["CREMA"].append({
                "fecha": fecha_str,
                "sublinea": sublinea,
                "consumo": f"{consumo:,.0f} Kg",
                "pt": f"PT {pt:,.0f} Kg ⚠️",
                "tipo": "Sin Consumo" if consumo == 0 else "Sin PT"
            })

        if r['is_recortes_faltante'] == 1 and (r['aplica_rendimiento_recortes'] is True or str(r['aplica_rendimiento_recortes']).lower() in ('true', '1', 't')):
            consumo = r['recortes_consumidos_kg'] or 0
            pt = r['producto_obtenido_kg_recortes'] or 0
            faltantes["RECORTES"].append({
                "fecha": fecha_str,
                "sublinea": sublinea,
                "consumo": f"{consumo:,.0f} Kg",
                "pt": f"PT {pt:,.0f} Kg ⚠️",
                "tipo": "Sin Consumo" if consumo == 0 else "Sin PT"
            })

    return faltantes


def fetch_atipicos(conn, f_inicio, f_fin):
    query = text("""
        SELECT 
            fecha, maestro_id, sublinea_nombre,
            is_leche_outlier, COALESCE(is_justificado_leche, 0) as just_l,
            rendimiento_leche_real_ratio, rendimiento_leche_corregido_ratio, aplica_rendimiento_leche,
            is_crema_outlier, COALESCE(is_justificado_crema, 0) as just_c,
            rendimiento_crema_real_ratio, rendimiento_crema_corregido_ratio, aplica_rendimiento_crema,
            is_recortes_outlier, COALESCE(is_justificado_recortes, 0) as just_r,
            rendimiento_recortes_real_ratio, rendimiento_recortes_corregido_ratio, aplica_rendimiento_recortes
        FROM dwh_galan.vw_rendimiento_consola_ejecutiva
        WHERE fecha >= :fi AND fecha <= :ff
          AND is_activo_operativo = true
          AND (
            (is_leche_outlier = 1 AND COALESCE(is_justificado_leche, 0) = 0) OR
            (is_crema_outlier = 1 AND COALESCE(is_justificado_crema, 0) = 0) OR
            (is_recortes_outlier = 1 AND COALESCE(is_justificado_recortes, 0) = 0)
          )
        ORDER BY fecha DESC, sublinea_nombre
    """)
    rows = conn.execute(query, {"fi": f_inicio, "ff": f_fin}).mappings().fetchall()

    items = []
    for r in rows:
        fecha_str = str(r['fecha'])
        sublinea = r['sublinea_nombre'] or f"Sublínea {r['maestro_id']}"
        maestro_id = str(r['maestro_id'])

        # LECHE
        if r['is_leche_outlier'] == 1 and r['just_l'] == 0 and (r['aplica_rendimiento_leche'] is True or str(r['aplica_rendimiento_leche']).lower() in ('true', '1', 't')):
            r_real = (r['rendimiento_leche_real_ratio'] or 0) * 100
            r_esp = (r['rendimiento_leche_corregido_ratio'] or 0) * 100
            desvio = ((r_real - r_esp) / r_esp * 100) if r_esp > 0 else 0
            if abs(desvio) >= 2.0:
                items.append({
                    "fecha": fecha_str,
                    "maestro_id": maestro_id,
                    "sublinea": sublinea,
                    "base": "LECHE",
                    "rend_real": r_real,
                    "rend_esp": r_esp,
                    "desvio_pct": desvio
                })

        # CREMA
        if r['is_crema_outlier'] == 1 and r['just_c'] == 0 and (r['aplica_rendimiento_crema'] is True or str(r['aplica_rendimiento_crema']).lower() in ('true', '1', 't')):
            r_real = (r['rendimiento_crema_real_ratio'] or 0) * 100
            r_esp = (r['rendimiento_crema_corregido_ratio'] or 0) * 100
            desvio = ((r_real - r_esp) / r_esp * 100) if r_esp > 0 else 0
            if abs(desvio) >= 2.0:
                items.append({
                    "fecha": fecha_str,
                    "maestro_id": maestro_id,
                    "sublinea": sublinea,
                    "base": "CREMA",
                    "rend_real": r_real,
                    "rend_esp": r_esp,
                    "desvio_pct": desvio
                })

        # RECORTES
        if r['is_recortes_outlier'] == 1 and r['just_r'] == 0 and (r['aplica_rendimiento_recortes'] is True or str(r['aplica_rendimiento_recortes']).lower() in ('true', '1', 't')):
            r_real = (r['rendimiento_recortes_real_ratio'] or 0) * 100
            r_esp = (r['rendimiento_recortes_corregido_ratio'] or 0) * 100
            desvio = ((r_real - r_esp) / r_esp * 100) if r_esp > 0 else 0
            if abs(desvio) >= 2.0:
                items.append({
                    "fecha": fecha_str,
                    "maestro_id": maestro_id,
                    "sublinea": sublinea,
                    "base": "RECORTES",
                    "rend_real": r_real,
                    "rend_esp": r_esp,
                    "desvio_pct": desvio
                })

    return items


def format_faltantes_message(faltantes, window_label):
    total = len(faltantes["LECHE"]) + len(faltantes["CREMA"]) + len(faltantes["RECORTES"])
    if total == 0:
        return None

    msg = f"🥛 *LÁCTEOS EL GALÁN | CONTROL DE FALTANTES*\n"
    msg += f"📅 *Periodo:* {window_label}\n"
    msg += f"⚠️ *Brechas detectadas:* `{total} casos` _(Sin insumo o sin PT en Kardex)_\n\n"

    bases_cfg = [
        ("LECHE", "🥛 BASE LECHE (Consumo Lts vs PT Kg)"),
        ("CREMA", "🧈 BASE CREMA (Consumo Kg vs PT Kg)"),
        ("RECORTES", "🧀 BASE RECORTES (Recortes Kg vs PT Kg)")
    ]

    for base_key, title in bases_cfg:
        items = faltantes[base_key]
        if not items:
            continue
        msg += f"*{title}*\n"
        for item in items:
            f_str = item['fecha']
            f_short = f_str[8:10] + "/" + f_str[5:7] if len(f_str) >= 10 else f_str
            pt_val = item['pt']
            if not pt_val.startswith("PT "):
                pt_val = f"PT {pt_val}"
            if not pt_val.endswith("⚠️"):
                pt_val = f"{pt_val} ⚠️"
            msg += f"• `{f_short}` · *{item['sublinea']}:* Consumo {item['consumo']} ➔ {pt_val}\n"
        msg += "\n"

    msg += "💡 _Acción: Notificar a planta para registro o verificación en ERP ARCO._"
    return msg


def format_atipicos_message(items, window_label):
    if not items:
        return None

    total = len(items)
    by_base = {"LECHE": [], "CREMA": [], "RECORTES": []}
    for it in items:
        base = it['base'].upper()
        if base in by_base:
            by_base[base].append(it)
        else:
            by_base["LECHE"].append(it)

    msg = f"🥛 *LÁCTEOS EL GALÁN | CONTROL DE ATÍPICOS*\n"
    msg += f"📅 *Periodo:* {window_label}\n"
    msg += f"📊 *Rendimientos fuera de norma pendientes:* `{total} casos`\n\n"

    bases_cfg = [
        ("LECHE", "🥛 BASE LECHE"),
        ("CREMA", "🧈 BASE CREMA"),
        ("RECORTES", "🧀 BASE RECORTES")
    ]

    for base_key, title in bases_cfg:
        base_items = by_base[base_key]
        if not base_items:
            continue
        msg += f"*{title}*\n"
        for it in base_items:
            f_str = it['fecha']
            f_short = f_str[8:10] + "/" + f_str[5:7] if len(f_str) >= 10 else f_str
            sign = "+" if it['desvio_pct'] > 0 else ""
            trend_icon = "🔺" if it['desvio_pct'] > 0 else "🔻"
            msg += f"• `{f_short}` · *{it['sublinea']}*\n"
            msg += f"   Real: `{it['rend_real']:.1f}%` | Esp: `{it['rend_esp']:.1f}%` (Desv: `{sign}{it['desvio_pct']:.1f}%` {trend_icon})\n"
        msg += "\n"

    msg += (
        "🎙️ *¿Cómo justificar?*\n"
        "Envía una o varias *notas de voz* comentando lo ocurrido en planta.\n"
        "💡 _Ej: «En YoGalán del 30 fue maduración lenta, es normal. Y en Mantequilla un error de digitación para ajuste ERP.»_\n\n"
        "🤖 Puedes enviar varios audios. El bot irá acumulando tus justificaciones y te mostrará el avance."
    )
    return msg


def send_telegram_chunked(bot, chat_id, text_to_send, parse_mode="Markdown"):
    """
    Envía texto a Telegram dividiendo limpiamente en bloques < 3800 caracteres
    para garantizar que NUNCA falle con MESSAGE_TOO_LONG.
    Si el parse_mode falla (ej. por sintaxis especial), hace fallback a texto plano.
    """
    if not text_to_send:
        return
    MAX_CHUNK = 3800
    if len(text_to_send) <= MAX_CHUNK:
        chunks = [text_to_send]
    else:
        lines = text_to_send.split("\n")
        chunks = []
        curr = ""
        for line in lines:
            if len(curr) + len(line) + 1 > MAX_CHUNK:
                if curr:
                    chunks.append(curr.strip())
                curr = line + "\n"
            else:
                curr += line + "\n"
        if curr.strip():
            chunks.append(curr.strip())

    for chunk in chunks:
        try:
            bot.send_message(chat_id, chunk, parse_mode=parse_mode)
        except Exception:
            try:
                bot.send_message(chat_id, chunk)
            except Exception as e2:
                print(f"Error enviando mensaje chunked: {e2}")


@task(name="Motor de Alertas Telegram Consolidado")
def send_telegram_alerts():
    logger = get_run_logger()
    engine = get_dwh_engine()

    with engine.connect() as conn:
        # 1. Obtener Bots Activos
        bots_query = "SELECT bot_id, bot_name, telegram_token FROM dwh_galan.cfg_bots WHERE is_active = true"
        bots_df = pd.read_sql(bots_query, conn)

        for _, bot_row in bots_df.iterrows():
            bot_id = bot_row['bot_id']
            token = bot_row['telegram_token']
            bot = telebot.TeleBot(token)

            logger.info(f"🤖 Despertando Bot: {bot_row['bot_name']}")

            # 2. Calcular ventana activa con holgura de 2 días
            f_inicio, f_fin, window_label = get_dynamic_window(conn, test_2days=False)
            logger.info(f"📅 Ventana activa calculada: {window_label} ({f_inicio} a {f_fin})")

            # 3. Extraer Faltantes y Atípicos desde la vista oficial de consola
            faltantes_data = fetch_faltantes(conn, f_inicio, f_fin)
            atipicos_data = fetch_atipicos(conn, f_inicio, f_fin)

            # 4. Obtener suscriptores activos para cada alerta
            susc_query = text("""
                SELECT s.alerta_id, d.chat_id, d.nombre, d.user_id 
                FROM dwh_galan.cfg_suscripciones s
                JOIN dwh_galan.cfg_destinatarios d ON s.user_id = d.user_id
                WHERE s.is_active = true AND d.is_active = true
            """)
            susc_df = pd.read_sql(susc_query, conn)

            # Despacho de FALTANTES (Sin truncamientos)
            faltantes_msg = format_faltantes_message(faltantes_data, window_label)
            if faltantes_msg:
                subs_faltantes = susc_df[susc_df['alerta_id'] == 'ALR_FALTANTES_MTD']
                for _, row_s in subs_faltantes.iterrows():
                    chat_id = row_s['chat_id']
                    try:
                        send_telegram_chunked(bot, chat_id, faltantes_msg, parse_mode="Markdown")
                        logger.info(f"✉️ [FALTANTES] Enviada completa a {row_s['nombre']} ({chat_id})")
                    except Exception as e:
                        logger.error(f"❌ Fallo enviando faltantes a {chat_id}: {e}")
            else:
                logger.info("✔️ Sin faltantes para reportar en esta ventana.")

            # Despacho de ATÍPICOS (Sin truncamientos)
            atipicos_msg = format_atipicos_message(atipicos_data, window_label)
            if atipicos_msg:
                subs_atipicos = susc_df[susc_df['alerta_id'] == 'ALR_ATIPICOS_MTD']
                for _, row_s in subs_atipicos.iterrows():
                    chat_id = row_s['chat_id']
                    try:
                        send_telegram_chunked(bot, chat_id, atipicos_msg, parse_mode="Markdown")
                        logger.info(f"✉️ [ATÍPICOS] Enviada completa a {row_s['nombre']} ({chat_id})")
                    except Exception as e:
                        logger.error(f"❌ Fallo enviando atípicos a {chat_id}: {e}")
            else:
                logger.info("✔️ Sin atípicos pendientes para reportar en esta ventana.")


@flow(name="Galan: Dispatch Telegram Alerts")
def flow_send_telegram_alerts():
    send_telegram_alerts()


if __name__ == "__main__":
    flow_send_telegram_alerts()
