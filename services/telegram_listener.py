import os
import sys
import time
import json
import traceback
import telebot
from telebot.types import InlineKeyboardMarkup, InlineKeyboardButton
from sqlalchemy import text, create_engine
from dotenv import load_dotenv, find_dotenv
from groq import Groq

# 1. Setup y Variables de Entorno
env_path = find_dotenv()
load_dotenv(env_path)

PG_PWD = os.getenv("PG_PASSWORD", "3lgalan*")
DWH_HOST = os.getenv("DWH_HOST", "127.0.0.1")
DWH_PORT = os.getenv("DWH_PORT", "5432")
DWH_USER = os.getenv("DWH_USER", "postgres")
DWH_DB = os.getenv("DWH_DB", "dwh_galanalper")
DB_URI = f"postgresql+psycopg2://{DWH_USER}:{PG_PWD}@{DWH_HOST}:{DWH_PORT}/{DWH_DB}"

engine = create_engine(DB_URI, pool_pre_ping=True, pool_size=5, max_overflow=10)

GROQ_API_KEY = os.getenv("GROQ_API_KEY")
if not GROQ_API_KEY:
    print("⚠️ ADVERTENCIA: GROQ_API_KEY no encontrada en .env.", flush=True)
    groq_client = None
else:
    groq_client = Groq(api_key=GROQ_API_KEY)

# 2. Extraer Token Dinámicamente desde el DWH
with engine.connect() as conn:
    token_row = conn.execute(text(
        "SELECT telegram_token FROM dwh_galan.cfg_bots WHERE bot_id = 'BOT_RENDIMIENTOS' AND is_active = true"
    )).fetchone()
    if not token_row:
        print("❌ ERROR: No se encontró el bot 'BOT_RENDIMIENTOS' activo en la tabla dwh_galan.cfg_bots.", flush=True)
        sys.exit(1)
    TOKEN = token_row[0]

bot = telebot.TeleBot(TOKEN, threaded=False)

# Memoria de Sesiones Multi-Audio por chat_id
USER_SESSIONS = {}


def safe_edit_or_send(bot_instance, chat_id, message_id, text_content, reply_markup=None, parse_mode="Markdown"):
    """
    Edita un mensaje existente de forma blindada contra límites de Telegram (4096 chars)
    y fallos de marcado Markdown. Si la edición falla, realiza fallback a nuevo mensaje.
    """
    MAX_TELEGRAM_LEN = 3800
    if len(text_content) > MAX_TELEGRAM_LEN:
        text_content = text_content[:MAX_TELEGRAM_LEN] + "\n\n_... (contenido truncado por límite de mensaje)_"

    try:
        bot_instance.edit_message_text(
            text_content,
            chat_id=chat_id,
            message_id=message_id,
            parse_mode=parse_mode,
            reply_markup=reply_markup
        )
    except Exception as e_edit:
        err_str = str(e_edit).lower()
        if "message is not modified" in err_str:
            return
        # Intento 2: editar en texto plano
        try:
            bot_instance.edit_message_text(
                text_content,
                chat_id=chat_id,
                message_id=message_id,
                reply_markup=reply_markup
            )
        except Exception:
            # Intento 3: enviar como nuevo mensaje
            try:
                bot_instance.send_message(
                    chat_id,
                    text_content,
                    parse_mode=parse_mode,
                    reply_markup=reply_markup
                )
            except Exception:
                bot_instance.send_message(
                    chat_id,
                    text_content,
                    reply_markup=reply_markup
                )


def get_pending_outliers():
    """
    Obtiene la lista de anomalías abiertas (sin justificar)
    para la ventana activa con holgura de 2 días.
    """
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT 
                date_trunc('month', (CURRENT_DATE - INTERVAL '3 days')::date)::date as f_inicio,
                (CURRENT_DATE - INTERVAL '3 days')::date as f_fin
        """)).mappings().fetchone()
        f_inicio = row['f_inicio']
        f_fin = row['f_fin']

        query = text("""
            SELECT 
                fecha::text as fecha,
                maestro_id::text as maestro_id,
                COALESCE(sublinea_nombre, 'Sublínea ' || maestro_id) as sublinea,
                is_leche_outlier, COALESCE(is_justificado_leche, 0) as just_l, aplica_rendimiento_leche,
                ROUND((rendimiento_leche_real_ratio * 100)::numeric, 1) as rend_leche_real,
                ROUND((rendimiento_leche_corregido_ratio * 100)::numeric, 1) as rend_leche_esp,
                is_crema_outlier, COALESCE(is_justificado_crema, 0) as just_c, aplica_rendimiento_crema,
                ROUND((rendimiento_crema_real_ratio * 100)::numeric, 1) as rend_crema_real,
                ROUND((rendimiento_crema_corregido_ratio * 100)::numeric, 1) as rend_crema_esp,
                is_recortes_outlier, COALESCE(is_justificado_recortes, 0) as just_r, aplica_rendimiento_recortes,
                ROUND((rendimiento_recortes_real_ratio * 100)::numeric, 1) as rend_recortes_real,
                ROUND((rendimiento_recortes_corregido_ratio * 100)::numeric, 1) as rend_recortes_esp
            FROM dwh_galan.vw_rendimiento_consola_ejecutiva
            WHERE (
                (is_leche_outlier = 1 AND COALESCE(is_justificado_leche, 0) = 0) OR
                (is_crema_outlier = 1 AND COALESCE(is_justificado_crema, 0) = 0) OR
                (is_recortes_outlier = 1 AND COALESCE(is_justificado_recortes, 0) = 0)
            )
            AND fecha >= :fi AND fecha <= :ff
            AND is_activo_operativo = true
            ORDER BY fecha DESC, sublinea_nombre;
        """)
        rows = conn.execute(query, {"fi": f_inicio, "ff": f_fin}).mappings().fetchall()

        atipicos = []
        for r in rows:
            if r['is_leche_outlier'] == 1 and r['just_l'] == 0 and (r['aplica_rendimiento_leche'] is True or str(r['aplica_rendimiento_leche']).lower() in ('true', '1', 't')):
                desvio = ((float(r['rend_leche_real'] or 0) - float(r['rend_leche_esp'] or 0)) / float(r['rend_leche_esp'] or 1) * 100) if float(r['rend_leche_esp'] or 0) > 0 else 0
                if abs(desvio) >= 2.0:
                    atipicos.append({
                        "fecha": r['fecha'],
                        "maestro_id": r['maestro_id'],
                        "sublinea": r['sublinea'],
                        "base": "LECHE",
                        "rend_real": float(r['rend_leche_real'] or 0),
                        "rend_esp": float(r['rend_leche_esp'] or 0)
                    })
            if r['is_crema_outlier'] == 1 and r['just_c'] == 0 and (r['aplica_rendimiento_crema'] is True or str(r['aplica_rendimiento_crema']).lower() in ('true', '1', 't')):
                desvio = ((float(r['rend_crema_real'] or 0) - float(r['rend_crema_esp'] or 0)) / float(r['rend_crema_esp'] or 1) * 100) if float(r['rend_crema_esp'] or 0) > 0 else 0
                if abs(desvio) >= 2.0:
                    atipicos.append({
                        "fecha": r['fecha'],
                        "maestro_id": r['maestro_id'],
                        "sublinea": r['sublinea'],
                        "base": "CREMA",
                        "rend_real": float(r['rend_crema_real'] or 0),
                        "rend_esp": float(r['rend_crema_esp'] or 0)
                    })
            if r['is_recortes_outlier'] == 1 and r['just_r'] == 0 and (r['aplica_rendimiento_recortes'] is True or str(r['aplica_rendimiento_recortes']).lower() in ('true', '1', 't')):
                desvio = ((float(r['rend_recortes_real'] or 0) - float(r['rend_recortes_esp'] or 0)) / float(r['rend_recortes_esp'] or 1) * 100) if float(r['rend_recortes_esp'] or 0) > 0 else 0
                if abs(desvio) >= 2.0:
                    atipicos.append({
                        "fecha": r['fecha'],
                        "maestro_id": r['maestro_id'],
                        "sublinea": r['sublinea'],
                        "base": "RECORTES",
                        "rend_real": float(r['rend_recortes_real'] or 0),
                        "rend_esp": float(r['rend_recortes_esp'] or 0)
                    })
        return atipicos


def parse_justifications_with_llm(transcription_text: str, pending_outliers: list) -> dict:
    """
    Invoca el modelo LLM en Groq para relacionar lo expresado por el usuario
    con las anomalías abiertas de la ventana y estructurar el JSON.
    """
    if not groq_client:
        return {"justificaciones": [], "error": "Groq client no inicializado"}

    system_prompt = f"""Eres el Asistente Forense de Rendimientos de Lácteos El Galán.
Tu trabajo es interpretar la justificación explicada por el usuario (mediante audio o texto) y relacionarla con las anomalías de rendimiento pendientes de justificar en planta.

LISTA DE ANOMALÍAS ABIERTAS PENDIENTES:
{json.dumps(pending_outliers, indent=2, ensure_ascii=False)}

REGLAS DE EXTRACCIÓN:
1. Para cada caso mencionado por el usuario:
   - Identifica a qué anomalía corresponde comparando el nombre de la sublínea (ej: "YoGalán", "Mantequilla", "Quesito", "Queso Campesino", "Mozzarella") y la fecha.
   - Determina el 'tipo':
     * "Es normal": Si explica una causa de proceso físico, fermentación, maduración, acidez, temperatura, humedad, formulación o variación natural de leche.
     * "Ajuste ERP": Si explica un error de digitación, remisión duplicada, consumo mal cargado en ARCO o desfase administrativo.
     * Si no especifica pero da una razón técnica de producción, usa "Es normal".
   - Extrae 'texto': Redacta una justificación profesional, clara y concisa resumiendo el motivo exacto dado por el usuario.
   - Mantén 'base' ('LECHE', 'CREMA' o 'RECORTES') y 'maestro_id' exactamente como figuran en la lista de anomalías abiertas.
2. Formato de Respuesta:
   Responde EXCLUSIVAMENTE con un objeto JSON válido con este esquema:
   {{
     "justificaciones": [
       {{
         "fecha": "YYYY-MM-DD",
         "maestro_id": "string",
         "sublinea": "Nombre oficial",
         "base": "LECHE" | "CREMA" | "RECORTES",
         "tipo": "Es normal" | "Ajuste ERP",
         "texto": "Explicación técnica clara"
       }}
     ],
     "observaciones": "Nota breve"
   }}
No incluyas texto antes ni después del bloque JSON."""

    try:
        response = groq_client.chat.completions.create(
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": f"Mensaje/Transcripción del usuario:\n«{transcription_text}»"}
            ],
            model="openai/gpt-oss-120b",
            response_format={"type": "json_object"},
            temperature=0.1
        )
        content = response.choices[0].message.content
        return json.loads(content)
    except Exception as e:
        print(f"Error interpretando con LLM: {e}", flush=True)
        return {"justificaciones": [], "error": str(e)}


@bot.message_handler(content_types=['voice', 'audio'])
def handle_voice_message(message):
    chat_id = message.chat.id
    user_id = str(message.from_user.id)
    user_name = message.from_user.first_name or "Usuario"

    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] 🎙️ Nota de voz recibida de {user_name} ({chat_id}). Procesando...", flush=True)

    try:
        bot.send_chat_action(chat_id, 'typing')
        status_msg = bot.send_message(chat_id, "🎙️ _Escuchando y transcribiendo tu nota de voz con IA..._", parse_mode="Markdown")

        voice = message.voice or message.audio
        file_info = bot.get_file(voice.file_id)
        audio_bytes = bot.download_file(file_info.file_path)

        t0 = time.time()
        transcription = groq_client.audio.transcriptions.create(
            file=("audio.ogg", audio_bytes, "audio/ogg"),
            model="whisper-large-v3-turbo",
            language="es",
            response_format="text"
        )
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] 🗣️ Transcripción generada en {time.time() - t0:.2f}s: «{transcription}»", flush=True)

        process_multi_turn_nlp(chat_id, user_id, transcription, status_msg.message_id)

    except Exception as e:
        print(f"❌ Error en handle_voice_message: {e}", flush=True)
        traceback.print_exc()
        safe_edit_or_send(
            bot,
            chat_id,
            status_msg.message_id if 'status_msg' in locals() else None,
            "⚠️ Ocurrió una dificultad procesando la nota de voz. Por favor intenta de nuevo enviando un audio breve mencionando el producto."
        )


@bot.message_handler(content_types=['text'])
def handle_text_message(message):
    if message.text.startswith('/'):
        if message.text == '/start':
            bot.send_message(
                message.chat.id,
                "👋 ¡Hola! Soy el Bot de Control de Rendimientos de Lácteos El Galán.\n\n"
                "Puedes enviarme una o varias **notas de voz** (o texto) explicando las causas de las anomalías de planta, "
                "y las iré acumulando en borrador para tu confirmación final.",
                parse_mode="Markdown"
            )
        elif message.text == '/cancelar':
            USER_SESSIONS.pop(message.chat.id, None)
            bot.send_message(message.chat.id, "🔄 Sesión de justificaciones cancelada y borrador limpiado.")
        return

    chat_id = message.chat.id
    user_id = str(message.from_user.id)
    user_name = message.from_user.first_name or "Usuario"

    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] 💬 Texto recibido de {user_name} ({chat_id}): «{message.text}»", flush=True)

    try:
        bot.send_chat_action(chat_id, 'typing')
        status_msg = bot.send_message(chat_id, "🤖 _Analizando tu justificación con IA..._", parse_mode="Markdown")
        process_multi_turn_nlp(chat_id, user_id, message.text, status_msg.message_id)
    except Exception as e:
        print(f"❌ Error en handle_text_message: {e}", flush=True)
        traceback.print_exc()


def process_multi_turn_nlp(chat_id, user_id, input_text, status_msg_id):
    all_pending = get_pending_outliers()
    if not all_pending:
        safe_edit_or_send(
            bot,
            chat_id,
            status_msg_id,
            "✔️ *No hay anomalías de rendimiento pendientes de justificar actualmente en esta ventana.*"
        )
        return

    # Recuperar o iniciar sesión de usuario
    if chat_id not in USER_SESSIONS:
        USER_SESSIONS[chat_id] = {
            "drafts": [],
            "audio_steps": [],
            "user_id": user_id,
            "last_seen": time.time()
        }
    session = USER_SESSIONS[chat_id]
    session["last_seen"] = time.time()

    # Filtrar las que aún no están en el borrador
    drafted_keys = {(d['fecha'], str(d['maestro_id']), d['base'].upper()) for d in session["drafts"]}
    uncovered_outliers = [
        o for o in all_pending 
        if (o['fecha'], str(o['maestro_id']), o['base'].upper()) not in drafted_keys
    ]

    if not uncovered_outliers:
        markup = InlineKeyboardMarkup(row_width=2)
        total_drafted = len(session["drafts"])
        btn_confirm = InlineKeyboardButton(f"✅ Confirmar y Aplicar ({total_drafted})", callback_data=f"apply_drafts|{chat_id}")
        btn_discard_last = InlineKeyboardButton("🔄 Descartar Último Audio", callback_data=f"discard_last|{chat_id}")
        btn_cancel_all = InlineKeyboardButton("❌ Cancelar Todo", callback_data=f"cancel_all|{chat_id}")
        markup.add(btn_confirm)
        markup.add(btn_discard_last, btn_cancel_all)

        safe_edit_or_send(
            bot,
            chat_id,
            status_msg_id,
            "🎉 *¡Ya has cubierto todas las anomalías pendientes en tu borrador!*\n\nPulsa abajo para confirmar y registrar en el DWH.",
            reply_markup=markup
        )
        return

    # Invocar LLM sobre las no cubiertas
    parsed = parse_justifications_with_llm(input_text, uncovered_outliers)
    new_justifications = parsed.get("justificaciones", [])

    if not new_justifications:
        msg = f"🗣️ *Transcripción:*\n_«{input_text}»_\n\n"
        msg += "⚠️ *No logré identificar una anomalía coincidente en tu explicación.*\n\n"
        msg += "⏳ *Anomalías pendientes por justificar:*\n"
        for o in uncovered_outliers:
            f_short = o['fecha'][8:10] + "/" + o['fecha'][5:7] if len(o['fecha']) >= 10 else o['fecha']
            msg += f"• `{f_short}` · *{o['sublinea']}* ({o['base']})\n"
        msg += "\n🎙️ Intenta enviar otro audio mencionando el producto y la fecha."
        safe_edit_or_send(bot, chat_id, status_msg_id, msg)
        return

    # Registrar nuevas en la sesión
    start_idx = len(session["drafts"])
    session["drafts"].extend(new_justifications)
    end_idx = len(session["drafts"])
    session["audio_steps"].append((start_idx, end_idx))

    # Calcular restantes actualizados
    updated_drafted_keys = {(d['fecha'], str(d['maestro_id']), d['base'].upper()) for d in session["drafts"]}
    remaining_outliers = [
        o for o in all_pending 
        if (o['fecha'], str(o['maestro_id']), o['base'].upper()) not in updated_drafted_keys
    ]

    total_pending_all = len(all_pending)
    total_drafted = len(session["drafts"])
    total_remaining = len(remaining_outliers)
    audio_num = len(session["audio_steps"])

    # Construcción de mensaje
    msg = f"🎙️ *Audio #{audio_num} procesado exitosamente:*\n_«{input_text}»_\n\n"
    msg += f"📝 *Justificaciones acumuladas en borrador ({total_drafted}/{total_pending_all}):*\n"

    for idx, j in enumerate(session["drafts"], 1):
        f_str = j['fecha']
        f_pretty = f_str[8:10] + "/" + f_str[5:7] if len(f_str) >= 10 else f_str
        tipo_icon = "📝" if j['tipo'] == "Es normal" else "⚙️"
        msg += f"*{idx}. {j['sublinea']}* (`{f_pretty}` - {j['base']})\n"
        msg += f"   • {tipo_icon} *{j['tipo']}*: _{j['texto']}_\n"
    msg += "\n"

    if total_remaining == 0:
        msg += "🎉 *¡Excelente! Has cubierto todas las anomalías de la ventana.*\n\n"
        msg += "¿Deseas aplicar todas estas justificaciones en el DWH de Galán?"
    else:
        msg += f"⏳ *Aún te faltan {total_remaining} anomalías por justificar:*\n"
        for o in remaining_outliers:
            f_short = o['fecha'][8:10] + "/" + o['fecha'][5:7] if len(o['fecha']) >= 10 else o['fecha']
            msg += f"• `{f_short}` · *{o['sublinea']}* ({o['base']})\n"
        msg += "\n👇 Puedes enviar **otro audio** para seguir justificando, o confirmar y aplicar lo acumulado:"

    markup = InlineKeyboardMarkup(row_width=2)
    btn_confirm = InlineKeyboardButton(f"✅ Confirmar y Aplicar ({total_drafted})", callback_data=f"apply_drafts|{chat_id}")
    btn_discard_last = InlineKeyboardButton("🔄 Descartar Último Audio", callback_data=f"discard_last|{chat_id}")
    btn_cancel_all = InlineKeyboardButton("❌ Cancelar Todo", callback_data=f"cancel_all|{chat_id}")
    markup.add(btn_confirm)
    markup.add(btn_discard_last, btn_cancel_all)

    safe_edit_or_send(bot, chat_id, status_msg_id, msg, reply_markup=markup)


@bot.callback_query_handler(func=lambda call: call.data.startswith(('apply_drafts|', 'discard_last|', 'cancel_all|')))
def handle_multi_turn_callbacks(call):
    action, target_chat_id = call.data.split('|')
    chat_id = int(target_chat_id)
    msg_id = call.message.message_id

    try:
        bot.edit_message_reply_markup(chat_id=chat_id, message_id=msg_id, reply_markup=None)
    except Exception:
        pass

    session = USER_SESSIONS.get(chat_id)
    if not session or not session.get("drafts"):
        bot.send_message(chat_id, "⚠️ No hay un borrador activo o ya fue procesado.")
        return

    if action == "cancel_all":
        USER_SESSIONS.pop(chat_id, None)
        bot.send_message(chat_id, "❌ Sesión cancelada. Todos los borradores acumulados han sido descartados.")
        return

    if action == "discard_last":
        if session["audio_steps"]:
            start_idx, end_idx = session["audio_steps"].pop()
            del session["drafts"][start_idx:end_idx]
            remaining_drafts = len(session["drafts"])
            if remaining_drafts == 0:
                USER_SESSIONS.pop(chat_id, None)
                bot.send_message(chat_id, "🔄 Se descartó el último audio. El borrador quedó vacío.")
            else:
                bot.send_message(chat_id, f"🔄 Último audio descartado. Te quedan {remaining_drafts} justificaciones en borrador. Puedes enviar otro audio.")
        return

    if action == "apply_drafts":
        drafts = session["drafts"]
        user_id = session.get("user_id", str(call.from_user.id))
        inserted_count = 0

        with engine.begin() as conn:
            for item in drafts:
                estado = "Aprobado Automatico" if item["tipo"] == "Es normal" else "Pendiente ERP"
                base_clean = item["base"].upper()
                conn.execute(
                    text("""
                        INSERT INTO dwh_galan.justificacion_rendimientos 
                        (fecha, maestro_id, base_rendimiento, user_id, tipo, texto, estado)
                        VALUES (:f, :m, :b, :u, :t, :txt, :st)
                    """),
                    {
                        "f": item["fecha"],
                        "m": str(item["maestro_id"]),
                        "b": base_clean,
                        "u": str(user_id),
                        "t": item["tipo"],
                        "txt": item["texto"],
                        "st": estado
                    }
                )
                inserted_count += 1
                print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] ✅ INSERT exitoso: {item['sublinea']} ({item['fecha']} - {base_clean}) como '{item['tipo']}'.", flush=True)

        USER_SESSIONS.pop(chat_id, None)

        res_msg = f"🎉 *¡{inserted_count} Justificaciones guardadas exitosamente en Producción!*\n\n"
        for item in drafts:
            f_str = item['fecha']
            f_pretty = f_str[8:10] + "/" + f_str[5:7] if len(f_str) >= 10 else f_str
            res_msg += f"• *{item['sublinea']}* (`{f_pretty}` - {item['base']}): {item['tipo']}\n"
        res_msg += "\n📈 *Impacto Inmediato en Power BI:* Las anomalías han sido justificadas y descontadas del conteo de alertas. El semáforo de Producción reflejará el cambio en tiempo real."

        bot.send_message(chat_id, res_msg, parse_mode="Markdown")


if __name__ == "__main__":
    try:
        bot.remove_webhook()
    except Exception:
        pass
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] 🤖 Listener Multimodal Galán 2.0 (Resiliente & Multi-Turn) listo.", flush=True)
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Iniciando polling no bloqueante...", flush=True)
    bot.infinity_polling(skip_pending=False, timeout=20, long_polling_timeout=20)
