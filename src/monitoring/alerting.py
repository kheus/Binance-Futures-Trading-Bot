"""Telegram alerts.

The bot token and chat id are secrets: they are read from the git-ignored config/config.yaml
(section `telegram`), or from the TELEGRAM_TOKEN / TELEGRAM_CHAT_ID environment variables,
never from the code. Without them, alerts are skipped (logged once) instead of failing on
every call.

    telegram:
      token: "123456789:AA..."   # from @BotFather
      chat_id: "123456789"       # your chat with the bot
"""
import logging
import os
import threading

import requests
import yaml

_CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "config", "config.yaml")
_lock = threading.Lock()
_warned_missing = False


def _settings():
    token, chat_id = os.getenv("TELEGRAM_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if not (token and chat_id):
        try:
            with open(_CONFIG_PATH, encoding="utf-8-sig") as f:
                tg = (yaml.safe_load(f) or {}).get("telegram") or {}
            token = token or tg.get("token")
            chat_id = chat_id or tg.get("chat_id")
        except Exception as e:
            logging.debug(f"[Telegram] Could not read {_CONFIG_PATH}: {e}")
    return (str(token).strip() if token else None), (str(chat_id).strip() if chat_id else None)


def send_telegram_alert(message, token=None, chat_id=None):
    """Send `message` to the configured Telegram chat. Never raises."""
    global _warned_missing
    if not (token and chat_id):
        cfg_token, cfg_chat = _settings()
        token, chat_id = token or cfg_token, chat_id or cfg_chat
    if not (token and chat_id):
        with _lock:
            if not _warned_missing:
                logging.warning("[Telegram] No token/chat_id configured (config.yaml 'telegram' section) - alerts are disabled")
                _warned_missing = True
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        response = requests.post(url, data={"chat_id": chat_id, "text": message}, timeout=10)
        if response.status_code != 200:
            # The response never contains the token; the URL (which does) is not logged.
            logging.error(f"[Telegram] Failed to send alert ({response.status_code}): {response.text[:200]}")
            return False
        logging.info(f"[Telegram] Alert sent: {message}")
        return True
    except Exception as e:
        logging.error(f"[Telegram] Could not reach Telegram: {type(e).__name__}")
        return False
