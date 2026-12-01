# autosenderNoPrem

Установите зависимости командой `python -m pip install -r requirements.txt`.

Создайте рядом с `auto_senderNoPrem.py` локальный файл `local_defaults.json` и подставьте свои значения. Для сессий, импортированных из Telegram Desktop, используйте параметры приложения, с которым эти сессии были созданы.

```json
{
  "api_id": 12345,
  "api_hash": "your-api-hash",
  "owner_id": 123456789,
  "report_chat_link": "https://t.me/+your-invite"
}
```
